"""Voice-chat detection and session management.

Flow
----
1. DETECT  - two independent signals, so a missed Telegram update never means a missed VC:
             (a) the watcher account's live ``UpdateGroupCall`` events, and
             (b) a light poll (``GetFullChannel``, one request per channel every ~45s).
2. JOIN    - for an active VC, join *only* the configured number of valid accounts, each at most once,
             a couple at a time with random delays (Telegram limits are respected, FloodWait is honoured).
3. MAINTAIN- a joined account simply stays connected. Every poll cycle we (a) prune accounts whose
             connection really disappeared and (b) top up with other eligible accounts using exponential
             back-off, with a cap per account per VC so there are no leave/rejoin loops.
4. END     - a VC is only considered ended after Telegram says so *and* a probe confirms it
             (or two polls in a row see no call). Then every account leaves cleanly.

Nothing here starts a voice chat, forces anyone into one, or works around Telegram permissions:
accounts join exactly like normal members using the official group-call API.
"""
import asyncio
import logging
import os
import random
import tempfile
import time
from dataclasses import dataclass, field
from typing import Any, Callable

from telethon.errors import FloodWaitError
from telethon.tl.functions.channels import GetFullChannelRequest

from automation import AutomationService, is_auth_error

log = logging.getLogger(__name__)

JOIN_CONCURRENCY = 3      # accounts joining at the same moment
JOIN_TIMEOUT = 60         # seconds for one join attempt
MAX_FAILS = 5             # failed attempts per account per VC before it is skipped for that VC
MAX_LOSSES = 4            # times a connected account may drop per VC before we stop re-adding it
END_CONFIRM_POLLS = 2     # consecutive "no call" polls needed to declare a VC ended
EmitFn = Callable[..., None]


def mask(phone: str) -> str:
    return phone[:4] + "****" + phone[-2:] if len(phone) > 7 else phone


def load_engine() -> tuple[dict | None, str | None]:
    """Import py-tgcalls + its Telethon bridge NOW so version mismatches (the original
    'cannot import CreateConferenceCallRequest' error) are caught at startup, not on a click."""
    try:
        from pytgcalls import PyTgCalls, filters
        from pytgcalls.types import ChatUpdate, GroupCallConfig
        import pytgcalls.mtproto.telethon_client  # noqa: F401  (lazy import inside py-tgcalls)

        return {
            "PyTgCalls": PyTgCalls, "filters": filters,
            "ChatUpdate": ChatUpdate, "GroupCallConfig": GroupCallConfig,
        }, None
    except Exception as exc:  # noqa: BLE001
        return None, f"{type(exc).__name__}: {str(exc)[:200]}"


@dataclass
class Engine:
    session: str
    client: Any
    call: Any
    owned: bool
    warm: set = field(default_factory=set)   # chat_ids already resolved on this client


@dataclass
class Member:
    session: str
    phone: str
    joined_at: float


@dataclass
class ChatVC:
    chat_id: str
    call_id: int | None
    detected_at: float = field(default_factory=time.time)
    target: int = 0
    members: dict[str, Member] = field(default_factory=dict)
    fails: dict[str, int] = field(default_factory=dict)
    losses: dict[str, int] = field(default_factory=dict)
    retry_at: dict[str, float] = field(default_factory=dict)
    gave_up: set[str] = field(default_factory=set)
    miss: int = 0
    suppressed: bool = False   # admin pressed "Leave VC": don't re-add until a NEW voice chat starts
    ended: bool = False


class VCManager:
    def __init__(self, automation: AutomationService, db: Any, emit: EmitFn, poll_seconds: int = 45) -> None:
        self.automation = automation
        self.db = db
        self.emit = emit
        self.poll_seconds = poll_seconds
        self.states: dict[str, ChatVC] = {}
        self._engines: dict[str, Engine] = {}
        self._engine_locks: dict[str, asyncio.Lock] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._tasks: set[asyncio.Task] = set()
        self._poll_task: asyncio.Task | None = None
        self._silence: str | None = None
        self._pause_probe_until = 0.0
        self._last_probe_err: dict[str, float] = {}
        self.checks: dict[str, tuple[float, str]] = {}   # chat_id -> (when, what the last check saw)
        self._mods, self.engine_error = load_engine()

    # ---------------------------------------------------------------- basics
    @property
    def available(self) -> bool:
        return self._mods is not None

    def _lock(self, chat_id: str) -> asyncio.Lock:
        return self._locks.setdefault(chat_id, asyncio.Lock())

    def _spawn(self, coro) -> None:
        t = asyncio.create_task(coro)
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)
        t.add_done_callback(self._log_task_error)

    @staticmethod
    def _log_task_error(t: asyncio.Task) -> None:
        if not t.cancelled() and t.exception():
            log.error("VC background task failed", exc_info=t.exception())

    async def _title(self, chat_id: str) -> str:
        try:
            return (await self.db.get_channel_title(chat_id)) or chat_id
        except Exception:  # noqa: BLE001
            return chat_id

    async def start(self) -> None:
        if not self.available:
            self.emit("connection_error", f"Voice chat engine unavailable: {self.engine_error}",
                      level="error")
            log.error("VC engine unavailable: %s", self.engine_error)
        else:
            try:
                await self._ensure_silence()
            except Exception as exc:  # noqa: BLE001
                self.emit("connection_error", f"VC audio could not be prepared: {exc}", level="error")
        self._poll_task = asyncio.create_task(self._poll_loop())
        self._warm_task = asyncio.create_task(self._warm_loop())

    async def _warm_loop(self) -> None:
        """Pre-connect the accounts that will be used, BEFORE any voice chat starts, so joining later
        is only the final 'play' step (no client start-up, no dialog loading)."""
        await asyncio.sleep(2)
        while True:
            try:
                await self._prewarm()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("VC pre-warm failed")
            await asyncio.sleep(30)

    async def _prewarm(self) -> None:
        if not self.available:
            return
        rules = await self.db.list_vc_rules()
        if not rules:
            return
        n = max(c for _, c in rules)
        for _, phone, session in (await self.db.get_active_accounts())[:n]:
            try:
                eng = await self._engine(session)
                for chat_id, _c in rules:
                    if chat_id not in eng.warm:
                        await AutomationService._resolve(eng.client, chat_id, None)
                        eng.warm.add(chat_id)
            except Exception as exc:  # noqa: BLE001
                log.warning("pre-warm failed for %s: %s", mask(phone), type(exc).__name__)
                await self.automation.report_invalid(session, exc)

    async def stop(self) -> None:
        for t in (self._poll_task, getattr(self, "_warm_task", None)):
            if t:
                t.cancel()
        for chat_id in list(self.states):
            try:
                await self._end_locked(chat_id, None, announce=False)
            except Exception:  # noqa: BLE001
                log.exception("cleanup failed for %s", chat_id)
        for t in list(self._tasks):
            t.cancel()

    async def _ensure_silence(self) -> str:
        """2 hours of silence (re-queued automatically if a VC lasts longer): quiet listeners."""
        if self._silence and os.path.exists(self._silence):
            return self._silence
        path = os.path.join(tempfile.gettempdir(), "silence.ogg")
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono",
            "-t", "7200", "-c:a", "libopus", "-b:a", "8k", "-compression_level", "0", path,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
        )
        if await proc.wait() != 0:
            raise RuntimeError("ffmpeg failed to create the silent audio file")
        self._silence = path
        return path

    # ----------------------------------------------------------- engines
    def _register_handlers(self, call: Any, session: str) -> None:
        f, CU = self._mods["filters"], self._mods["ChatUpdate"]

        @call.on_update(f.chat_update(CU.Status.CLOSED_VOICE_CHAT | CU.Status.DISCARDED_CALL))
        async def _closed(_, update) -> None:  # noqa: ANN001
            chat_id = str(update.chat_id)
            if chat_id in self.states:
                self._spawn(self._verify_end(chat_id))

        @call.on_update(f.chat_update(CU.Status.KICKED | CU.Status.LEFT_GROUP))
        async def _removed(_, update) -> None:  # noqa: ANN001
            await self._member_removed(str(update.chat_id), session)

        @call.on_update(f.stream_end())
        async def _stream_end(_, update) -> None:  # noqa: ANN001
            # the 2h silent track ran out while the VC is still live -> queue it again (no rejoin)
            chat_id = str(update.chat_id)
            st = self.states.get(chat_id)
            if st and session in st.members and self._silence:
                try:
                    await call.play(int(chat_id), self._silence,
                                    self._mods["GroupCallConfig"](auto_start=False))
                except Exception:  # noqa: BLE001
                    log.warning("could not re-queue silence for %s", chat_id)

    async def _engine(self, session: str) -> Engine:
        lock = self._engine_locks.setdefault(session, asyncio.Lock())
        async with lock:
            eng = self._engines.get(session)
            if eng and eng.client.is_connected():
                return eng
            if eng:
                self._engines.pop(session, None)       # its client was replaced/disconnected
            client, owned = await self.automation._acquire(session)
            try:
                call = self._mods["PyTgCalls"](client)
                self._register_handlers(call, session)
                await call.start()
            except Exception:
                if owned:
                    try:
                        await client.disconnect()
                    except Exception:  # noqa: BLE001
                        pass
                raise
            eng = Engine(session, client, call, owned)
            self._engines[session] = eng
            return eng

    async def _release_engine_if_idle(self, session: str) -> None:
        if any(session in st.members for st in self.states.values()):
            return
        eng = self._engines.get(session)
        if eng and eng.owned:
            self._engines.pop(session, None)
            try:
                await eng.client.disconnect()
            except Exception:  # noqa: BLE001
                pass
        # the watcher's shared client is kept (its connection belongs to the watcher)

    # --------------------------------------------------------------- probe
    async def _probe(self, chat_id: str) -> tuple[bool, int | None] | None:
        """(vc_active, call_id) or None when it cannot be determined (never treated as 'ended')."""
        if time.time() < self._pause_probe_until:
            return None
        client = self.automation.watcher_client
        if client is None:
            for st in self.states.values():
                for m in st.members.values():
                    eng = self._engines.get(m.session)
                    if eng and eng.client.is_connected():
                        client = eng.client
                        break
        if client is None:
            return None
        try:
            peer = await AutomationService._resolve(client, chat_id, None)
            full = await client(GetFullChannelRequest(peer))
            call = getattr(full.full_chat, "call", None)
            return (call is not None, getattr(call, "id", None))
        except FloodWaitError as exc:
            self._pause_probe_until = time.time() + min(exc.seconds + 3, 300)
            log.warning("probe flood-wait %ss", exc.seconds)
        except Exception as exc:  # noqa: BLE001
            now = time.time()
            if now - self._last_probe_err.get(chat_id, 0) > 900:
                self._last_probe_err[chat_id] = now
                self.emit(
                    "connection_error",
                    f"Cannot read voice-chat status of {await self._title(chat_id)} "
                    f"({type(exc).__name__}). Is the first number a member of the channel?",
                    chat_id=chat_id, level="warn",
                )
            log.warning("probe failed for %s: %s", chat_id, type(exc).__name__)
        return None

    # ----------------------------------------------------- detection entry points
    async def on_vc_event_start(self, chat_id: str, call_id: int | None) -> None:
        """Watcher saw 'voice chat started'."""
        log.info("watcher event: voice chat started in %s", chat_id)
        async def run() -> None:
            await asyncio.sleep(random.uniform(0.3, 1.0))   # let Telegram settle
            await self._handle_active(chat_id, call_id)
        self._spawn(run())

    async def on_vc_event_end(self, chat_id: str, call_id: int | None) -> None:
        """Watcher saw 'voice chat ended' -> verify before acting (updates can be duplicated/late)."""
        if chat_id in self.states:
            self._spawn(self._verify_end(chat_id))

    async def _poll_loop(self) -> None:
        await asyncio.sleep(random.uniform(1, 2))       # let the watcher finish connecting
        log.info("VC detection loop running (every %ss)", self.poll_seconds)
        while True:
            try:
                await self._poll_once()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("VC poll cycle failed")
            await asyncio.sleep(self.poll_seconds + random.uniform(0, 1))

    async def _poll_once(self) -> None:
        rules = {c: n for c, n in await self.db.list_vc_rules()}
        for chat_id in list(self.states):                # rule disabled/removed -> stop managing
            if chat_id not in rules:
                async with self._lock(chat_id):
                    await self._end_locked(chat_id, "channel rule disabled or VC members set to 0")
        for chat_id in rules:
            res = await self._probe(chat_id)
            if res is None:
                self.checks[chat_id] = (time.time(), "unreadable")
                continue
            active, call_id = res
            self.checks[chat_id] = (time.time(), "live" if active else "none")
            if active:
                await self._handle_active(chat_id, call_id)
            else:
                st = self.states.get(chat_id)
                if st:
                    st.miss += 1
                    if st.miss >= END_CONFIRM_POLLS:
                        async with self._lock(chat_id):
                            await self._end_locked(chat_id, "voice chat ended")
            await asyncio.sleep(random.uniform(0.3, 0.8))   # spread requests out

    # ------------------------------------------------------------ core logic
    async def _handle_active(self, chat_id: str, call_id: int | None) -> dict | None:
        async with self._lock(chat_id):
            rule = await self.db.get_rule(chat_id)
            if not rule or not rule[3] or not rule[2]:
                if chat_id in self.states:
                    await self._end_locked(chat_id, "channel rule disabled or VC members set to 0")
                return None
            title = await self._title(chat_id)
            st = self.states.get(chat_id)
            if st and st.call_id and call_id and st.call_id != call_id:
                await self._end_locked(chat_id, "a new voice chat replaced the old one")
                st = None
            if st is None:
                log.info("VC detected in %s (call %s), target %s", chat_id, call_id, rule[2])
                st = ChatVC(chat_id, call_id)
                self.states[chat_id] = st
                self.emit("vc_detected", f"Voice Chat Detected in {title}", chat_id=chat_id)
                self.emit("vc_active", f"Voice Chat Active in {title} - joining {rule[2]} account(s)",
                          chat_id=chat_id)
            elif call_id and not st.call_id:
                st.call_id = call_id
            st.miss = 0
            st.target = rule[2]
            if st.suppressed:
                return None
            return await self._ensure_locked(st)

    async def _prune(self, st: ChatVC) -> None:
        """Drop accounts whose connection is really gone (checked locally, no API call)."""
        for session, m in list(st.members.items()):
            eng = self._engines.get(session)
            alive = False
            if eng and eng.client.is_connected():
                try:
                    alive = int(st.chat_id) in await eng.call.calls
                except Exception:  # noqa: BLE001
                    alive = True    # cannot tell -> do not disturb a working connection
            if alive:
                continue
            st.members.pop(session, None)
            st.losses[session] = st.losses.get(session, 0) + 1
            st.retry_at[session] = time.time() + 20 * st.losses[session]
            if st.losses[session] >= MAX_LOSSES:
                st.gave_up.add(session)
            self.emit("disconnected", f"Account Disconnected: {mask(m.phone)} lost its connection",
                      chat_id=st.chat_id, level="warn")

    async def _ensure_locked(self, st: ChatVC) -> dict:
        """Bring the number of connected accounts to the configured target (never above)."""
        res: dict = {"requested": st.target, "joined": 0, "failed": 0, "errors": [],
                     "implemented": self.available, "in_vc": len(st.members)}
        if not self.available:
            res["errors"] = [f"VC engine unavailable: {self.engine_error}"]
            return res
        await self._prune(st)

        extra = len(st.members) - st.target                 # target lowered -> release the surplus
        if extra > 0:
            for session in list(st.members)[-extra:]:
                await self._leave_one(st, session)
            self.emit("disconnected", f"Account Disconnected: {extra} extra account(s) released "
                      f"(target is now {st.target})", chat_id=st.chat_id)

        need = st.target - len(st.members)
        res["in_vc"] = len(st.members)
        if need <= 0:
            return res

        now = time.time()
        rows = await self.db.get_active_accounts()          # logged-out / invalid sessions never appear
        if not rows:
            res["errors"].append("No valid logged-in accounts")
            return res
        cands = [r for r in rows
                 if r[2] not in st.members and r[2] not in st.gave_up and st.retry_at.get(r[2], 0) <= now]
        random.shuffle(cands)
        cands.sort(key=lambda r: 0 if r[2] in self._engines else 1)   # already-connected accounts first
        pool = cands[:need]
        if not pool:
            return res
        try:
            silence = await self._ensure_silence()
        except Exception as exc:  # noqa: BLE001
            res["errors"].append(str(exc))
            return res

        sem = asyncio.Semaphore(JOIN_CONCURRENCY)
        errors: dict[str, int] = {}

        async def one(row: tuple[int, str, str]) -> None:
            _, phone, session = row
            async with sem:
                await asyncio.sleep(random.uniform(0.2, 0.8))
                if st.ended or self.states.get(st.chat_id) is not st or session in st.members:
                    return
                self.emit("joining", f"Account Joining: {mask(phone)}", chat_id=st.chat_id)
                t0 = time.monotonic()
                try:
                    eng = await self._engine(session)
                    await AutomationService._resolve(eng.client, st.chat_id, None)
                    await asyncio.wait_for(
                        eng.call.play(int(st.chat_id), silence,
                                      self._mods["GroupCallConfig"](auto_start=False)),
                        JOIN_TIMEOUT,
                    )
                    st.members[session] = Member(session, phone, time.time())
                    st.fails.pop(session, None)
                    res["joined"] += 1
                    took = time.monotonic() - t0
                    self.emit("joined", f"Account Joined: {mask(phone)} ({took:.1f}s)",
                              chat_id=st.chat_id, level="ok")
                    log.info("VC join %s took %.1fs", mask(phone), took)
                except Exception as exc:  # noqa: BLE001
                    res["failed"] += 1
                    label = await self._on_join_error(st, session, phone, exc)
                    errors[label] = errors.get(label, 0) + 1
                    await self._release_engine_if_idle(session)

        await asyncio.gather(*(one(r) for r in pool))
        res["in_vc"] = len(st.members)
        res["errors"] = [f"{k} (x{v})" if v > 1 else k for k, v in list(errors.items())[:3]]
        if errors:
            self.emit("connection_error",
                      f"Connection Error in {await self._title(st.chat_id)}: " + "; ".join(res["errors"]),
                      chat_id=st.chat_id, level="error")
        return res

    async def _on_join_error(self, st: ChatVC, session: str, phone: str, exc: Exception) -> str:
        name = type(exc).__name__
        now = time.time()
        if name == "NoActiveGroupCall":
            st.miss = max(st.miss, END_CONFIRM_POLLS - 1)   # next poll confirms/clears it
            return "No active voice chat right now"
        if isinstance(exc, FloodWaitError):
            st.retry_at[session] = now + min(exc.seconds + 5, 900)
            return f"Telegram flood-wait {exc.seconds}s"
        if is_auth_error(exc):
            st.gave_up.add(session)
            await self.automation.report_invalid(session, exc)
            return f"{mask(phone)} session invalid"
        n = st.fails.get(session, 0) + 1
        st.fails[session] = n
        st.retry_at[session] = now + min(30 * 2 ** (n - 1), 600) + random.uniform(0, 5)
        if n >= MAX_FAILS:
            st.gave_up.add(session)
        log.warning("VC join failed for %s (attempt %s): %s", mask(phone), n, name)
        return "timeout" if isinstance(exc, asyncio.TimeoutError) else name

    # ------------------------------------------------------------ leaving
    async def _leave_one(self, st: ChatVC, session: str) -> None:
        st.members.pop(session, None)        # pop FIRST so our own leave is not mistaken for a kick
        eng = self._engines.get(session)
        if eng:
            try:
                await asyncio.wait_for(eng.call.leave_call(int(st.chat_id)), 20)
            except Exception:  # noqa: BLE001
                log.debug("leave_call: already out / call gone for %s", st.chat_id)
        await self._release_engine_if_idle(session)

    async def _member_removed(self, chat_id: str, session: str) -> None:
        st = self.states.get(chat_id)
        m = st.members.pop(session, None) if st else None
        if st and m:
            st.gave_up.add(session)          # removed by Telegram/admin: do not fight it
            self.emit("disconnected",
                      f"Account Disconnected: {mask(m.phone)} was removed from the voice chat",
                      chat_id=chat_id, level="warn")
            await self._release_engine_if_idle(session)

    async def _end_locked(self, chat_id: str, why: str | None, announce: bool = True) -> int:
        st = self.states.pop(chat_id, None)
        if not st:
            return 0
        st.ended = True
        n = len(st.members)
        for session in list(st.members):
            await self._leave_one(st, session)
            await asyncio.sleep(random.uniform(0.2, 0.8))
        if announce:
            self.emit("vc_ended", f"Voice Chat Ended in {await self._title(chat_id)} "
                      f"- {n} account(s) disconnected" + (f" ({why})" if why and why != "voice chat ended" else ""),
                      chat_id=chat_id)
        return n

    async def _verify_end(self, chat_id: str) -> None:
        """Only end a session after Telegram itself confirms there is no call any more."""
        for _ in range(3):
            res = await self._probe(chat_id)
            if res is None:
                await asyncio.sleep(4)
                continue
            if res[0]:
                return                       # still live: ignore the false alarm
            async with self._lock(chat_id):
                await self._end_locked(chat_id, "voice chat ended")
            return

    # ------------------------------------------------------- admin actions
    async def join_now(self, chat_id: str) -> dict:
        """Dashboard 'Join VC now': same logic as automatic joining, only when a VC is really live."""
        if not self.available:
            return {"ok": False, "error": f"Voice chat engine unavailable: {self.engine_error}"}
        res = await self._probe(chat_id)
        if res is None:
            return {"ok": False, "error": "Could not read this channel's voice chat status. "
                    "Check that the first number is a member of the channel, then retry."}
        if not res[0]:
            return {"ok": False, "error": "No active voice chat in this channel. Start one, then press again."}
        st = self.states.get(chat_id)
        if st:
            st.suppressed = False
        out = await self._handle_active(chat_id, res[1])
        if out is None:
            return {"ok": False, "error": "Set VC members above 0, turn Auto ON and Save first."}
        return {"ok": True, **out}

    async def leave_now(self, chat_id: str) -> dict:
        async with self._lock(chat_id):
            st = self.states.get(chat_id)
            if not st:
                return {"left": 0}
            n = len(st.members)
            for session in list(st.members):
                await self._leave_one(st, session)
            st.suppressed = True             # stay out until a NEW voice chat starts
            if n:
                self.emit("disconnected", f"Account Disconnected: {n} account(s) left on request",
                          chat_id=chat_id)
            return {"left": n}

    # ------------------------------------------------------------ dashboard
    def snapshot(self) -> dict[str, dict]:
        return {
            c: {"live": True, "in_vc": len(st.members), "target": st.target,
                "since": st.detected_at, "paused": st.suppressed}
            for c, st in self.states.items()
        }

    def check_info(self, chat_id: str) -> dict | None:
        c = self.checks.get(chat_id)
        return {"ts": c[0], "result": c[1]} if c else None

    def in_vc(self, chat_id: str) -> int:
        st = self.states.get(chat_id)
        return len(st.members) if st else 0
