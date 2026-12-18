import asyncio
import logging
import os
import random
import tempfile
from typing import Awaitable, Callable

from telethon import TelegramClient, events, utils
from telethon.errors import FloodWaitError, UserAlreadyParticipantError
from telethon.sessions import StringSession
from telethon.tl import types as tl_types
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import (
    CheckChatInviteRequest,
    GetMessagesViewsRequest,
    ImportChatInviteRequest,
    SendReactionRequest,
)
from telethon.tl.types import ReactionEmoji

try:  # voice-chat engine (optional: bot still works for views/reactions without it)
    from pytgcalls import PyTgCalls
    from pytgcalls.types import GroupCallConfig

    VC_AVAILABLE = True
except Exception:  # noqa: BLE001
    PyTgCalls = None  # type: ignore[assignment]
    GroupCallConfig = None  # type: ignore[assignment]
    VC_AVAILABLE = False

log = logging.getLogger(__name__)

POSITIVE_EMOJIS = [
    "👍", "❤️", "🔥", "👏", "🎉", "🤩", "💯", "🙏", "😍", "🥰", "⚡", "🏆",
]

CONCURRENCY = 5      # accounts talking to Telegram at once (views/reactions)
VC_CONCURRENCY = 2   # accounts joining a voice chat at once (heavy)

PostCallback = Callable[[str, str | None, int], Awaitable[None]]
VcCallback = Callable[[str], Awaitable[None]]


def _short(exc: Exception) -> str:
    return f"{type(exc).__name__}: {str(exc)[:120]}"


class AutomationService:
    def __init__(self, api_id: int, api_hash: str) -> None:
        self.api_id = api_id
        self.api_hash = api_hash
        self._watcher: TelegramClient | None = None
        self._watcher_session: str | None = None
        self.watcher_label: str | None = None
        # VC engine state
        self._calls: dict[str, tuple[TelegramClient, "PyTgCalls", bool]] = {}
        self._vc_members: dict[str, set[str]] = {}
        self._silence_path: str | None = None

    def _client(self, session_str: str) -> TelegramClient:
        return TelegramClient(StringSession(session_str), self.api_id, self.api_hash)

    async def _acquire(self, session_str: str) -> tuple[TelegramClient, bool]:
        """Reuse the watcher's live connection for its own account (using one session from
        two connections at once makes Telegram drop updates / invalidate it)."""
        if self._watcher and session_str == self._watcher_session:
            return self._watcher, False
        client = self._client(session_str)
        await client.connect()
        return client, True

    # ------------------------------------------------------------------ join
    async def join_all(self, sessions: list[str], invite_link: str) -> dict:
        joined = already = failed = 0
        chat_info: dict[str, str | None] = {"chat_id": None, "title": None}
        errors: list[str] = []

        invite_hash = None
        if "/+" in invite_link:
            invite_hash = invite_link.split("/+", 1)[1].split("?")[0].strip()
        elif "joinchat/" in invite_link:
            invite_hash = invite_link.split("joinchat/", 1)[1].split("?")[0].strip()

        def remember(chat) -> None:
            if chat is not None and not chat_info["chat_id"]:
                chat_info["chat_id"] = str(utils.get_peer_id(chat))
                chat_info["title"] = getattr(chat, "title", None)

        for session_str in sessions:
            client, owned = await self._acquire(session_str)
            try:
                if invite_hash:
                    try:
                        res = await client(ImportChatInviteRequest(invite_hash))
                        remember(res.chats[0] if getattr(res, "chats", None) else None)
                        joined += 1
                    except UserAlreadyParticipantError:
                        info = await client(CheckChatInviteRequest(invite_hash))
                        remember(getattr(info, "chat", None))
                        already += 1
                else:
                    entity = await client.get_entity(invite_link)
                    await client(JoinChannelRequest(entity))
                    remember(entity)
                    joined += 1
            except FloodWaitError as exc:
                log.warning("join flood wait %ss", exc.seconds)
                failed += 1
                errors.append(f"FloodWait {exc.seconds}s")
            except Exception as exc:  # noqa: BLE001
                log.exception("join failed")
                failed += 1
                errors.append(_short(exc))
            finally:
                if owned:
                    await client.disconnect()
            await asyncio.sleep(random.uniform(1.5, 4.0))

        return {
            "joined": joined, "already_in": already, "failed": failed,
            "errors": errors[:3], **chat_info,
        }

    # ------------------------------------------------------- views + reactions
    @staticmethod
    async def _resolve(client: TelegramClient, chat_id: str, username: str | None):
        """A fresh StringSession has no entity cache, so fall back to loading dialogs."""
        if username:
            try:
                return await client.get_input_entity(username)
            except Exception:  # noqa: BLE001
                pass
        try:
            return await client.get_input_entity(int(chat_id))
        except ValueError:
            await client.get_dialogs()
            return await client.get_input_entity(int(chat_id))

    async def latest_post_id(self, session_str: str, chat_id: str) -> int | None:
        client, owned = await self._acquire(session_str)
        try:
            peer = await self._resolve(client, chat_id, None)
            msgs = await client.get_messages(peer, limit=1)
            return msgs[0].id if msgs else None
        finally:
            if owned:
                await client.disconnect()

    async def react_and_view_post(
        self,
        sessions: list[tuple[int, str, str]],
        chat_id: str,
        username: str | None,
        msg_id: int,
        views_count: int,
        reactions_count: int,
    ) -> dict:
        shuffled = list(sessions)
        random.shuffle(shuffled)
        n_total = min(len(shuffled), max(views_count, reactions_count, 0))
        pool = shuffled[:n_total]

        emojis = list(POSITIVE_EMOJIS)
        random.shuffle(emojis)

        stats: dict = {"viewed": 0, "reacted": 0, "failed": 0, "errors": []}
        sem = asyncio.Semaphore(CONCURRENCY)

        def fail(exc: Exception) -> None:
            stats["failed"] += 1
            msg = _short(exc)
            if msg not in stats["errors"] and len(stats["errors"]) < 3:
                stats["errors"].append(msg)

        async def work(idx: int, session_str: str) -> None:
            async with sem:
                await asyncio.sleep(random.uniform(0.3, 2.5))
                client = None
                owned = False
                try:
                    client, owned = await self._acquire(session_str)
                    peer = await self._resolve(client, chat_id, username)
                    if idx < views_count:
                        await client(
                            GetMessagesViewsRequest(peer=peer, id=[msg_id], increment=True)
                        )
                        stats["viewed"] += 1
                    if idx < reactions_count:
                        await client(
                            SendReactionRequest(
                                peer=peer,
                                msg_id=msg_id,
                                reaction=[ReactionEmoji(emoticon=emojis[idx % len(emojis)])],
                            )
                        )
                        stats["reacted"] += 1
                except FloodWaitError as exc:
                    log.warning("flood wait %ss (idx=%s)", exc.seconds, idx)
                    fail(exc)
                except Exception as exc:  # noqa: BLE001
                    log.exception("view/react failed (idx=%s)", idx)
                    fail(exc)
                finally:
                    if client and owned:
                        await client.disconnect()

        await asyncio.gather(*(work(i, s[2]) for i, s in enumerate(pool)))
        return stats

    # --------------------------------------------- auto post + VC watcher
    async def start_watcher(
        self,
        session_str: str,
        on_post: PostCallback,
        on_vc: VcCallback | None = None,
        on_vc_end: VcCallback | None = None,
        label: str | None = None,
    ) -> bool:
        """Keep ONE account connected; fire callbacks for new channel posts / VC start / VC end.
        The watcher account must be a member of the channel (/join or the dashboard does that)."""
        await self.stop_watcher()
        client = self._client(session_str)
        await client.connect()
        if not await client.is_user_authorized():
            await client.disconnect()
            return False

        try:  # load channels so Telegram pushes their updates to this session
            await client.get_dialogs()
        except Exception:  # noqa: BLE001
            log.exception("get_dialogs failed in watcher")

        @client.on(events.NewMessage())
        async def _handler(event) -> None:  # noqa: ANN001
            try:
                if not event.is_channel or event.is_group:
                    return
                chat = await event.get_chat()
                await on_post(str(event.chat_id), getattr(chat, "username", None), event.id)
            except Exception:  # noqa: BLE001
                log.exception("watcher handler failed")

        if on_vc or on_vc_end:

            @client.on(events.Raw(tl_types.UpdateGroupCall))
            async def _vc_handler(update) -> None:  # noqa: ANN001
                try:
                    raw = getattr(update, "chat_id", None)
                    if raw is not None:
                        chat_id = str(-1000000000000 - int(raw))
                    elif getattr(update, "peer", None) is not None:
                        chat_id = str(utils.get_peer_id(update.peer))
                    else:
                        return
                    started = type(update.call).__name__ == "GroupCall"
                    cb = on_vc if started else on_vc_end
                    if cb:
                        await cb(chat_id)
                except Exception:  # noqa: BLE001
                    log.exception("vc watcher failed")

        self._watcher = client
        self._watcher_session = session_str
        self.watcher_label = label
        log.info("Channel watcher started (%s)", label)
        return True

    async def stop_watcher(self) -> None:
        if self._watcher:
            try:
                await self._watcher.disconnect()
            except Exception:  # noqa: BLE001
                pass
        self._watcher = None
        self._watcher_session = None
        self.watcher_label = None

    @property
    def watcher_running(self) -> bool:
        return bool(self._watcher and self._watcher.is_connected())

    # ------------------------------------------------- voice chat engine
    async def _ensure_silence(self) -> str:
        """2 hours of silent audio: accounts sit in the VC as quiet listeners."""
        if self._silence_path and os.path.exists(self._silence_path):
            return self._silence_path
        path = os.path.join(tempfile.gettempdir(), "silence.ogg")
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono",
            "-t", "7200", "-c:a", "libopus", "-b:a", "8k", "-compression_level", "0", path,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
        )
        if await proc.wait() != 0:
            raise RuntimeError("ffmpeg failed to create the silent audio file")
        self._silence_path = path
        return path

    async def prepare_vc(self) -> None:
        """Build the silent audio at boot so the first VC join is not slow."""
        if VC_AVAILABLE:
            try:
                await self._ensure_silence()
            except Exception:  # noqa: BLE001
                log.exception("could not prepare VC audio")

    async def _get_call(self, session_str: str):
        if session_str in self._calls:
            return self._calls[session_str]
        client, owned = await self._acquire(session_str)
        call = PyTgCalls(client)
        await call.start()
        self._calls[session_str] = (client, call, owned)
        return self._calls[session_str]

    def vc_status(self, chat_id: str) -> int:
        return len(self._vc_members.get(chat_id, ()))

    async def vc_join(
        self, sessions: list[tuple[int, str, str]], chat_id: str, count: int
    ) -> dict:
        """Join `count` random accounts into the chat's ACTIVE voice chat (silent listeners)."""
        if not VC_AVAILABLE:
            return {"requested": count, "joined": 0, "implemented": False,
                    "errors": ["py-tgcalls not installed"]}
        members = self._vc_members.setdefault(chat_id, set())
        candidates = [s for s in sessions if s[2] not in members]
        random.shuffle(candidates)
        need = max(0, count - len(members))
        pool = candidates[:need]

        res: dict = {"requested": count, "joined": 0, "failed": 0, "errors": [],
                     "implemented": True, "in_vc": len(members)}
        if not pool:
            return res
        try:
            silence = await self._ensure_silence()
        except Exception as exc:  # noqa: BLE001
            res["errors"].append(_short(exc))
            return res

        sem = asyncio.Semaphore(VC_CONCURRENCY)

        async def one(session_str: str) -> None:
            async with sem:
                await asyncio.sleep(random.uniform(1.0, 4.0))
                try:
                    client, call, _ = await self._get_call(session_str)
                    await self._resolve(client, chat_id, None)  # entity cache for pytgcalls
                    await call.play(int(chat_id), silence, GroupCallConfig(auto_start=False))
                    members.add(session_str)
                    res["joined"] += 1
                except Exception as exc:  # noqa: BLE001
                    log.exception("vc join failed")
                    res["failed"] += 1
                    name = type(exc).__name__
                    msg = "No active voice chat in this channel" if name == "NoActiveGroupCall" else _short(exc)
                    if msg not in res["errors"] and len(res["errors"]) < 3:
                        res["errors"].append(msg)

        await asyncio.gather(*(one(s[2]) for s in pool))
        res["in_vc"] = len(members)
        return res

    async def vc_leave(self, chat_id: str) -> dict:
        members = self._vc_members.pop(chat_id, set())
        left = 0
        for session_str in list(members):
            entry = self._calls.get(session_str)
            if not entry:
                continue
            client, call, owned = entry
            try:
                await call.leave_call(int(chat_id))
                left += 1
            except Exception:  # noqa: BLE001
                log.warning("leave_call failed (maybe already out)")
            # drop idle accounts to free memory
            if not any(session_str in m for m in self._vc_members.values()):
                self._calls.pop(session_str, None)
                if owned:
                    try:
                        await client.disconnect()
                    except Exception:  # noqa: BLE001
                        pass
        return {"left": left, "implemented": VC_AVAILABLE}
