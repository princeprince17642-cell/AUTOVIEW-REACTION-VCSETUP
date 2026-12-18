import asyncio
import logging
import random
from typing import Awaitable, Callable

from telethon import TelegramClient, events, utils
from telethon.errors import FloodWaitError, UserAlreadyParticipantError
from telethon import errors as tl_errors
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

log = logging.getLogger(__name__)

POSITIVE_EMOJIS = [
    "👍", "❤️", "🔥", "👏", "🎉", "🤩", "💯", "🙏", "😍", "🥰", "⚡", "🏆",
]

CONCURRENCY = 5      # accounts talking to Telegram at once (views/reactions)

# Errors that mean "this Telegram session is dead" (logged out / revoked / banned) - NOT network errors.
_AUTH_ERROR_NAMES = (
    "AuthKeyUnregisteredError", "AuthKeyInvalidError", "AuthKeyPermEmptyError",
    "AuthKeyDuplicatedError", "SessionRevokedError", "SessionExpiredError",
    "UserDeactivatedError", "UserDeactivatedBanError",
)
AUTH_ERRORS = tuple(
    getattr(tl_errors, n) for n in _AUTH_ERROR_NAMES if hasattr(tl_errors, n)
)


def is_auth_error(exc: BaseException) -> bool:
    return isinstance(exc, AUTH_ERRORS)

PostCallback = Callable[[str, str | None, int], Awaitable[None]]
VcCallback = Callable[[str, int | None], Awaitable[None]]
InvalidCallback = Callable[[str], Awaitable[None]]


def _short(exc: Exception) -> str:
    return f"{type(exc).__name__}: {str(exc)[:120]}"


class AutomationService:
    def __init__(self, api_id: int, api_hash: str) -> None:
        self.api_id = api_id
        self.api_hash = api_hash
        self._watcher: TelegramClient | None = None
        self._watcher_session: str | None = None
        self.watcher_label: str | None = None
        # Called with the session string when Telegram says that session is dead.
        self.on_invalid: InvalidCallback | None = None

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
                await self.report_invalid(session_str, exc)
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
                    await self.report_invalid(session_str, exc)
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
                    call_id = getattr(update.call, "id", None)
                    cb = on_vc if started else on_vc_end
                    if cb:
                        await cb(chat_id, call_id)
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
    def watcher_session(self) -> str | None:
        return self._watcher_session

    @property
    def watcher_running(self) -> bool:
        return bool(self._watcher and self._watcher.is_connected())

    @property
    def watcher_client(self) -> TelegramClient | None:
        return self._watcher if self.watcher_running else None

    # ------------------------------------------------------ session health
    async def report_invalid(self, session_str: str, exc: BaseException) -> None:
        """Tell the owner of the app that a session is dead (only for real auth errors)."""
        if is_auth_error(exc) and self.on_invalid:
            try:
                await self.on_invalid(session_str)
            except Exception:  # noqa: BLE001
                log.exception("on_invalid callback failed")

    async def check_session(self, session_str: str) -> tuple[str, str | None]:
        """Verify with Telegram that a session is really logged in.

        Returns ("active"|"logged_out"|"unknown", detail). "unknown" = could not reach Telegram,
        which must never be treated as a logout."""
        client = owned = None
        try:
            client, owned = await self._acquire(session_str)
            if not client.is_connected():
                await client.connect()
            if not await client.is_user_authorized():
                return "logged_out", "session is no longer authorized"
            me = await client.get_me()
            if me is None:
                return "logged_out", "get_me returned nothing"
            return "active", None
        except Exception as exc:  # noqa: BLE001
            if is_auth_error(exc):
                return "logged_out", type(exc).__name__
            return "unknown", _short(exc)
        finally:
            if client is not None and owned:
                try:
                    await client.disconnect()
                except Exception:  # noqa: BLE001
                    pass
