import asyncio
import logging
import random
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

log = logging.getLogger(__name__)

POSITIVE_EMOJIS = [
    "👍", "❤️", "🔥", "👏", "🎉", "🤩", "💯", "🙏", "😍", "🥰", "⚡", "🏆",
]

# max accounts talking to Telegram at once (keeps flood-waits down)
CONCURRENCY = 5

# on_post(chat_id, username, msg_id)
PostCallback = Callable[[str, str | None, int], Awaitable[None]]
# on_vc(chat_id) - a voice chat just started in a channel/group the watcher is in
VcCallback = Callable[[str], Awaitable[None]]


class AutomationService:
    def __init__(self, api_id: int, api_hash: str) -> None:
        self.api_id = api_id
        self.api_hash = api_hash
        self._watcher: TelegramClient | None = None

    def _client(self, session_str: str) -> TelegramClient:
        return TelegramClient(StringSession(session_str), self.api_id, self.api_hash)

    # ------------------------------------------------------------------ join
    async def join_all(self, sessions: list[str], invite_link: str) -> dict:
        """Join every account to a channel. Returns counts + chat info (id/title)."""
        joined = already = failed = 0
        chat_info: dict[str, str | None] = {"chat_id": None, "title": None}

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
            client = self._client(session_str)
            try:
                await client.connect()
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
            except Exception:  # noqa: BLE001
                log.exception("join failed")
                failed += 1
            finally:
                await client.disconnect()
            await asyncio.sleep(random.uniform(1.5, 4.0))

        return {"joined": joined, "already_in": already, "failed": failed, **chat_info}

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

    async def react_and_view_post(
        self,
        sessions: list[tuple[int, str, str]],
        chat_id: str,
        username: str | None,
        msg_id: int,
        views_count: int,
        reactions_count: int,
    ) -> dict[str, int]:
        shuffled = list(sessions)
        random.shuffle(shuffled)
        n_total = min(len(shuffled), max(views_count, reactions_count, 0))
        pool = shuffled[:n_total]

        # shuffled emojis; cycled so a big batch still has variety
        emojis = list(POSITIVE_EMOJIS)
        random.shuffle(emojis)

        stats = {"viewed": 0, "reacted": 0, "failed": 0}
        sem = asyncio.Semaphore(CONCURRENCY)

        async def work(idx: int, session_str: str) -> None:
            async with sem:
                await asyncio.sleep(random.uniform(0.3, 2.5))
                client = self._client(session_str)
                try:
                    await client.connect()
                    peer = await self._resolve(client, chat_id, username)
                    if idx < views_count:
                        # get_messages() does NOT count as a view; this does.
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
                    log.warning("flood wait %ss on account idx=%s", exc.seconds, idx)
                    stats["failed"] += 1
                except Exception:  # noqa: BLE001
                    log.exception("view/react failed (idx=%s)", idx)
                    stats["failed"] += 1
                finally:
                    await client.disconnect()

        await asyncio.gather(*(work(i, s[2]) for i, s in enumerate(pool)))
        return stats

    # --------------------------------------------- stage 2: auto post trigger
    async def start_watcher(
        self,
        session_str: str,
        on_post: PostCallback,
        on_vc: VcCallback | None = None,
    ) -> bool:
        """Keep ONE account connected; fire on_post for every new channel post it sees.

        The watcher account must be a member of the channel (use /join).
        The rule lookup + view/react logic lives in the callback (main.py).
        """
        await self.stop_watcher()
        client = self._client(session_str)
        await client.connect()
        if not await client.is_user_authorized():
            await client.disconnect()
            return False

        @client.on(events.NewMessage())
        async def _handler(event) -> None:  # noqa: ANN001
            try:
                if not event.is_channel or event.is_group:
                    return  # only broadcast channels
                chat = await event.get_chat()
                await on_post(
                    str(event.chat_id), getattr(chat, "username", None), event.id
                )
            except Exception:  # noqa: BLE001
                log.exception("watcher handler failed")

        if on_vc:

            @client.on(events.Raw(tl_types.UpdateGroupCall))
            async def _vc_handler(update) -> None:  # noqa: ANN001
                try:
                    if type(update.call).__name__ != "GroupCall":
                        return  # ended/discarded
                    raw = getattr(update, "chat_id", None)
                    if raw is not None:
                        await on_vc(str(-1000000000000 - int(raw)))
                    elif getattr(update, "peer", None) is not None:
                        await on_vc(str(utils.get_peer_id(update.peer)))
                except Exception:  # noqa: BLE001
                    log.exception("vc watcher failed")

        self._watcher = client
        log.info("Channel watcher started")
        return True

    async def stop_watcher(self) -> None:
        if self._watcher:
            try:
                await self._watcher.disconnect()
            except Exception:  # noqa: BLE001
                pass
            self._watcher = None

    # ------------------------------------------------- stage 3: VC join/leave
    async def vc_join(
        self, sessions: list[tuple[int, str, str]], chat_id: str, count: int
    ) -> dict:
        """HOOK. Telethon alone cannot do group-call audio (needs WebRTC/ffmpeg media).

        Implement with `py-tgcalls` (uses ffmpeg, already in the Dockerfile): for each of
        `count` shuffled accounts start a PyTgCalls(client) session, join the chat's call
        with a silent/looped stream, and remember the handles so vc_leave() can stop them.
        Until then this reports 'not implemented' instead of pretending to work.
        """
        return {"requested": count, "joined": 0, "implemented": False}

    async def vc_leave(self, chat_id: str) -> dict:
        """HOOK: counterpart of vc_join (leave the call for all tracked sessions)."""
        return {"left": 0, "implemented": False}
