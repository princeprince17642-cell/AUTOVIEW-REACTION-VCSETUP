import asyncio
import random
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest, SendReactionRequest
from telethon.tl.types import ReactionEmoji

POSITIVE_EMOJIS = ["👍", "❤️", "🔥", "👏", "🎉", "🤩", "💯", "🙌"]


class AutomationService:
    def __init__(self, api_id: int, api_hash: str) -> None:
        self.api_id = api_id
        self.api_hash = api_hash

    async def join_all(self, sessions: list[str], invite_link: str) -> dict[str, int]:
        ok = 0
        failed = 0
        invite_hash = None

        if "/+" in invite_link:
            invite_hash = invite_link.split("/+", 1)[1].split("?")[0].strip()
        elif "joinchat/" in invite_link:
            invite_hash = invite_link.split("joinchat/", 1)[1].split("?")[0].strip()

        for session_str in sessions:
            client = TelegramClient(StringSession(session_str), self.api_id, self.api_hash)
            try:
                await client.connect()
                if invite_hash:
                    await client(ImportChatInviteRequest(invite_hash))
                else:
                    entity = await client.get_entity(invite_link)
                    await client(JoinChannelRequest(entity))
                ok += 1
            except Exception:
                failed += 1
            finally:
                await client.disconnect()
            await asyncio.sleep(random.uniform(1.5, 4.0))

        return {"joined": ok, "failed": failed}

    async def react_and_view_post(
        self,
        sessions: list[tuple[int, str, str]],
        peer_username_or_id: str,
        msg_id: int,
        views_count: int,
        reactions_count: int,
    ) -> dict[str, int]:
        shuffled = list(sessions)
        random.shuffle(shuffled)

        view_pool = shuffled[: max(0, views_count)]
        react_pool = shuffled[: max(0, reactions_count)]

        emojis = list(POSITIVE_EMOJIS)
        random.shuffle(emojis)

        viewed = 0
        reacted = 0

        for idx, (_, _, session_str) in enumerate(view_pool):
            client = TelegramClient(StringSession(session_str), self.api_id, self.api_hash)
            try:
                await client.connect()
                entity = await client.get_entity(peer_username_or_id)
                await client.get_messages(entity, ids=msg_id)
                viewed += 1

                if idx < len(react_pool):
                    emoji = emojis[idx % len(emojis)]
                    await client(
                        SendReactionRequest(
                            peer=entity,
                            msg_id=msg_id,
                            reaction=[ReactionEmoji(emoticon=emoji)],
                        )
                    )
                    reacted += 1
            except Exception:
                pass
            finally:
                await client.disconnect()
            await asyncio.sleep(random.uniform(0.8, 2.5))

        return {"viewed": viewed, "reacted": reacted}
