import asyncio
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.types import Message

from config import load_config
from database import Database
from services.account_manager import AccountManager
from services.automation import AutomationService


async def main() -> None:
    cfg = load_config()
    db = Database(cfg.db_path)
    await db.init()

    accounts_mgr = AccountManager(cfg.api_id, cfg.api_hash)
    automation = AutomationService(cfg.api_id, cfg.api_hash)

    bot = Bot(token=cfg.bot_token)
    dp = Dispatcher()

    def is_admin(message: Message) -> bool:
        return bool(message.from_user and message.from_user.id == cfg.admin_id)

    @dp.message(Command("start"))
    async def cmd_start(message: Message) -> None:
        if not is_admin(message):
            return
        await message.answer(
            "Admin Controller Ready.\n"
            "/addaccount +91XXXXXXXXXX\n"
            "/verify 12345\n"
            "/password <2fa>\n"
            "/accounts\n"
            "/join <invite_link>\n"
            "/setrule <chat_id> <views> <reactions> <vc>\n"
            "/vcstatus <chat_id>"
        )

    @dp.message(Command("addaccount"))
    async def cmd_add_account(message: Message) -> None:
        if not is_admin(message):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            await message.answer("Usage: /addaccount +91XXXXXXXXXX")
            return
        status = await accounts_mgr.start_login(cfg.admin_id, parts[1].strip())
        await message.answer(status)

    @dp.message(Command("verify"))
    async def cmd_verify(message: Message) -> None:
        if not is_admin(message):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            await message.answer("Usage: /verify 12345")
            return
        ok, status, session_str = await accounts_mgr.verify_code(cfg.admin_id, parts[1].strip())
        if ok and session_str:
            phone = status.split()[1]
            await db.upsert_account(phone, session_str)
        await message.answer(status)

    @dp.message(Command("password"))
    async def cmd_password(message: Message) -> None:
        if not is_admin(message):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            await message.answer("Usage: /password <2fa_password>")
            return
        ok, status, session_str = await accounts_mgr.verify_password(cfg.admin_id, parts[1].strip())
        if ok and session_str:
            phone = status.split()[1]
            await db.upsert_account(phone, session_str)
        await message.answer(status)

    @dp.message(Command("accounts"))
    async def cmd_accounts(message: Message) -> None:
        if not is_admin(message):
            return
        rows = await db.get_active_accounts()
        await message.answer(f"Active accounts: {len(rows)}")

    @dp.message(Command("join"))
    async def cmd_join(message: Message) -> None:
        if not is_admin(message):
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            await message.answer("Usage: /join <https://t.me/+...>")
            return
        rows = await db.get_active_accounts()
        sessions = [r[2] for r in rows]
        result = await automation.join_all(sessions, parts[1].strip())
        await message.answer(f"Join done: {result}")

    @dp.message(Command("setrule"))
    async def cmd_set_rule(message: Message) -> None:
        if not is_admin(message):
            return
        parts = (message.text or "").split()
        if len(parts) != 5:
            await message.answer("Usage: /setrule <chat_id> <views> <reactions> <vc>")
            return
        _, chat_id, views, reactions, vc = parts
        await db.set_rule(chat_id, int(views), int(reactions), int(vc))
        await message.answer(
            f"Saved rule for {chat_id}: views={views}, reactions={reactions}, vc={vc}"
        )

    @dp.message(F.forward_from_chat)
    async def on_forwarded_post(message: Message) -> None:
        if not is_admin(message) or not message.forward_from_chat:
            return
        chat_id = str(message.forward_from_chat.id)
        rule = await db.get_rule(chat_id)
        if not rule or rule[3] == 0:
            await message.answer(f"No active rule for {chat_id}")
            return
        views_count, reactions_count, _, _ = rule
        rows = await db.get_active_accounts()
        msg_id = message.forward_from_message_id
        if not msg_id:
            await message.answer("Missing forwarded message ID.")
            return
        target = message.forward_from_chat.username or str(message.forward_from_chat.id)
        res = await automation.react_and_view_post(
            rows, target, msg_id, views_count, reactions_count
        )
        await message.answer(f"Rule executed: {res}")

    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
