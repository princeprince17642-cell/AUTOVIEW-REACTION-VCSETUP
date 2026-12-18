import asyncio
import logging
import random
import time
from collections import deque

from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.types import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    MenuButtonWebApp,
    Message,
    WebAppInfo,
)
from aiohttp import web

from config import load_config
from database import Database
from account_manager import AccountManager
from automation import AutomationService
from webapp import create_app, fmt_stats, fmt_vc

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
log = logging.getLogger("main")


def mask(phone: str) -> str:
    return phone[:4] + "****" + phone[-2:] if len(phone) > 7 else phone


async def main() -> None:
    cfg = load_config()
    db = Database(cfg.db_path)
    await db.init()

    accounts_mgr = AccountManager(cfg.api_id, cfg.api_hash)
    automation = AutomationService(cfg.api_id, cfg.api_hash)

    bot = Bot(token=cfg.bot_token)
    dp = Dispatcher()
    background: set[asyncio.Task] = set()
    activity: deque = deque(maxlen=60)

    def log_act(text: str) -> None:
        activity.append({"ts": time.time(), "text": text})

    def is_admin(message: Message) -> bool:
        return bool(message.from_user and message.from_user.id == cfg.admin_id)

    def arg(message: Message) -> str | None:
        parts = (message.text or "").split(maxsplit=1)
        return parts[1].strip() if len(parts) > 1 else None

    # ---------- shared rule executor (forwarded post, watcher, dashboard test) ----------
    async def execute_rule(chat_id: str, username: str | None, msg_id: int) -> dict | None:
        rule = await db.get_rule(chat_id)
        if not rule or rule[3] == 0:
            return None
        views_count, reactions_count, _vc, _ = rule
        rows = await db.get_active_accounts()
        if not rows:
            return {"viewed": 0, "reacted": 0, "failed": 0, "errors": ["No active accounts"]}
        return await automation.react_and_view_post(
            rows, chat_id, username, msg_id, views_count, reactions_count
        )

    async def on_channel_post(chat_id: str, username: str | None, msg_id: int) -> None:
        async def run() -> None:
            res = await execute_rule(chat_id, username, msg_id)
            if res is None:
                log_act(f"Post {msg_id} seen in {chat_id} (no active rule, skipped)")
                return
            out = fmt_stats(res)
            log.info("auto-rule %s msg %s -> %s", chat_id, msg_id, out)
            log_act(f"Post {msg_id} in {chat_id}: {out}")
            try:
                await bot.send_message(cfg.admin_id, f"Auto: {chat_id} post {msg_id}\n{out}")
            except Exception:  # noqa: BLE001
                pass

        task = asyncio.create_task(run())  # don't block Telethon's update loop
        background.add(task)
        task.add_done_callback(background.discard)

    async def on_vc_started(chat_id: str) -> None:
        rule = await db.get_rule(chat_id)
        if not rule or rule[3] == 0 or rule[2] == 0:
            log_act(f"VC started in {chat_id} (no active VC rule, skipped)")
            return
        log_act(f"VC started in {chat_id}, joining {rule[2]} number(s)...")
        await asyncio.sleep(random.uniform(3, 8))
        rows = await db.get_active_accounts()
        res = await automation.vc_join(rows, chat_id, rule[2])
        log_act(f"VC {chat_id}: {fmt_vc(res)}")

    async def on_vc_ended(chat_id: str) -> None:
        if automation.vc_status(chat_id):
            res = await automation.vc_leave(chat_id)
            log_act(f"VC ended in {chat_id}: {res['left']} number(s) left")

    async def ensure_watcher() -> None:
        rows = await db.get_active_accounts()
        if rows:
            ok = await automation.start_watcher(
                rows[0][2], on_channel_post, on_vc_started, on_vc_ended, label=rows[0][1]
            )
            if not ok:
                log.warning("Watcher account %s is not authorized", rows[0][1])
        else:
            await automation.stop_watcher()

    def dash_markup() -> InlineKeyboardMarkup | None:
        if not cfg.webapp_url:
            return None
        return InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="Open Dashboard", web_app=WebAppInfo(url=cfg.webapp_url))]
            ]
        )

    # ------------------------------ commands ------------------------------
    @dp.message(Command("start"))
    async def cmd_start(message: Message) -> None:
        if not is_admin(message):
            return
        await message.answer(
            "Admin Controller Ready.\n"
            "/addaccount +91XXXXXXXXXX\n"
            "/verify 1-2-3-4-5\n"
            "/password <2fa>\n"
            "/accounts\n"
            "/removeaccount +91XXXXXXXXXX\n"
            "/join <invite_link>\n"
            "/setrule <chat_id> <views> <reactions> <vc>\n"
            "/rules\n"
            "/vcstatus <chat_id>\n\n"
            "Rules fire automatically on new channel posts (first account watches; "
            "it must be in the channel). Forwarding a post to me also triggers it.",
            reply_markup=dash_markup(),
        )

    @dp.message(Command("dashboard"))
    async def cmd_dashboard(message: Message) -> None:
        if not is_admin(message):
            return
        kb = dash_markup()
        if kb:
            await message.answer("Your dashboard:", reply_markup=kb)
        else:
            await message.answer(
                "Dashboard URL missing. In Railway: Settings -> Networking -> Generate "
                "Domain, then redeploy (or set WEBAPP_URL)."
            )

    @dp.message(Command("addaccount"))
    async def cmd_add_account(message: Message) -> None:
        if not is_admin(message):
            return
        phone = arg(message)
        if not phone:
            await message.answer("Usage: /addaccount +91XXXXXXXXXX")
            return
        await message.answer(await accounts_mgr.start_login(cfg.admin_id, phone))

    async def save_login(ok: bool, session_str, phone) -> None:
        if ok and session_str and phone:
            await db.upsert_account(phone, session_str)
            await ensure_watcher()

    @dp.message(Command("verify"))
    async def cmd_verify(message: Message) -> None:
        if not is_admin(message):
            return
        code = arg(message)
        if not code:
            await message.answer("Usage: /verify 1-2-3-4-5")
            return
        ok, status, session_str, phone = await accounts_mgr.verify_code(cfg.admin_id, code)
        await save_login(ok, session_str, phone)
        await message.answer(status)

    @dp.message(Command("password"))
    async def cmd_password(message: Message) -> None:
        if not is_admin(message):
            return
        pw = arg(message)
        if not pw:
            await message.answer("Usage: /password <2fa_password>")
            return
        ok, status, session_str, phone = await accounts_mgr.verify_password(cfg.admin_id, pw)
        await save_login(ok, session_str, phone)
        try:  # don't leave the 2FA password sitting in the chat
            await message.delete()
        except Exception:  # noqa: BLE001
            pass
        await message.answer(status)

    @dp.message(Command("accounts"))
    async def cmd_accounts(message: Message) -> None:
        if not is_admin(message):
            return
        rows = await db.get_active_accounts()
        lines = [f"Active accounts: {len(rows)}"]
        lines += [f"{i}. {mask(r[1])}" for i, r in enumerate(rows, 1)]
        await message.answer("\n".join(lines))

    @dp.message(Command("removeaccount"))
    async def cmd_remove_account(message: Message) -> None:
        if not is_admin(message):
            return
        phone = arg(message)
        if not phone:
            await message.answer("Usage: /removeaccount +91XXXXXXXXXX")
            return
        removed = await db.deactivate_account(phone.replace(" ", ""))
        if removed:
            await ensure_watcher()
        await message.answer("Removed." if removed else "Account not found.")

    @dp.message(Command("join"))
    async def cmd_join(message: Message) -> None:
        if not is_admin(message):
            return
        link = arg(message)
        if not link:
            await message.answer("Usage: /join <https://t.me/+...>")
            return
        rows = await db.get_active_accounts()
        if not rows:
            await message.answer("No accounts yet. Use /addaccount first.")
            return
        await message.answer(f"Joining with {len(rows)} account(s)...")
        result = await automation.join_all([r[2] for r in rows], link)
        if result.get("chat_id"):
            await db.save_channel(result["chat_id"], result.get("title"), link)
        await message.answer(
            f"Join done: joined={result['joined']}, already_in={result['already_in']}, "
            f"failed={result['failed']}\n"
            f"chat_id: {result.get('chat_id')}  title: {result.get('title')}\n"
            f"Next: /setrule {result.get('chat_id') or '<chat_id>'} <views> <reactions> <vc>"
        )

    @dp.message(Command("setrule"))
    async def cmd_set_rule(message: Message) -> None:
        if not is_admin(message):
            return
        parts = (message.text or "").split()
        if len(parts) != 5:
            await message.answer("Usage: /setrule <chat_id> <views> <reactions> <vc>")
            return
        _, chat_id, views, reactions, vc = parts
        try:
            int(chat_id)
            v, r, c = int(views), int(reactions), int(vc)
            if min(v, r, c) < 0:
                raise ValueError
        except ValueError:
            await message.answer(
                "chat_id must be numeric (e.g. -1001234567890, shown by /join) and "
                "views/reactions/vc must be non-negative integers."
            )
            return
        await db.set_rule(chat_id, v, r, c)
        await message.answer(f"Saved rule for {chat_id}: views={v}, reactions={r}, vc={c}")

    @dp.message(Command("rules"))
    async def cmd_rules(message: Message) -> None:
        if not is_admin(message):
            return
        rules = await db.list_rules()
        if not rules:
            await message.answer("No rules yet.")
            return
        await message.answer(
            "\n".join(
                f"{cid} ({title or '-'}): views={v} reactions={r} vc={c} "
                f"{'ON' if en else 'OFF'}"
                for cid, v, r, c, en, title in rules
            )
        )

    @dp.message(Command("vcstatus"))
    async def cmd_vcstatus(message: Message) -> None:
        if not is_admin(message):
            return
        chat_id = arg(message)
        if not chat_id:
            await message.answer("Usage: /vcstatus <chat_id>")
            return
        rule = await db.get_rule(chat_id)
        if not rule:
            await message.answer(f"No rule for {chat_id}")
            return
        await message.answer(
            f"VC target for {chat_id}: {rule[2]} account(s).\n"
            f"Currently in VC: {automation.vc_status(chat_id)}. "
            "Accounts join automatically when a voice chat starts (use the dashboard to join now)."
        )

    @dp.message(F.forward_from_chat)
    async def on_forwarded_post(message: Message) -> None:
        if not is_admin(message) or not message.forward_from_chat:
            return
        chat = message.forward_from_chat
        msg_id = message.forward_from_message_id
        if not msg_id:
            await message.answer("Missing forwarded message ID.")
            return
        res = await execute_rule(str(chat.id), chat.username, msg_id)
        await message.answer(
            f"Rule executed: {fmt_stats(res)}" if res else f"No active rule for {chat.id}"
        )

    await bot.delete_webhook(drop_pending_updates=True)

    # Mini App web server (Railway injects PORT)
    app = create_app(
        cfg, db, accounts_mgr, automation, ensure_watcher, activity, execute_rule
    )
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", cfg.port).start()
    log.info("Dashboard server on port %s (url: %s)", cfg.port, cfg.webapp_url or "not set")
    if cfg.webapp_url:
        try:  # "Dashboard" button next to the message box in the admin chat
            await bot.set_chat_menu_button(
                chat_id=cfg.admin_id,
                menu_button=MenuButtonWebApp(text="Dashboard", web_app=WebAppInfo(url=cfg.webapp_url)),
            )
        except Exception:  # noqa: BLE001
            log.warning("Could not set menu button (send /start to the bot once)")

    await ensure_watcher()
    background.add(asyncio.create_task(automation.prepare_vc()))
    try:
        await dp.start_polling(bot)
    finally:
        await automation.stop_watcher()
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
