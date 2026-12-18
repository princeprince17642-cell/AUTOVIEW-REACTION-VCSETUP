"""Telegram Mini App backend (aiohttp). Serves static/index.html + a JSON API.

Every /api/* call must carry Telegram's signed initData (header X-Init-Data);
only ADMIN_ID is allowed in.
"""
import asyncio
import logging
import time
import uuid
from collections import deque
from pathlib import Path

from aiohttp import web
from aiogram.utils.web_app import safe_parse_webapp_init_data

log = logging.getLogger(__name__)
STATIC = Path(__file__).parent / "static"


def create_app(cfg, db, accounts_mgr, automation, ensure_watcher, activity: deque) -> web.Application:
    jobs: dict[str, dict] = {}
    tasks: set[asyncio.Task] = set()

    @web.middleware
    async def auth(request: web.Request, handler):
        if request.path.startswith("/api/"):
            try:
                data = safe_parse_webapp_init_data(
                    cfg.bot_token, request.headers.get("X-Init-Data", "")
                )
            except Exception:  # noqa: BLE001
                return web.json_response({"error": "unauthorized"}, status=401)
            if (
                not data.user
                or data.user.id != cfg.admin_id
                or time.time() - data.auth_date.timestamp() > 86400
            ):
                return web.json_response({"error": "forbidden"}, status=403)
        return await handler(request)

    async def body(request: web.Request) -> dict:
        try:
            data = await request.json()
            return data if isinstance(data, dict) else {}
        except Exception:  # noqa: BLE001
            return {}

    def ok(**kw) -> web.Response:
        return web.json_response({"ok": True, **kw})

    def err(msg: str, status: int = 400) -> web.Response:
        return web.json_response({"ok": False, "error": msg}, status=status)

    async def index(_: web.Request) -> web.StreamResponse:
        return web.FileResponse(STATIC / "index.html")

    async def state(_: web.Request) -> web.Response:
        accounts = await db.get_active_accounts()
        return ok(
            accounts=[{"phone": r[1]} for r in accounts],
            channels=await db.list_channels(),
            activity=list(activity)[::-1],
        )

    async def activity_feed(_: web.Request) -> web.Response:
        return ok(activity=list(activity)[::-1])

    # ---- accounts ----
    async def acc_start(request: web.Request) -> web.Response:
        phone = str((await body(request)).get("phone", "")).strip()
        if not phone:
            return err("Phone required")
        msg = await accounts_mgr.start_login(cfg.admin_id, phone)
        return ok(message=msg, sent=msg.startswith("OTP sent"))

    async def _finish_login(res) -> web.Response:
        success, msg, session_str, phone = res
        if success and session_str and phone:
            await db.upsert_account(phone, session_str)
            await ensure_watcher()
            activity.append({"ts": time.time(), "text": f"Account added: {phone}"})
        return ok(success=success, message=msg, needs_password="/password" in msg)

    async def acc_verify(request: web.Request) -> web.Response:
        code = str((await body(request)).get("code", ""))
        return await _finish_login(await accounts_mgr.verify_code(cfg.admin_id, code))

    async def acc_password(request: web.Request) -> web.Response:
        pw = str((await body(request)).get("password", ""))
        return await _finish_login(await accounts_mgr.verify_password(cfg.admin_id, pw))

    async def acc_remove(request: web.Request) -> web.Response:
        phone = str((await body(request)).get("phone", "")).replace(" ", "")
        removed = await db.deactivate_account(phone)
        if removed:
            await ensure_watcher()
        return ok(removed=removed)

    # ---- channels ----
    async def run_join(job_id: str, link: str) -> None:
        try:
            rows = await db.get_active_accounts()
            res = await automation.join_all([r[2] for r in rows], link)
            if res.get("chat_id"):
                await db.save_channel(res["chat_id"], res.get("title"), link)
            jobs[job_id] = {"status": "done", **res}
            activity.append(
                {
                    "ts": time.time(),
                    "text": f"Join {res.get('title') or link}: {res['joined']} joined, "
                    f"{res['already_in']} already, {res['failed']} failed",
                }
            )
        except Exception as exc:  # noqa: BLE001
            log.exception("join job failed")
            jobs[job_id] = {"status": "error", "error": str(exc)}

    async def ch_join(request: web.Request) -> web.Response:
        link = str((await body(request)).get("link", "")).strip()
        if not link:
            return err("Invite link required")
        if not await db.get_active_accounts():
            return err("Add at least one number first")
        job_id = uuid.uuid4().hex[:8]
        jobs[job_id] = {"status": "running"}
        t = asyncio.create_task(run_join(job_id, link))
        tasks.add(t)
        t.add_done_callback(tasks.discard)
        return ok(job_id=job_id)

    async def job_status(request: web.Request) -> web.Response:
        return ok(job=jobs.get(request.match_info["job_id"], {"status": "unknown"}))

    async def rule_save(request: web.Request) -> web.Response:
        d = await body(request)
        try:
            chat_id = str(int(str(d.get("chat_id"))))
            v, r, c = int(d.get("views", 0)), int(d.get("reactions", 0)), int(d.get("vc", 0))
            if min(v, r, c) < 0:
                raise ValueError
        except (ValueError, TypeError):
            return err("Invalid values")
        await db.set_rule(chat_id, v, r, c, 1 if d.get("enabled", True) else 0)
        return ok()

    async def ch_delete(request: web.Request) -> web.Response:
        chat_id = str((await body(request)).get("chat_id", ""))
        await db.delete_channel(chat_id)
        return ok()

    app = web.Application(middlewares=[auth])
    app.add_routes(
        [
            web.get("/", index),
            web.get("/health", lambda _: web.Response(text="ok")),
            web.get("/api/state", state),
            web.get("/api/activity", activity_feed),
            web.post("/api/account/start", acc_start),
            web.post("/api/account/verify", acc_verify),
            web.post("/api/account/password", acc_password),
            web.post("/api/account/remove", acc_remove),
            web.post("/api/channel/join", ch_join),
            web.post("/api/channel/delete", ch_delete),
            web.get("/api/job/{job_id}", job_status),
            web.post("/api/rule", rule_save),
        ]
    )
    return app
