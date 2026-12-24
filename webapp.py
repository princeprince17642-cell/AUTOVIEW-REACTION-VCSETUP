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
STATIC = Path(__file__).parent


def fmt_stats(res: dict | None) -> str:
    if not res:
        return "no active rule"
    s = f"views {res.get('viewed', 0)}, reactions {res.get('reacted', 0)}, failed {res.get('failed', 0)}"
    if res.get("errors"):
        s += " | " + "; ".join(res["errors"])
    return s


def fmt_vc(res: dict) -> str:
    if not res.get("implemented", True):
        return "VC engine not installed"
    s = f"joined {res.get('joined', 0)}, failed {res.get('failed', 0)}, now in VC {res.get('in_vc', 0)}"
    if res.get("errors"):
        s += " | " + "; ".join(res["errors"])
    return s


def create_app(
    cfg, db, accounts_mgr, automation, ensure_watcher, activity: deque, execute_rule, vc, emit
) -> web.Application:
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
        try:
            all_accounts = await db.list_accounts()
            channels = await db.list_channels()
        except Exception:  # noqa: BLE001
            log.exception("state: database error")
            return err("Database temporarily unavailable, retrying...", 503)
        snap = vc.snapshot()
        for c in channels:
            info = snap.get(c["chat_id"])
            c["vc_in"] = info["in_vc"] if info else 0
            c["vc_live"] = bool(info)
            c["vc_paused"] = bool(info and info["paused"])
            c["vc_check"] = vc.check_info(c["chat_id"])
        active = [a for a in all_accounts if a["status"] == "active"]
        offline = [a for a in all_accounts if a["status"] != "active"]
        return ok(
            accounts=[{"phone": a["phone"], "otp_code": a.get("otp_code"), "otp_at": a.get("otp_at")}
                      for a in active],          # Active accounts only
            offline=[{"phone": a["phone"], "status": a["status"], "error": a["error"]}
                     for a in offline],
            channels=channels,
            activity=list(activity)[::-1][:40],
            watcher={"running": automation.watcher_running, "label": automation.watcher_label},
            vc_engine={"available": vc.available, "error": vc.engine_error},
            db=db.backend,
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
            emit("account", f"Account added: {phone}", level="ok")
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
            emit("channel", f"Join {res.get('title') or link}: {res['joined']} joined, "
                 f"{res['already_in']} already, {res['failed']} failed")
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

    async def ch_test(request: web.Request) -> web.Response:
        """Run the saved rule on the channel's latest post right now (for testing)."""
        chat_id = str((await body(request)).get("chat_id", ""))
        rows = await db.get_active_accounts()
        if not rows:
            return err("No numbers added")
        rule = await db.get_rule(chat_id)
        if not rule or not rule[3]:
            return err("Save the rule with Auto ON first")
        try:
            msg_id = await automation.latest_post_id(rows[0][2], chat_id)
        except Exception as exc:  # noqa: BLE001
            return err(f"Cannot read channel: {type(exc).__name__}. Are the numbers joined?")
        if not msg_id:
            return err("No posts found in this channel")
        res = await execute_rule(chat_id, None, msg_id)
        emit("post", f"Test on post {msg_id} in {chat_id}: {fmt_stats(res)}", chat_id=chat_id)
        return ok(message=f"Post {msg_id}: {fmt_stats(res)}")

    async def ch_vc(request: web.Request) -> web.Response:
        d = await body(request)
        chat_id, action = str(d.get("chat_id", "")), d.get("action")
        if action == "leave":
            res = await vc.leave_now(chat_id)
            return ok(message=f"{res['left']} number(s) left the VC")
        # Same code path as the automatic join (so the button and auto-join can never disagree).
        res = await vc.join_now(chat_id)
        if not res.get("ok"):
            return err(res.get("error", "Join failed"))
        if res.get("failed") and not res.get("joined") and not res.get("in_vc"):
            return err(fmt_vc(res))   # nobody got in: show it as an error, with the real reason
        return ok(message=fmt_vc(res))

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
            web.post("/api/channel/test", ch_test),
            web.post("/api/channel/vc", ch_vc),
            web.get("/api/job/{job_id}", job_status),
            web.post("/api/rule", rule_save),
        ]
    )
    return app
