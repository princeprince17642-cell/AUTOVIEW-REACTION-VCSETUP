"""Surfaces Telegram's own "Login code" messages (from Telegram's service notifications,
peer id 777000) on the dashboard, for each logged-in account.

This only reads a message that Telegram already sent to a session this bot controls (because
the admin completed that account's own OTP+2FA login earlier). It never requests, guesses or
intercepts anyone else's code. Only add numbers you own or are authorized to manage.
"""
import asyncio
import logging
import random
import re
import time
from typing import Any, Callable

log = logging.getLogger(__name__)

TELEGRAM_SERVICE_PEER = 777000
CONCURRENCY = 4
CODE_RE = re.compile(r"(?:login code|code)\D{0,12}(\d[\d -]{3,14}\d)", re.IGNORECASE)
FALLBACK_RE = re.compile(r"\b(\d{4,7})\b")

EmitFn = Callable[..., None]


def _extract_code(text: str) -> str | None:
    text = text or ""
    m = CODE_RE.search(text)
    if not m:
        m = FALLBACK_RE.search(text) if "code" in text.lower() else None
    if not m:
        return None
    return re.sub(r"[ -]", "", m.group(1))


class OTPWatcher:
    """Periodically checks each active account's chat with Telegram's official service
    notifications for a new login-code message, independent of the post/VC watcher."""

    def __init__(self, automation: Any, db: Any, emit: EmitFn, poll_seconds: int = 20) -> None:
        self.automation = automation
        self.db = db
        self.emit = emit
        self.poll_seconds = max(10, poll_seconds)
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()

    async def _loop(self) -> None:
        await asyncio.sleep(8)
        log.info("OTP watcher running (every %ss)", self.poll_seconds)
        while True:
            try:
                await self._poll_once()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("OTP poll cycle failed")
            await asyncio.sleep(self.poll_seconds + random.uniform(0, 2))

    async def _poll_once(self) -> None:
        rows = await self.db.otp_accounts()
        if not rows:
            return
        sem = asyncio.Semaphore(CONCURRENCY)

        async def one(row: tuple[int, str, str, int]) -> None:
            account_id, phone, session, last_msg_id = row
            async with sem:
                await asyncio.sleep(random.uniform(0.1, 1.0))
                client, owned = None, False
                try:
                    client, owned = await self.automation._acquire(session)
                    msgs = await client.get_messages(TELEGRAM_SERVICE_PEER, limit=3)
                except Exception as exc:  # noqa: BLE001
                    log.debug("OTP check failed for %s: %s", phone, type(exc).__name__)
                    return
                finally:
                    if client is not None and owned:
                        try:
                            await client.disconnect()
                        except Exception:  # noqa: BLE001
                            pass
                if not msgs:
                    return
                newest = msgs[0]
                if not newest.id or newest.id <= last_msg_id:
                    return
                code = _extract_code(newest.message or "")
                await self.db.update_account_otp(
                    account_id, code or "", time.time(), newest.id
                )
                if code:
                    self.emit(
                        "otp",
                        f"Login code for {phone}: {code}",
                        level="ok",
                    )
                    log.info("OTP captured for %s", phone)

        await asyncio.gather(*(one(r) for r in rows))
