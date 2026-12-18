import logging
import re

from telethon import TelegramClient
from telethon.errors import (
    FloodWaitError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    PhoneNumberInvalidError,
    SessionPasswordNeededError,
)
from telethon.sessions import StringSession

log = logging.getLogger(__name__)


class PendingLogin:
    def __init__(self, phone: str, phone_code_hash: str, client: TelegramClient) -> None:
        self.phone = phone
        self.phone_code_hash = phone_code_hash
        self.client = client


class AccountManager:
    """Telethon StringSession login flow: start_login -> verify_code -> (verify_password)."""

    def __init__(self, api_id: int, api_hash: str) -> None:
        self.api_id = api_id
        self.api_hash = api_hash
        self._pending: dict[int, PendingLogin] = {}

    async def _drop_pending(self, admin_id: int) -> None:
        pending = self._pending.pop(admin_id, None)
        if pending:
            try:
                await pending.client.disconnect()
            except Exception:  # noqa: BLE001
                pass

    async def start_login(self, admin_id: int, phone: str) -> str:
        phone = phone.strip().replace(" ", "")
        await self._drop_pending(admin_id)

        client = TelegramClient(StringSession(), self.api_id, self.api_hash)
        await client.connect()
        try:
            sent = await client.send_code_request(phone)
        except PhoneNumberInvalidError:
            await client.disconnect()
            return "Invalid phone number. Use international format, e.g. +919876543210"
        except FloodWaitError as exc:
            await client.disconnect()
            return f"Telegram flood limit. Try again in {exc.seconds}s."
        except Exception as exc:  # noqa: BLE001
            await client.disconnect()
            log.exception("send_code_request failed")
            return f"Failed to send code: {exc}"

        self._pending[admin_id] = PendingLogin(phone, sent.phone_code_hash, client)
        return (
            "OTP sent to that account's Telegram app/SMS.\n"
            "Reply with /verify <code>. Tip: type it with dashes (e.g. 1-2-3-4-5) "
            "because Telegram may invalidate a code it sees pasted as-is in a chat."
        )

    async def verify_code(
        self, admin_id: int, code: str
    ) -> tuple[bool, str, str | None, str | None]:
        """Returns (ok, message, session_string, phone)."""
        pending = self._pending.get(admin_id)
        if not pending:
            return False, "No pending login. Use /addaccount <phone> first.", None, None

        code = re.sub(r"\D", "", code)
        try:
            await pending.client.sign_in(
                phone=pending.phone,
                code=code,
                phone_code_hash=pending.phone_code_hash,
            )
        except SessionPasswordNeededError:
            return False, "2FA enabled. Send /password <your_2fa_password>", None, None
        except PhoneCodeInvalidError:
            return False, "Wrong code. Try /verify again.", None, None
        except PhoneCodeExpiredError:
            await self._drop_pending(admin_id)
            return False, "Code expired. Start again with /addaccount <phone>.", None, None
        except FloodWaitError as exc:
            return False, f"Flood limit. Try again in {exc.seconds}s.", None, None
        except Exception as exc:  # noqa: BLE001
            log.exception("sign_in failed")
            return False, f"Login failed: {exc}", None, None

        return await self._finish(admin_id, pending, "logged in")

    async def verify_password(
        self, admin_id: int, password: str
    ) -> tuple[bool, str, str | None, str | None]:
        pending = self._pending.get(admin_id)
        if not pending:
            return False, "No pending login.", None, None
        try:
            await pending.client.sign_in(password=password)
        except PasswordHashInvalidError:
            return False, "Wrong 2FA password. Try /password again.", None, None
        except Exception as exc:  # noqa: BLE001
            log.exception("2FA sign_in failed")
            return False, f"2FA login failed: {exc}", None, None

        return await self._finish(admin_id, pending, "logged in with 2FA")

    async def _finish(
        self, admin_id: int, pending: PendingLogin, how: str
    ) -> tuple[bool, str, str | None, str | None]:
        session_str = pending.client.session.save()
        phone = pending.phone
        await self._drop_pending(admin_id)
        return True, f"Account {phone} {how}.", session_str, phone
