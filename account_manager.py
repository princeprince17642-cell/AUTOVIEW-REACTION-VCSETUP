from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import SessionPasswordNeededError


class PendingLogin:
    def __init__(self, phone: str, phone_code_hash: str, client: TelegramClient) -> None:
        self.phone = phone
        self.phone_code_hash = phone_code_hash
        self.client = client


class AccountManager:
    def __init__(self, api_id: int, api_hash: str) -> None:
        self.api_id = api_id
        self.api_hash = api_hash
        self._pending: dict[int, PendingLogin] = {}

    async def start_login(self, admin_id: int, phone: str) -> str:
        client = TelegramClient(StringSession(), self.api_id, self.api_hash)
        await client.connect()
        sent = await client.send_code_request(phone)
        self._pending[admin_id] = PendingLogin(
            phone=phone,
            phone_code_hash=sent.phone_code_hash,
            client=client,
        )
        return "OTP sent. Reply with /verify <code>"

    async def verify_code(self, admin_id: int, code: str) -> tuple[bool, str, str | None]:
        pending = self._pending.get(admin_id)
        if not pending:
            return False, "No pending login. Use /addaccount <phone> first.", None

        try:
            await pending.client.sign_in(
                phone=pending.phone,
                code=code,
                phone_code_hash=pending.phone_code_hash,
            )
        except SessionPasswordNeededError:
            return False, "2FA enabled. Send /password <your_2fa_password>", None

        session_str = pending.client.session.save()
        phone = pending.phone
        await pending.client.disconnect()
        del self._pending[admin_id]
        return True, f"Account {phone} logged in.", session_str

    async def verify_password(self, admin_id: int, password: str) -> tuple[bool, str, str | None]:
        pending = self._pending.get(admin_id)
        if not pending:
            return False, "No pending login.", None

        await pending.client.sign_in(password=password)
        session_str = pending.client.session.save()
        phone = pending.phone
        await pending.client.disconnect()
        del self._pending[admin_id]
        return True, f"Account {phone} logged in with 2FA.", session_str
