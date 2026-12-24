import os
from dataclasses import dataclass

try:  # optional: load a local .env when running outside Railway
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass


@dataclass
class Config:
    bot_token: str
    api_id: int
    api_hash: str
    admin_id: int
    db_path: str = "data/bot.db"
    webapp_url: str = ""
    port: int = 8080
    database_url: str = ""          # PostgreSQL (Railway). Empty -> local SQLite fallback.
    session_key: str = ""           # Fernet key for encrypting sessions at rest
    vc_poll_seconds: int = 4        # how often channels are checked for a live voice chat
    account_check_minutes: int = 10  # how often sessions are verified
    otp_poll_seconds: int = 20       # how often each account is checked for a new login code


def load_config() -> Config:
    bot_token = os.getenv("BOT_TOKEN", "").strip()
    api_id_raw = os.getenv("API_ID", "").strip()
    api_hash = os.getenv("API_HASH", "").strip()
    admin_id_raw = os.getenv("ADMIN_ID", "").strip()
    db_path = os.getenv("DB_PATH", "data/bot.db").strip() or "data/bot.db"

    if not bot_token or not api_id_raw or not api_hash or not admin_id_raw:
        raise RuntimeError(
            "Missing required env vars: BOT_TOKEN, API_ID, API_HASH, ADMIN_ID"
        )
    try:
        api_id = int(api_id_raw)
        admin_id = int(admin_id_raw)
    except ValueError as exc:
        raise RuntimeError("API_ID and ADMIN_ID must be integers") from exc

    webapp_url = os.getenv("WEBAPP_URL", "").strip().rstrip("/")
    if not webapp_url and os.getenv("RAILWAY_PUBLIC_DOMAIN"):
        webapp_url = "https://" + os.environ["RAILWAY_PUBLIC_DOMAIN"].strip()
    port = int(os.getenv("PORT", "8080"))

    def _int(name: str, default: int, lo: int) -> int:
        try:
            return max(lo, int(os.getenv(name, str(default))))
        except ValueError:
            return default

    return Config(
        bot_token=bot_token,
        api_id=api_id,
        api_hash=api_hash,
        admin_id=admin_id,
        db_path=db_path,
        webapp_url=webapp_url,
        port=port,
        database_url=os.getenv("DATABASE_URL", "").strip(),
        session_key=os.getenv("SESSION_ENCRYPTION_KEY", "").strip(),
        vc_poll_seconds=_int("VC_POLL_SECONDS", 4, 3),
        account_check_minutes=_int("ACCOUNT_CHECK_MINUTES", 10, 3),
        otp_poll_seconds=_int("OTP_POLL_SECONDS", 20, 10),
    )
