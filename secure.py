"""Encryption of Telegram session strings before they are written to the database."""
import base64
import hashlib
import logging

from cryptography.fernet import Fernet, InvalidToken

log = logging.getLogger(__name__)
PREFIX = "enc:v1:"


class SessionCipher:
    def __init__(self, key: str = "", fallback_material: str = "") -> None:
        self.derived = False
        if key:
            try:
                self._f = Fernet(key.encode())
            except Exception as exc:  # noqa: BLE001
                raise RuntimeError(
                    "SESSION_ENCRYPTION_KEY is not a valid Fernet key. Generate one with: "
                    'python -c "from cryptography.fernet import Fernet; '
                    'print(Fernet.generate_key().decode())"'
                ) from exc
        else:
            # Stable key derived from existing secrets so it survives redeploys.
            # If BOT_TOKEN/API_HASH are rotated, set SESSION_ENCRYPTION_KEY explicitly instead.
            digest = hashlib.sha256(("autoview-sessions|" + fallback_material).encode()).digest()
            self._f = Fernet(base64.urlsafe_b64encode(digest))
            self.derived = True
            log.warning(
                "SESSION_ENCRYPTION_KEY not set: deriving the key from BOT_TOKEN/API_HASH. "
                "Set SESSION_ENCRYPTION_KEY in Railway for a fully independent key."
            )

    def encrypt(self, plain: str) -> str:
        if plain.startswith(PREFIX):
            return plain
        return PREFIX + self._f.encrypt(plain.encode()).decode()

    def decrypt(self, stored: str) -> str:
        """Legacy plaintext values (no prefix) are returned as-is. Raises ValueError on a wrong key."""
        if not stored.startswith(PREFIX):
            return stored
        try:
            return self._f.decrypt(stored[len(PREFIX):].encode()).decode()
        except InvalidToken as exc:
            raise ValueError("cannot decrypt session (encryption key changed?)") from exc
