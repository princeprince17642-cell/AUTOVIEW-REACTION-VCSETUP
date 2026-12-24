"""Persistent storage.

* PostgreSQL (Railway ``DATABASE_URL``) is the primary store -> survives every redeploy.
* If ``DATABASE_URL`` is empty the old SQLite file (``DB_PATH``) is used so local runs still work.

Both back-ends share one SQL dialect (``$1`` placeholders, ``ON CONFLICT`` upserts, integers for
booleans) so there is a single code path. Schema changes are versioned migrations that only
ever ADD things (no DROP / no destructive UPDATE) and run under a PostgreSQL advisory lock.

Telegram session strings are encrypted (Fernet) before they are stored.
"""
import asyncio
import logging
import os
import re
import time
from typing import Any, Awaitable, Callable

import aiosqlite

from secure import SessionCipher

try:
    import asyncpg
except ImportError:  # pragma: no cover - only matters if the dependency is missing
    asyncpg = None  # type: ignore[assignment]

log = logging.getLogger(__name__)

STATUS_ACTIVE = "active"
STATUS_LOGGED_OUT = "logged_out"

MIGRATION_LOCK_KEY = 7241900
LEADER_LOCK_KEY = 7241901
ACTIVITY_KEEP = 500


class DatabaseUnavailable(RuntimeError):
    """PostgreSQL could not be reached (after retries)."""


def normalize_phone(phone: str) -> str:
    digits = re.sub(r"\D", "", phone or "")
    return "+" + digits if digits else ""


def _is_transient(exc: BaseException) -> bool:
    if asyncpg is not None and isinstance(
        exc, (asyncpg.PostgresConnectionError, asyncpg.InterfaceError,
              asyncpg.CannotConnectNowError)
    ):
        return True
    return isinstance(exc, (ConnectionError, OSError, asyncio.TimeoutError))


class Database:
    def __init__(
        self,
        db_path: str = "data/bot.db",
        database_url: str = "",
        cipher: SessionCipher | None = None,
    ) -> None:
        self.db_path = db_path
        self.database_url = database_url
        self.cipher = cipher or SessionCipher("", "local")
        self.is_pg = bool(database_url)
        self._pool: Any = None
        self._lock_conn: Any = None
        self._activity_inserts = 0
        self.key_errors: set[str] = set()  # phones whose session could not be decrypted

    @property
    def backend(self) -> str:
        return "postgresql" if self.is_pg else "sqlite"

    # ------------------------------------------------------------ plumbing
    def _sql(self, sql: str) -> str:
        return sql if self.is_pg else re.sub(r"\$\d+", "?", sql)

    async def _connect_pool(self) -> None:
        if asyncpg is None:
            raise DatabaseUnavailable("asyncpg is not installed (check requirements.txt)")
        delay, last = 2.0, None
        for attempt in range(1, 9):
            try:
                self._pool = await asyncpg.create_pool(
                    self.database_url, min_size=1, max_size=5,
                    command_timeout=30, timeout=20,
                )
                async with self._pool.acquire() as c:
                    await c.fetchval("SELECT 1")
                log.info("PostgreSQL connected (attempt %s)", attempt)
                return
            except Exception as exc:  # noqa: BLE001
                last = exc
                log.warning("PostgreSQL connect failed (%s/8): %s", attempt, type(exc).__name__)
                if self._pool:
                    try:
                        await self._pool.close()
                    except Exception:  # noqa: BLE001
                        pass
                    self._pool = None
                await asyncio.sleep(delay)
                delay = min(delay * 1.6, 15)
        raise DatabaseUnavailable(
            f"Cannot connect to PostgreSQL after 8 attempts ({type(last).__name__}). "
            "Check the DATABASE_URL variable on the bot service."
        )

    async def _with_retry(self, fn: Callable[[], Awaitable[Any]]) -> Any:
        for attempt in range(3):
            try:
                return await fn()
            except Exception as exc:  # noqa: BLE001
                if attempt < 2 and self.is_pg and _is_transient(exc):
                    log.warning("transient DB error (%s), retrying", type(exc).__name__)
                    await asyncio.sleep(1.5 * (attempt + 1))
                    continue
                raise

    async def _fetch(self, sql: str, *args: Any) -> list[tuple]:
        q = self._sql(sql)

        async def go() -> list[tuple]:
            if self.is_pg:
                async with self._pool.acquire() as c:
                    return [tuple(r) for r in await c.fetch(q, *args)]
            async with aiosqlite.connect(self.db_path) as db:
                cur = await db.execute(q, args)
                return [tuple(r) for r in await cur.fetchall()]

        return await self._with_retry(go)

    async def _exec(self, sql: str, *args: Any) -> int:
        """Run a write; returns affected rows."""
        q = self._sql(sql)

        async def go() -> int:
            if self.is_pg:
                async with self._pool.acquire() as c:
                    tag = await c.execute(q, *args)
                    m = re.search(r"(\d+)$", tag or "")
                    return int(m.group(1)) if m else 0
            async with aiosqlite.connect(self.db_path) as db:
                cur = await db.execute(q, args)
                await db.commit()
                return cur.rowcount

        return await self._with_retry(go)

    # ---------------------------------------------------------------- init
    async def init(self) -> None:
        if self.is_pg:
            await self._connect_pool()
        else:
            parent = os.path.dirname(self.db_path)
            if parent:
                os.makedirs(parent, exist_ok=True)
        await self._migrate()
        if self.is_pg:
            await self._import_sqlite_once()

    async def close(self) -> None:
        if self._lock_conn is not None:
            try:
                await self._lock_conn.close()
            except Exception:  # noqa: BLE001
                pass
        if self._pool is not None:
            try:
                await self._pool.close()
            except Exception:  # noqa: BLE001
                pass

    # ---------------------------------------------------------- migrations
    def _migrations(self) -> list[tuple[int, str, list[str]]]:
        pk = "SERIAL PRIMARY KEY" if self.is_pg else "INTEGER PRIMARY KEY AUTOINCREMENT"
        big = "BIGSERIAL PRIMARY KEY" if self.is_pg else "INTEGER PRIMARY KEY AUTOINCREMENT"
        return [
            (1, "base tables", [
                f"""CREATE TABLE IF NOT EXISTS accounts (
                    id {pk},
                    phone TEXT UNIQUE NOT NULL,
                    session_string TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 1,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""",
                f"""CREATE TABLE IF NOT EXISTS channels (
                    id {pk},
                    chat_id TEXT UNIQUE NOT NULL,
                    title TEXT,
                    invite_link TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""",
                """CREATE TABLE IF NOT EXISTS channel_rules (
                    chat_id TEXT PRIMARY KEY,
                    views_count INTEGER NOT NULL DEFAULT 0,
                    reactions_count INTEGER NOT NULL DEFAULT 0,
                    vc_count INTEGER NOT NULL DEFAULT 0,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""",
            ]),
            (2, "account login status", [
                "ALTER TABLE accounts ADD COLUMN {IFNE}status TEXT NOT NULL DEFAULT 'active'",
                "ALTER TABLE accounts ADD COLUMN {IFNE}last_checked_at DOUBLE PRECISION",
                "ALTER TABLE accounts ADD COLUMN {IFNE}last_error TEXT",
            ]),
            (4, "OTP watch + auto-remove on logout", [
                "ALTER TABLE accounts ADD COLUMN {IFNE}last_otp_code TEXT",
                "ALTER TABLE accounts ADD COLUMN {IFNE}last_otp_at DOUBLE PRECISION",
                "ALTER TABLE accounts ADD COLUMN {IFNE}last_otp_msg_id INTEGER NOT NULL DEFAULT 0",
            ]),
            (3, "settings + activity log", [
                """CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""",
                f"""CREATE TABLE IF NOT EXISTS activity_log (
                    id {big},
                    ts DOUBLE PRECISION NOT NULL,
                    kind TEXT NOT NULL,
                    level TEXT NOT NULL DEFAULT 'info',
                    chat_id TEXT,
                    text TEXT NOT NULL)""",
                "CREATE INDEX IF NOT EXISTS idx_activity_ts ON activity_log (ts)",
            ]),
        ]

    async def _sqlite_has_column(self, db: aiosqlite.Connection, table: str, col: str) -> bool:
        cur = await db.execute(f"PRAGMA table_info({table})")
        return any(r[1] == col for r in await cur.fetchall())

    async def _migrate(self) -> None:
        ddl_head = (
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            "version INTEGER PRIMARY KEY, description TEXT, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
        )
        if self.is_pg:
            async with self._pool.acquire() as c:
                await c.execute("SELECT pg_advisory_lock($1)", MIGRATION_LOCK_KEY)
                try:
                    await c.execute(ddl_head)
                    done = {r[0] for r in await c.fetch("SELECT version FROM schema_migrations")}
                    for ver, desc, stmts in sorted(self._migrations()):
                        if ver in done:
                            continue
                        async with c.transaction():
                            for s in stmts:
                                await c.execute(s.replace("{IFNE}", "IF NOT EXISTS "))
                            await c.execute(
                                "INSERT INTO schema_migrations (version, description) VALUES ($1, $2)",
                                ver, desc,
                            )
                        log.info("DB migration %s applied: %s", ver, desc)
                finally:
                    await c.execute("SELECT pg_advisory_unlock($1)", MIGRATION_LOCK_KEY)
            return

        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(ddl_head)
            cur = await db.execute("SELECT version FROM schema_migrations")
            done = {r[0] for r in await cur.fetchall()}
            for ver, desc, stmts in sorted(self._migrations()):
                if ver in done:
                    continue
                for s in stmts:
                    m = re.match(r"ALTER TABLE (\w+) ADD COLUMN \{IFNE\}(\w+)", s)
                    if m and await self._sqlite_has_column(db, m.group(1), m.group(2)):
                        continue  # column already there (idempotent for pre-existing DBs)
                    await db.execute(s.replace("{IFNE}", ""))
                await db.execute(
                    "INSERT INTO schema_migrations (version, description) VALUES (?, ?)", (ver, desc)
                )
                log.info("DB migration %s applied: %s", ver, desc)
            await db.commit()

    # ------------------------------------------- one-time SQLite -> Postgres import
    async def _import_sqlite_once(self) -> None:
        """If an old SQLite file exists (e.g. a Railway volume), copy its rows into PostgreSQL once.
        The SQLite file itself is never modified or deleted."""
        if await self.get_setting("sqlite_imported"):
            return
        if not os.path.exists(self.db_path):
            return
        counts = {"accounts": 0, "channels": 0, "rules": 0}
        try:
            async with aiosqlite.connect(f"file:{self.db_path}?mode=ro", uri=True) as src:
                async def rows(sql: str) -> list[tuple]:
                    try:
                        cur = await src.execute(sql)
                        return [tuple(r) for r in await cur.fetchall()]
                    except Exception:  # noqa: BLE001
                        return []

                for phone, sess, active in await rows(
                    "SELECT phone, session_string, is_active FROM accounts"
                ):
                    n = await self._exec(
                        "INSERT INTO accounts (phone, session_string, is_active) VALUES ($1,$2,$3) "
                        "ON CONFLICT (phone) DO NOTHING",
                        normalize_phone(phone), self.cipher.encrypt(sess), int(active),
                    )
                    counts["accounts"] += n
                for chat_id, title, link in await rows(
                    "SELECT chat_id, title, invite_link FROM channels"
                ):
                    counts["channels"] += await self._exec(
                        "INSERT INTO channels (chat_id, title, invite_link) VALUES ($1,$2,$3) "
                        "ON CONFLICT (chat_id) DO NOTHING", chat_id, title, link,
                    )
                for chat_id, v, r, c, en in await rows(
                    "SELECT chat_id, views_count, reactions_count, vc_count, enabled FROM channel_rules"
                ):
                    counts["rules"] += await self._exec(
                        "INSERT INTO channel_rules (chat_id, views_count, reactions_count, vc_count, enabled) "
                        "VALUES ($1,$2,$3,$4,$5) ON CONFLICT (chat_id) DO NOTHING",
                        chat_id, int(v), int(r), int(c), int(en),
                    )
            await self.set_setting("sqlite_imported", str(int(time.time())))
            log.info("Imported old SQLite data into PostgreSQL: %s", counts)
        except Exception:  # noqa: BLE001
            log.exception("SQLite -> PostgreSQL import failed (will retry next start)")

    # ------------------------------------------------------- leader lock
    async def acquire_leader(self, timeout: float = 150.0) -> bool:
        """During a Railway redeploy the old container can still be running. Two processes using the
        same Telegram sessions at once can get sessions revoked, so the new one waits here until the
        old one has exited. No-op for SQLite."""
        if not self.is_pg:
            return True
        deadline = time.monotonic() + timeout
        while True:
            try:
                if self._lock_conn is None or self._lock_conn.is_closed():
                    self._lock_conn = await asyncpg.connect(self.database_url, timeout=20)
                if await self._lock_conn.fetchval("SELECT pg_try_advisory_lock($1)", LEADER_LOCK_KEY):
                    return True
            except Exception:  # noqa: BLE001
                log.warning("leader lock attempt failed", exc_info=True)
                self._lock_conn = None
            if time.monotonic() >= deadline:
                return False
            await asyncio.sleep(3)

    # ---------------------------------------------------------------- settings
    async def get_setting(self, key: str) -> str | None:
        rows = await self._fetch("SELECT value FROM settings WHERE key = $1", key)
        return rows[0][0] if rows else None

    async def set_setting(self, key: str, value: str) -> None:
        await self._exec(
            "INSERT INTO settings (key, value) VALUES ($1, $2) "
            "ON CONFLICT (key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
            key, value,
        )

    # ---------------------------------------------------------------- accounts
    async def upsert_account(self, phone: str, session_string: str) -> None:
        phone = normalize_phone(phone) or phone
        await self._exec(
            """
            INSERT INTO accounts (phone, session_string, is_active, status, last_error, last_checked_at)
            VALUES ($1, $2, 1, 'active', NULL, $3)
            ON CONFLICT (phone) DO UPDATE SET
                session_string = excluded.session_string,
                is_active = 1,
                status = 'active',
                last_error = NULL,
                last_checked_at = excluded.last_checked_at
            """,
            phone, self.cipher.encrypt(session_string), time.time(),
        )

    async def get_active_accounts(self) -> list[tuple[int, str, str]]:
        """(id, phone, decrypted_session) for accounts that are added AND whose session is valid."""
        rows = await self._fetch(
            "SELECT id, phone, session_string FROM accounts "
            "WHERE is_active = 1 AND status = 'active' ORDER BY id ASC"
        )
        out: list[tuple[int, str, str]] = []
        for rid, phone, sess in rows:
            try:
                out.append((rid, phone, self.cipher.decrypt(sess)))
                self.key_errors.discard(phone)
            except ValueError:
                if phone not in self.key_errors:
                    log.error("Cannot decrypt session for %s - SESSION_ENCRYPTION_KEY changed?", phone)
                self.key_errors.add(phone)
        return out

    async def list_accounts(self) -> list[dict]:
        """Every added account with its real status (active / logged_out / key_error)."""
        rows = await self._fetch(
            "SELECT id, phone, status, last_error, last_checked_at, "
            "last_otp_code, last_otp_at FROM accounts WHERE is_active = 1 ORDER BY id ASC"
        )
        out = []
        for rid, phone, status, err, checked, otp_code, otp_at in rows:
            if phone in self.key_errors:
                status = "key_error"
            out.append({"id": rid, "phone": phone, "status": status,
                        "error": err, "checked_at": checked,
                        "otp_code": otp_code, "otp_at": otp_at})
        return out

    async def otp_accounts(self) -> list[tuple[int, str, str, int]]:
        """(id, phone, decrypted_session, last_otp_msg_id) for every account to watch for codes."""
        rows = await self._fetch(
            "SELECT id, phone, session_string, last_otp_msg_id FROM accounts "
            "WHERE is_active = 1 AND status = 'active' ORDER BY id ASC"
        )
        out = []
        for rid, phone, sess, last_msg_id in rows:
            try:
                out.append((rid, phone, self.cipher.decrypt(sess), last_msg_id or 0))
            except ValueError:
                continue  # undecryptable session: health check already flags this elsewhere
        return out

    async def update_account_otp(self, account_id: int, code: str, ts: float, msg_id: int) -> None:
        await self._exec(
            "UPDATE accounts SET last_otp_code = $1, last_otp_at = $2, last_otp_msg_id = $3 "
            "WHERE id = $4",
            code, ts, msg_id, account_id,
        )

    async def set_account_status(self, account_id: int, status: str, error: str | None = None) -> bool:
        """Returns True if the status actually changed."""
        n = await self._exec(
            "UPDATE accounts SET status = $1, last_error = $2, last_checked_at = $3 "
            "WHERE id = $4 AND status <> $5",
            status, error, time.time(), account_id, status,
        )
        if n == 0:
            await self._exec(
                "UPDATE accounts SET last_checked_at = $1 WHERE id = $2", time.time(), account_id
            )
        return n > 0

    async def deactivate_account(self, phone: str) -> bool:
        phone = normalize_phone(phone) or phone
        n = await self._exec(
            "UPDATE accounts SET is_active = 0 WHERE phone = $1 AND is_active = 1", phone
        )
        return n > 0

    # ---------------------------------------------------------------- channels
    async def save_channel(
        self, chat_id: str, title: str | None, invite_link: str | None
    ) -> None:
        await self._exec(
            """
            INSERT INTO channels (chat_id, title, invite_link)
            VALUES ($1, $2, $3)
            ON CONFLICT (chat_id) DO UPDATE SET
                title = COALESCE(excluded.title, channels.title),
                invite_link = COALESCE(excluded.invite_link, channels.invite_link)
            """,
            chat_id, title, invite_link,
        )

    # ---------------------------------------------------------------- rules
    async def set_rule(
        self, chat_id: str, views_count: int, reactions_count: int, vc_count: int, enabled: int = 1
    ) -> None:
        await self._exec(
            """
            INSERT INTO channel_rules (chat_id, views_count, reactions_count, vc_count, enabled)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (chat_id) DO UPDATE SET
                views_count = excluded.views_count,
                reactions_count = excluded.reactions_count,
                vc_count = excluded.vc_count,
                enabled = excluded.enabled,
                updated_at = CURRENT_TIMESTAMP
            """,
            chat_id, views_count, reactions_count, vc_count, 1 if enabled else 0,
        )

    async def get_rule(self, chat_id: str) -> tuple[int, int, int, int] | None:
        """Returns (views, reactions, vc, enabled) or None."""
        rows = await self._fetch(
            "SELECT views_count, reactions_count, vc_count, enabled "
            "FROM channel_rules WHERE chat_id = $1",
            chat_id,
        )
        return (rows[0][0], rows[0][1], rows[0][2], rows[0][3]) if rows else None

    async def list_rules(self) -> list[tuple[str, int, int, int, int, str | None]]:
        return await self._fetch(  # type: ignore[return-value]
            """
            SELECT r.chat_id, r.views_count, r.reactions_count, r.vc_count,
                   r.enabled, c.title
            FROM channel_rules r
            LEFT JOIN channels c ON c.chat_id = r.chat_id
            ORDER BY r.updated_at DESC
            """
        )

    async def list_vc_rules(self) -> list[tuple[str, int]]:
        """(chat_id, vc_count) for every enabled channel that wants VC members."""
        return await self._fetch(  # type: ignore[return-value]
            "SELECT chat_id, vc_count FROM channel_rules WHERE enabled = 1 AND vc_count > 0"
        )

    async def list_channels(self) -> list[dict]:
        """All known channels (joined or rule-only) merged with their rules."""
        rows = await self._fetch(
            """
            SELECT c.chat_id, c.title, c.invite_link,
                   COALESCE(r.views_count,0), COALESCE(r.reactions_count,0),
                   COALESCE(r.vc_count,0), COALESCE(r.enabled,0)
            FROM channels c LEFT JOIN channel_rules r ON r.chat_id = c.chat_id
            UNION
            SELECT r.chat_id, NULL, NULL, r.views_count, r.reactions_count,
                   r.vc_count, r.enabled
            FROM channel_rules r
            WHERE r.chat_id NOT IN (SELECT chat_id FROM channels)
            """
        )
        keys = ("chat_id", "title", "invite_link", "views", "reactions", "vc", "enabled")
        return [dict(zip(keys, row)) for row in rows]

    async def get_channel_title(self, chat_id: str) -> str | None:
        rows = await self._fetch("SELECT title FROM channels WHERE chat_id = $1", chat_id)
        return rows[0][0] if rows else None

    async def delete_channel(self, chat_id: str) -> None:
        await self._exec("DELETE FROM channels WHERE chat_id = $1", chat_id)
        await self._exec("DELETE FROM channel_rules WHERE chat_id = $1", chat_id)

    # ---------------------------------------------------------------- activity
    async def add_activity(
        self, ts: float, kind: str, level: str, chat_id: str | None, text: str
    ) -> None:
        await self._exec(
            "INSERT INTO activity_log (ts, kind, level, chat_id, text) VALUES ($1,$2,$3,$4,$5)",
            ts, kind, level, chat_id, text[:500],
        )
        self._activity_inserts += 1
        if self._activity_inserts % 50 == 0:
            await self._exec(
                "DELETE FROM activity_log WHERE id NOT IN "
                f"(SELECT id FROM activity_log ORDER BY id DESC LIMIT {ACTIVITY_KEEP})"
            )

    async def recent_activity(self, limit: int = 60) -> list[dict]:
        rows = await self._fetch(
            "SELECT ts, kind, level, chat_id, text FROM activity_log ORDER BY id DESC LIMIT $1",
            limit,
        )
        return [{"ts": r[0], "kind": r[1], "level": r[2], "chat_id": r[3], "text": r[4]} for r in rows]
