import os

import aiosqlite

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS accounts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    phone TEXT UNIQUE NOT NULL,
    session_string TEXT NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS channels (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id TEXT UNIQUE NOT NULL,
    title TEXT,
    invite_link TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS channel_rules (
    chat_id TEXT PRIMARY KEY,
    views_count INTEGER NOT NULL DEFAULT 0,
    reactions_count INTEGER NOT NULL DEFAULT 0,
    vc_count INTEGER NOT NULL DEFAULT 0,
    enabled INTEGER NOT NULL DEFAULT 1,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""


class Database:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path

    async def init(self) -> None:
        parent = os.path.dirname(self.db_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        async with aiosqlite.connect(self.db_path) as db:
            await db.executescript(SCHEMA_SQL)
            await db.commit()

    # ---------------- accounts ----------------
    async def upsert_account(self, phone: str, session_string: str) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                INSERT INTO accounts (phone, session_string, is_active)
                VALUES (?, ?, 1)
                ON CONFLICT(phone) DO UPDATE SET
                    session_string = excluded.session_string,
                    is_active = 1
                """,
                (phone, session_string),
            )
            await db.commit()

    async def get_active_accounts(self) -> list[tuple[int, str, str]]:
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "SELECT id, phone, session_string FROM accounts "
                "WHERE is_active = 1 ORDER BY id ASC"
            )
            rows = await cursor.fetchall()
            return [(r[0], r[1], r[2]) for r in rows]

    async def deactivate_account(self, phone: str) -> bool:
        async with aiosqlite.connect(self.db_path) as db:
            cur = await db.execute(
                "UPDATE accounts SET is_active = 0 WHERE phone = ? AND is_active = 1",
                (phone,),
            )
            await db.commit()
            return cur.rowcount > 0

    # ---------------- channels ----------------
    async def save_channel(
        self, chat_id: str, title: str | None, invite_link: str | None
    ) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                INSERT INTO channels (chat_id, title, invite_link)
                VALUES (?, ?, ?)
                ON CONFLICT(chat_id) DO UPDATE SET
                    title = COALESCE(excluded.title, channels.title),
                    invite_link = COALESCE(excluded.invite_link, channels.invite_link)
                """,
                (chat_id, title, invite_link),
            )
            await db.commit()

    # ---------------- rules ----------------
    async def set_rule(
        self,
        chat_id: str,
        views_count: int,
        reactions_count: int,
        vc_count: int,
        enabled: int = 1,
    ) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                INSERT INTO channel_rules (chat_id, views_count, reactions_count, vc_count, enabled)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(chat_id) DO UPDATE SET
                    views_count = excluded.views_count,
                    reactions_count = excluded.reactions_count,
                    vc_count = excluded.vc_count,
                    enabled = excluded.enabled,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (chat_id, views_count, reactions_count, vc_count, 1 if enabled else 0),
            )
            await db.commit()

    async def get_rule(self, chat_id: str) -> tuple[int, int, int, int] | None:
        """Returns (views, reactions, vc, enabled) or None."""
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "SELECT views_count, reactions_count, vc_count, enabled "
                "FROM channel_rules WHERE chat_id = ?",
                (chat_id,),
            )
            row = await cursor.fetchone()
            return (row[0], row[1], row[2], row[3]) if row else None

    async def list_rules(self) -> list[tuple[str, int, int, int, int, str | None]]:
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                """
                SELECT r.chat_id, r.views_count, r.reactions_count, r.vc_count,
                       r.enabled, c.title
                FROM channel_rules r
                LEFT JOIN channels c ON c.chat_id = r.chat_id
                ORDER BY r.updated_at DESC
                """
            )
            return [tuple(r) for r in await cursor.fetchall()]  # type: ignore[misc]

    async def list_channels(self) -> list[dict]:
        """All known channels (joined or rule-only) merged with their rules."""
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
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
            return [dict(zip(keys, row)) for row in await cursor.fetchall()]

    async def delete_channel(self, chat_id: str) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("DELETE FROM channels WHERE chat_id = ?", (chat_id,))
            await db.execute("DELETE FROM channel_rules WHERE chat_id = ?", (chat_id,))
            await db.commit()
