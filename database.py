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
                "SELECT id, phone, session_string FROM accounts WHERE is_active = 1 ORDER BY id ASC"
            )
            return await cursor.fetchall()

    async def save_channel(self, chat_id: str, title: str | None, invite_link: str | None) -> None:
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

    async def set_rule(
        self, chat_id: str, views_count: int, reactions_count: int, vc_count: int
    ) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                INSERT INTO channel_rules (chat_id, views_count, reactions_count, vc_count, enabled)
                VALUES (?, ?, ?, ?, 1)
                ON CONFLICT(chat_id) DO UPDATE SET
                    views_count = excluded.views_count,
                    reactions_count = excluded.reactions_count,
                    vc_count = excluded.vc_count,
                    enabled = 1,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (chat_id, views_count, reactions_count, vc_count),
            )
            await db.commit()

    async def get_rule(self, chat_id: str) -> tuple[int, int, int, int] | None:
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "SELECT views_count, reactions_count, vc_count, enabled FROM channel_rules WHERE chat_id = ?",
                (chat_id,),
            )
            return await cursor.fetchone()
