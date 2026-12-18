# AUTOVIEW-REACTION-VCSETUP

Telegram multi-account controller (aiogram 3 + Telethon + PostgreSQL). Auto views, auto reactions, automatic voice-chat join, Mini App dashboard.

## Env vars (Railway -> bot service -> Variables)
| Variable | Required | Notes |
|---|---|---|
| `BOT_TOKEN`, `API_ID`, `API_HASH`, `ADMIN_ID` | yes | as before |
| `DATABASE_URL` | **yes (for persistence)** | `${{Postgres.DATABASE_URL}}` (reference to the Railway PostgreSQL service) |
| `SESSION_ENCRYPTION_KEY` | recommended | Fernet key that encrypts Telegram sessions in the DB. Generate once, never change: `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"` |
| `WEBAPP_URL` | optional | else `RAILWAY_PUBLIC_DOMAIN` is used |
| `VC_POLL_SECONDS` | optional | default 20 (min 10) |
| `ACCOUNT_CHECK_MINUTES` | optional | default 30 (min 5) |
| `DB_PATH` | optional | only used when `DATABASE_URL` is empty (local SQLite fallback) |

## Railway PostgreSQL setup
1. Project -> **+ New** -> **Database** -> **Add PostgreSQL**.
2. Open your **bot service** -> **Variables** -> **New Variable** -> name `DATABASE_URL`, value `${{Postgres.DATABASE_URL}}` (use the exact name of your Postgres service). Railway then also redeploys.
3. Add `SESSION_ENCRYPTION_KEY` (see above). Keep a copy somewhere safe: without it saved sessions cannot be read.
4. Deploy. Logs must show `PostgreSQL connected` and `Database ready (postgresql)`.
5. Tables are created automatically (versioned migrations). If an old SQLite file exists it is imported once and never modified.

## What is stored (all in PostgreSQL)
accounts (encrypted session, status active/logged_out), channels, channel_rules (views / reactions / VC counts, ON/OFF), settings, activity_log (dashboard history), schema_migrations.

## Accounts
`/addaccount`, `/verify`, `/password` or the dashboard. Every ~30 min (and whenever Telegram rejects a session) each session is verified against Telegram. Logged-out sessions leave the active list, show as **Offline numbers** in the dashboard and are skipped by views, reactions and VC. Adding the number again revives it.

## Voice chats (automatic)
Detection = watcher update + 45 s poll. Only the configured number of valid accounts join, once each, with back-off on errors. They stay until the VC is confirmed ended. "Leave VC" pauses auto-join until the next new voice chat. A VC must already be running; the bot never starts one.

## Live activity
Dashboard -> Home -> Live activity (refreshes every 5 s): Voice Chat Detected / Active, Account Joining / Joined / Disconnected, Voice Chat Ended, Connection Error. The bot only sends a Telegram message for important alerts (logged-out account, VC engine unavailable, undecryptable sessions), once per 6 h each.

## Tests
`pip install pytest pytest-asyncio` then `pytest tests` (database tests need a local PostgreSQL at 127.0.0.1:5433, db `railway`; see tests/test_database.py).
