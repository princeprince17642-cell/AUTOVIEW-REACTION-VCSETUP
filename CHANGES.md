# Changes in this version
- **Join VC now error fixed**: requirements pinned `telethon==1.37.0`, but `py-tgcalls 3.0.1` needs `CreateConferenceCallRequest` (Telethon >= 1.38). Now `telethon==1.42.0`; py-tgcalls bridge is imported at startup so a mismatch is reported on the dashboard immediately.
- PostgreSQL via `DATABASE_URL` (asyncpg), versioned migrations, advisory locks, encrypted sessions, one-time non-destructive SQLite import, SQLite fallback when no URL.
- Account status: real Telegram check (startup, every 30 min, on auth errors).
- New `vc_manager.py`: detection, joining, maintenance, end confirmation. `automation.py` views/reactions code unchanged (only a dead-session report hook added).
- Dashboard: offline numbers, structured live activity, live VC badge.
- Removed per-post Telegram message to the admin.
- Redeploy safety: new container waits for the old one (DB advisory lock) so two processes never use the same sessions.
