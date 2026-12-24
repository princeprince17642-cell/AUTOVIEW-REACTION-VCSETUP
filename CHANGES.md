# Changes in this version
- **Join VC now error fixed**: requirements pinned `telethon==1.37.0`, but `py-tgcalls 3.0.1` needs `CreateConferenceCallRequest` (Telethon >= 1.38). Now `telethon==1.42.0`; py-tgcalls bridge is imported at startup so a mismatch is reported on the dashboard immediately.
- PostgreSQL via `DATABASE_URL` (asyncpg), versioned migrations, advisory locks, encrypted sessions, one-time non-destructive SQLite import, SQLite fallback when no URL.
- Account status: real Telegram check (startup, every 30 min, on auth errors).
- New `vc_manager.py`: detection, joining, maintenance, end confirmation. `automation.py` views/reactions code unchanged (only a dead-session report hook added).
- Dashboard: offline numbers, structured live activity, live VC badge.
- Removed per-post Telegram message to the admin.
- Redeploy safety: new container waits for the old one (DB advisory lock) so two processes never use the same sessions.

## Latest update
- Country-code picker when adding a number (search across all ITU dialing codes/countries); only the national number needs typing afterwards, then Send OTP as before.
- Telegram's own "Login code" messages (from Telegram's 777000 service account) are now surfaced on the dashboard next to each number (checked every `OTP_POLL_SECONDS`, default 20s), so a code sent for a device login on that number shows up here too. Only used for accounts you have already fully logged into with this bot.
- A logged-out / revoked account is now automatically removed from the dashboard (not just shown "Offline"); health checks also run more often by default (`ACCOUNT_CHECK_MINUTES` default lowered to 10).
- Nothing else changed: views/reactions, the VC engine, PostgreSQL storage, encryption and the rest of `automation.py`/`vc_manager.py` are untouched.
