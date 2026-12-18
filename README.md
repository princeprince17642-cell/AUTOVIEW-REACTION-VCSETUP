# AUTOVIEW-REACTION-VCSETUP

Telegram multi-account controller bot (aiogram 3 + Telethon + aiosqlite).

```
Dockerfile  requirements.txt  config.py  database.py  main.py
services/__init__.py  services/account_manager.py  services/automation.py
```

## Env vars (Railway -> Variables)
`BOT_TOKEN`, `API_ID`, `API_HASH`, `ADMIN_ID`, `DB_PATH` (default `data/bot.db`)

## Persistence
Account sessions live in SQLite. Mount a Railway **Volume at `/app/data`**, otherwise every redeploy wipes all logged-in accounts.

## Commands (admin only)
`/addaccount +91..` -> `/verify 1-2-3-4-5` -> (`/password <2fa>`) -> `/accounts`, `/removeaccount`
`/join <invite_link>` (all accounts join, replies with the chat_id) -> `/setrule <chat_id> <views> <reactions> <vc>` -> `/rules`, `/vcstatus <chat_id>`

## Automation
- Stage 1: forward any channel post to the bot -> its rule runs (views via `GetMessagesViewsRequest`, shuffled positive reactions).
- Stage 2: the first active account watches channels and triggers the rule on every new post automatically (it must be a member; `/join` handles that).
- Stage 3: VC join/leave is a hook (`AutomationService.vc_join/vc_leave`); implement with `py-tgcalls` + the ffmpeg already in the image.
