# AUTOVIEW-REACTION-VCSETUP

Telegram multi-account controller bot (aiogram 3 + Telethon + aiosqlite).

```
Dockerfile  requirements.txt  config.py  database.py  main.py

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

## Dashboard (Telegram Mini App)
1. Railway -> service -> Settings -> Networking -> **Generate Domain** (the bot reads `RAILWAY_PUBLIC_DOMAIN` automatically; or set `WEBAPP_URL=https://your-domain`).
2. Redeploy, then send `/start` or `/dashboard` to the bot -> **Open Dashboard** (a "Dashboard" menu button also appears next to the message box).
3. Home tab: add numbers (OTP/2FA), remove numbers, live activity. Your Channels tab: join all numbers via invite link, set views / reactions / VC counts (out of N numbers) and an Auto ON/OFF switch per channel.
Access is restricted to ADMIN_ID via Telegram-signed initData.

## Voice chats
Accounts join a channel's voice chat silently (py-tgcalls + ffmpeg) when a VC starts and leave when it ends. A VC must already be active; the bot never starts one. Use "Join VC now" in the dashboard for a VC that is already running. Each account in a VC uses RAM/CPU, so keep the VC count modest on small Railway plans.
