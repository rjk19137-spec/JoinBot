# JoinBot

A public-mode Telegram join-request bot.

## Render environment variables

- `BOT_TOKEN`: Telegram bot token.
- `ADMIN_IDS` (and optionally `ADMIN_IDS_2`, `ADMIN_IDS_3`, `ADMIN_ID`): comma-separated global administrator Telegram IDs. Only these admins can configure the global join message.
- `REPORTS_CHANNEL_ID`: central reports channel ID (the bot must be an administrator with permission to post).
- `MONGODB_URI`: MongoDB Atlas connection string used to persist the one global join message.
- `MONGODB_DATABASE`: optional database name; defaults to `joinbot`.

## Behaviour

- Automatically approves join requests in any chat where Telegram delivers join-request updates and the bot has permission to approve requests. No `/on` or `/off` commands are required.
- Sends each report to the central reports channel and to the administrators/owner of only the originating chat.
- Does not DM join reports to global Render admins unless they are also admins of the originating chat.
- `/joinmessage` lets a configured global admin save one global message/post; the bot copies it to each approved user. `/empty` disables it.
- Public mode: ordinary users do not need to be registered or allowlisted.
- Run one polling instance only. Do not run a second instance with the same bot token.
