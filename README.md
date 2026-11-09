# JoinBot

Telegram join-request automation bot.

## Render environment variables

- `BOT_TOKEN`: Telegram bot token.
- `MONGODB_URI`: MongoDB connection URI for saved messages and persistent statistics.
- `ADMIN_IDS` and optionally `ADMIN_IDS_2`, `ADMIN_IDS_3`, `ADMIN_ID`: comma-separated Telegram user IDs allowed to use administrative commands.

## Commands

- `/start`: shows the default intro or the custom message set by an admin.
- `/setstart`: configure the public start message.
- `/joinmessage`: save a global message/media post to send after successful join-request approval.
- `/empty`: disable the saved join message only; it does not clear the start message.
- `/stats`: show live counters, registered users, and service uptime.
- `/broadcast`: copy the next message you send to all registered users, preserving Telegram formatting, media, GIFs, and inline buttons. Broadcast content is not stored.
- `/cancel`: cancel an active message setup.

Only user IDs configured in the Render admin variables can use administrative commands. Anyone can use `/start`.

## Message variables

For `/setstart`:
- `{mention}`: clickable mention of the person who used `/start`.
- `{bot_mention}`: bot's display name linked to its Telegram bot URL.

For `/joinmessage`:
- `{mention}`: clickable mention of the user whose request was approved.
- `{chat}`: destination group/channel name.
- `{bot_mention}`: bot's display name linked to its Telegram bot URL.

Text variables are rendered as HTML so standard Telegram bold, italic, links and formatting can be used. Rich media messages without variables are copied from the saved source message to preserve Telegram formatting and inline buttons. The original admin source message must remain available in that private chat for Telegram to copy it later.

## Behaviour

- Automatically approves join requests where the bot has administrator status and the required permissions.
- Automatically approves join requests where the bot has the required administrator permissions.
- Stores message configuration and persistent activity counters in MongoDB.
- Stores only registered users' Telegram IDs, with automatic one-year expiry using a MongoDB TTL index.
- Broadcast messages are copied directly from the admin's chat and are never saved by the bot.
- `/stats` counts requests, successful approvals, failed approvals, start-message uses, and current process uptime.
- Run exactly one polling instance with the bot token.
