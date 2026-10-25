# JoinBot

Telegram join-request automation bot.

## Render environment variables

- `BOT_TOKEN`: Telegram bot token.
- `REPORTS_CHANNEL_ID`: central reports channel ID. Used only for join reports.
- `MONGODB_URI`: MongoDB connection URI for saved messages and persistent statistics.
- `ADMIN_IDS` and optionally `ADMIN_IDS_2`, `ADMIN_IDS_3`, `ADMIN_ID`: comma-separated Telegram user IDs allowed to use administrative commands.

## Commands

- `/start`: shows the default intro or the custom message set by an admin.
- `/setstart`: configure the public start message.
- `/joinmessage`: save a global message/media post to send after successful join-request approval.
- `/empty`: disable the saved join message only; it does not clear the start message.
- `/stats`: show live counters and service uptime.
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
- Sends join reports to `REPORTS_CHANNEL_ID` and attempts a private report to the originating chat's creator.
- Stores message configuration and persistent activity counters in MongoDB; Reports Channel is for reports only.
- `/stats` counts requests, successful approvals, failed approvals, start-message uses, and current process uptime.
- Run exactly one polling instance with the bot token.
