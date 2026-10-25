# JoinBot

Public-mode Telegram join-request bot.

## Render environment variables

- `BOT_TOKEN`: Telegram bot token.
- `ADMIN_IDS` and optionally `ADMIN_IDS_2`, `ADMIN_IDS_3`, `ADMIN_ID`: comma-separated Telegram user IDs allowed to configure the global join message.
- `REPORTS_CHANNEL_ID`: central reports channel ID, e.g. `-1004388210301`.

No database is required. The Reports Channel is used as persistent storage for the one global join message.

## Behaviour

- Automatically approves join requests in chats where the bot is an administrator with the required Telegram permissions. No `/on` or `/off` commands.
- Sends every join report to the Reports Channel.
- Sends each report privately only to the owner/creator of the originating chat, never to that chat's admins.
- Uses the Telegram `user_chat_id` included with a join request to attempt delivery of the saved join message, including when the user has not started the bot. Telegram permits this limited contact window for up to five minutes after the request; delivery can still fail if the window expires or Telegram rejects the message.
- `/joinmessage` is global and only works for Render-configured admins. Send the message/post to save it.
- The latest saved join message is copied into the Reports Channel and pinned there. Replacing it pins the new message and removes the previous saved post. `/empty` unpins and deletes the saved post, so no extra message is sent after future approvals.
- **Important:** Keep the Reports Channel's pin slot dedicated to the saved join message. The bot treats its current pinned message as the saved join message; do not manually pin unrelated messages in that channel.
- The bot needs permission to post, pin, unpin, and delete messages in the Reports Channel.
- Run exactly one polling instance with the bot token.
