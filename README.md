# JoinBot

Telegram join-request automation bot.

## Render environment variables

- `BOT_TOKEN`: Telegram bot token.
- `MONGODB_URI`: MongoDB connection URI for saved messages and persistent statistics.
- `ADMIN_IDS` and optionally `ADMIN_IDS_2`, `ADMIN_IDS_3`, `ADMIN_ID`: comma-separated Telegram user IDs allowed to use administrative commands.

## Commands

- `/start`: shows the configured welcome media, caption, and inline buttons.
- `/help`: shows the same configured media and all `/start` inline buttons, followed by detailed help instructions without the `/start` caption.
- `/setstart`: opens the Start Message Settings panel. From there, admins can set the `/start` message, set detailed `/help` content, preview both pages, or restore the built-in start message.
- `/joinmessage`: save a global message/media post to send after successful join-request approval.
- `/empty`: disable the saved join message only; it does not clear the start message.
- `/stats`: show live counters, registered users, and service uptime.
- `/broadcast`: copy the next message you send to all registered users, preserving Telegram formatting, media, GIFs, and inline buttons. Broadcast content is not stored.
- `/cancel`: cancel an active message setup.

Only user IDs configured in the Render admin variables can use administrative commands. Anyone can use `/start`.

## Message variables

For the `/start` message configured through `/setstart`:
- `{mention}`: clickable mention of the person who used `/start`.
- `{bot_mention}`: bot's display name linked to its Telegram bot URL.

The `/help` details are configured from the same `/setstart` settings panel. The help page reuses the saved `/start` media and its complete inline keyboard, but does not display the `/start` caption. If the start message contains media, help details are sent as a separate text message so they can exceed Telegram's media-caption length limit.

For `/joinmessage`:
- `{mention}`: clickable mention of the user whose request was approved.
- `{chat}`: destination group/channel name.
- `{bot_mention}`: bot's display name linked to its Telegram bot URL.

Text variables are rendered as HTML so standard Telegram bold, italic, links and formatting can be used. Rich media messages without variables are copied from the saved source message to preserve Telegram formatting and inline buttons. The original admin source message must remain available in that private chat for Telegram to copy it later.

## Default /start image

The built-in welcome image is loaded from `assets/default_start.jpg`.

To change it:
1. Prepare your new image as a JPEG file.
2. Replace `assets/default_start.jpg` with your image, keeping the exact filename and folder path.
3. Commit the replacement to the `main` branch.
4. Render will auto-deploy the new commit; after deployment, send `/start` to test it.

The root-level `default_start.jpg` is not used by the current /start handler. The active image path is `assets/default_start.jpg`. You can also use `/setstart` to save a custom Telegram text or media welcome message without editing the repository.

## Telegram action status

For private replies, the bot sends the matching native Telegram action immediately and refreshes it every four seconds while processing is in progress. Telegram clears the action when the reply is delivered. Slow Telegram API calls and update-processing delays are logged for diagnosis.

## Behaviour

- Automatically approves join requests where the bot has administrator status and the required permissions.
- Automatically approves join requests where the bot has the required administrator permissions.
- Stores message configuration and persistent activity counters in MongoDB.
- Stores registered users' Telegram IDs in one `users` document as a comma-separated string in the `id` field.
- Broadcast messages are copied directly from the admin's chat and are never saved by the bot.
- `/stats` counts requests, successful approvals, failed approvals, start-message uses, and current process uptime.
- Run exactly one polling instance with the bot token.
