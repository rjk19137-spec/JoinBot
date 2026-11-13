# JoinBot

Telegram join-request automation bot.

## Render environment variables

- `BOT_TOKEN`: Telegram bot token.
- `MONGODB_URI`: MongoDB connection URI for saved messages and persistent statistics.
- `OWNER_IDS`: comma-separated Telegram user IDs allowed to use owner commands. Add any number of owner IDs in this single variable, separated by commas (for example: `123456789,987654321,555555555`). There is no configured owner-count limit. `ADMIN_IDS` and its legacy variants are not read.

## Commands

**Available to everyone**
- `/start`: Start The Adventure ✨ — shows the configured welcome media, caption, and inline buttons. This is the only command exposed in the public command menu.

**Owner commands (priority order)**
1. `/start`: Start The Adventure ✨.
2. `/setstart`: opens the editable Start settings panel.
3. `/default`: restores all built-in Start values and removes manually saved Start caption, media, and button settings.
4. `/joinmessage`: opens Join Message settings to set, preview, or remove the post sent after successful join-request approval.
5. `/empty`: removes the saved Join Message only; it does not clear the Start post.
6. `/broadcast`: copies the next message to all registered users, preserving Telegram formatting, media, GIFs, and inline buttons. Broadcast content is not stored.
7. `/stats`: shows live counters, registered users, and service uptime.
8. `/cancel`: cancels an active message setup.
9. `/commands`: opens or refreshes the owner command panel.


## Message variables

For the `/start` message configured through `/setstart`:
- `{mention}`: clickable mention of the person who used `/start`.
- `{bot_mention}`: bot's display name linked to its Telegram bot URL.

The Start message keyboard displays the enabled custom URL buttons in two fixed rows: Button 1 / Button 2, then Button 3 / Button 4. A single enabled button occupies its own row. The small-caps About button is placed last, below both custom-button rows, only while About is enabled. Custom button labels are delivered exactly in the text format entered by the owner.

Tapping About edits the existing Start message in place. It keeps the same media or text/caption, removes all custom buttons, and displays only the small-caps Back button. Back restores the same Start message and its current enabled buttons. About and Back use stateless callback data and create no message-navigation or temporary database records. The About content itself is maintained only in the root-level `about.py` file.

The owner `/setstart` panel uses one editable message for all pages and prompts:

- **START MESSAGE:** shows Caption (Added / Default), Media (Added / None), and About (Enabled / Disabled). Its buttons are Caption / Media and Buttons / About. About only toggles availability; its button label remains About.
- **CAPTION:** Edit (or Add) / See, Default, Back. See opens a Telegram popup with the current caption as plain text, without HTML tags. Default removes the saved caption and restores the code default. The edit prompt lists `{user_name}`, `{mention}`, `{bot_name}`, and `{bot_mention}` individually in monospace, each with its meaning.
- **MEDIA:** Add / Remove (Remove is shown only when custom media exists), Back. Only images and GIFs are accepted.
- **START BUTTONS:** shows each of the four fixed slots as ON or OFF, with matching toggle buttons in two rows. Turning a button off deletes its saved slot. Turning it on asks for its text first and URL second; the original text format is preserved.

All page changes and prompts edit the same panel. Back routes are fixed callback routes, not stored navigation state. Setup inputs and incomplete button text are held only in process memory and are not saved to MongoDB; only a completed caption, media file, button, or the About enabled setting is persisted. Successful changes immediately refresh the panel status. Incoming setup messages are deleted after processing. Telegram inline keyboards do not support a configurable fixed width.

The About page content is maintained in the root-level `about.py` file. Its existing copy is unchanged. Future About copy edits can be made in `about.py` without changing the rest of the bot.

For `/joinmessage`:
- `{mention}`: clickable mention of the user whose request was approved.
- `{chat}`: destination group/channel name.
- `{bot_mention}`: bot's display name linked to its Telegram bot URL.

Text variables are rendered as HTML so standard Telegram bold, italic, links and formatting can be used. Rich media messages without variables are copied from the saved source message to preserve Telegram formatting and inline buttons. The original admin source message must remain available in that private chat for Telegram to copy it later.

## Default /start image

The built-in Start image is loaded from `assets/default_start.jpg` when no custom media is saved.

To change it:
1. Prepare your new image as a JPEG file.
2. Replace `assets/default_start.jpg` with your image, keeping the exact filename and folder path.
3. Commit the replacement to the `main` branch.
4. Render will auto-deploy the new commit; after deployment, send `/start` to test it.

The root-level `default_start.jpg` is not used by the current /start handler. The active image path is `assets/default_start.jpg`. You can also use `/setstart` to save a custom Telegram text or media welcome message without editing the repository.

## Telegram action status

For private replies, the bot sends the matching native Telegram action immediately and refreshes it every four seconds while processing is in progress. Telegram clears the action when the reply is delivered. Slow Telegram API calls and update-processing delays are logged for diagnosis. Incoming updates are processed sequentially in Telegram order. The polling offset advances only after each update handler finishes, reducing duplicate/race conditions and avoiding acknowledgement of updates that have not yet been handled.

## Background activity while idle

When no one is using the bot, the Render service does not run broadcasts, scan chats, or repeatedly send messages. Its background work is limited to:

- Keep one Telegram long-polling request open using `getUpdates` with a 25-second timeout, waiting for new messages, callbacks, and join requests. There is no MongoDB polling lease because this deployment uses one Render service.
- Check the MongoDB connection approximately every 30 seconds. If MongoDB becomes unreachable, mark the database unavailable and retry the connection; after reconnecting, restore the database handles and re-initialize the users registry.
- Keep the Flask health endpoint available for Render checks.
- Wait for new Telegram updates; no periodic chat-wide/member-wide processing is performed.

**Render Free plan limitation:** Render spins a Free web service down after 15 minutes without inbound HTTP/WebSocket traffic. Telegram long-polling and outbound MongoDB/API requests do not count as inbound traffic, so this bot cannot guarantee continuous join-request approval on the Free plan while idle. The next inbound request wakes the service, with a cold start of about one minute. Use an always-on paid Render instance for reliable 24/7 polling.

## Monitoring

The `/health` endpoint reports database connectivity, whether the Telegram polling loop is active, the last successful poll time, and the most recent polling error. Polling starts directly because this deployment is configured to run as one Render service; no MongoDB lease is used for instance coordination. MongoDB monitoring is retained for database outage detection and automatic reconnection. A healthy HTTP response alone does not prove that Telegram permissions are correct in every channel or group.

## Behaviour

- Automatically approves join requests where the bot has the required administrator permissions.
- Stores message configuration and persistent activity counters in MongoDB.
- Stores registered users' Telegram IDs in one `users` document as a comma-separated string in the `id` field.
- Broadcast messages are copied directly from the admin's chat and are never saved by the bot.
- `/stats` counts requests, successful approvals, failed approvals, start-message uses, and current process uptime.
- Deploy exactly one Render service with this bot token. Since there is only one service, the bot does not need a database-backed polling lease. Do not run a second copy with the same bot token, because Telegram permits only one active `getUpdates` polling session per bot token.
