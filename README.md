# JoinBot

Telegram join-request automation bot.

## Render environment variables

- `BOT_TOKEN`: Telegram bot token.
- `MONGODB_URI`: MongoDB connection URI for saved messages and persistent statistics.
- `ADMIN_IDS` and optionally `ADMIN_IDS_2`, `ADMIN_IDS_3`, `ADMIN_ID`: comma-separated Telegram user IDs allowed to use administrative commands.

## Commands

**Available to everyone**
- `/start`: shows the configured welcome media, caption, and inline buttons.

**Owner commands**
- `/commands`: opens a fresh owner command panel and replaces the previous panel in the current process.\n- `/setstart`: opens the editable Start settings panel.
- `/default`: restores all built-in Start values and removes manually saved Start caption, media, and button settings.
- `/joinmessage`: opens Join Message settings to set, preview, or remove the post sent after successful join-request approval.
- `/empty`: removes the saved Join Message only; it does not clear the Start post.
- `/stats`: shows live counters, registered users, and service uptime.
- `/broadcast`: copies the next message to all registered users, preserving Telegram formatting, media, GIFs, and inline buttons. Broadcast content is not stored.
- `/cancel`: cancels an active message setup.


## Message variables

For the `/start` message configured through `/setstart`:
- `{mention}`: clickable mention of the person who used `/start`.
- `{bot_mention}`: bot's display name linked to its Telegram bot URL.

Every configured Start post automatically receives a dedicated small-caps `ᴀʙᴏᴜᴛ` button in its own row directly above the two custom-button rows. Tapping About edits that exact Start message in place to show the About page; while About is open, the keyboard contains only the `ʙᴀᴄᴋ` button. Tapping Back edits the same message back to its original Start text/caption and restores the About button and all enabled custom Start buttons. The original media is preserved throughout. This About/Back navigation is stateless: it reads the saved Start template when needed and does not create or update any database record for the page, message ID, or navigation state. Telegram does not provide a fixed-width setting for inline buttons.


The `/setstart` command opens one editable owner panel. Its root page has no Back button. Its Caption page supports Add/Edit, Show (a Telegram popup limited by Telegram to 200 characters), Default, and Back. Its Media page supports Add/Edit and, only when custom media exists, Remove. The main page shows the live status of four fixed URL-button slots, with green checks and red crosses. Button 1 and Button 2 occupy the first row; Button 3 and Button 4 occupy the second row. Each slot is configured by entering its button text first and its URL second; custom button labels are rendered in small caps. Disabling an enabled slot deletes its saved text and URL. A row with only one enabled button contains that single button.

The active Start caption, media, and button configuration is saved in MongoDB only when manually changed. If a value is not customized, the bot uses its built-in code default. Removing custom media restores the bundled default image. The panel edits the same message for navigation and prompts; incoming setup messages are deleted after successful processing. Caption variables are `{user_name}`, `{mention}`, `{bot_name}`, and `{bot_mention}`. Captions are limited to Telegram’s 1,024-character media-caption limit. Each is shown separately in monospace in the caption prompt. `{mention}` is a clickable mention, `{bot_mention}` links to the bot profile, and `{user_name}` / `{bot_name}` are plain names.

The About page content is maintained in the root-level `about.py` file. Its existing copy is unchanged in this update. The About button is appended after the two custom-button rows, and About/Back edits the same Start message without creating database records. The About page shows only the small-caps `ʙᴀᴄᴋ` button. About content changes can be made in `about.py` without editing the rest of the bot.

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
