# JoinBot

Telegram join-request automation bot.

## Runtime and verification

Use standard CPython 3.15.3 on Linux. The Render blueprint and .python-version agree with CI. Check for an existing PYTHON_VERSION override before an approved release. Run one Gunicorn worker from the repository root. Do not use preload. The server uses gunicorn.conf.py for graceful exit and disables the unused control socket.

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
python -m unittest discover -s Tests -v
```

For the full tests and benchmark, run an isolated local mongod on loopback port 27081. They use random test databases and remove them after successful use. Keep real secrets out of the test environment.

```sh
JOINBOT_LOCAL_TEST=1 python -m unittest discover -s Tests -v
PYTHONPATH=. python Tests/bench.py
JOINBOT_LOCAL_TEST=1 PYTHONPATH=. python Tests/bench_network.py
```

For a matched baseline, put bench.py outside both checkouts and set PYTHONPATH to one checkout at a time. The harness times simulated Telegram calls and measures JSON and BSON payload bytes, excluding network framing. It does not contact Telegram.

## Render environment variables

- `BOT_TOKEN`: Telegram bot token.
- `MONGODB_URI`: MongoDB connection URI for saved messages and persistent statistics.
- `OWNER_IDS`: comma-separated Telegram user IDs allowed to use owner commands. Add any number of owner IDs in this single variable, separated by commas (for example: `123456789,987654321,555555555`). There is no configured owner-count limit. `ADMIN_IDS` and its legacy variants are not read.

## Commands

**Available to everyone**
- `/start`: Hᴇʟʟᴏ Wᴏʀʟᴅ ✨ — shows the configured welcome media, caption, and inline buttons. This is the only command exposed in the public command menu.

**Owner commands**
1. `/start`: Hᴇʟʟᴏ Wᴏʀʟᴅ ✨.
2. `/setstart`: opens the editable Start settings panel.
3. `/default`: restores all built-in Start values and removes manually saved Start caption, media, and button settings.
4. `/joinmessage`: opens Join Message settings to set, preview, or remove the post sent after successful join-request approval.
5. `/empty`: removes the saved Join Message only; it does not clear the Start post.
6. `/broadcast`: copies the next message to all registered users, preserving Telegram formatting, media, GIFs, and inline buttons. Broadcast content is not stored.
7. `/stats`: shows live counters, registered users, and service uptime.
8. `/cancel`: cancels setup or stops the active broadcast.
9. `/commands`: opens or refreshes the owner command panel.
10. `/settings`: opens the welcome and join message settings.
11. `/pbroadcast`: broadcasts and pins the copied message in each chat.


## Message variables

For the `/start` message configured through `/setstart`:
- `{mention}`: clickable mention of the person who used `/start`.
- `{bot_mention}`: bot's display name linked to its Telegram bot URL.

The Start message keyboard displays the enabled custom URL buttons in two fixed rows: Button 1 / Button 2, then Button 3 / Button 4. A single enabled button occupies its own row. The small-caps About button is placed last, below both custom-button rows, only while About is enabled. Custom button labels are delivered exactly in the text format entered by the owner.

Tapping About edits the existing Start message in place. It keeps the same media or text/caption, removes all custom buttons, and displays only the small-caps Back button. Back restores the same Start message and its current enabled buttons. About and Back use stateless callback data and create no message-navigation or temporary database records. The About content itself is maintained only in the root-level `about.py` file.

The owner `/setstart` panel uses one editable message for the settings pages and input instructions:

- **START MESSAGE:** shows Caption (Added / Default), Media (Added / None), and About (Enabled / Disabled). Its buttons are Caption / Media and Buttons / About. About only toggles availability; its button label remains About.
- **CAPTION:** Edit / See, Default, Back. See opens a Telegram popup with the current caption as plain text, without HTML tags. Default removes the saved caption and restores the code default. The edit prompt lists `{user_name}`, `{mention}`, `{bot_name}`, and `{bot_mention}` individually in monospace, each with its meaning.
- **MEDIA:** Add / Remove (Remove is shown only when custom media exists), Back. Only images and GIFs are accepted.
- **START BUTTONS:** shows each of the four fixed slots as ON or OFF, with matching toggle buttons in two rows. Turning a button off deletes its saved slot. Turning it on asks for its text first and URL second; the original text format is preserved.

Navigation edits the active panel. Caption, media, button label, button URL and Join Message instructions arrive as separate italic messages without keyboards. Back targets are fixed by page and entry route. Prompts stay with that page until replaced or closed. A failed save leaves the original input available. Both parts of a custom button remain available until storage confirms the completed button. Telegram clients choose the displayed width.

The About page content is maintained in the root-level `about.py` file. Its existing copy is unchanged. Future About copy edits can be made in `about.py` without changing the rest of the bot.

For `/joinmessage`:
- `{mention}`: clickable mention of the user whose request was approved.
- `{chat}`: destination group/channel name.
- `{bot_mention}`: bot's display name linked to its Telegram bot URL.

Saved messages retain Telegram file IDs, captions, formatting entities and inline buttons. Legacy GridFS records can still be sent and their returned file IDs are cached.

## Broadcast recovery

Keep the source message available until delivery finishes. The `broadcasts` collection stores one job per owner with its source ID, inline keyboard, a recipient snapshot reference, position, copy or pin step, counters and retry deadline. A confirmed FloodWait resumes the same step. A restart with an uncertain send leaves the job in `review`. Check the destination before sending again. Use `/cancel` to close or stop a job. Cancelled jobs do not restart.

Recipient IDs for new jobs live in broadcast_pages in pages of 1,024. Existing inline recipient lists remain readable. Pin, copy and completion notification have separate recovery points. A review entry calls for manual inspection of the destination and source. Do not replay it automatically.

## Default /start image

The built-in Start image is loaded from `assets/default_start.jpg` when no custom media is saved.

To change it:
1. Prepare the new image as PNG or JPEG. The bundled image is PNG with a legacy .jpg filename.
2. Replace `assets/default_start.jpg` with your image, keeping the exact filename and folder path.
3. Confirm deployment authorization before publishing to `main`.
4. Render will auto-deploy the new commit; after deployment, send `/start` to test it.

The root-level `default_start.jpg` is not used by the current /start handler. The active image path is `assets/default_start.jpg`. You can also use `/setstart` to save a custom Telegram text or media welcome message without editing the repository.

## Operations and recovery

The bot approves first. A Join Message is attempted only after Telegram confirms approval. Telegram may revoke temporary contact permission as soon as the join request is processed. Delivery to a user who never started the bot cannot be guaranteed. See [ChatJoinRequest](https://core.telegram.org/bots/api#chatjoinrequest).

The only normal periodic outbound work is the 25-second getUpdates long poll, MongoDB driver monitoring and a poller ownership renewal every 45 seconds. The 90-second lease in runtime prevents concurrent pollers that share the same database. Use a dedicated database per bot. On a 409 conflict or lease loss, check for another instance before restarting. Readiness requires an active poller, a recent successful poll or a known wait, and a writable server in the local driver topology. /health returns 503 while starting or unhealthy without querying MongoDB. Render Free can sleep after 15 minutes without inbound traffic. Outbound long polling cannot guarantee continuous service.

New private /start registrations use a numeric users._id and registered=true. The original CSV and older user rows stay in place. Startup reads legacy members into a compact sorted array. Never run two versions against one database. Existing settings, statistics and GridFS content stay in their existing collections. Legacy Start fields can be split on opening Start settings, with the old record marked split. The bundled photo reference is keyed by bot ID and SHA-256 of the asset.

The poller checkpoints joins in `join_updates` and accepted private updates in `receipts` before advancing the offset. Indexed receipt queues run up to four owner and four public handlers independently of approvals. Each destination has one active handler per lane. Owner cancellation interrupts setup waits and closes the broadcast in storage before waiting to send a reply. The queue reads MongoDB on arrival, completion and recovery. There is no idle scan.

Only source references and routing data are needed to queue editor input. Up to 256 original input messages are held in memory. If input is unavailable, reopen the editor and resend the original. A new process sends interrupted session-bound work to review. A confirmed rate refusal can retain the exact outbound payload until retry, including formatted private content. Media uploads use a reference and digest. Protect access to the database and backups accordingly.

`cooldowns` stores absolute retry deadlines. An explicit bot-wide signal covers all calls. Unscoped sends, edits, copies and pins share a deadline across chats. Other unscoped calls share a deadline by method. Telegram [documents a delay](https://core.telegram.org/bots/api#responseparameters) without a reliable scope field, so the bot cannot determine every implicit limit. An explicit chat or method hint narrows the gate. Already in-flight requests cannot be withdrawn.

Inspect `join_updates` and `receipts` in review, active broadcast review jobs and `broadcast_reviews` before retrying manually. Compare the operation ID, stage, destination and confirmed message IDs against authorized chat history. A missing reply can mean Telegram accepted a mutation. Never automatically replay it. Completed receipts have a two-day TTL. New join and command review records and archived broadcast reviews have a 30-day TTL. Handle them before expiry. Active broadcast reviews stay open until resolved with /cancel. MongoDB TTL cleanup is asynchronous.

Read [VERIFICATION.md](VERIFICATION.md) for the test scope and measured costs.

## Release and rollback

The blueprint enables automatic deployment. Plan a controlled cutover with the old poller stopped before starting its replacement. A replacement waiting on a live lease will not report ready. Verify the Python override, MongoDB index privileges, a database backup and a tested restore on disposable data. Check for pending work and retain every active broadcast source.

The rollback point for this correction is `ebefb2fca1f14a59547a5735c0be245561bdc5fb`. Stop new work, allow pending receipts, broadcasts and deadlines to finish and stop the poller. Back up MongoDB and verify the restore on disposable data. Reconcile uncertain actions before reverting the correction commit on main. The older worker cannot consume the new waiting receipts or enforce shared cooldowns. Keep all collections and prefer a forward fix if work remains. Check readiness and single poller ownership after replacement.
