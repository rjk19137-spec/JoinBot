import os
import time
import threading
import logging
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from flask import Flask, jsonify, request

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("joinbot")

BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
REPORTS_CHANNEL_ID = os.environ.get("REPORTS_CHANNEL_ID", "").strip()
ADMIN_IDS = set()
for key in ("ADMIN_IDS", "ADMIN_IDS_2", "ADMIN_IDS_3", "ADMIN_ID"):
    for part in os.environ.get(key, "").replace(";", ",").split(","):
        try:
            if part.strip():
                ADMIN_IDS.add(int(part.strip()))
        except ValueError:
            log.warning("Ignoring invalid admin ID in %s", key)

app = Flask(__name__)
http = requests.Session()
http.headers.update({"Connection": "keep-alive"})
offset = 0
poller_started = False
poller_lock = threading.Lock()
joinmessage_pending = set()
joinmessage_lock = threading.Lock()


def tg(method, payload=None, timeout=35):
    if not BOT_TOKEN:
        return {"ok": False, "description": "BOT_TOKEN is not configured"}
    try:
        response = http.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
            json=payload or {},
            timeout=timeout,
        )
        return response.json()
    except Exception as exc:
        log.exception("Telegram API error for %s: %s", method, exc)
        return {"ok": False, "description": str(exc)}


def _pinned_message():
    if not REPORTS_CHANNEL_ID:
        return None
    result = tg("getChat", {"chat_id": REPORTS_CHANNEL_ID})
    if not result.get("ok"):
        log.error("Could not inspect Reports Channel pinned message: %s", result)
        return None
    pinned = (result.get("result") or {}).get("pinned_message")
    return pinned if isinstance(pinned, dict) else None


def _remove_saved_join_message(message_id):
    if not REPORTS_CHANNEL_ID or not message_id:
        return
    tg("unpinChatMessage", {"chat_id": REPORTS_CHANNEL_ID, "message_id": int(message_id)})
    deleted = tg("deleteMessage", {"chat_id": REPORTS_CHANNEL_ID, "message_id": int(message_id)})
    if not deleted.get("ok"):
        log.warning("Could not delete previous saved join message %s: %s", message_id, deleted)


def get_join_message():
    # The single pinned post in the Reports Channel is the persistent store.
    pinned = _pinned_message()
    if not pinned:
        return None
    message_id = int(pinned.get("message_id") or 0)
    if not message_id:
        return None
    return {"chat_id": int(REPORTS_CHANNEL_ID), "message_id": message_id}


def save_join_message_from_admin(message):
    if not REPORTS_CHANNEL_ID:
        return False
    old = _pinned_message()
    old_id = int(old.get("message_id") or 0) if old else 0
    copied = tg("copyMessage", {
        "chat_id": REPORTS_CHANNEL_ID,
        "from_chat_id": int((message.get("chat") or {}).get("id") or 0),
        "message_id": int(message.get("message_id") or 0),
    })
    if not copied.get("ok"):
        log.error("Could not copy global join message into Reports Channel: %s", copied)
        return False
    new_id = int((copied.get("result") or {}).get("message_id") or 0)
    if not new_id:
        return False
    pinned = tg("pinChatMessage", {
        "chat_id": REPORTS_CHANNEL_ID,
        "message_id": new_id,
        "disable_notification": True,
    })
    if not pinned.get("ok"):
        log.error("Could not pin global join message in Reports Channel: %s", pinned)
        tg("deleteMessage", {"chat_id": REPORTS_CHANNEL_ID, "message_id": new_id})
        return False
    if old_id and old_id != new_id:
        _remove_saved_join_message(old_id)
    return True


def clear_join_message():
    old = _pinned_message()
    if not old:
        return True
    _remove_saved_join_message(int(old.get("message_id") or 0))
    return True


def send_text(chat_id, text, **kwargs):
    payload = {"chat_id": int(chat_id), "text": text}
    payload.update(kwargs)
    return tg("sendMessage", payload)


def is_global_admin(user_id):
    return int(user_id or 0) in ADMIN_IDS


def handle_admin_message(message):
    chat = message.get("chat") or {}
    user = message.get("from") or {}
    user_id = int(user.get("id") or 0)
    chat_id = int(chat.get("id") or 0)
    if chat.get("type") != "private" or not is_global_admin(user_id):
        return
    text = str(message.get("text") or "").strip()
    command = text.split(maxsplit=1)[0].split("@", 1)[0].lower() if text else ""
    if command == "/start":
        send_text(chat_id, "JoinBot is active. It automatically approves join requests in chats where it is added and has the required Telegram permissions. Use /joinmessage to set one global message.")
        return
    if command == "/joinmessage":
        with joinmessage_lock:
            joinmessage_pending.add(user_id)
        send_text(
            chat_id,
            "Set Join Message\n\nPlease send the message or post you want the bot to send to users after their join requests are approved.\n\nYou can send text, photos, videos, or supported Telegram posts with formatting and inline buttons.\n\nTo disable the join message, send /empty. To cancel, send /cancel.",
        )
        return
    if command == "/cancel":
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        send_text(chat_id, "Cancelled. No changes were made.")
        return
    if command == "/empty":
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        if clear_join_message():
            send_text(chat_id, "The global join message has been disabled. No extra message will be sent after future approvals.")
        else:
            send_text(chat_id, "Could not disable the join message. Check that the bot can manage messages in the Reports Channel.")
        return
    with joinmessage_lock:
        pending = user_id in joinmessage_pending
    if not pending:
        return
    # The Reports Channel is the persistent store: keep only the latest saved post pinned.
    if save_join_message_from_admin(message):
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        send_text(chat_id, "Global join message saved in the Reports Channel. It will be copied to users after their join requests are approved.")
    else:
        send_text(chat_id, "Could not save the join message. Make sure the bot is an administrator in the Reports Channel with permission to post, pin, unpin, and delete messages.")


def _report_text(user, chat):
    import html
    from datetime import datetime
    name = (str(user.get("first_name") or "") + " " + str(user.get("last_name") or "")).strip() or "Unknown"
    username = "@" + str(user.get("username")) if user.get("username") else "Not available"
    chat_name = str(chat.get("title") or chat.get("username") or chat.get("first_name") or "Unknown")
    stamp = datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%d %b %Y, %I:%M %p IST")
    return (
        f"Name: <code>{html.escape(name)}</code>\n"
        f"Username: <code>{html.escape(username)}</code>\n"
        f"User ID: <code>{int(user.get('id') or 0)}</code>\n"
        f"Chat: <code>{html.escape(chat_name)}</code>\n"
        f"Chat ID: <code>{int(chat.get('id') or 0)}</code>\n"
        f"Time: <code>{stamp}</code>"
    )


def _personalize_join_template(template, user, chat):
    import html
    first = str(user.get("first_name") or "").strip()
    last = str(user.get("last_name") or "").strip()
    full_name = " ".join(part for part in (first, last) if part).strip() or "User"
    user_id = int(user.get("id") or 0)
    mention = f'<a href="tg://user?id={user_id}">{html.escape(full_name)}</a>' if user_id else html.escape(full_name)
    chat_name = str(chat.get("title") or chat.get("username") or chat.get("first_name") or "Unknown")
    text = str(template or "")
    text = text.replace("{mention}", mention).replace("{chat}", html.escape(chat_name))
    return text


def _send_personalized_join_message(saved, user, chat, user_chat_id):
    if not saved or not user_chat_id:
        return
    source = tg("getChat", {"chat_id": saved["chat_id"]})
    pinned = (source.get("result") or {}).get("pinned_message") if source.get("ok") else None
    if not isinstance(pinned, dict) or int(pinned.get("message_id") or 0) != int(saved["message_id"]):
        log.warning("Saved join-message pin changed before delivery")
        return
    template = pinned.get("text")
    caption = pinned.get("caption")
    if template is not None and ("{mention}" in template or "{chat}" in template):
        personalized = _personalize_join_template(template, user, chat)
        sent = tg("sendMessage", {
            "chat_id": user_chat_id,
            "text": personalized,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        })
        if not sent.get("ok"):
            log.warning("Personalized join text failed: %s", sent)
        return
    copied = tg("copyMessage", {
        "chat_id": user_chat_id,
        "from_chat_id": int(saved["chat_id"]),
        "message_id": int(saved["message_id"]),
    })
    if not copied.get("ok"):
        log.warning("Join message copy failed: %s", copied)
        return
    if caption is not None and ("{mention}" in caption or "{chat}" in caption):
        personalized = _personalize_join_template(caption, user, chat)
        new_id = int((copied.get("result") or {}).get("message_id") or 0)
        edited = tg("editMessageCaption", {
            "chat_id": user_chat_id,
            "message_id": new_id,
            "caption": personalized,
            "parse_mode": "HTML",
        })
        if not edited.get("ok"):
            log.warning("Personalized join caption failed: %s", edited)


def handle_join_request(update):
    join = update.get("chat_join_request") or {}
    chat = join.get("chat") or {}
    user = join.get("from") or {}
    chat_id = int(chat.get("id") or 0)
    user_id = int(user.get("id") or 0)
    if not chat_id or not user_id:
        return
    # Every incoming join request is handled automatically; no /on or /off.
    approved = tg("approveChatJoinRequest", {"chat_id": chat_id, "user_id": user_id})
    if not approved.get("ok"):
        desc = str(approved.get("description") or "").lower()
        if "already" in desc and ("approve" in desc or "request" in desc):
            log.info("Request already processed for chat=%s user=%s", chat_id, user_id)
            return
        log.error("Could not approve request chat=%s user=%s: %s", chat_id, user_id, approved)
        return

    saved = get_join_message()
    # Telegram's user_chat_id from a join request can be used to contact the user
    # for up to five minutes, even if they have not started the bot.
    user_chat_id = int(join.get("user_chat_id") or 0)
    if saved and user_chat_id:
        _send_personalized_join_message(saved, user, chat, user_chat_id)

    report = _report_text(user, chat)
    # All reports go to the central channel, never as a global-admin DM.
    if REPORTS_CHANNEL_ID:
        sent = send_text(REPORTS_CHANNEL_ID, report, parse_mode="HTML")
        if not sent.get("ok"):
            log.error("Reports channel delivery failed: %s", sent)
    else:
        log.error("REPORTS_CHANNEL_ID is not configured")

    # Send the report only to the originating chat's owner (creator), never its admins.
    owner_result = tg("getChatAdministrators", {"chat_id": chat_id})
    if not owner_result.get("ok"):
        log.error("Could not look up owner for chat=%s: %s", chat_id, owner_result)
        return
    for member in owner_result.get("result") or []:
        if member.get("status") != "creator":
            continue
        owner = member.get("user") or {}
        owner_id = int(owner.get("id") or 0)
        if owner_id > 0 and not owner.get("is_bot"):
            delivered = send_text(owner_id, report, parse_mode="HTML")
            if not delivered.get("ok"):
                log.info("Could not DM originating chat owner %s (chat %s): %s", owner_id, chat_id, delivered.get("description"))
        break


def process_update(update):
    if update.get("chat_join_request") is not None:
        handle_join_request(update)
    elif update.get("message"):
        handle_admin_message(update["message"])


def poll_loop():
    global offset
    log.info("JoinBot polling loop started")
    # This service now owns updates for the bot token; remove the old Post webhook
    # without dropping pending updates before switching to long polling.
    webhook = tg("deleteWebhook", {"drop_pending_updates": False})
    if not webhook.get("ok"):
        log.warning("Could not clear existing webhook before polling: %s", webhook)
    while True:
        try:
            result = tg("getUpdates", {
                "offset": offset,
                "timeout": 25,
                "allowed_updates": ["message", "chat_join_request"],
            }, timeout=35)
            if not result.get("ok"):
                log.error("getUpdates failed: %s", result.get("description"))
                time.sleep(3)
                continue
            for update in result.get("result") or []:
                offset = max(offset, int(update.get("update_id") or 0) + 1)
                try:
                    process_update(update)
                except Exception:
                    log.exception("Update processing failed: update_id=%s", update.get("update_id"))
        except Exception:
            log.exception("Polling loop error")
            time.sleep(3)


@app.get("/")
@app.get("/health")
def health():
    saved = get_join_message()
    return jsonify({
        "ok": bool(BOT_TOKEN and REPORTS_CHANNEL_ID),
        "system": "JoinBot",
        "public_mode": True,
        "auto_approval": True,
        "joinmessage_configured": bool(saved),
        "reports_channel_configured": bool(REPORTS_CHANNEL_ID),
        "database_required": False,
        "storage": "reports_channel_pinned_message",
    })


def start_poller():
    global poller_started
    with poller_lock:
        if poller_started:
            return
        poller_started = True
    if not BOT_TOKEN:
        log.error("BOT_TOKEN is missing; Telegram polling is disabled")
        return
    threading.Thread(target=poll_loop, daemon=True, name="joinbot-poller").start()


start_poller()
