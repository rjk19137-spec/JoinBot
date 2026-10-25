import os
import time
import threading
import logging
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from flask import Flask, jsonify, request
from pymongo import MongoClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("joinbot")

BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
REPORTS_CHANNEL_ID = os.environ.get("REPORTS_CHANNEL_ID", "").strip()
MONGODB_URI = os.environ.get("MONGODB_URI", "").strip()
MONGODB_DATABASE = os.environ.get("MONGODB_DATABASE", "joinbot").strip() or "joinbot"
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
mongo_client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=5000) if MONGODB_URI else None
db = mongo_client[MONGODB_DATABASE] if mongo_client is not None else None
settings = db["settings"] if db is not None else None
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


def get_join_message():
    if settings is None:
        return None
    try:
        row = settings.find_one({"_id": "global_join_message"})
        value = (row or {}).get("value")
        if isinstance(value, dict) and value.get("chat_id") and value.get("message_id"):
            return value
    except Exception:
        log.exception("Could not read global join message")
    return None


def save_join_message(value):
    if settings is None:
        return False
    try:
        settings.update_one(
            {"_id": "global_join_message"},
            {"$set": {"value": value, "updated_at": int(time.time())}},
            upsert=True,
        )
        return True
    except Exception:
        log.exception("Could not save global join message")
        return False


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
        if save_join_message(None):
            send_text(chat_id, "The global join message has been disabled.")
        else:
            send_text(chat_id, "Could not disable the join message. Check that MongoDB is configured and reachable.")
        return
    with joinmessage_lock:
        pending = user_id in joinmessage_pending
    if not pending:
        return
    # Save the exact source message reference so copyMessage preserves its media,
    # caption/text formatting, and supported inline keyboard.
    if save_join_message({"chat_id": chat_id, "message_id": int(message.get("message_id") or 0), "updated_by": user_id}):
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        send_text(chat_id, "Global join message saved. It will be copied to users after their join requests are approved.")
    else:
        send_text(chat_id, "Could not save the join message. Check that MongoDB is configured and reachable.")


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
    if saved:
        copied = tg("copyMessage", {
            "chat_id": user_id,
            "from_chat_id": int(saved["chat_id"]),
            "message_id": int(saved["message_id"]),
        })
        if not copied.get("ok"):
            log.warning("Join message copy failed chat=%s user=%s: %s", chat_id, user_id, copied)

    report = _report_text(user, chat)
    # All reports go to the central channel, never as a global-admin DM.
    if REPORTS_CHANNEL_ID:
        sent = send_text(REPORTS_CHANNEL_ID, report, parse_mode="HTML")
        if not sent.get("ok"):
            log.error("Reports channel delivery failed: %s", sent)
    else:
        log.error("REPORTS_CHANNEL_ID is not configured")

    # Chat A reports only go to Chat A admins; no cross-chat admin leakage.
    admins = tg("getChatAdministrators", {"chat_id": chat_id})
    if not admins.get("ok"):
        log.error("Could not list admins for chat=%s: %s", chat_id, admins)
        return
    for member in admins.get("result") or []:
        admin = member.get("user") or {}
        admin_id = int(admin.get("id") or 0)
        if admin_id <= 0 or admin.get("is_bot"):
            continue
        delivered = send_text(admin_id, report, parse_mode="HTML")
        if not delivered.get("ok"):
            log.info("Could not DM originating chat admin %s (chat %s): %s", admin_id, chat_id, delivered.get("description"))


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
    mongo_ok = False
    if mongo_client is not None:
        try:
            mongo_client.admin.command("ping")
            mongo_ok = True
        except Exception:
            pass
    return jsonify({
        "ok": bool(BOT_TOKEN and REPORTS_CHANNEL_ID and mongo_ok),
        "system": "JoinBot",
        "public_mode": True,
        "auto_approval": True,
        "joinmessage_configured": bool(get_join_message()),
        "reports_channel_configured": bool(REPORTS_CHANNEL_ID),
        "database_configured": bool(MONGODB_URI),
        "database_connected": mongo_ok,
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
