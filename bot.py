import os
from about import build_about_text
import time
import threading
import logging
from contextlib import contextmanager
import mimetypes
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import requests
from requests.adapters import HTTPAdapter
from bson import ObjectId
from gridfs import GridFSBucket
from pymongo import MongoClient
from flask import Flask, jsonify, request

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("joinbot")
telegram_http = requests.Session()
# Reuse a larger keep-alive connection pool for concurrent Telegram API/media requests.
telegram_http.mount("https://", HTTPAdapter(pool_connections=20, pool_maxsize=50))


class _SecretRedactingFormatter(logging.Formatter):
    """Redact credentials even when an exception traceback includes a request URL."""
    def format(self, record):
        rendered = super().format(record)
        for secret in (BOT_TOKEN, MONGODB_URI):
            if secret:
                rendered = rendered.replace(secret, "[REDACTED]")
        return rendered


for _handler in logging.getLogger().handlers:
    _handler.setFormatter(_SecretRedactingFormatter("%(asctime)s %(levelname)s %(message)s"))

BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
MONGODB_URI = os.environ.get("MONGODB_URI", "").strip()
DEFAULT_START = "✦ <b>𝐖𝐄𝐋𝐂𝐎𝐌𝐄 𝐓𝐎 𝐉𝐎𝐈𝐍 𝐁𝐎𝐓</b> ✦\n\n<i>Hello</i> <i>{mention}</i>,\n\n⚡ <b>Approve join requests effortlessly with {bot_mention}.</b>\n\n<b>What can I do?</b>\nI automatically approve join requests.\nJust make me an admin of your channel and grant me the required permissions."
# OWNER_IDS accepts any number of comma-separated Telegram user IDs.
# ADMIN_IDS and legacy numbered variants are intentionally not read.
OWNER_IDS = set()
for part in __import__("re").split(r"[,;\\s]+", os.environ.get("OWNER_IDS", "").strip()):
    value = part.strip()
    if not value:
        continue
    try:
        OWNER_IDS.add(int(value))
    except ValueError:
        log.warning("Ignoring invalid Telegram owner ID in OWNER_IDS: %r", value)

# Keep the internal name used throughout the bot while sourcing it only
# from OWNER_IDS, so every owner check and command scope uses the same set.
ADMIN_IDS = OWNER_IDS

app = Flask(__name__)
offset = 0
poller_started = False
poller_lock = threading.Lock()
joinmessage_pending = set()
startmessage_pending = set()
start_setup_pending = {}
legacy_start_migration_checked = False
broadcast_pending = set()
broadcast_modes = {}
broadcast_timers = {}
broadcast_prompts = {}
owner_commands_panels = {}
settings_panels = {}
# Start and Settings share one persistent owner panel message.
start_settings_panels = settings_panels
start_back_to_settings = set()
join_back_to_settings = set()
settings_prompts = {}
about_enabled_cache = None
joinmessage_lock = threading.Lock()
startmessage_lock = threading.Lock()
started_at = time.time()
MAX_MEDIA_BYTES = 10 * 1024 * 1024
_bot_mention_cache = {"value": None, "expires_at": 0.0}
_bot_mention_cache_lock = threading.Lock()
mongo_client = None
mongo_db = None
media_bucket = None
mongo_ready = False
users_collection = None
try:
    if MONGODB_URI:
        mongo_client = MongoClient(
            MONGODB_URI,
            serverSelectionTimeoutMS=5000,
            connectTimeoutMS=5000,
            socketTimeoutMS=8000,
            waitQueueTimeoutMS=5000,
        )
        mongo_client.admin.command("ping")
        try:
            mongo_db = mongo_client.get_default_database()
        except Exception:
            mongo_db = mongo_client["joinbot"]
        media_bucket = GridFSBucket(mongo_db, bucket_name="joinbot_media")
        mongo_ready = True
        users_collection = mongo_db.users
        log.info("MongoDB connected; initializing the single-document users registry")
    else:
        log.warning("MONGODB_URI missing; database-backed features unavailable")
except Exception:
    log.exception("MongoDB connection failed")


def tg(method, payload=None, timeout=35):
    if not BOT_TOKEN:
        return {"ok": False, "description": "BOT_TOKEN is not configured"}
    started = time.monotonic()
    try:
        response = telegram_http.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
            json=payload or {},
            timeout=timeout,
        )
        result = response.json()
        elapsed = time.monotonic() - started
        if method != "getUpdates" and elapsed >= 2.5:
            log.warning("Slow Telegram API call: method=%s elapsed=%.2fs ok=%s", method, elapsed, result.get("ok"))
        if not result.get("ok"):
            description = str(result.get("description") or "Unknown Telegram API error")
            description = description.replace(BOT_TOKEN, "[REDACTED]")
            log.warning(
                "Telegram API rejected method=%s elapsed=%.2fs error_code=%s description=%s",
                method, elapsed, result.get("error_code"), description,
            )
        return result
    except Exception as exc:
        log.error("Telegram API transport error for %s after %.2fs: %s", method, time.monotonic() - started, str(exc).replace(BOT_TOKEN, "[REDACTED]"))
        return {"ok": False, "description": "Telegram API request failed"}


def send_chat_action(chat_id, action="typing"):
    """Show Telegram's native temporary action in a private chat."""
    if chat_id:
        return tg("sendChatAction", {"chat_id": int(chat_id), "action": action}, timeout=8)
    return {"ok": False, "description": "Missing chat ID"}


@contextmanager
def chat_action_status(chat_id, action="typing"):
    """Keep the native Telegram action alive until message processing finishes."""
    if not chat_id:
        yield
        return
    stop_event = threading.Event()
    # Send immediately, before any database or message work begins.
    send_chat_action(chat_id, action)

    def refresh_action():
        while not stop_event.wait(4.0):
            if stop_event.is_set():
                break
            send_chat_action(chat_id, action)

    refresher = threading.Thread(
        target=refresh_action,
        daemon=True,
        name=f"chat-action-{chat_id}",
    )
    refresher.start()
    try:
        yield
    finally:
        stop_event.set()
        refresher.join(timeout=1.0)


def _action_for_message(message):
    if message.get("photo"):
        return "upload_photo"
    if message.get("video") or message.get("animation"):
        return "upload_video"
    if message.get("document"):
        return "upload_document"
    if message.get("audio") or message.get("voice"):
        return "upload_voice"
    if message.get("video_note"):
        return "upload_video_note"
    if message.get("sticker"):
        return "choose_sticker"
    return "typing"


def initialize_users_registry():
    """Migrate legacy per-user records into one document with one comma-separated ID string."""
    if users_collection is None:
        return False
    try:
        try:
            users_collection.drop_index("user_id_expiry_ttl")
        except Exception:
            pass

        ids = []
        for record in users_collection.find({}):
            if record.get("_id") != "all_users" and record.get("_id") is not None:
                raw_id = str(record.get("_id")).strip()
                if raw_id.isdigit():
                    ids.append(raw_id)
            raw_value = str(record.get("id") or "").strip()
            if raw_value:
                ids.extend(part.strip() for part in raw_value.split(",") if part.strip().isdigit())

        unique_ids = list(dict.fromkeys(ids))
        registry = users_collection.find_one({}, {"_id": 1})
        registry_id = registry.get("_id") if registry else None
        if registry_id is None:
            users_collection.insert_one({"id": ", ".join(unique_ids)})
        else:
            users_collection.replace_one(
                {"_id": registry_id},
                {"id": ", ".join(unique_ids)},
                upsert=False,
            )
            users_collection.delete_many({"_id": {"$ne": registry_id}})
        log.info("Users registry ready: one document with only the id field, id_count=%s", len(unique_ids))
        return True
    except Exception:
        log.exception("Could not initialize the single-document users registry")
        return False


# Run the migration only after its function has been defined.
if users_collection is not None:
    initialize_users_registry()


def _mongo_maintenance_loop():
    """Monitor MongoDB and reconnect automatically after transient outages."""
    global mongo_client, mongo_db, media_bucket, mongo_ready, users_collection
    while True:
        if mongo_ready:
            try:
                mongo_client.admin.command("ping")
            except Exception:
                log.exception("MongoDB health check failed; reconnecting will be attempted")
                mongo_ready = False
        if not mongo_ready and MONGODB_URI:
            try:
                candidate = MongoClient(
                    MONGODB_URI,
                    serverSelectionTimeoutMS=5000,
                    connectTimeoutMS=5000,
                    socketTimeoutMS=8000,
                    waitQueueTimeoutMS=5000,
                )
                candidate.admin.command("ping")
                try:
                    database = candidate.get_default_database()
                except Exception:
                    database = candidate["joinbot"]
                if database is None:
                    database = candidate["joinbot"]
                mongo_client = candidate
                mongo_db = database
                media_bucket = GridFSBucket(database, bucket_name="joinbot_media")
                users_collection = database.users
                mongo_ready = True
                initialize_users_registry()
                log.info("MongoDB connection restored")
            except Exception:
                log.exception("MongoDB reconnect attempt failed")
        time.sleep(30)


threading.Thread(
    target=_mongo_maintenance_loop,
    daemon=True,
    name="joinbot-mongodb-monitor",
).start()


def get_registered_user_ids():
    """Read numerical Telegram user IDs from the single comma-separated id field."""
    if users_collection is None:
        return []
    try:
        record = users_collection.find_one({}, {"id": 1})
        raw_ids = str((record or {}).get("id") or "")
        return [int(part.strip()) for part in raw_ids.split(",") if part.strip().isdigit()]
    except Exception:
        log.exception("Could not read registered user IDs")
        return []


def register_user_id(user_id):
    """Append a Telegram numerical ID to the single comma-separated users.id string."""
    if users_collection is None or not user_id:
        return False
    try:
        numerical_id = str(int(user_id))
        record = users_collection.find_one({}, {"id": 1})
        if record is None:
            users_collection.insert_one({"id": numerical_id})
            return True
        users_collection.update_one(
            {"_id": record["_id"]},
            [{
                "$set": {
                    "id": {
                        "$let": {
                            "vars": {"existing": {"$ifNull": ["$id", ""]}, "new_id": numerical_id},
                            "in": {
                                "$cond": [
                                    {"$in": [
                                        "$$new_id",
                                        {"$cond": [
                                            {"$eq": ["$$existing", ""]},
                                            [],
                                            {"$split": ["$$existing", ", "]}
                                        ]}
                                    ]},
                                    "$$existing",
                                    {"$cond": [
                                        {"$eq": ["$$existing", ""]},
                                        "$$new_id",
                                        {"$concat": ["$$existing", ", ", "$$new_id"]}
                                    ]}
                                ]
                            }
                        }
                    }
                }
            }],
        )
        return True
    except Exception:
        log.exception("Could not register user ID")
        return False


def _record_start_activity(user_id):
    """Persist registration and counters after the welcome reply is sent."""
    register_user_id(user_id)
    _stat_inc("starts")


def _broadcast_message(source_chat_id, source_message_id, action_chat_id, source_message, pin=False):
    """Copy the original Telegram message; do not persist broadcast content."""
    if not mongo_ready or users_collection is None:
        return {"delivered": 0, "failed": 0, "total": 0, "error": "The database is temporarily unavailable"}
    delivered = failed = 0
    user_ids = get_registered_user_ids()
    total = len(user_ids)
    for destination_id in user_ids:
        payload = {"chat_id": int(destination_id), "from_chat_id": int(source_chat_id), "message_id": int(source_message_id)}
        # copyMessage does not automatically retain the source inline keyboard;
        # pass it explicitly so URL/callback buttons are delivered with the copy.
        reply_markup = source_message.get("reply_markup")
        if reply_markup:
            payload["reply_markup"] = reply_markup
        result = tg("copyMessage", payload, timeout=35)
        if result.get("ok"):
            delivered += 1
            if pin:
                copied_id = (result.get("result") or {}).get("message_id")
                if copied_id:
                    pinned = tg("pinChatMessage", {"chat_id": int(destination_id), "message_id": int(copied_id), "disable_notification": True}, timeout=10)
                    if not pinned.get("ok"):
                        log.warning("Broadcast pin failed for user_id=%s: %s", destination_id, pinned.get("description"))
            continue
        retry_after = (result.get("parameters") or {}).get("retry_after")
        if retry_after:
            # Respect Telegram's explicit flood-control delay; no periodic background checks.
            time.sleep(min(int(retry_after), 60))
            result = tg("copyMessage", payload, timeout=35)
        if result.get("ok"):
            delivered += 1
            if pin:
                copied_id = (result.get("result") or {}).get("message_id")
                if copied_id:
                    pinned = tg("pinChatMessage", {"chat_id": int(destination_id), "message_id": int(copied_id), "disable_notification": True}, timeout=10)
                    if not pinned.get("ok"):
                        log.warning("Broadcast pin failed for user_id=%s: %s", destination_id, pinned.get("description"))
        else:
            failed += 1
            log.warning("Broadcast copy failed for user_id=%s: %s", destination_id, result.get("description"))
    return {"delivered": delivered, "failed": failed, "total": total}


def _run_broadcast_in_background(source_chat_id, source_message_id, admin_chat_id, source_message, pin=False):
    result = _broadcast_message(source_chat_id, source_message_id, admin_chat_id, source_message, pin=pin)
    if result.get("error"):
        send_text(admin_chat_id, "Broadcast could not start: " + result["error"])
        return
    send_text(
        admin_chat_id,
        "<b>Broadcast completed</b>\n\n"
        "<i>Delivered:</i> <b>{:,}</b>\n"
        "<i>Failed:</i> <b>{:,}</b>\n"
        "<i>Total registered:</i> <b>{:,}</b>".format(
            result["delivered"], result["failed"], result["total"]
        ),
        parse_mode="HTML",
    )


_START_SETTING_KEYS = {"start_caption", "start_media", "start_buttons", "about_enabled", "start_message"}
_start_settings_cache = {"loaded_at": 0.0, "records": {}}


def _invalidate_start_settings_cache():
    _start_settings_cache["loaded_at"] = 0.0
    _start_settings_cache["records"] = {}


def _db_get(key):
    if not mongo_ready:
        return None
    try:
        if key in _START_SETTING_KEYS:
            now = time.monotonic()
            if now - _start_settings_cache["loaded_at"] >= 1.0:
                records = {
                    item["_id"]: item
                    for item in mongo_db.settings.find({"_id": {"$in": sorted(_START_SETTING_KEYS)}})
                }
                _start_settings_cache["records"] = records
                _start_settings_cache["loaded_at"] = now
            return _start_settings_cache["records"].get(key)
        return mongo_db.settings.find_one({"_id": key})
    except Exception:
        log.exception("MongoDB read failed for %s", key)
        return None


def _db_set(key, values):
    if not mongo_ready:
        return False
    try:
        mongo_db.settings.update_one({"_id": key}, {"$set": values}, upsert=True)
        if key in _START_SETTING_KEYS:
            _invalidate_start_settings_cache()
        return True
    except Exception:
        log.exception("MongoDB write failed for %s", key)
        return False


def _replace_settings_document(key, values):
    """Replace the complete saved config so no stale fields survive a new setup."""
    if not mongo_ready or not values:
        return False
    try:
        mongo_db.settings.replace_one({"_id": key}, {"_id": key, **values}, upsert=True)
        if key in _START_SETTING_KEYS:
            _invalidate_start_settings_cache()
        return True
    except Exception:
        log.exception("MongoDB replacement failed for %s", key)
        return False


def get_join_message():
    doc = _db_get("join_message")
    return doc if doc and doc.get("enabled") else None


def _message_metadata_precheck(message):
    content_type = next((k for k in ("photo", "video", "document", "animation", "audio", "voice", "video_note", "sticker") if message.get(k)), "text" if message.get("text") is not None else "other")
    if content_type in ("text", "other"):
        return True
    item = message.get(content_type) or {}
    if content_type == "photo":
        photos = message.get("photo") or []
        item = photos[-1] if photos else {}
    size = item.get("file_size")
    return size is None or int(size) <= MAX_MEDIA_BYTES


def save_join_message_from_admin(message):
    values = _message_metadata(message)
    if not mongo_ready or not values:
        return False
    values["enabled"] = True
    try:
        mongo_db.settings.replace_one({"_id": "join_message"}, {"_id": "join_message", **values}, upsert=True)
        return True
    except Exception:
        log.exception("MongoDB join-message replacement failed")
        return False


def clear_join_message():
    if not mongo_ready:
        return False
    try:
        result = mongo_db.settings.delete_one({"_id": "join_message"})
        return True
    except Exception:
        log.exception("MongoDB join-message delete failed")
        return False


def _bot_mention():
    # Prefer the bot's Render Variables so mention generation is immediate.
    import html
    name = str(os.environ.get("BOT_DISPLAY_NAME", "")).strip()
    username = str(os.environ.get("BOT_USERNAME", "")).strip().lstrip("@")
    if name and username:
        return f'<a href="https://t.me/{html.escape(username)}">{html.escape(name)}</a>'
    now = time.monotonic()
    with _bot_mention_cache_lock:
        if _bot_mention_cache["value"] and now < _bot_mention_cache["expires_at"]:
            return _bot_mention_cache["value"]
    # Fallback only if the Render Variables are not set; cache the result.
    result = tg("getMe", timeout=5)
    bot = (result.get("result") or {}) if result.get("ok") else {}
    name = str(bot.get("first_name") or bot.get("username") or name or "JoinBot")
    username = str(bot.get("username") or username or "")
    value = f'<a href="https://t.me/{html.escape(username)}">{html.escape(name)}</a>' if username else html.escape(name)
    if result.get("ok"):
        with _bot_mention_cache_lock:
            _bot_mention_cache["value"] = value
            _bot_mention_cache["expires_at"] = time.monotonic() + 3600
    return value


def _user_mention(user):
    import html
    uid = int(user.get("id") or 0)
    name = " ".join(x for x in (str(user.get("first_name") or "").strip(), str(user.get("last_name") or "").strip()) if x) or "there"
    return f'<a href="tg://user?id={uid}">{html.escape(name)}</a>' if uid else html.escape(name)


def _utf16_len(value):
    return len(str(value).encode("utf-16-le")) // 2


def _replace_vars_with_entities(template, entities, user, chat=None):
    """Substitute variables while preserving Telegram formatting entities and adding clickable links."""
    import html
    text = str(template or "")
    chat = chat or {}
    first = str(user.get("first_name") or "").strip()
    last = str(user.get("last_name") or "").strip()
    user_name = " ".join(part for part in (first, last) if part).strip() or "there"
    user_id = int(user.get("id") or 0)
    bot_name = str(os.environ.get("BOT_DISPLAY_NAME", "")).strip()
    bot_username = str(os.environ.get("BOT_USERNAME", "")).strip().lstrip("@")
    # Resolve the bot profile once and reuse the one-hour cache for both name variables.
    if not bot_name or not bot_username:
        profile_link = _bot_mention()
        import re
        match = re.search(r'<a href="https://t.me/([^"]+)">([^<]+)</a>', profile_link)
        if match:
            bot_username = bot_username or html.unescape(match.group(1))
            bot_name = bot_name or html.unescape(match.group(2))
    bot_name = bot_name or "JoinBot"
    chat_name = str(chat.get("title") or chat.get("username") or chat.get("first_name") or "this chat")
    replacements = {
        "{user_name}": (user_name, None),
        "{mention}": (user_name, {"type": "text_mention", "user": {"id": user_id, "is_bot": bool(user.get("is_bot")), "first_name": str(user.get("first_name") or user_name), **({"last_name": user["last_name"]} if user.get("last_name") else {}), **({"username": user["username"]} if user.get("username") else {})}} if user_id else None),
        "{chat}": (chat_name, None),
        "{bot_name}": (bot_name, None),
        "{bot_mention}": (bot_name, {"type": "text_link", "url": f"https://t.me/{bot_username}"} if bot_username else None),
    }
    # Work in Python character offsets for safe slicing, then translate to Telegram UTF-16 offsets.
    matches = []
    for token, (value, link_entity) in replacements.items():
        pos = 0
        while True:
            pos = text.find(token, pos)
            if pos < 0:
                break
            matches.append((pos, pos + len(token), token, value, link_entity))
            pos += len(token)
    matches.sort(key=lambda item: item[0])
    if not matches:
        return text, entities or []
    # Ignore overlapping tokens defensively.
    clean = []
    last_end = -1
    for item in matches:
        if item[0] >= last_end:
            clean.append(item)
            last_end = item[1]
    original_entities = [dict(e) for e in (entities or [])]
    # Track formatting entities in character positions, using UTF-16 lengths for Telegram offsets.
    def char_index_from_utf16(value, target):
        count = 0
        for i, ch in enumerate(value):
            if count >= target:
                return i
            count += _utf16_len(ch)
        return len(value)
    converted = []
    for ent in original_entities:
        a = char_index_from_utf16(text, int(ent.get("offset", 0)))
        b = char_index_from_utf16(text, int(ent.get("offset", 0)) + int(ent.get("length", 0)))
        converted.append((a, b, ent))
    pieces = []
    cursor = 0
    added_entities = []
    new_char_pos = 0
    for a, b, token, value, link_entity in clean:
        pieces.append(text[cursor:a])
        new_char_pos += len(text[cursor:a])
        replacement_start = new_char_pos
        pieces.append(value)
        new_char_pos += len(value)
        replacement_end = new_char_pos
        # Keep any existing bold/italic/underline/monospace/etc. entity that covered the token.
        for ea, eb, ent in converted:
            if ea <= a and eb >= b:
                adjusted = dict(ent)
                adjusted["_char_start"] = replacement_start
                adjusted["_char_end"] = replacement_end
                added_entities.append(adjusted)
        if link_entity:
            adjusted_link = dict(link_entity)
            adjusted_link["_char_start"] = replacement_start
            adjusted_link["_char_end"] = replacement_end
            added_entities.append(adjusted_link)
        cursor = b
    pieces.append(text[cursor:])
    new_text = "".join(pieces)
    result_entities = []
    # Map unaffected existing entities through all replacements.
    for ea, eb, ent in converted:
        covered = next((m for m in clean if ea <= m[0] and eb >= m[1]), None)
        if covered:
            continue
        shift_a = sum(len(v) - (b - a) for a, b, _, v, _ in clean if b <= ea)
        shift_b = sum(len(v) - (b - a) for a, b, _, v, _ in clean if b <= eb)
        # If an entity crosses a token boundary, keep its range spanning the replacement.
        a_new = ea + shift_a
        b_new = eb + shift_b
        if any(ea < a and eb > a for a, _, _, _, _ in clean):
            a_new = ea + sum(len(v) - (b - a) for a, b, _, v, _ in clean if b <= ea)
        if b_new > a_new:
            result_entities.append({**ent, "offset": _utf16_len(new_text[:a_new]), "length": _utf16_len(new_text[a_new:b_new])})
    for ent in added_entities:
        a, b = ent.pop("_char_start"), ent.pop("_char_end")
        result_entities.append({**ent, "offset": _utf16_len(new_text[:a]), "length": _utf16_len(new_text[a:b])})
    return new_text, result_entities


def _replace_vars(template, user, chat=None):
    text, _ = _replace_vars_with_entities(template, [], user, chat)
    return text


def _replace_vars_html(template, user, chat=None):
    """Render the three placeholders as HTML links/text while keeping HTML styling."""
    import html
    chat = chat or {}
    first = str(user.get("first_name") or "").strip()
    last = str(user.get("last_name") or "").strip()
    user_name = " ".join(part for part in (first, last) if part).strip() or "there"
    user_id = int(user.get("id") or 0)
    mention = f'<a href="tg://user?id={user_id}">{html.escape(user_name)}</a>' if user_id else html.escape(user_name)
    chat_name = str(chat.get("title") or chat.get("username") or chat.get("first_name") or "this chat")
    profile_link = _bot_mention()
    bot_plain_name = str(os.environ.get("BOT_DISPLAY_NAME", "")).strip()
    if not bot_plain_name:
        import re
        match = re.search(r'<a href="https://t.me/[^"]+">([^<]+)</a>', profile_link)
        bot_plain_name = html.unescape(match.group(1)) if match else "JoinBot"
    return (str(template or "")
            .replace("{user_name}", html.escape(user_name))
            .replace("{mention}", mention)
            .replace("{chat}", html.escape(chat_name))
            .replace("{bot_name}", html.escape(bot_plain_name))
            .replace("{bot_mention}", profile_link))


def _stat_inc(field):
    if not mongo_ready:
        return
    try:
        mongo_db.stats.update_one({"_id": "global"}, {"$inc": {field: 1}, "$set": {"updated_at": datetime.utcnow()}}, upsert=True)
    except Exception:
        log.exception("Could not update stats")


def _download_and_store_media(file_id, content_type):
    """Download Telegram media once and persist the bytes in MongoDB GridFS."""
    if not mongo_ready or not media_bucket or not file_id:
        return None
    try:
        file_info = tg("getFile", {"file_id": file_id})
        if not file_info.get("ok"):
            log.error("Telegram getFile failed while saving message media: %s", file_info.get("description"))
            return None
        file_result = file_info.get("result") or {}
        file_path = file_result.get("file_path")
        if not file_path:
            return None
        reported_size = file_result.get("file_size")
        if reported_size is not None and int(reported_size) > MAX_MEDIA_BYTES:
            log.warning("Refusing %s media larger than 10 MiB (reported=%s bytes)", content_type, reported_size)
            return None
        response = telegram_http.get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{file_path}", timeout=60)
        response.raise_for_status()
        media_bytes = response.content
        if len(media_bytes) > MAX_MEDIA_BYTES:
            log.warning("Refusing %s media larger than 10 MiB (downloaded=%s bytes)", content_type, len(media_bytes))
            return None
        stored_id = media_bucket.upload_from_stream(
            f"joinbot-{content_type}-{os.path.basename(file_path)}",
            media_bytes,
            metadata={"content_type": content_type, "telegram_file_id": file_id,
                      "file_size": len(media_bytes), "original_filename": os.path.basename(file_path)},
        )
        return str(stored_id)
    except Exception:
        log.error("Could not store message media in MongoDB (media transfer failed)")
        return None


def _send_stored_media(method, payload, media_id):
    """Upload bytes read from MongoDB GridFS to Telegram; never reuse source-message IDs."""
    if not mongo_ready or not media_bucket:
        return {"ok": False, "description": "MongoDB media storage unavailable"}
    try:
        stream = media_bucket.open_download_stream(ObjectId(media_id))
        try:
            file_bytes = stream.read()
            filename = getattr(stream, "filename", None) or "upload.bin"
        finally:
            stream.close()
        if len(file_bytes) > MAX_MEDIA_BYTES:
            return {"ok": False, "description": "Saved media exceeds the 10 MiB limit"}
        mime = mimetypes.guess_type(filename)[0] or "application/octet-stream"
        media_key = {"sendPhoto":"photo", "sendVideo":"video", "sendDocument":"document",
                     "sendAnimation":"animation", "sendAudio":"audio", "sendVoice":"voice", "sendSticker":"sticker"}.get(method)
        if media_key:
            payload[media_key] = "attach://mediafile"
        data = {}
        files = {"mediafile": (filename, file_bytes, mime)}
        for key, value in payload.items():
            if key == "chat_id":
                data[key] = str(value)
            elif key == "reply_markup":
                import json
                data[key] = json.dumps(value, ensure_ascii=False)
            elif key in ("caption_entities", "entities"):
                import json
                data[key] = json.dumps(value, ensure_ascii=False)
            elif isinstance(value, (str, int, float, bool)):
                data[key] = str(value).lower() if isinstance(value, bool) else str(value)
            elif value is not None:
                import json
                data[key] = json.dumps(value, ensure_ascii=False)
        response = telegram_http.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}", data=data, files=files, timeout=90)
        result = response.json()
        if not result.get("ok"):
            log.error("Telegram %s failed for stored media: %s", method, result.get("description"))
        return result
    except Exception as exc:
        log.error("Could not send MongoDB-stored media (media transfer failed)")
        return {"ok": False, "description": "Media transfer failed"}


def _copy_saved_message(doc, destination_chat_id, user, chat=None, override_text=None, override_parse_mode=None):
    """Recreate the saved message from MongoDB content and media bytes."""
    content_type = doc.get("content_type") or "text"
    markup = doc.get("reply_markup")
    text = doc.get("text")
    caption = doc.get("caption")
    if override_text is not None:
        if content_type == "text":
            text = override_text
        else:
            caption = override_text
    template = text if text is not None else caption
    has_vars = any(token in str(template or "") for token in ("{user_name}", "{mention}", "{chat}", "{bot_name}", "{bot_mention}"))
    payload = {"chat_id": int(destination_chat_id)}
    if content_type == "text":
        source_text = text or ""
        if override_text is not None and override_parse_mode:
            payload["text"] = source_text
            payload["parse_mode"] = override_parse_mode
        elif has_vars:
            payload["text"], payload["entities"] = _replace_vars_with_entities(source_text, doc.get("entities"), user, chat)
        else:
            payload["text"] = source_text
            if doc.get("entities"):
                payload["entities"] = doc["entities"]
        payload["disable_web_page_preview"] = True
        if markup:
            payload["reply_markup"] = markup
        return tg("sendMessage", payload)

    media_id = doc.get("mongo_media_id")
    original_file_id = doc.get("telegram_file_id")
    if not media_id and not original_file_id:
        return {"ok": False, "description": "Message media is not stored"}
    if content_type == "video_note":
        # Reuse Telegram's file_id for a fast send; fall back to GridFS bytes for older configs.
        video_payload = {"chat_id": int(destination_chat_id), "video_note": original_file_id or "attach://mediafile"}
        if markup:
            video_payload["reply_markup"] = markup
        return tg("sendVideoNote", video_payload) if original_file_id else _send_stored_media("sendVideoNote", video_payload, media_id)
    if content_type == "sticker":
        sticker_payload = {"chat_id": int(destination_chat_id), "sticker": original_file_id or "attach://mediafile"}
        if markup:
            sticker_payload["reply_markup"] = markup
        return tg("sendSticker", sticker_payload) if original_file_id else _send_stored_media("sendSticker", sticker_payload, media_id)
    # Reuse Telegram's file_id to avoid downloading and re-uploading media on every /start.
    # This keeps normal photo layout and is much faster; GridFS remains the durable fallback.
    media_key = {"photo":"photo", "video":"video", "document":"document", "animation":"animation", "audio":"audio", "voice":"voice"}.get(content_type)
    method = {"photo":"sendPhoto", "video":"sendVideo", "document":"sendDocument", "animation":"sendAnimation", "audio":"sendAudio", "voice":"sendVoice"}.get(content_type)
    if not media_key or not method:
        return {"ok": False, "description": f"Unsupported saved media type: {content_type}"}
    payload[media_key] = original_file_id if original_file_id else "attach://mediafile"
    if caption is not None:
        if override_text is not None and override_parse_mode:
            payload["caption"] = caption
            payload["parse_mode"] = override_parse_mode
        elif has_vars:
            payload["caption"], payload["caption_entities"] = _replace_vars_with_entities(caption, doc.get("caption_entities"), user, chat)
        else:
            payload["caption"] = caption
            if doc.get("caption_entities"):
                payload["caption_entities"] = doc["caption_entities"]
    if markup:
        payload["reply_markup"] = markup
    return tg(method, payload) if original_file_id else _send_stored_media(method, payload, media_id)

def _message_metadata(message):
    """Save message text/entities/keyboard and store media bytes in MongoDB GridFS."""
    media_fields = ("photo", "video", "document", "animation", "audio", "voice", "video_note", "sticker")
    content_type = next((k for k in media_fields if message.get(k)), "text" if message.get("text") is not None else "other")
    if content_type == "other":
        return None
    metadata = {
        "saved_at": datetime.utcnow(),
        "text": message.get("text"),
        "entities": message.get("entities"),
        "caption": message.get("caption"),
        "caption_entities": message.get("caption_entities"),
        "reply_markup": message.get("reply_markup"),
        "content_type": content_type,
    }
    if content_type != "text":
        if not mongo_ready or not media_bucket:
            return None
        item = message.get(content_type) or {}
        if content_type == "photo":
            photos = message.get("photo") or []
            file_id = photos[-1].get("file_id") if photos else None
        else:
            file_id = item.get("file_id")
        stored_media_id = _download_and_store_media(file_id, content_type)
        if not stored_media_id:
            return None
        metadata["mongo_media_id"] = stored_media_id
        metadata["telegram_file_id"] = file_id
        if content_type == "photo":
            metadata["media_file_unique_id"] = (photos[-1].get("file_unique_id") if photos else None)
        else:
            metadata["media_file_unique_id"] = item.get("file_unique_id")
    return metadata


_SMALL_CAPS_TRANSLATION = str.maketrans({
    "a": "ᴀ", "b": "ʙ", "c": "ᴄ", "d": "ᴅ", "e": "ᴇ", "f": "ꜰ",
    "g": "ɢ", "h": "ʜ", "i": "ɪ", "j": "ᴊ", "k": "ᴋ", "l": "ʟ",
    "m": "ᴍ", "n": "ɴ", "o": "ᴏ", "p": "ᴘ", "q": "ꞯ", "r": "ʀ",
    "s": "ꜱ", "t": "ᴛ", "u": "ᴜ", "v": "ᴠ", "w": "ᴡ", "x": "x",
    "y": "ʏ", "z": "ᴢ",
    "A": "ᴀ", "B": "ʙ", "C": "ᴄ", "D": "ᴅ", "E": "ᴇ", "F": "ꜰ",
    "G": "ɢ", "H": "ʜ", "I": "ɪ", "J": "ᴊ", "K": "ᴋ", "L": "ʟ",
    "M": "ᴍ", "N": "ɴ", "O": "ᴏ", "P": "ᴘ", "Q": "ꞯ", "R": "ʀ",
    "S": "ꜱ", "T": "ᴛ", "U": "ᴜ", "V": "ᴠ", "W": "ᴡ", "X": "x",
    "Y": "ʏ", "Z": "ᴢ",
})


def _small_caps(value):
    return str(value or "").translate(_SMALL_CAPS_TRANSLATION)


def _start_caption_record():
    saved = _db_get("start_caption")
    if saved is not None or legacy_start_migration_checked:
        return saved
    legacy = _db_get("start_message")
    if not legacy:
        return None
    if legacy.get("content_type") == "text":
        return {"text": legacy.get("text"), "entities": legacy.get("entities") or []}
    if legacy.get("caption") is not None:
        return {"text": legacy.get("caption"), "entities": legacy.get("caption_entities") or []}
    return None


def _start_media_record():
    saved = _db_get("start_media")
    if saved is not None or legacy_start_migration_checked:
        return saved
    legacy = _db_get("start_message")
    return legacy if legacy and legacy.get("content_type") not in (None, "text") else None


def _start_button_records():
    doc = _db_get("start_buttons")
    if doc is not None:
        value = doc.get("buttons") or []
        return value if isinstance(value, list) else []
    if legacy_start_migration_checked:
        return []
    legacy = _db_get("start_message") or {}
    values = []
    for row in (legacy.get("reply_markup") or {}).get("inline_keyboard") or []:
        for button in row:
            if isinstance(button, dict) and button.get("url"):
                values.append({"text": button.get("text") or "Open", "url": button["url"], "enabled": True})
            if len(values) == 4:
                return values
    return values


def _migrate_legacy_start_settings():
    """Move the previous combined Start document into the new independent settings once."""
    global legacy_start_migration_checked
    if legacy_start_migration_checked or not mongo_ready:
        return
    legacy = _db_get("start_message")
    if not legacy:
        legacy_start_migration_checked = True
        return
    try:
        if _db_get("start_caption") is None:
            if legacy.get("content_type") == "text":
                if not _replace_settings_document("start_caption", {
                    "text": legacy.get("text"), "entities": legacy.get("entities") or [],
                }):
                    return
            elif legacy.get("caption") is not None:
                if not _replace_settings_document("start_caption", {
                    "text": legacy.get("caption"), "entities": legacy.get("caption_entities") or [],
                }):
                    return
        if legacy.get("content_type") not in (None, "text") and _db_get("start_media") is None:
            media = dict(legacy)
            media["caption"] = None
            media["caption_entities"] = None
            media["reply_markup"] = None
            if not _replace_settings_document("start_media", media):
                return
        if _db_get("start_buttons") is None:
            urls = []
            for row in (legacy.get("reply_markup") or {}).get("inline_keyboard") or []:
                for button in row:
                    if isinstance(button, dict) and button.get("url"):
                        urls.append({"text": button.get("text") or "Open",
                                     "url": button["url"], "enabled": True})
                    if len(urls) == 4:
                        break
                if len(urls) == 4:
                    break
            if urls and not _replace_settings_document("start_buttons", {"buttons": urls}):
                return
        mongo_db.settings.delete_one({"_id": "start_message"})
        _invalidate_start_settings_cache()
        legacy_start_migration_checked = True
        log.info("Migrated legacy Start configuration into separate caption, media, and button settings")
    except Exception:
        log.exception("Could not migrate legacy Start configuration; keeping the original document")


def _start_prompt_text(kind, slot=None, step=None):
    variables = (
        "\n\n<i><b>Available variables</b>\n"
        "<code>{user_name}</code> — <i>your Telegram display name</i>\n"
        "<code>{mention}</code> — <i>your clickable Telegram mention</i>\n"
        "<code>{bot_name}</code> — <i>the bot's display name</i>\n"
        "<code>{bot_mention}</code> — <i>the bot's clickable profile link</i>"
    )
    if kind == "caption":
        return "<i>Send The New Caption text.</i>" + variables
    if kind == "media":
        return "<i>Only GIFs and images are supported. Send the new start media here.</i>"
    if step == "url":
        return f"<i>Now send the URL for Start Message Button {slot}.</i>"
    return f"<i>Send text for Start Message Button {slot}.</i>"


def _edit_start_setup_prompt(setup, text):
    """Edit the active owner panel in place instead of creating prompt messages."""
    result = tg("editMessageText", {
        "chat_id": int(setup["chat_id"]),
        "message_id": int(setup["message_id"]),
        "text": text,
        "parse_mode": "HTML",
        "reply_markup": {"inline_keyboard": []},
        "disable_web_page_preview": True,
    }, timeout=10)
    error = str((result or {}).get("description") or "").lower()
    if result and "message is not modified" in error:
        return {"ok": True, "description": "Message is not modified"}
    return result


def _clear_start_setup(user_id):
    # Pending input and prompt IDs stay in memory only; no temporary database records.
    setup = start_setup_pending.pop(int(user_id), None)
    if setup and setup.get("prompt_message_id"):
        tg("deleteMessage", {
            "chat_id": int(setup["chat_id"]),
            "message_id": int(setup["prompt_message_id"]),
        }, timeout=8)


def _cancel_start_setup(user_id):
    state = start_setup_pending.get(int(user_id))
    _clear_start_setup(user_id)
    if state:
        _edit_start_panel(state["chat_id"], state["message_id"], "main")


def _delete_user_input(message):
    chat_id, message_id = (message.get("chat") or {}).get("id"), message.get("message_id")
    if chat_id and message_id:
        tg("deleteMessage", {"chat_id": int(chat_id), "message_id": int(message_id)}, timeout=8)


def _save_start_button(slot, value):
    buttons = list(_start_button_records())
    while len(buttons) < 4:
        buttons.append({})
    buttons[slot - 1] = value
    if not any(_start_button_enabled(item) for item in buttons):
        return _delete_start_button_settings()
    return _replace_settings_document("start_buttons", {"buttons": buttons})


def _delete_start_button_settings():
    if not mongo_ready:
        return False
    try:
        mongo_db.settings.delete_one({"_id": "start_buttons"})
        _invalidate_start_settings_cache()
        return True
    except Exception:
        log.exception("Could not remove Start button settings")
        return False


def _remove_gridfs_media(doc):
    media_id = (doc or {}).get("mongo_media_id")
    if media_id and media_bucket:
        try:
            media_bucket.delete(ObjectId(media_id))
        except Exception:
            log.warning("Could not remove replaced Start media from GridFS")


def _join_settings_keyboard():
    return {
        "inline_keyboard": [
            [{"text": "sᴇᴛ ᴊᴏɪɴ ᴍᴇssᴀɢᴇ", "callback_data": "joincfg:set"}],
            [{"text": "ᴘʀᴇᴠɪᴇᴡ ᴊᴏɪɴ ᴍᴇssᴀɢᴇ", "callback_data": "joincfg:preview"}],
            [{"text": "ʀᴇᴍᴏᴠᴇ ᴊᴏɪɴ ᴍᴇssᴀɢᴇ", "callback_data": "joincfg:remove"}],
        ]
    }


def _default_about_text():
    """Render the About copy owned exclusively by about.py."""
    return build_about_text(_bot_mention())


def _with_about_button(reply_markup, callback_data="about:open"):
    """Place stateless About navigation above the two fixed custom-button rows."""
    markup = dict(reply_markup or {})
    rows = [list(row) for row in (markup.get("inline_keyboard") or []) if isinstance(row, list)]
    rows = [[button for button in row if not (
        isinstance(button, dict) and button.get("callback_data") in {"about:open", "about:back"}
    )] for row in rows]
    rows = [row for row in rows if row]
    markup["inline_keyboard"] = [[{"text": "ᴀʙᴏᴜᴛ", "callback_data": callback_data}], *rows]
    return markup


def _about_page_keyboard(callback_data="about:back"):
    """Show only the stateless Back button while an About page is open."""
    return {"inline_keyboard": [[{"text": "ʙᴀᴄᴋ", "callback_data": callback_data}]]}


def _about_enabled():
    global about_enabled_cache
    if about_enabled_cache is not None:
        return about_enabled_cache
    if not mongo_ready:
        return True
    record = _db_get("about_enabled")
    about_enabled_cache = bool(record.get("enabled", True)) if record else True
    return about_enabled_cache


def _start_button_enabled(item):
    return bool(isinstance(item, dict) and item.get("enabled") and item.get("url") and item.get("text"))


def _start_button_keyboard():
    buttons = _start_button_records()
    rows = []
    for base in (0, 2):
        row = []
        for index in range(base, base + 2):
            item = buttons[index] if index < len(buttons) else {}
            if _start_button_enabled(item):
                row.append({"text": str(item.get("text") or ""), "url": str(item.get("url") or "")})
        if row:
            rows.append(row)
    if _about_enabled():
        rows.append([{"text": "ᴀʙᴏᴜᴛ", "callback_data": "about:open"}])
    return {"inline_keyboard": rows}


def _start_settings_keyboard(page="main", back_to_settings=False):
    caption, media, buttons = _start_caption_record(), _start_media_record(), _start_button_records()
    if page == "caption":
        return {"inline_keyboard": [
            [{"text": "ᴇᴅɪᴛ", "callback_data": "startcfg:caption_edit"},
             {"text": "sᴇᴇ", "callback_data": "startcfg:caption_show"}],
            [{"text": "ᴅᴇғᴀᴜʟᴛ", "callback_data": "startcfg:caption_default"}],
            [{"text": "❮❮ ʙᴀᴄᴋ", "callback_data": "startcfg:main"}],
        ]}
    if page == "media":
        return {"inline_keyboard": [
            [{"text": "✚ ᴀᴅᴅ", "callback_data": "startcfg:media_edit"},
             {"text": "ʀᴇᴍᴏᴠᴇ", "callback_data": "startcfg:media_remove"}],
            [{"text": "❮❮ ʙᴀᴄᴋ", "callback_data": "startcfg:main"}],
        ]}
    if page == "buttons":
        rows = []
        for base in (0, 2):
            row = []
            for index in range(base, base + 2):
                item = buttons[index] if index < len(buttons) else {}
                enabled = _start_button_enabled(item)
                state = "ᴏɴ ✅" if enabled else "ᴏғғ ❌"
                row.append({"text": f"{index + 1} {state}", "callback_data": f"startcfg:button:{index + 1}"})
            rows.append(row)
        rows.append([{"text": "❮❮ ʙᴀᴄᴋ", "callback_data": "startcfg:main"}])
        return {"inline_keyboard": rows}
    about_label = "ᴀʙᴏᴜᴛ"
    rows = [
        [{"text": "ᴄᴀᴘᴛɪᴏɴ", "callback_data": "startcfg:caption"},
         {"text": "ᴍᴇᴅɪᴀ", "callback_data": "startcfg:media"}],
        [{"text": "ʙᴜᴛᴛᴏɴs", "callback_data": "startcfg:buttons"},
         {"text": about_label, "callback_data": "startcfg:about_toggle"}],
    ]
    if back_to_settings:
        rows.append([{"text": "❮❮ ʙᴀᴄᴋ", "callback_data": "settings:main"}])
    return {"inline_keyboard": rows}


def _start_panel_text(page="main", notice=None):
    import html
    caption, media, buttons = _start_caption_record(), _start_media_record(), _start_button_records()
    caption_state = "Added ✅" if caption and caption.get("text") is not None else "Default ✨"
    media_state = "Added ✅" if media and media.get("content_type") else "None ❌"
    if page == "caption":
        body = ("<b><u>CAPTION</u></b>\n\n"
                "<i>Customize your bot's start message Caption.</i>")
    elif page == "media":
        body = ("<b><u>MEDIA</u></b>\n\n"
                "<i>Include an image or GIF with your start message.</i>")
    elif page == "buttons":
        states = []
        for index in range(4):
            item = buttons[index] if index < len(buttons) else {}
            state = "ON ✅" if _start_button_enabled(item) else "OFF ❌"
            states.append(f"<i>Button {index + 1}: <b><i>{state}</i></b></i>")
        body = ("<b><u>START BUTTONS</u></b>\n\n"
                "<i>Customize buttons shown with your start message.</i>\n\n" + "\n".join(states))
    else:
        about_state = "Enabled ✅" if _about_enabled() else "Disabled ❌"
        body = ("<b><u>START MESSAGE</u></b>\n\n"
                "<i>Customize your bot's start message using the following options.</i>\n\n"
                f"<i>Caption: <b><i>{caption_state}</i></b></i>\n"
                f"<i>Media: <b><i>{media_state}</i></b></i>\n"
                f"<i>About: <b><i>{about_state}</i></b></i>")
    return (f"<i>{html.escape(notice)}</i>\n\n" if notice else "") + body


def _edit_start_panel(chat_id, message_id, page="main", notice=None):
    return tg("editMessageText", {
        "chat_id": int(chat_id), "message_id": int(message_id),
        "text": _start_panel_text(page, notice), "parse_mode": "HTML",
        "reply_markup": _start_settings_keyboard(page, back_to_settings=(page == "main" and bool(start_back_to_settings))), "disable_web_page_preview": True,
    })


def _start_keyboard_for_edit(callback_data="about:open"):
    """Rebuild the exact current Start keyboard and replace only its final About callback."""
    rows = [list(row) for row in _start_button_keyboard().get("inline_keyboard", [])]
    if rows and rows[-1] and rows[-1][0].get("callback_data") == "about:open":
        rows[-1][0]["callback_data"] = callback_data
    return {"inline_keyboard": rows}


def _start_content_for_edit(user):
    """Recreate the active Start caption/text for stateless About -> Back navigation."""
    caption_doc = _start_caption_record()
    if caption_doc and caption_doc.get("text") is not None:
        raw = caption_doc.get("text") or ""
        value, entities = _replace_vars_with_entities(raw, caption_doc.get("entities"), user, None)
        parse_mode = None
    else:
        value, entities, parse_mode = _replace_vars_html(DEFAULT_START, user), None, "HTML"
    has_media = bool(_start_media_record()) or os.path.isfile(
        os.path.join(os.path.dirname(__file__), "assets", "default_start.jpg")
    )
    return ("caption" if has_media else "text"), value, entities, parse_mode


def _edit_start_message_to_about(message, user):
    """Edit the existing /start message in place; no message state is saved."""
    chat_id = int((message.get("chat") or {}).get("id") or 0)
    message_id = int(message.get("message_id") or 0)
    # Detect the Telegram message type from the message itself. About content
    # About copy always comes from about.py, never from a database record.
    keyboard = _about_page_keyboard()
    if message.get("text") is not None:
        return tg("editMessageText", {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": _default_about_text(),
            "parse_mode": "HTML",
            "reply_markup": keyboard,
            "disable_web_page_preview": True,
        })
    return tg("editMessageCaption", {
        "chat_id": chat_id,
        "message_id": message_id,
        "caption": _default_about_text(),
        "parse_mode": "HTML",
        "reply_markup": keyboard,
    })


def _edit_start_message_back(message, user):
    """Restore the original Start text/caption and About button in the same message."""
    chat_id = int((message.get("chat") or {}).get("id") or 0)
    message_id = int(message.get("message_id") or 0)
    content_field, original_text, entities, parse_mode = _start_content_for_edit(user)
    keyboard = _start_keyboard_for_edit()
    if content_field == "text":
        payload = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": original_text,
            "reply_markup": keyboard,
            "disable_web_page_preview": True,
        }
        if entities:
            payload["entities"] = entities
        elif parse_mode:
            payload["parse_mode"] = parse_mode
        return tg("editMessageText", payload)

    payload = {
        "chat_id": chat_id,
        "message_id": message_id,
        "caption": original_text,
        "reply_markup": keyboard,
    }
    if entities:
        payload["caption_entities"] = entities
    elif parse_mode:
        payload["parse_mode"] = parse_mode
    return tg("editMessageCaption", payload)


def _send_saved_start(chat_id, user):
    """Send the active caption/media configuration and the four fixed URL button slots."""
    _migrate_legacy_start_settings()
    caption_doc, media_doc = _start_caption_record(), _start_media_record()
    keyboard = _start_user_keyboard()
    if caption_doc and caption_doc.get("text") is not None:
        caption, entities = _replace_vars_with_entities(
            caption_doc.get("text") or "", caption_doc.get("entities") or [], user, None
        )
        parse_mode = None
    else:
        caption, entities, parse_mode = _replace_vars_html(DEFAULT_START, user), None, "HTML"

    if media_doc and media_doc.get("content_type"):
        configured = dict(media_doc)
        configured.update({"reply_markup": keyboard, "caption": caption, "caption_entities": entities, "text": None})
        if parse_mode:
            configured["caption_entities"] = None
            configured["caption_parse_mode"] = parse_mode
        result = _copy_saved_message(configured, chat_id, user, override_text=caption,
                                     override_parse_mode=parse_mode)
        return result

    image_path = os.path.join(os.path.dirname(__file__), "assets", "default_start.jpg")
    if os.path.isfile(image_path):
        try:
            data = {"chat_id": str(int(chat_id)), "caption": caption,
                    "reply_markup": __import__("json").dumps(keyboard, ensure_ascii=False)}
            if parse_mode:
                data["parse_mode"] = parse_mode
            elif entities:
                data["caption_entities"] = __import__("json").dumps(entities, ensure_ascii=False)
            with open(image_path, "rb") as photo:
                response = telegram_http.post(
                    f"https://api.telegram.org/bot{BOT_TOKEN}/sendPhoto", data=data,
                    files={"photo": ("default_start.jpg", photo, "image/jpeg")}, timeout=25,
                )
            result = response.json()
            if result.get("ok"):
                return result
            log.error("Default Start image send failed: %s", result.get("description"))
        except Exception:
            log.error("Default Start image send failed; falling back to text")
    if parse_mode:
        return send_text(chat_id, caption, parse_mode="HTML", disable_web_page_preview=True, reply_markup=keyboard)
    return tg("sendMessage", {"chat_id": int(chat_id), "text": caption, "entities": entities or [],
                              "disable_web_page_preview": True, "reply_markup": keyboard})


def _start_user_keyboard():
    return _start_button_keyboard()


def send_text(chat_id, text, **kwargs):
    # Keep all unformatted bot prompts consistently italic without altering
    # messages that already use Telegram HTML or formatting entities.
    if "parse_mode" not in kwargs and not kwargs.get("entities"):
        import html
        plain = str(text or "")
        lowered = plain.lower()
        is_success = any(word in lowered for word in ("successfully", " successfully", "saved", "restored", "updated", "removed", "added", "enabled", "disabled"))
        if is_success and not any(mark in plain for mark in ("✨", "✅", "🎉")) and not any(word in lowered for word in ("could not", "failed", "error", "unavailable")):
            plain = "✨ " + plain
        text = "<i>" + html.escape(plain) + "</i>"
        kwargs["parse_mode"] = "HTML"
    payload = {"chat_id": int(chat_id), "text": text}
    payload.update(kwargs)
    return tg("sendMessage", payload)


def is_global_admin(user_id):
    return int(user_id or 0) in ADMIN_IDS


def _send_owner_commands_panel(chat_id, user_id):
    """Send the fresh command panel first, then clean up the previous panel."""
    previous_message_id = owner_commands_panels.get(int(user_id))
    panel_text = (
        "<i>✦ <b>ᴏᴡɴᴇʀ ᴄᴏᴍᴍᴀɴᴅs</b>\n\n"
        "<b>/start</b> — Start the Adventure ✨\n"
        "<b>/settings</b> — Open bot settings\n"
        "<b>/setstart</b> — Configure the Start message\n"
        "<b>/default</b> — Restore built-in Start defaults\n"
        "<b>/joinmessage</b> — Configure the approval message\n"
        "<b>/empty</b> — Remove the saved approval message\n"
        "<b>/broadcast</b> — Copy a message to registered users\n"
        "<b>/pbroadcast</b> — Broadcast and pin a message in user chats\n"
        "<b>/stats</b> — View bot statistics\n"
        "<b>/cancel</b> — Cancel the active setup\n"
        "<b>/commands</b> — Refresh this command panel</i>"
    )
    result = send_text(chat_id, panel_text, parse_mode="HTML", disable_web_page_preview=True)
    sent = (result or {}).get("result") or {}
    if result and result.get("ok") and sent.get("message_id"):
        owner_commands_panels[int(user_id)] = int(sent["message_id"])
        if previous_message_id and int(previous_message_id) != int(sent["message_id"]):
            tg("deleteMessage", {"chat_id": int(chat_id), "message_id": int(previous_message_id)}, timeout=8)
    # Keep the previous panel reference if sending the fresh panel fails.
    return result


def _cancel_broadcast_wait(user_id, chat_id=None, notify=False):
    user_id = int(user_id)
    broadcast_pending.discard(user_id)
    timer = broadcast_timers.pop(user_id, None)
    if timer:
        timer.cancel()
    prompt_id = broadcast_prompts.pop(user_id, None)
    if prompt_id and chat_id:
        tg("deleteMessage", {"chat_id": int(chat_id), "message_id": int(prompt_id)}, timeout=8)
    broadcast_modes.pop(user_id, None)
    if notify and chat_id:
        send_text(chat_id, "<i>✨ Broadcast cancelled because no message was received within 30 seconds.</i>", parse_mode="HTML")


def _broadcast_wait_expired(user_id, chat_id):
    if user_id in broadcast_pending:
        _cancel_broadcast_wait(user_id, chat_id=chat_id, notify=True)


def _clear_settings_prompt(user_id, chat_id=None):
    user_id = int(user_id)
    prompt_id = settings_prompts.pop(user_id, None)
    with joinmessage_lock:
        joinmessage_pending.discard(user_id)
    if prompt_id and chat_id:
        tg("deleteMessage", {"chat_id": int(chat_id), "message_id": int(prompt_id)}, timeout=8)


def _settings_keyboard(page="main", back_to_settings=True):
    if page == "join":
        rows = [
            [{"text": "sᴇᴛ ᴊᴏɪɴ ᴍᴇssᴀɢᴇ", "callback_data": "settings:join_set"}],
            [{"text": "ᴘʀᴇᴠɪᴇᴡ", "callback_data": "settings:join_preview"}],
        ]
        if get_join_message():
            rows[1].append({"text": "ʀᴇᴍᴏᴠᴇ", "callback_data": "settings:join_remove"})
        if back_to_settings:
            rows.append([{"text": "❮❮ ʙᴀᴄᴋ", "callback_data": "settings:main"}])
        return {"inline_keyboard": rows}
    return {"inline_keyboard": [\n        [{"text": "sᴛᴀʀᴛ", "callback_data": "settings:start"}],\n        [{"text": "ᴊᴏɪɴ ᴍᴇssᴀɢᴇ", "callback_data": "settings:join"}],\n    ]}


def _settings_page_text(page="main"):
    mention = _bot_mention()
    if page == "join":
        state = "Enabled ✅" if get_join_message() else "Not Set ❌"
        return ("<b><u>JOIN MESSAGE</u></b>\n\n"
                f"<i>Status: <b>{state}</b></i>\n\n"
                "<i>Manage the message delivered after a join request is approved.</i>")
    return ("<b><u>SETTINGS</u></b>\n\n"
            f"<i>✰ Name: {mention}</i>\n\n"
            "<i>Access/Manage Bot using the following options below.</i>")


def _show_settings_panel(chat_id, user_id, page="main", direct=False):
    user_id = int(user_id)
    # Button navigation edits the existing panel; command invocation (direct)
    # sends a fresh panel before retiring the old one.
    message_id = None if direct else (settings_panels.get(user_id) or start_settings_panels.get(user_id))
    if message_id:
        result = tg("editMessageText", {"chat_id": int(chat_id), "message_id": int(message_id),
            "text": _settings_page_text(page), "parse_mode": "HTML",
            "reply_markup": _settings_keyboard(page, back_to_settings=(page != "join" or not direct or bool(join_back_to_settings))), "disable_web_page_preview": True}, timeout=10)
        error = str((result or {}).get("description") or "").lower()
        if result and (result.get("ok") or "message is not modified" in error):
            return result
        settings_panels.pop(user_id, None)
        start_settings_panels.pop(user_id, None)
    result = send_text(chat_id, _settings_page_text(page), parse_mode="HTML",
        reply_markup=_settings_keyboard(page, back_to_settings=(page != "join" or not direct or bool(join_back_to_settings))), disable_web_page_preview=True)
    sent = (result or {}).get("result") or {}
    if result and result.get("ok") and sent.get("message_id"):
        fresh_id = int(sent["message_id"])
        previous_id = settings_panels.get(user_id) or start_settings_panels.get(user_id)
        settings_panels[user_id] = fresh_id
        start_settings_panels[user_id] = fresh_id
        if direct and previous_id and previous_id != fresh_id:
            tg("deleteMessage", {"chat_id": int(chat_id), "message_id": int(previous_id)}, timeout=8)
    return result


def _cleanup_previous_owner_panels(user_id, chat_id, fresh_commands_id):
    """Remove only bot-owned panels after the fresh /commands panel is visible."""
    user_id = int(user_id)
    for panel_map in (settings_panels, start_settings_panels):
        old_message_id = panel_map.pop(user_id, None)
        if old_message_id and int(old_message_id) != int(fresh_commands_id):
            tg("deleteMessage", {
                "chat_id": int(chat_id),
                "message_id": int(old_message_id),
            }, timeout=8)


def _cancel_owner_work(user_id, chat_id):
    _cancel_broadcast_wait(user_id, chat_id=chat_id)
    _clear_settings_prompt(user_id, chat_id=chat_id)
    _clear_start_setup(user_id)
    with startmessage_lock:
        startmessage_pending.discard(user_id)
    with joinmessage_lock:
        joinmessage_pending.discard(user_id)


def handle_admin_message(message):
    chat = message.get("chat") or {}
    user = message.get("from") or {}
    user_id = int(user.get("id") or 0)
    chat_id = int(chat.get("id") or 0)
    if chat.get("type") != "private":
        return
    text = str(message.get("text") or "").strip()
    command = text.split(maxsplit=1)[0].split("@", 1)[0].lower() if text else ""

    if command == "/start":
        if is_global_admin(user_id):
            _cancel_owner_work(user_id, chat_id)
        start_result = _send_saved_start(chat_id, user)
        if not start_result or not start_result.get("ok"):
            log.error(
                "Start reply failed for private chat: error_code=%s description=%s",
                (start_result or {}).get("error_code"),
                str((start_result or {}).get("description") or "No Telegram API result").replace(BOT_TOKEN, "[REDACTED]"),
            )
        elif is_global_admin(user_id):
            _delete_user_input(message)
        threading.Thread(
            target=_record_start_activity,
            args=(user_id,),
            daemon=True,
            name=f"start-record-{user_id}",
        ).start()
        return
    if not is_global_admin(user_id):
        return
    # Owner command handling is branch-local: publish the new UI before cleanup.\n    if command == "/commands":
        # Always publish the fresh panel first. Do not clean anything if Telegram
        # could not deliver it, so the owner never loses the only working panel.
        panel_result = _send_owner_commands_panel(chat_id, user_id)
        if panel_result and panel_result.get("ok"):
            fresh_id = int(((panel_result.get("result") or {}).get("message_id") or 0))
            _cancel_owner_work(user_id, chat_id)
            if fresh_id:
                _cleanup_previous_owner_panels(user_id, chat_id, fresh_id)
            with startmessage_lock:
                startmessage_pending.discard(user_id)
            with joinmessage_lock:
                joinmessage_pending.discard(user_id)
            broadcast_pending.discard(user_id)
            _delete_user_input(message)
        return
    if command == "/settings":
        result = _show_settings_panel(chat_id, user_id, "main", direct=True)
        if result and result.get("ok"):
            _clear_settings_prompt(user_id, chat_id=chat_id)
            _cancel_start_setup(user_id)
            with startmessage_lock:
                startmessage_pending.discard(user_id)
            with joinmessage_lock:
                joinmessage_pending.discard(user_id)
            _cancel_broadcast_wait(user_id, chat_id=chat_id)
            _delete_user_input(message)
        return
    if command == "/setstart":
        start_back_to_settings.discard(user_id)
        _migrate_legacy_start_settings()
        sent_panel = send_text(chat_id, _start_panel_text("main"), parse_mode="HTML",
                                reply_markup=_start_settings_keyboard("main"), disable_web_page_preview=True)
        sent_message = (sent_panel or {}).get("result") or {}
        if sent_panel and sent_panel.get("ok") and sent_message.get("message_id"):
            fresh_id = int(sent_message["message_id"])
            previous_id = start_settings_panels.get(int(user_id)) or settings_panels.get(int(user_id))
            start_settings_panels[int(user_id)] = fresh_id
            settings_panels[int(user_id)] = fresh_id
            # Fresh panel is visible; now clear previous prompts, setup state and panel.
            _clear_settings_prompt(user_id, chat_id=chat_id)
            _cancel_start_setup(user_id)
            _cancel_broadcast_wait(user_id, chat_id=chat_id)
            with startmessage_lock:
                startmessage_pending.discard(user_id)
            with joinmessage_lock:
                joinmessage_pending.discard(user_id)
            if previous_id and previous_id != fresh_id:
                tg("deleteMessage", {"chat_id": int(chat_id), "message_id": int(previous_id)}, timeout=8)
            _delete_user_input(message)
        return
    if command == "/default":
        _cancel_start_setup(user_id)
        with startmessage_lock:
            startmessage_pending.discard(user_id)
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        broadcast_pending.discard(user_id)
        if not mongo_ready:
            send_text(chat_id, "<i>The database is temporarily unavailable. Please try again later.</i>", parse_mode="HTML")
            return
        try:
            _migrate_legacy_start_settings()
            _remove_gridfs_media(_start_media_record())
            mongo_db.settings.delete_many({"_id": {"$in": ["start_message", "start_caption", "start_media", "start_buttons"]}})
            _invalidate_start_settings_cache()
            send_text(chat_id, "<i>✨ Built-in default /start message is now active.</i>", parse_mode="HTML")
        except Exception:
            log.exception("Could not restore default /start message")
            send_text(chat_id, "❌ Could not restore the default. Please check MongoDB.")
        return
    if command == "/stats":
        stats = mongo_db.stats.find_one({"_id": "global"}) if mongo_ready else {}
        uptime = max(0, int(time.time() - started_at))
        hours, rem = divmod(uptime, 3600)
        mins = rem // 60
        user_count = len(get_registered_user_ids()) if users_collection is not None else 0
        lines = [
            "✦ <b><i>JOINBOT • LIVE STATISTICS</i></b>",
            "",
            f"🗄️ <i>Database</i>  <b>{'🟢 Connected' if mongo_ready else '🔴 Unavailable'}</b>",
            f"👥 <i>Registered users</i>  <b>{user_count:,}</b>",
            "",
            f"📥 <i>Join requests</i>  <b>{(stats or {}).get('requests', 0):,}</b>",
            f"✅ <i>Successfully approved</i>  <b>{(stats or {}).get('approved', 0):,}</b>",
            f"⚠️ <i>Failed approvals</i>  <b>{(stats or {}).get('failed', 0):,}</b>",
            f"✉️ <i>Start commands</i>  <b>{(stats or {}).get('starts', 0):,}</b>",
            "",
            f"⏱ <i>Process uptime</i>  <b>{hours}h {mins}m</b>",
        ]
        send_text(chat_id, "\n".join(lines), parse_mode="HTML")
        return
    if command == "/joinmessage":
        join_back_to_settings.discard(user_id)
        result = _show_settings_panel(chat_id, user_id, "join", direct=True)
        if result and result.get("ok"):
            _clear_settings_prompt(user_id, chat_id=chat_id)
            _cancel_start_setup(user_id)
            with startmessage_lock:
                startmessage_pending.discard(user_id)
            _cancel_broadcast_wait(user_id, chat_id=chat_id)
            _delete_user_input(message)
        return
    if command == "/cancel":
        setup = start_setup_pending.get(user_id)
        _clear_start_setup(user_id)
        if setup:
            _edit_start_panel(setup["chat_id"], setup["message_id"], "main")
            _delete_user_input(message)
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        with startmessage_lock:
            startmessage_pending.discard(user_id)
        _cancel_broadcast_wait(user_id, chat_id=chat_id)
        if not setup:
            send_text(chat_id, "<i>Cancelled. No changes were made.</i>", parse_mode="HTML")
        return
    if command == "/empty":
        _cancel_start_setup(user_id)
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        with startmessage_lock:
            startmessage_pending.discard(user_id)
        broadcast_pending.discard(user_id)
        if clear_join_message():
            send_text(chat_id, "The saved join message has been disabled.")
        else:
            send_text(chat_id, "Could not remove the saved Join Message. Please try again later.")
        return
    if command in ("/broadcast", "/pbroadcast"):
        pin_mode = command == "/pbroadcast"
        broadcast_pending.add(user_id)
        broadcast_modes[user_id] = pin_mode
        prompt = send_text(chat_id,
            "<i>Send the message to broadcast to all registered users. "
            + ("It will also be pinned in each user's chat. " if pin_mode else "")
            + "Formatting, media and inline buttons will be preserved. Reply within 30 seconds or send /cancel.</i>",
            parse_mode="HTML")
        prompt_message = (prompt or {}).get("result") or {}
        if prompt and prompt.get("ok") and prompt_message.get("message_id"):
            broadcast_prompts[user_id] = int(prompt_message["message_id"])
        timer = threading.Timer(30.0, _broadcast_wait_expired, args=(user_id, chat_id))
        timer.daemon = True
        broadcast_timers[user_id] = timer
        timer.start()
        _delete_user_input(message)
        return

    if user_id in broadcast_pending:
        pin_mode = bool(broadcast_modes.get(user_id))
        _cancel_broadcast_wait(user_id, chat_id=chat_id)
        if message.get("message_id") and not message.get("from", {}).get("is_bot"):
            send_text(chat_id, "<i>Broadcast started. I will send you the delivery report when it finishes.</i>", parse_mode="HTML")
            threading.Thread(target=_run_broadcast_in_background,
                args=(chat_id, message["message_id"], chat_id, message, pin_mode),
                daemon=True, name=f"joinbot-broadcast-{user_id}").start()
            _delete_user_input(message)
        else:
            _delete_user_input(message)
            send_text(chat_id, "<i>Please send a message to broadcast, or use /cancel.</i>", parse_mode="HTML")
        return

    setup = start_setup_pending.get(user_id)
    if setup:
        kind = setup.get("kind")
        if kind == "caption":
            if message.get("text") is None:
                _delete_user_input(message)
                _edit_start_setup_prompt(setup, "<i>Please send the caption as a text message.</i>" + _start_prompt_text("caption"))
                return
            if _utf16_len(message.get("text", "")) > 1024:
                _delete_user_input(message)
                _edit_start_setup_prompt(setup, "<i>The caption exceeds Telegram's 1,024-character media limit. Please try again.</i>" + _start_prompt_text("caption"))
                return
            if _replace_settings_document("start_caption", {
                "text": message.get("text", ""), "entities": message.get("entities") or [],
            }):
                _delete_user_input(message)
                _clear_start_setup(user_id)
                _edit_start_panel(setup["chat_id"], setup["message_id"], "caption")
                send_text(chat_id, "<i>✨ Successfully Updated New Start Message Caption.</i>", parse_mode="HTML")
            else:
                _delete_user_input(message)
                _edit_start_setup_prompt(setup, "<i>Could not save the caption. Please try again.</i>" + _start_prompt_text("caption"))
            return
        if kind == "media":
            document = message.get("document") or {}
            document_name = str(document.get("file_name") or "").lower()
            is_gif_document = (
                str(document.get("mime_type") or "").lower() == "image/gif"
                or document_name.endswith(".gif")
            )
            supported_media = bool(message.get("photo") or message.get("animation") or is_gif_document)
            if not supported_media:
                _delete_user_input(message)
                _edit_start_setup_prompt(setup, "<i>Only GIFs and images are supported. Send the new start media here.</i>")
                return
            if not _message_metadata_precheck(message):
                _delete_user_input(message)
                _edit_start_setup_prompt(setup, "<i>Media must be 10 MiB or smaller. Please try again.</i>")
                return
            metadata = _message_metadata(message)
            if not metadata or metadata.get("content_type") == "text":
                _delete_user_input(message)
                _edit_start_setup_prompt(setup, "<i>Could not save this media. Please try another file.</i>")
                return
            metadata["caption"] = None
            metadata["caption_entities"] = None
            previous = _start_media_record()
            if _replace_settings_document("start_media", metadata):
                _remove_gridfs_media(previous)
                _delete_user_input(message)
                _clear_start_setup(user_id)
                _edit_start_panel(setup["chat_id"], setup["message_id"], "media")
                send_text(chat_id, "<i>✨ Start Message media added successfully.</i>", parse_mode="HTML")
            else:
                _remove_gridfs_media(metadata)
                _delete_user_input(message)
                _edit_start_setup_prompt(setup, "<i>Could not save the media. Please try again.</i>")
            return
        if kind == "button" and setup.get("step") == "text":
            value = str(message.get("text") or "").strip()
            if not value or _utf16_len(value) > 64:
                _delete_user_input(message)
                _edit_start_setup_prompt(setup, f"<i>Button text must contain 1–64 characters. Send the text for Button {setup['slot']} again.</i>")
                return
            slot = int(setup["slot"])
            setup["step"], setup["button_text"] = "url", value
            _delete_user_input(message)
            _edit_start_setup_prompt(setup, _start_prompt_text("button", slot, "url"))
            return
        if kind == "button" and setup.get("step") == "url":
            from urllib.parse import urlparse
            value = str(message.get("text") or "").strip()
            parsed = urlparse(value)
            if len(value) > 2048 or parsed.scheme not in ("http", "https") or not parsed.netloc or any(ch.isspace() for ch in value):
                _delete_user_input(message)
                _edit_start_setup_prompt(setup, "<i>Please send a valid http:// or https:// URL.</i>" +
                                         _start_prompt_text("button", setup["slot"], "url"))
                return
            slot = int(setup["slot"])
            if _save_start_button(slot, {"text": setup["button_text"], "url": value, "enabled": True}):
                _delete_user_input(message)
                _clear_start_setup(user_id)
                _edit_start_panel(setup["chat_id"], setup["message_id"], "buttons")
                send_text(chat_id, f"<i>✨ Start Message Button {slot} added successfully.</i>", parse_mode="HTML")
            else:
                _delete_user_input(message)
                _edit_start_setup_prompt(setup, "<i>Could not save the button URL. Please try again.</i>" +
                                         _start_prompt_text("button", slot, "url"))
            return

    with startmessage_lock:
        start_pending = user_id in startmessage_pending
    if start_pending:
        if not mongo_ready:
            send_text(chat_id, "The database is temporarily unavailable. Please try again later.")
            _delete_user_input(message)
            return
        if not any(message.get(k) is not None for k in ("text", "photo", "video", "document", "animation", "audio", "voice", "video_note", "sticker")):
            send_text(chat_id, "Please send a text or supported media message. Inline buttons and Telegram formatting will be saved.")
            _delete_user_input(message)
            return
        metadata = _message_metadata(message)
        if message.get("caption") is not None and not metadata:
            send_text(chat_id, "❌ Media save failed. Ensure the file is 10 MiB or smaller, then try again.")
            _delete_user_input(message)
            return
        if metadata and _replace_settings_document("start_message", metadata):
            with startmessage_lock:
                startmessage_pending.discard(user_id)
            _delete_user_input(message)
            send_text(chat_id, "✅ Custom /start message saved.")
        else:
            _delete_user_input(message)
            send_text(chat_id, "❌ Could not save the /start message.")
        return
    with joinmessage_lock:
        pending = user_id in joinmessage_pending
    if not pending:
        return
    send_chat_action(chat_id, _action_for_message(message))
    if not mongo_ready:
        send_text(chat_id, "The database is temporarily unavailable. Please try again later.")
        return
    if not _message_metadata_precheck(message):
        send_text(chat_id, "❌ Media save failed. Ensure the file is 10 MiB or smaller, then try again.")
        return
    saved = save_join_message_from_admin(message)
    _delete_user_input(message)
    if saved:
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        _clear_settings_prompt(user_id, chat_id=chat_id)
        if user_id in settings_panels:
            _show_settings_panel(chat_id, user_id, "join")
        send_text(chat_id, "<i>✨ Join message saved successfully.</i>", parse_mode="HTML")
    else:
        send_text(chat_id, "<i>Could not save the join message. Please try again.</i>", parse_mode="HTML")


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
    """Send the exact saved join-message document through the same formatter as /start."""
    if not saved or not user_chat_id:
        return
    # Use the already-loaded saved document so caption, entities, media and inline
    # keyboard all come from the same configuration snapshot.
    result = _copy_saved_message(saved, user_chat_id, user, chat)
    if not result or not result.get("ok"):
        log.error(
            "Could not deliver saved join message to user_chat_id=%s: %s",
            user_chat_id,
            (result or {}).get("description", "no response"),
        )
    return result


def _finish_join_request(join, user, chat, user_chat_id, approved=True):
    """Record request statistics and deliver the optional welcome message off the polling path."""
    _stat_inc("requests")
    if not approved:
        _stat_inc("failed")
        return
    _stat_inc("approved")
    saved = get_join_message()
    if saved and user_chat_id:
        _send_personalized_join_message(saved, user, chat, user_chat_id)


def handle_join_request(update):
    join = update.get("chat_join_request") or {}
    chat = join.get("chat") or {}
    user = join.get("from") or {}
    chat_id = int(chat.get("id") or 0)
    user_id = int(user.get("id") or 0)
    user_chat_id = int(join.get("user_chat_id") or 0)
    chat_title = str(chat.get("title") or chat.get("username") or chat_id)
    chat_type = str(chat.get("type") or "unknown")
    if not chat_id or not user_id:
        log.error("Received malformed chat_join_request: update_id=%s", update.get("update_id"))
        return

    log.info(
        "Join request received: chat=%s title=%r type=%s user=%s",
        chat_id, chat_title, chat_type, user_id,
    )

    # Approve immediately. Do not let MongoDB counters or optional welcome
    # messages delay this chat or any other chat's pending join requests.
    approved = tg(
        "approveChatJoinRequest",
        {"chat_id": chat_id, "user_id": user_id},
        timeout=15,
    )
    if not approved.get("ok"):
        desc = str(approved.get("description") or "Unknown Telegram API error")
        lowered = desc.lower()
        if "already" in lowered and any(word in lowered for word in ("approve", "request", "participant", "member")):
            log.info(
                "Join request already resolved: chat=%s title=%r user=%s detail=%s",
                chat_id, chat_title, user_id, desc,
            )
            threading.Thread(
                target=_finish_join_request,
                args=(join, user, chat, user_chat_id, True),
                daemon=True,
            ).start()
            return

        log.error(
            "JOIN APPROVAL FAILED: chat=%s title=%r type=%s user=%s "
            "telegram_error=%r. Check that the bot is an administrator in this chat "
            "with the 'Invite Users' / 'Add Members' permission, and that the request is still pending.",
            chat_id, chat_title, chat_type, user_id, desc,
        )
        threading.Thread(
            target=_finish_join_request,
            args=(join, user, chat, user_chat_id, False),
            daemon=True,
        ).start()
        return

    log.info(
        "JOIN REQUEST APPROVED: chat=%s title=%r type=%s user=%s",
        chat_id, chat_title, chat_type, user_id,
    )
    threading.Thread(
        target=_finish_join_request,
        args=(join, user, chat, user_chat_id, True),
        daemon=True,
        name=f"join-followup-{chat_id}-{user_id}",
    ).start()



def handle_callback_query(callback):
    data = str(callback.get("data") or "")
    user = callback.get("from") or {}
    user_id = int(user.get("id") or 0)
    message = callback.get("message") or {}
    chat_id = int((message.get("chat") or {}).get("id") or 0)
    message_id = int(message.get("message_id") or 0)
    if (data not in {"about:open", "startcfg:caption_show", "startcfg:caption_default",
                      "startcfg:media_remove", "startcfg:about_toggle"}
            and not data.startswith("startcfg:button:")):
        tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
    if data in {"about:open", "about:back"}:
        if data == "about:open" and not _about_enabled():
            tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                "text": "About is currently disabled.", "show_alert": True})
            return
        if data == "about:open":
            tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
            result = _edit_start_message_to_about(message, user)
        else:
            result = _edit_start_message_back(message, user)
        if not result or not result.get("ok"):
            log.warning("Could not edit Start/About message in place: %s", (result or {}).get("description", "Unknown Telegram API error"))
        return
    if not is_global_admin(user_id):
        return

    if data.startswith("settings:"):
        action = data.split(":", 1)[1]
        if action == "main":
            _clear_settings_prompt(user_id, chat_id=chat_id)
            _show_settings_panel(chat_id, user_id, "main")
        elif action == "join":
            join_back_to_settings.add(user_id)
            _clear_settings_prompt(user_id, chat_id=chat_id)
            _show_settings_panel(chat_id, user_id, "join")
        elif action == "start":
            start_back_to_settings.add(user_id)
            join_back_to_settings.discard(user_id)
            _clear_settings_prompt(user_id, chat_id=chat_id)
            _migrate_legacy_start_settings()
            previous_panel = start_settings_panels.get(user_id) or settings_panels.get(user_id)
            if previous_panel:
                result = _edit_start_panel(chat_id, previous_panel, "main")
                err = str((result or {}).get("description") or "").lower()
                if result and (result.get("ok") or "message is not modified" in err):
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
                    return
            sent = send_text(chat_id, _start_panel_text("main"), parse_mode="HTML",
                reply_markup=_start_settings_keyboard("main"), disable_web_page_preview=True)
            payload = (sent or {}).get("result") or {}
            if sent and sent.get("ok") and payload.get("message_id"):
                start_settings_panels[user_id] = int(payload["message_id"])
                settings_panels[user_id] = int(payload["message_id"])
        elif action == "join_set":
            _clear_settings_prompt(user_id, chat_id=chat_id)
            with startmessage_lock:
                startmessage_pending.discard(user_id)
            with joinmessage_lock:
                joinmessage_pending.add(user_id)
            prompt = send_text(chat_id,
                "<i>Send the text or media post to deliver after a successful approval. Formatting, media and inline buttons are preserved. Variables: <code>{mention}</code>, <code>{chat}</code>, <code>{bot_mention}</code>. Send /cancel to stop.</i>",
                parse_mode="HTML")
            prompt_data = (prompt or {}).get("result") or {}
            if prompt and prompt.get("ok") and prompt_data.get("message_id"):
                settings_prompts[user_id] = int(prompt_data["message_id"])
        elif action == "join_preview":
            saved = get_join_message()
            if saved:
                result = _copy_saved_message(saved, chat_id, user)
                if not result or not result.get("ok"):
                    send_text(chat_id, "<i>Could not preview the saved Join Message.</i>", parse_mode="HTML")
            else:
                send_text(chat_id, "<i>No Join Message is currently saved.</i>", parse_mode="HTML")
        elif action == "join_remove":
            with joinmessage_lock:
                joinmessage_pending.discard(user_id)
            if clear_join_message():
                _show_settings_panel(chat_id, user_id, "join")
                send_text(chat_id, "<i>✨ Saved Join Message removed.</i>", parse_mode="HTML")
            else:
                send_text(chat_id, "<i>Could not remove the Join Message. Check the database connection.</i>", parse_mode="HTML")
        tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
        return

    if data.startswith("startcfg:"):
        action = data.split(":", 1)[1]
        if action in ("main", "caption", "media", "buttons"):
            _clear_start_setup(user_id)
            _edit_start_panel(chat_id, message_id, action)
        elif action == "about_toggle":
            enabled = not _about_enabled()
            if _db_set("about_enabled", {"enabled": enabled}):
                global about_enabled_cache
                about_enabled_cache = enabled
                _edit_start_panel(chat_id, message_id, "main")
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
            else:
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                    "text": "Could not update About availability.", "show_alert": True})
        elif action == "caption_edit":
            start_setup_pending[user_id] = {"kind": "caption", "chat_id": chat_id, "message_id": message_id}
            _edit_start_setup_prompt(start_setup_pending[user_id], _start_prompt_text("caption"))
        elif action == "caption_show":
            import html
            import re
            caption_record = _start_caption_record() or {}
            current = caption_record.get("text")
            if current is None:
                current = _replace_vars_html(DEFAULT_START, user)
            else:
                current, _ = _replace_vars_with_entities(current, caption_record.get("entities") or [], user, None)
            visible = html.unescape(re.sub(r"</?[^>]+>", "", str(current)))
            if _utf16_len(visible) > 200:
                visible = visible[:197]
                while _utf16_len(visible) > 197:
                    visible = visible[:-1]
                visible += "..."
            tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                "text": visible or "The caption is empty.", "show_alert": True})
        elif action == "caption_default":
            if mongo_ready:
                try:
                    mongo_db.settings.delete_one({"_id": "start_caption"})
                    _invalidate_start_settings_cache()
                    _edit_start_panel(chat_id, message_id, "caption")
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                        "text": "✨ Successfully Restored to default.", "show_alert": True})
                except Exception:
                    log.exception("Could not restore the default Start caption")
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                        "text": "Could not restore the default caption.", "show_alert": True})
            else:
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                    "text": "Could not restore the default caption. Database unavailable.", "show_alert": True})
        elif action == "media_edit":
            start_setup_pending[user_id] = {"kind": "media", "chat_id": chat_id, "message_id": message_id}
            _edit_start_setup_prompt(start_setup_pending[user_id], _start_prompt_text("media"))
        elif action == "media_remove":
            old_media = _start_media_record()
            if mongo_ready:
                try:
                    mongo_db.settings.delete_one({"_id": "start_media"})
                    _invalidate_start_settings_cache()
                    _remove_gridfs_media(old_media)
                    _clear_start_setup(user_id)
                    _edit_start_panel(chat_id, message_id, "media")
                    send_text(chat_id, "<i>✨ Successfully removed your bot start poster.</i>", parse_mode="HTML")
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
                except Exception:
                    log.exception("Could not remove custom Start media")
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                        "text": "Could not remove the media. Please try again.", "show_alert": True})
            else:
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                    "text": "Could not remove the media. Database unavailable.", "show_alert": True})
        elif action.startswith("button:"):
            slot = int(action.split(":", 1)[1])
            if not 1 <= slot <= 4:
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                    "text": "Invalid button slot.", "show_alert": True})
                return
            buttons = list(_start_button_records())
            while len(buttons) < 4:
                buttons.append({})
            current = buttons[slot - 1] if isinstance(buttons[slot - 1], dict) else {}
            if _start_button_enabled(current):
                buttons[slot - 1] = {}
                if any(_start_button_enabled(item) for item in buttons):
                    saved = _replace_settings_document("start_buttons", {"buttons": buttons})
                else:
                    saved = _delete_start_button_settings()
                if saved:
                    _clear_start_setup(user_id)
                    _edit_start_panel(chat_id, message_id, "buttons")
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
                else:
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                        "text": "Could not update this button. Please try again.", "show_alert": True})
            else:
                start_setup_pending[user_id] = {"kind": "button", "step": "text", "slot": slot,
                                                "chat_id": chat_id, "message_id": message_id}
                _edit_start_setup_prompt(start_setup_pending[user_id], _start_prompt_text("button", slot, "text"))
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
        return

    if data.startswith("joincfg:"):
        action = data.split(":", 1)[1]
        if action == "open":
            tg("sendMessage", {
                "chat_id": chat_id,
                "text": "<b>JOIN MESSAGE SETTINGS</b>\n\nSet, preview, or remove the post sent after successful join-request approval.",
                "parse_mode": "HTML",
                "reply_markup": _join_settings_keyboard(),
            })
        elif action == "set":
            with startmessage_lock:
                startmessage_pending.discard(user_id)
            broadcast_pending.discard(user_id)
            with joinmessage_lock:
                joinmessage_pending.add(user_id)
            tg("sendMessage", {
                "chat_id": chat_id,
                "text": "Send the text or media post to deliver after a successful approval. Formatting, media, and inline buttons are preserved.\n\nVariables: <code>{mention}</code>, <code>{chat}</code>, <code>{bot_mention}</code>.\n\nSend /cancel to stop.",
                "parse_mode": "HTML",
            })
        elif action == "preview":
            saved = get_join_message()
            if saved:
                result = _copy_saved_message(saved, chat_id, user)
                if not result or not result.get("ok"):
                    send_text(chat_id, "Could not preview the saved Join Message.")
            else:
                send_text(chat_id, "No Join Message is currently saved.")
        elif action == "remove":
            with joinmessage_lock:
                joinmessage_pending.discard(user_id)
            with startmessage_lock:
                startmessage_pending.discard(user_id)
            broadcast_pending.discard(user_id)
            if clear_join_message():
                tg("editMessageText", {
                    "chat_id": chat_id, "message_id": message_id,
                    "text": "Saved Join Message removed.",
                    "reply_markup": _join_settings_keyboard(),
                })
            else:
                send_text(chat_id, "Could not remove the Join Message. Check the MongoDB connection.")
        return


def process_update(update):
    if update.get("callback_query") is not None:
        handle_callback_query(update["callback_query"])
    elif update.get("chat_join_request") is not None:
        handle_join_request(update)
    elif update.get("message"):
        message = update["message"]
        chat = message.get("chat") or {}
        user = message.get("from") or {}
        user_id = int(user.get("id") or 0)
        chat_id = int(chat.get("id") or 0)
        text = str(message.get("text") or "").strip()
        command = text.split(maxsplit=1)[0].split("@", 1)[0].lower() if text else ""
        handle_admin_message(message)


def _process_update_safely(update):
    started = time.monotonic()
    try:
        process_update(update)
    except Exception:
        log.exception("Update processing failed: update_id=%s", update.get("update_id"))
    finally:
        elapsed = time.monotonic() - started
        if elapsed >= 1.0:
            log.warning("Slow update processing: update_id=%s elapsed=%.2fs", update.get("update_id"), elapsed)


poller_state = {"alive": False, "last_success": None, "last_error": None}


def poll_loop():
    global offset
    log.info("JoinBot polling loop starting (single Render service; no MongoDB polling lease)")
    poller_state["alive"] = True
    webhook = tg("deleteWebhook", {"drop_pending_updates": False})
    if not webhook.get("ok"):
        log.warning("Could not clear existing webhook before polling: %s", webhook)
    while True:
        try:
            result = tg("getUpdates", {
                "offset": offset,
                "timeout": 25,
                "allowed_updates": ["message", "chat_join_request", "callback_query"],
            }, timeout=35)
            if not result.get("ok"):
                desc = str(result.get("description") or "")
                log.error("getUpdates failed: %s", desc)
                poller_state["last_error"] = desc
                if "Conflict" in desc:
                    time.sleep(8)
                else:
                    time.sleep(3)
                continue
            poller_state["last_success"] = datetime.utcnow().isoformat() + "Z"
            poller_state["last_error"] = None
            # Preserve Telegram update order and acknowledge only after handling.
            for update in result.get("result") or []:
                _process_update_safely(update)
                offset = max(offset, int(update.get("update_id") or 0) + 1)
        except Exception as exc:
            poller_state["last_error"] = str(exc)
            log.exception("Polling loop error")
            time.sleep(3)


@app.get("/")
@app.get("/health")
def health():
    saved = get_join_message()
    return jsonify({
        "ok": bool(BOT_TOKEN and mongo_ready),
        "system": "JoinBot",
        "public_mode": True,
        "auto_approval": True,
        "joinmessage_configured": bool(saved),
        "database_required": True,
        "database_connected": mongo_ready,
        "polling_mode": "single Render service",
        "polling_active": bool(poller_state["alive"]),
        "last_poll_success": poller_state["last_success"],
        "polling_error": "Telegram polling error" if poller_state["last_error"] else None,
        "storage": "mongodb",
    })



def configure_bot_commands():
    """Publish the public menu and the priority-ordered owner menu."""
    public_commands = [
        {"command": "start", "description": "Start the Adventure ✨"},
    ]
    admin_commands = public_commands + [
        {"command": "settings", "description": "Open bot settings"},
        {"command": "setstart", "description": "Configure the Start message"},
        {"command": "default", "description": "Restore the default Start message"},
        {"command": "joinmessage", "description": "Configure the Join Message"},
        {"command": "empty", "description": "Remove the Join Message"},
        {"command": "broadcast", "description": "Broadcast a message to users"},
        {"command": "pbroadcast", "description": "Broadcast and pin a message in user chats"},
        {"command": "stats", "description": "View bot statistics"},
        {"command": "cancel", "description": "Cancel the current setup"},
        {"command": "commands", "description": "Open the owner command panel"},
    ]

    # Keep the public menu minimal; admin commands are exposed only to configured admins.
    result = tg("setMyCommands", {"commands": public_commands}, timeout=10)
    if not result.get("ok"):
        log.warning("Could not set public Telegram commands: %s", result.get("description"))

    for admin_id in ADMIN_IDS:
        result = tg("setMyCommands", {
            "commands": admin_commands,
            "scope": {"type": "chat", "chat_id": admin_id},
        }, timeout=10)
        if not result.get("ok"):
            log.warning(
                "Could not set Telegram admin commands for %s: %s",
                admin_id, result.get("description"),
            )


def start_poller():
    global poller_started
    with poller_lock:
        if poller_started:
            return
        poller_started = True
    if not BOT_TOKEN:
        log.error("BOT_TOKEN is missing; Telegram polling is disabled")
        return
    configure_bot_commands()
    threading.Thread(target=poll_loop, daemon=True, name="joinbot-poller").start()


start_poller()
