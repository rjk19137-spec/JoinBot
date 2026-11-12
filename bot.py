import os
import time
import threading
import logging
from contextlib import contextmanager
import mimetypes
import uuid
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pymongo import ReturnDocument

import requests
from bson import ObjectId
from gridfs import GridFSBucket
from pymongo import MongoClient
from flask import Flask, jsonify, request

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("joinbot")

BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
MONGODB_URI = os.environ.get("MONGODB_URI", "").strip()
DEFAULT_START = "✦ <b>𝐖𝐄𝐋𝐂𝐎𝐌𝐄 𝐓𝐎 𝐉𝐎𝐈𝐍 𝐁𝐎𝐓</b> ✦\n\n<i>Hello</i> <i>{mention}</i>,\n\n⚡ <b>Approve join requests effortlessly with {bot_mention}.</b>\n\n<b>What can I do?</b>\nI automatically approve join requests.\nJust make me an admin of your channel and grant me the required permissions."
ADMIN_IDS = set()
for key in ("ADMIN_IDS", "ADMIN_IDS_2", "ADMIN_IDS_3", "ADMIN_ID"):
    for part in os.environ.get(key, "").replace(";", ",").split(","):
        try:
            if part.strip():
                ADMIN_IDS.add(int(part.strip()))
        except ValueError:
            log.warning("Ignoring invalid admin ID in %s", key)

app = Flask(__name__)
offset = 0
poller_started = False
poller_lock = threading.Lock()
joinmessage_pending = set()
startmessage_pending = set()
broadcast_pending = set()
joinmessage_lock = threading.Lock()
startmessage_lock = threading.Lock()
started_at = time.time()
poller_owner = f"{os.environ.get('RENDER_INSTANCE_ID', 'local')}:{uuid.uuid4().hex}"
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
        response = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
            json=payload or {},
            timeout=timeout,
        )
        result = response.json()
        elapsed = time.monotonic() - started
        if method != "getUpdates" and elapsed >= 2.5:
            log.warning("Slow Telegram API call: method=%s elapsed=%.2fs ok=%s", method, elapsed, result.get("ok"))
        if not result.get("ok"):
            log.warning("Telegram API rejected method=%s elapsed=%.2fs: %s", method, elapsed, result.get("description"))
        return result
    except Exception as exc:
        log.exception("Telegram API error for %s after %.2fs: %s", method, time.monotonic() - started, exc)
        return {"ok": False, "description": str(exc)}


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


def _broadcast_message(source_chat_id, source_message_id, action_chat_id, source_message):
    """Copy the original Telegram message; do not persist broadcast content."""
    if not mongo_ready or users_collection is None:
        return {"delivered": 0, "failed": 0, "total": 0, "error": "MongoDB is unavailable"}
    delivered = failed = 0
    user_ids = get_registered_user_ids()
    total = len(user_ids)
    for destination_id in user_ids:
        payload = {"chat_id": int(destination_id), "from_chat_id": int(source_chat_id), "message_id": int(source_message_id)}
        result = tg("copyMessage", payload, timeout=35)
        if result.get("ok"):
            delivered += 1
            continue
        retry_after = (result.get("parameters") or {}).get("retry_after")
        if retry_after:
            # Respect Telegram's explicit flood-control delay; no periodic background checks.
            time.sleep(min(int(retry_after), 60))
            result = tg("copyMessage", payload, timeout=35)
        if result.get("ok"):
            delivered += 1
        else:
            failed += 1
            log.warning("Broadcast copy failed for user_id=%s: %s", destination_id, result.get("description"))
    return {"delivered": delivered, "failed": failed, "total": total}


def _run_broadcast_in_background(source_chat_id, source_message_id, admin_chat_id, source_message):
    result = _broadcast_message(source_chat_id, source_message_id, admin_chat_id, source_message)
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


def _db_get(key):
    if not mongo_ready:
        return None
    try:
        return mongo_db.settings.find_one({"_id": key})
    except Exception:
        log.exception("MongoDB read failed for %s", key)
        return None


def _db_set(key, values):
    if not mongo_ready:
        return False
    try:
        mongo_db.settings.update_one({"_id": key}, {"$set": values}, upsert=True)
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
    bot_name = str(os.environ.get("BOT_DISPLAY_NAME", "JoinBot")).strip() or "JoinBot"
    bot_username = str(os.environ.get("BOT_USERNAME", "")).strip().lstrip("@")
    # Prefer cached getMe data; fallback is intentionally non-blocking on the common path.
    cached_bot = _bot_mention_cache.get("value")
    if cached_bot:
        import re
        match = re.search(r'<a href="https://t.me/([^"]+)">([^<]+)</a>', cached_bot)
        if match:
            bot_username = html.unescape(match.group(1))
            bot_name = html.unescape(match.group(2))
    chat_name = str(chat.get("title") or chat.get("username") or chat.get("first_name") or "this chat")
    replacements = {
        "{mention}": (user_name, {"type": "text_mention", "user": {"id": user_id, "is_bot": bool(user.get("is_bot")), "first_name": str(user.get("first_name") or user_name), **({"last_name": user["last_name"]} if user.get("last_name") else {}), **({"username": user["username"]} if user.get("username") else {})}} if user_id else None),
        "{chat}": (chat_name, None),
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
    return (str(template or "")
            .replace("{mention}", mention)
            .replace("{chat}", html.escape(chat_name))
            .replace("{bot_mention}", _bot_mention()))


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
        response = requests.get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{file_path}", timeout=60)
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
        log.exception("Could not store message media in MongoDB")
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
        response = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}", data=data, files=files, timeout=90)
        result = response.json()
        if not result.get("ok"):
            log.error("Telegram %s failed for stored media: %s", method, result.get("description"))
        return result
    except Exception as exc:
        log.exception("Could not send MongoDB-stored media")
        return {"ok": False, "description": str(exc)}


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
    has_vars = any(token in str(template or "") for token in ("{mention}", "{chat}", "{bot_mention}"))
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


def _start_settings_keyboard():
    return {
        "inline_keyboard": [
            [{"text": "Set /start Message", "callback_data": "startcfg:set_start"}],
            [
                {"text": "Preview /start", "callback_data": "startcfg:preview_start"},
                {"text": "Preview /help", "callback_data": "startcfg:preview_help"},
            ],
            [{"text": "Restore Default /start", "callback_data": "startcfg:reset"}],
            [{"text": "Join Message Settings", "callback_data": "joincfg:open"}],
        ]
    }


def _join_settings_keyboard():
    return {
        "inline_keyboard": [
            [{"text": "Set Join Message", "callback_data": "joincfg:set"}],
            [{"text": "Preview Join Message", "callback_data": "joincfg:preview"}],
            [{"text": "Remove Join Message", "callback_data": "joincfg:remove"}],
        ]
    }


DEFAULT_ABOUT = (
    "<i>✦ <b>ᴀʙᴏᴜᴛ ᴊᴏɪɴʙᴏᴛ</b> ✦\n\n"
    "JoinBot helps channel and group owners manage incoming join requests automatically. "
    "It is designed to make joining easier for members and reduce manual work for administrators.\n\n"
    "<b>ʜᴏᴡ ᴛᴏ ᴜsᴇ</b>\n"
    "1. Add JoinBot to your channel or group.\n"
    "2. Promote it to administrator.\n"
    "3. Give it the <b>Invite Users / Add Members</b> permission.\n"
    "4. Turn on <b>join requests</b> in your channel or group.\n\n"
    "<b>ғᴏʀ ᴍᴇᴍʙᴇʀs</b>\n"
    "Open the channel or group invite link and submit a join request. "
    "JoinBot will approve the request automatically when it has the required access.\n\n"
    "<b>ᴘʟᴇᴀsᴇ ɴᴏᴛᴇ</b>\n"
    "The bot must remain an administrator with the required permission. "
    "If a request is not approved, contact the channel or group administrator.\n\n"
    "✦ <b>Simple joining. Less manual work.</b></i>"
)


def _with_about_button(reply_markup, callback_data="about:open"):
    """Add the About control first while preserving every configured button below."""
    markup = dict(reply_markup or {})
    rows = [list(row) for row in (markup.get("inline_keyboard") or []) if isinstance(row, list)]
    remaining = []
    for row in rows:
        filtered = [
            button for button in row
            if not (
                isinstance(button, dict)
                and button.get("callback_data") in {"about:open", "about:back"}
            )
        ]
        if filtered:
            remaining.append(filtered)
    markup["inline_keyboard"] = [[{
        "text": "ᴀʙᴏᴜᴛ ᴊᴏɪɴʙᴏᴛ",
        "callback_data": callback_data
    }], *remaining]
    return markup


def _about_page_keyboard(callback_data="about:back"):
    """Show only the Back button while an About page is open."""
    return {
        "inline_keyboard": [[{
            "text": "ʙᴀᴄᴋ",
            "callback_data": callback_data
        }]]
    }


def _start_keyboard_for_edit(callback_data="about:open"):
    """Rebuild the original Start keyboard from its saved template (read-only)."""
    doc = _db_get("start_message")
    return _with_about_button(doc.get("reply_markup") if doc else None, callback_data)


def _start_content_for_edit(user):
    """Return the original Start text/caption and entities without persisting anything."""
    doc = _db_get("start_message")
    if doc and doc.get("content_type"):
        if doc.get("content_type") == "text":
            raw = doc.get("text") or ""
            if any(token in raw for token in ("{mention}", "{chat}", "{bot_mention}")):
                value, entities = _replace_vars_with_entities(raw, doc.get("entities"), user, None)
                return "text", value, entities, None
            return "text", raw, doc.get("entities"), None
        raw = doc.get("caption") or ""
        if any(token in raw for token in ("{mention}", "{chat}", "{bot_mention}")):
            value, entities = _replace_vars_with_entities(raw, doc.get("caption_entities"), user, None)
            return "caption", value, entities, None
        return "caption", raw, doc.get("caption_entities"), None

    return "caption", _replace_vars_html(DEFAULT_START, user), None, "HTML"


def _edit_start_message_to_about(message, user):
    """Edit the existing /start message in place; no message state is saved."""
    chat_id = int((message.get("chat") or {}).get("id") or 0)
    message_id = int(message.get("message_id") or 0)
    content_field, _, _, _ = _start_content_for_edit(user)
    keyboard = _about_page_keyboard()
    if content_field == "text":
        return tg("editMessageText", {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": DEFAULT_ABOUT,
            "parse_mode": "HTML",
            "reply_markup": keyboard,
            "disable_web_page_preview": True,
        })
    return tg("editMessageCaption", {
        "chat_id": chat_id,
        "message_id": message_id,
        "caption": DEFAULT_ABOUT,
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


def _edit_help_message_to_about(message):
    """Edit the existing Help media/text message without storing navigation state."""
    chat_id = int((message.get("chat") or {}).get("id") or 0)
    message_id = int(message.get("message_id") or 0)
    doc = _db_get("start_message")
    content_type = (doc or {}).get("content_type") or "photo"
    keyboard = _about_page_keyboard("about:back:help")
    if content_type == "text":
        return tg("editMessageText", {
            "chat_id": chat_id, "message_id": message_id,
            "text": DEFAULT_ABOUT, "parse_mode": "HTML",
            "reply_markup": keyboard, "disable_web_page_preview": True,
        })
    return tg("editMessageCaption", {
        "chat_id": chat_id, "message_id": message_id,
        "caption": DEFAULT_ABOUT, "parse_mode": "HTML",
        "reply_markup": keyboard,
    })


def _edit_help_message_back(message):
    """Restore the Help message in place; media remains the same and caption stays empty."""
    chat_id = int((message.get("chat") or {}).get("id") or 0)
    message_id = int(message.get("message_id") or 0)
    doc = _db_get("start_message")
    content_type = (doc or {}).get("content_type") or "photo"
    keyboard = _start_keyboard_for_edit("about:open:help")
    if content_type == "text":
        return tg("editMessageText", {
            "chat_id": chat_id, "message_id": message_id,
            "text": DEFAULT_HELP, "parse_mode": "HTML",
            "reply_markup": keyboard, "disable_web_page_preview": True,
        })
    return tg("editMessageCaption", {
        "chat_id": chat_id, "message_id": message_id,
        "caption": "", "reply_markup": keyboard,
    })


def _send_saved_start(chat_id, user):
    # A custom /start message replaces the built-in default completely.
    # Only the built-in default includes the bundled welcome image.
    doc = _db_get("start_message")
    if doc and doc.get("content_type"):
        configured = dict(doc)
        configured["reply_markup"] = _with_about_button(doc.get("reply_markup"))
        return _copy_saved_message(configured, chat_id, user)

    text = _replace_vars_html(DEFAULT_START, user)
    image_path = os.path.join(os.path.dirname(__file__), "assets", "default_start.jpg")
    if os.path.isfile(image_path):
        try:
            with open(image_path, "rb") as photo:
                response = requests.post(
                    f"https://api.telegram.org/bot{BOT_TOKEN}/sendPhoto",
                    data={
                        "chat_id": str(int(chat_id)),
                        "caption": text,
                        "parse_mode": "HTML",
                        "reply_markup": __import__("json").dumps(_with_about_button(None)),
                    },
                    files={"photo": ("default_start.jpg", photo, "image/jpeg")},
                    timeout=25,
                )
            result = response.json()
            if result.get("ok"):
                return result
            log.error("Default /start photo send failed: %s", result.get("description"))
        except Exception:
            log.exception("Default /start photo send failed; falling back to text")
    return send_text(chat_id, text, parse_mode="HTML", disable_web_page_preview=True, reply_markup=_with_about_button(None))


DEFAULT_HELP = (
    "<b>JOINBOT — HELP &amp; SETUP GUIDE</b>\n\n"
    "<b>What JoinBot does</b>\n"
    "JoinBot automatically approves pending join requests for channels and groups where it has the required administrator access. "
    "It can also send a configured welcome message to a member after approval.\n\n"
    "<b>For channel and group owners</b>\n"
    "1. Add JoinBot to your channel or group.\n"
    "2. Promote it to administrator.\n"
    "3. Enable the <b>Invite Users / Add Members</b> permission.\n"
    "4. Enable join requests for the invite link you share.\n"
    "5. Use <code>/setstart</code> to configure the public Start post.\n"
    "6. Use <code>/joinmessage</code> to configure the message sent after a successful approval.\n\n"
    "<b>For members</b>\n"
    "Open the channel or group invite link and submit a join request. When JoinBot has the required access, it approves the pending request automatically. "
    "If approval does not happen, contact that channel or group administrator.\n\n"
    "<b>Available commands</b>\n"
    "<code>/start</code> — Open the welcome post.\n"
    "<code>/help</code> — Open this complete guide.\n\n"
    "<b>Owner commands</b>\n"
    "<code>/setstart</code> — Configure the Start post and preview the Help page.\n"
    "<code>/default</code> — Restore the built-in Start post.\n"
    "<code>/joinmessage</code> — Open Join Message settings.\n"
    "<code>/empty</code> — Remove the saved Join Message.\n"
    "<code>/broadcast</code> — Copy a message to registered users.\n"
    "<code>/stats</code> — View bot statistics.\n"
    "<code>/cancel</code> — Cancel an active setup.\n\n"
    "<b>Important</b>\n"
    "JoinBot cannot approve requests unless it is an administrator with the required permission in that specific chat. "
    "The bot must remain an administrator while join requests are being processed.\n\n"
    "<i>Use the buttons below to open the same links and options shown in the Start post.</i>"
)


def _send_help_page(chat_id, user):
    """Send the exact Start media and keyboard, followed by the detailed Help page."""
    doc = _db_get("start_message")
    keyboard = _with_about_button(doc.get("reply_markup") if doc else None, "about:open:help")
    if doc and doc.get("content_type"):
        configured = dict(doc)
        configured["reply_markup"] = keyboard
        if doc.get("content_type") == "text":
            return _copy_saved_message(
                configured, chat_id, user,
                override_text=DEFAULT_HELP,
                override_parse_mode="HTML",
            )
        # Keep the Start media and its keyboard together. Put the longer Help
        # guide in a separate message so Telegram's 1024-character caption
        # limit cannot truncate or reject it.
        configured["caption"] = None
        media_result = _copy_saved_message(configured, chat_id, user)
        if not media_result or not media_result.get("ok"):
            return media_result
        return send_text(chat_id, DEFAULT_HELP, parse_mode="HTML", disable_web_page_preview=True)

    image_path = os.path.join(os.path.dirname(__file__), "assets", "default_start.jpg")
    if os.path.isfile(image_path):
        try:
            with open(image_path, "rb") as photo:
                response = requests.post(
                    f"https://api.telegram.org/bot{BOT_TOKEN}/sendPhoto",
                    data={
                        "chat_id": str(int(chat_id)),
                        "reply_markup": __import__("json").dumps(keyboard),
                    },
                    files={"photo": ("default_start.jpg", photo, "image/jpeg")},
                    timeout=25,
                )
            result = response.json()
            if result.get("ok"):
                return send_text(chat_id, DEFAULT_HELP, parse_mode="HTML", disable_web_page_preview=True)
            log.error("Default /help photo send failed: %s", result.get("description"))
        except Exception:
            log.exception("Default /help photo send failed; falling back to text")
    return send_text(
        chat_id, DEFAULT_HELP, parse_mode="HTML",
        disable_web_page_preview=True, reply_markup=keyboard,
    )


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
    if chat.get("type") != "private":
        return
    text = str(message.get("text") or "").strip()
    command = text.split(maxsplit=1)[0].split("@", 1)[0].lower() if text else ""
    if command == "/start":
        _send_saved_start(chat_id, user)
        threading.Thread(
            target=_record_start_activity,
            args=(user_id,),
            daemon=True,
            name=f"start-record-{user_id}",
        ).start()
        return
    if command == "/help":
        _send_help_page(chat_id, user)
        return
    if not is_global_admin(user_id):
        return
    if command == "/setstart":
        with startmessage_lock:
            startmessage_pending.discard(user_id)
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        broadcast_pending.discard(user_id)
        send_text(
            chat_id,
            "<b>START MESSAGE SETTINGS</b>\n\n"
            "Choose an action below. Your saved post can contain text or supported media, a caption, formatting, and inline buttons. "
            "The About button is inserted as the first button row; your own buttons stay underneath.\n\n"
            "<b>Help page:</b> <code>/help</code> uses the same Start media and buttons, but displays the full setup guide instead of your Start caption.\n\n"
            "Send <code>/cancel</code> to stop an active setup.",
            parse_mode="HTML",
            reply_markup=_start_settings_keyboard(),
        )
        return
    if command == "/default":
        with startmessage_lock:
            startmessage_pending.discard(user_id)
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        broadcast_pending.discard(user_id)
        if not mongo_ready:
            send_text(chat_id, "MongoDB is unavailable. Configure MONGODB_URI first.")
            return
        try:
            mongo_db.settings.delete_one({"_id": "start_message"})
            send_text(chat_id, "✅ Built-in default /start message is now active.")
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
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        with startmessage_lock:
            startmessage_pending.discard(user_id)
        broadcast_pending.discard(user_id)
        send_text(
            chat_id,
            "<b>JOIN MESSAGE SETTINGS</b>\n\n"
            "Choose whether to set a new post, preview the saved post, or remove it. "
            "The saved message is delivered to a member after their join request is successfully approved.\n\n"
            "Variables: <code>{mention}</code> (member mention), <code>{chat}</code> (destination chat), "
            "<code>{bot_mention}</code> (bot link).\n\n"
            "Use <code>/cancel</code> to cancel an active setup.",
            parse_mode="HTML",
            reply_markup=_join_settings_keyboard(),
        )
        return
    if command == "/cancel":
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        with startmessage_lock:
            startmessage_pending.discard(user_id)
        broadcast_pending.discard(user_id)
        send_text(chat_id, "Cancelled. No changes were made.")
        return
    if command == "/empty":
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        with startmessage_lock:
            startmessage_pending.discard(user_id)
        broadcast_pending.discard(user_id)
        if clear_join_message():
            send_text(chat_id, "The saved join message has been disabled.")
        else:
            send_text(chat_id, "Could not disable it. Check that MONGODB_URI is configured and MongoDB is reachable.")
        return
    if command == "/broadcast":
        with startmessage_lock:
            startmessage_pending.discard(user_id)
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        broadcast_pending.add(user_id)
        send_text(chat_id, "<b>Broadcast mode</b>\n\nSend the message you want to broadcast. It will be copied directly to every registered user, preserving Telegram formatting, media, GIFs and inline buttons. The message content will not be stored.\n\nSend /cancel to stop.", parse_mode="HTML")
        return

    if user_id in broadcast_pending:
        broadcast_pending.discard(user_id)
        if message.get("message_id") and not message.get("from", {}).get("is_bot"):
            send_text(chat_id, "Broadcast started. I will send you the delivery report when it finishes.")
            threading.Thread(
                target=_run_broadcast_in_background,
                args=(chat_id, message["message_id"], chat_id, message),
                daemon=True,
                name=f"joinbot-broadcast-{user_id}",
            ).start()
        else:
            send_text(chat_id, "Please send a normal Telegram message to broadcast, or use /cancel.")
        return

    with startmessage_lock:
        start_pending = user_id in startmessage_pending
    if start_pending:
        if not mongo_ready:
            send_text(chat_id, "MongoDB is unavailable. Configure MONGODB_URI in this JoinBot Render service.")
            return
        if not any(message.get(k) is not None for k in ("text", "photo", "video", "document", "animation", "audio", "voice", "video_note", "sticker")):
            send_text(chat_id, "Please send a text or supported media message. Inline buttons and Telegram formatting will be saved.")
            return
        metadata = _message_metadata(message)
        if message.get("caption") is not None and not metadata:
            send_text(chat_id, "❌ Media save failed. Ensure the file is 10 MiB or smaller, then try again.")
            return
        if metadata and _replace_settings_document("start_message", metadata):
            with startmessage_lock:
                startmessage_pending.discard(user_id)
            send_text(chat_id, "✅ Custom /start message saved.")
        else:
            send_text(chat_id, "❌ Could not save the /start message.")
        return
    with joinmessage_lock:
        pending = user_id in joinmessage_pending
    if not pending:
        return
    send_chat_action(chat_id, _action_for_message(message))
    if not mongo_ready:
        send_text(chat_id, "MongoDB is unavailable. Configure MONGODB_URI in this JoinBot Render service.")
        return
    if not _message_metadata_precheck(message):
        send_text(chat_id, "❌ Media save failed. Ensure the file is 10 MiB or smaller, then try again.")
        return
    if save_join_message_from_admin(message):
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        send_text(chat_id, "✅ Join message saved in MongoDB.")
    else:
        send_text(chat_id, "❌ Could not save the join message.")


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
        log.error("Received malformed chat_join_request: %s", update)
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
    tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
    if data in {"about:open", "about:back", "about:open:help", "about:back:help"}:
        if data == "about:open":
            result = _edit_start_message_to_about(message, user)
        elif data == "about:back":
            result = _edit_start_message_back(message, user)
        elif data == "about:open:help":
            result = _edit_help_message_to_about(message)
        else:
            result = _edit_help_message_back(message)
        if not result or not result.get("ok"):
            log.warning("Could not edit Start/About message in place: %s", (result or {}).get("description", "Unknown Telegram API error"))
        return
    if not is_global_admin(user_id):
        return

    if data.startswith("startcfg:"):
        action = data.split(":", 1)[1]
        if action == "set_start":
            with joinmessage_lock:
                joinmessage_pending.discard(user_id)
            broadcast_pending.discard(user_id)
            with startmessage_lock:
                startmessage_pending.add(user_id)
            tg("editMessageText", {
                "chat_id": chat_id, "message_id": message_id,
                "text": "Send the complete Start post now. You can send text or supported media with a caption and inline buttons. The About button is added automatically as the first row, and your own buttons remain below it.\n\nVariables: <code>{mention}</code>, <code>{bot_mention}</code>.\n\nSend /cancel to stop.",
                "parse_mode": "HTML",
            })
        elif action == "preview_start":
            _send_saved_start(chat_id, user)
        elif action == "preview_help":
            _send_help_page(chat_id, user)
        elif action == "reset":
            if mongo_ready:
                mongo_db.settings.delete_one({"_id": "start_message"})
                tg("editMessageText", {
                    "chat_id": chat_id, "message_id": message_id,
                    "text": "Built-in Start post restored. The Help page will use the built-in image and default Start buttons.",
                    "reply_markup": _start_settings_keyboard(),
                })
            else:
                tg("editMessageText", {"chat_id": chat_id, "message_id": message_id, "text": "MongoDB is unavailable."})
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
        with startmessage_lock:
            start_pending = user_id in startmessage_pending
        with joinmessage_lock:
            join_pending = user_id in joinmessage_pending
        pending_admin_message = start_pending or join_pending or user_id in broadcast_pending
        responds_to_message = (
            chat.get("type") == "private"
            and (command in {"/start", "/help"} or (is_global_admin(user_id) and (
                command in {"/setstart", "/default", "/stats", "/joinmessage", "/cancel", "/empty", "/broadcast"}
                or pending_admin_message
            )))
        )
        if responds_to_message:
            # Keep Telegram's native action visible throughout actual processing.
            with chat_action_status(chat_id, _action_for_message(message)):
                handle_admin_message(message)
        else:
            handle_admin_message(message)


def _acquire_poller_lease():
    if not mongo_ready:
        log.error("MongoDB is required for safe single-poller coordination; polling will not start")
        return False
    from datetime import timedelta
    now = datetime.utcnow().replace(microsecond=0)
    expires = now + timedelta(seconds=75)
    try:
        # Do not upsert with a conditional filter: MongoDB attempts an insert when
        # another live lease exists, causing repeated E11000 duplicate-key errors.
        lease = mongo_db.settings.find_one_and_update(
            {"_id": "poller_lease", "$or": [{"expires_at": {"$lte": now}}, {"owner": poller_owner}]},
            {"$set": {"owner": poller_owner, "expires_at": expires}},
            upsert=False,
            return_document=ReturnDocument.AFTER,
        )
        if lease:
            return lease.get("owner") == poller_owner
        # No lease document yet? Insert once. A concurrent insert is expected and safe.
        try:
            mongo_db.settings.insert_one({"_id": "poller_lease", "owner": poller_owner, "expires_at": expires})
            log.info("JoinBot acquired exclusive polling lease")
            return True
        except Exception as insert_exc:
            if getattr(insert_exc, "code", None) == 11000:
                return False
            raise
    except Exception:
        log.exception("Could not acquire poller lease")
        return False


def _renew_poller_lease():
    if not mongo_ready:
        return False
    try:
        from datetime import timedelta
        result = mongo_db.settings.update_one(
            {"_id": "poller_lease", "owner": poller_owner},
            {"$set": {"expires_at": datetime.utcnow() + timedelta(seconds=75)}},
        )
        return result.modified_count == 1 or result.matched_count == 1
    except Exception:
        log.exception("Could not renew poller lease")
        return False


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
    log.info("JoinBot polling loop waiting for exclusive MongoDB lease")
    while not _acquire_poller_lease():
        time.sleep(5)
    poller_state["alive"] = True
    log.info("JoinBot acquired exclusive polling lease")
    webhook = tg("deleteWebhook", {"drop_pending_updates": False})
    if not webhook.get("ok"):
        log.warning("Could not clear existing webhook before polling: %s", webhook)
    last_renewal = 0.0
    while True:
        try:
            if time.monotonic() - last_renewal >= 15:
                if not _renew_poller_lease():
                    log.error("Lost polling lease; stopping this poller")
                    poller_state["alive"] = False
                    return
                last_renewal = time.monotonic()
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
        "polling_lock": "mongodb lease",
        "polling_active": bool(poller_state["alive"]),
        "last_poll_success": poller_state["last_success"],
        "polling_error": poller_state["last_error"],
        "storage": "mongodb",
    })



def configure_bot_commands():
    """Publish the public menu and the priority-ordered owner menu."""
    public_commands = [
        {"command": "start", "description": "Start the Adventure ✨"},
        {"command": "help", "description": "Read the complete bot guide"},
    ]
    admin_commands = public_commands + [
        {"command": "setstart", "description": "Configure Start and Help posts"},
        {"command": "default", "description": "Restore the default Start post"},
        {"command": "joinmessage", "description": "Open Join Message settings"},
        {"command": "empty", "description": "Remove the saved Join Message"},
        {"command": "broadcast", "description": "Send a message to all users"},
        {"command": "stats", "description": "View bot statistics"},
        {"command": "cancel", "description": "Cancel the current setup"},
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
