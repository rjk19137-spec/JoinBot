import hashlib
import json
import logging
import mimetypes
import os
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from urllib.parse import urlsplit
from uuid import uuid4

import requests
from bson import ObjectId
from flask import Flask, jsonify
from gridfs import GridFSBucket
from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError, PyMongoError
from requests.adapters import HTTPAdapter

from about import build_about_text
from delivery import Broadcasts, request_once, retry
from registry import Registry
from workers import Joins, Pool

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("joinbot")
http_local = threading.local()


def _session():
    if not hasattr(http_local, "session"):
        session = requests.Session()
        session.mount("https://", HTTPAdapter(pool_connections=1, pool_maxsize=1))
        http_local.session = session
    return http_local.session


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
DEFAULT_START = ("<b><u>WELCOME TO JOINBOT</u></b>\n\n"
                 "<i>Hello {mention},\n\n{bot_mention} automatically approves join requests. "
                 "Add me as an administrator in your channel or group and grant permission to invite users.</i>")
# OWNER_IDS accepts any number of comma-separated Telegram user IDs.
# ADMIN_IDS and legacy numbered variants are intentionally not read.
OWNER_IDS = set()
for part in __import__("re").split(r"[,;\s]+", os.environ.get("OWNER_IDS", "").strip()):
    value = part.strip()
    if not value:
        continue
    try:
        if int(value) > 0:
            OWNER_IDS.add(int(value))
    except ValueError:
        log.warning("Ignoring invalid Telegram owner ID in OWNER_IDS")

# Keep the internal name used throughout the bot while sourcing it only
# from OWNER_IDS, so every owner check and command scope uses the same set.
ADMIN_IDS = OWNER_IDS

app = Flask(__name__)
offset = 0
poller_started = False
poller_lock = threading.Lock()
joinmessage_pending = set()
start_setup_pending = {}
legacy_start_migration_checked = False
broadcast_pending = set()
broadcast_modes = {}
broadcast_timers = {}
broadcast_prompts = {}
settings_panels = {}
nested_panels = set()
page_messages = {}
broadcasts = None
settings_prompts = {}

joinmessage_lock = threading.Lock()
started_at = time.time()
MAX_MEDIA_BYTES = 10 * 1024 * 1024
_bot_mention_cache = {"value": None, "expires_at": 0.0}
_bot_mention_cache_lock = threading.Lock()
mongo_client = None
mongo_db = None
media_bucket = None
mongo_ready = False
users_collection = None
stop = threading.Event()
approvals = Pool("approval", 12)
followups = Pool("welcome", 4)
public = Pool("public", 4)
owners = Pool("owners", 4)
joins = None
joining = threading.local()
lease_id = uuid4().hex
config_lock = threading.RLock()
asset_lock = threading.Lock()
panel_tokens = {}
config_revision = 0
join_cache = (0, None)


flood_until = {}
flood_lock = threading.Lock()


def _scopes(method, payload):
    yield "bot"
    yield method
    if method.startswith(("send", "copy", "editMessage")) or method == "pinChatMessage":
        yield "messages"
    if payload.get("chat_id") is not None:
        yield f"chat:{payload['chat_id']}"


def _restore_limits():
    now = time.time()
    mongo_db.cooldowns.create_index("expires", expireAfterSeconds=0)
    with flood_lock:
        flood_until.clear()
        for row in mongo_db.cooldowns.find({"until": {"$gt": now}}, {"until": 1}):
            flood_until[row["_id"]] = row["until"]


def _save_limit(method, payload, result):
    scopes = list(_scopes(method, payload))
    explicit = result.get("scope")
    if explicit in ("bot", "global"):
        scope = "bot"
    elif explicit == "chat" and "chat_id" in payload:
        scope = scopes[-1]
    elif explicit == "method" or "messages" not in scopes:
        scope = method
    else:
        scope = "messages"
    now = time.time()
    with flood_lock:
        for name in [name for name, end in flood_until.items() if end <= now]:
            del flood_until[name]
        until = flood_until[scope] = max(flood_until.get(scope, 0), now + result["wait"])
    while mongo_ready and not stop.is_set() and time.time() < until:
        try:
            mongo_db.cooldowns.update_one(
                {"_id": scope},
                {"$max": {"until": until, "expires": datetime.fromtimestamp(until, timezone.utc)}},
                upsert=True,
            )
            break
        except PyMongoError:
            stop.wait(min(3, max(0, until - time.time())))
    return dict(result, until=until, wait=max(0.000001, until - time.time()))


def _once(method, payload, timeout, files=None):
    if not BOT_TOKEN or stop.is_set():
        return {"ok": False, "cancelled": True}
    key = getattr(joining, "receipt", None)
    stage = {"stage": method, "target": payload.get("chat_id"), "message_id": payload.get("message_id")}

    with flood_lock:
        until = max(flood_until.get(name, 0) for name in _scopes(method, payload))
    remaining = until - time.time()
    if remaining > 0:
        result = {"ok": False, "wait": remaining, "until": until}
    else:
        if key and method != "getMe":
            # A process exit after this write is ambiguous. Clear any replayable marker first.
            mongo_db.receipts.update_one(
                key,
                {
                    "$set": dict(stage, outcomes=joining.outcomes, state="running"),
                    "$unset": {"resume": "", "due": ""},
                },
            )
        with flood_lock:
            until = max(flood_until.get(name, 0) for name in _scopes(method, payload))
        remaining = until - time.time()
        result = (
            {"ok": False, "wait": remaining, "until": until}
            if remaining > 0
            else request_once(_session(), BOT_TOKEN, method, payload, timeout, files)
        )
        if result.get("wait") and not result.get("connect_timeout") and "until" not in result:
            result = _save_limit(method, payload, result)
    if key:
        if "until" in result and method != "getMe":
            # Only a confirmed refusal (or a local gate) permits replay. Store
            # file references, never multipart bytes. No replay after an unknown.
            resume = dict(method=method, payload=payload, timeout=timeout)
            if files:
                field, (filename, raw, mime) = next(iter(files.items()))
                resume["file"] = dict(
                    field=field,
                    filename=filename,
                    mime=mime,
                    digest=hashlib.sha256(raw).hexdigest(),
                    media_id=getattr(joining, "media_id", None),
                )
            fields = dict(stage, due=result["until"], outcomes=joining.outcomes)
            if not joining.uncertain:
                fields.update(state="waiting", resume=resume)
            mongo_db.receipts.update_one(key, {"$set": fields})
        elif method != "getMe" and not result.get("wait"):
            value = result.get("result")
            outcome = dict(
                stage,
                status="confirmed"
                if result.get("ok")
                else ("unknown" if result.get("unknown") else "refused"),
            )
            if isinstance(value, dict) and value.get("message_id"):
                outcome["message_id"] = value["message_id"]
            joining.outcomes.append(outcome)
            if result.get("unknown"):
                mongo_db.receipts.update_one(key, {"$set": {"outcomes": joining.outcomes}})
                joining.uncertain = True
    return result


def tg(method, payload=None, timeout=35, *, panel=False):
    payload = payload or {}
    uid = payload.get("chat_id")
    if panel and uid in OWNER_IDS and payload.get("reply_markup"):
        buttons = [button for row in payload["reply_markup"].get("inline_keyboard", []) for button in row]
        if buttons and all(b.get("callback_data", "").startswith(("settings:", "startcfg:", "nested:")) for b in buttons):
            token = uuid4().hex[:12]
            revision = config_revision
            for b in buttons:
                b["callback_data"] = f"v|{token}|{b['callback_data']}"
            result = retry(_once, method, payload, timeout, stop=stop, cancel=getattr(joining,"cancel",None))
            if not result.get("ok") and any(reason in result.get("description","").lower()
                    for reason in ("message to edit not found", "message can't be edited")):
                fields = dict(payload)
                previous = fields.pop("message_id", None)
                result = retry(_once, "sendMessage", fields, timeout, stop=stop, cancel=getattr(joining,"cancel",None))
                if _sent(result):
                    settings_panels[uid] = _sent(result)
                    if uid in start_setup_pending:
                        start_setup_pending[uid]["message_id"] = _sent(result)
                    _delete(uid,[previous])
            if result.get("ok"):
                panel_tokens[uid] = (token, revision, frozenset(b["callback_data"] for b in buttons))
            if result.get("unknown"):
                joining.uncertain = True
            return result
    if getattr(joining, "active", False) and method.startswith("send"):
        return _once(method, payload or {}, timeout)
    result = retry(_once, method, payload, timeout, stop=stop,cancel=getattr(joining,"cancel",None))
    if result.get("unknown"):
        joining.uncertain = True
    return result


registry = None


def _connect():
    global mongo_ready, mongo_db, mongo_client, users_collection, media_bucket, broadcasts, registry
    if mongo_client is None:
        mongo_client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=5000, maxPoolSize=32,
                                   connectTimeoutMS=5000, socketTimeoutMS=8000, waitQueueTimeoutMS=5000)
    mongo_db = mongo_client.get_default_database(default="joinbot")
    users_collection = mongo_db.users
    if registry is None:
        registry = Registry(users_collection)
    media_bucket = GridFSBucket(mongo_db, bucket_name="joinbot_media")
    broadcasts = Broadcasts(mongo_db.broadcasts, _once, OWNER_IDS, stop=stop)
    mongo_ready = True


def get_registered_user_ids():
    if registry is None:
        raise PyMongoError("Registry unavailable")
    return registry.ids()


def _record_start_activity(user_id):
    """Register only a private /start user."""
    if registry is not None:
        registry.register(int(user_id))
    _stat_inc("starts")


_START_SETTING_KEYS = {"start_caption", "start_media", "start_buttons", "about_enabled", "start_message"}
_start_settings_cache = {"loaded_at": 0.0, "records": {}}


def _invalidate_start_settings_cache():
    global config_revision, join_cache
    with config_lock:
        config_revision += 1
        _start_settings_cache.update(loaded_at=0.0, records={})
        join_cache = (0, None)


def _db_get(key):
    if not mongo_ready:
        return None
    with config_lock:
        now = time.monotonic()
        if now - _start_settings_cache["loaded_at"] >= 30 or not _start_settings_cache["loaded_at"]:
            records = {item["_id"]: item for item in mongo_db.settings.find(
                {"_id": {"$in": sorted(_START_SETTING_KEYS)}})}
            if records.get("start_message", {}).get("split"):
                records.pop("start_message")
            _start_settings_cache.update(records=records, loaded_at=now)
        return _start_settings_cache["records"].get(key)


def _db_set(key, values):
    if not mongo_ready:
        return False
    try:
        mongo_db.settings.update_one({"_id": key}, {"$set": values}, upsert=True)
        if key in _START_SETTING_KEYS:
            _invalidate_start_settings_cache()
        return True
    except Exception:
        log.error("MongoDB write failed for %s", key)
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
        log.error("MongoDB replacement failed for %s", key)
        return False


def get_join_message():
    global join_cache
    if not mongo_ready:
        return None
    with config_lock:
        now = time.monotonic()
        if now >= join_cache[0]:
            doc = mongo_db.settings.find_one({"_id": "join_message", "enabled": True})
            join_cache = (now + 30, doc)
        return join_cache[1]


def _message_metadata_precheck(message):
    content_type = next((k for k in ("photo", "video", "animation", "document", "audio", "voice", "video_note", "sticker") if message.get(k)), "text" if message.get("text") is not None else "other")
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
        _invalidate_start_settings_cache()
        return True
    except Exception:
        log.error("MongoDB join-message replacement failed")
        return False


def clear_join_message():
    if not mongo_ready:
        return False
    try:
        mongo_db.settings.delete_one({"_id": "join_message"})
        _invalidate_start_settings_cache()
        return True
    except Exception:
        log.error("MongoDB join-message delete failed")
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
    if ("{bot_name}" in text or "{bot_mention}" in text) and (not bot_name or not bot_username):
        profile_link = _bot_mention()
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
        if link_entity and not any(
            ent["type"] in ("text_link", "text_mention", "code", "pre", "url") and ea < b and eb > a
            for ea, eb, ent in converted
        ):
            adjusted_link = dict(link_entity)
            adjusted_link["_char_start"] = replacement_start
            adjusted_link["_char_end"] = replacement_end
            added_entities.append(adjusted_link)
        cursor = b
    pieces.append(text[cursor:])
    new_text = "".join(pieces)
    result_entities = []
    def boundary(pos, right=False):
        shift = 0
        for start, end, _, value, _ in clean:
            if pos <= start:
                break
            if pos < end:
                return start + shift + (len(value) if right else 0)
            shift += len(value) - (end - start)
        return pos + shift

    for ea, eb, ent in converted:
        a_new, b_new = boundary(ea), boundary(eb, True)
        if b_new > a_new:
            result_entities.append({**ent, "offset": _utf16_len(new_text[:a_new]),
                                    "length": _utf16_len(new_text[a_new:b_new])})
    for ent in added_entities:
        a, b = ent.pop("_char_start"), ent.pop("_char_end")
        result_entities.append({**ent, "offset": _utf16_len(new_text[:a]), "length": _utf16_len(new_text[a:b])})
    return new_text, sorted(result_entities, key=lambda e: (e["offset"], -e["length"]))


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
        match = re.search(r'<a href="https://t.me/[^"]+">([^<]+)</a>', profile_link)
        bot_plain_name = html.unescape(match.group(1)) if match else "JoinBot"
    values = {"user_name":html.escape(user_name), "mention":mention, "chat":html.escape(chat_name),
              "bot_name":html.escape(bot_plain_name), "bot_mention":profile_link}
    return re.sub(r"\{(user_name|mention|chat|bot_name|bot_mention)\}",lambda m:values[m[1]],str(template or ""))


def _stat_inc(field):
    if not mongo_ready:
        return
    try:
        mongo_db.stats.update_one({"_id": "global"}, {"$inc": {field: 1}, "$set": {"updated_at": datetime.now(timezone.utc).replace(tzinfo=None)}}, upsert=True)
    except PyMongoError:
        log.error("Could not update stats")
        raise


def _send_stored_media(method, payload, media_id):
    """Upload bytes read from MongoDB GridFS to Telegram; never reuse source-message IDs."""
    if not mongo_ready or media_bucket is None:
        return {"ok": False, "description": "MongoDB media storage unavailable"}
    try:
        stream = media_bucket.open_download_stream(ObjectId(media_id))
        try:
            file_bytes = stream.read(MAX_MEDIA_BYTES + 1)
            filename = getattr(stream, "filename", None) or "upload.bin"
        finally:
            stream.close()
        if len(file_bytes) > MAX_MEDIA_BYTES:
            return {"ok": False, "description": "Saved media exceeds the 10 MiB limit"}
        mime = mimetypes.guess_type(filename)[0] or "application/octet-stream"
        media_key = {"sendPhoto":"photo", "sendVideo":"video", "sendDocument":"document",
                     "sendAnimation":"animation", "sendAudio":"audio", "sendVoice":"voice", "sendSticker":"sticker", "sendVideoNote":"video_note"}.get(method)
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
        if getattr(joining, "active", False):
            result = _once(method, data, 90, files)
        else:
            joining.media_id=media_id
            try:
                result = retry(_once, method, data, 90, files, stop=stop, cancel=getattr(joining,"cancel",None))
            finally:
                joining.media_id=None
        if result.get("ok") and media_key:
            media = result["result"].get(media_key)
            if isinstance(media, list):
                media = media[-1] if media else None
            if media and media.get("file_id"):
                try:
                    mongo_db.settings.update_many({"mongo_media_id": media_id},
                        {"$set": {"telegram_file_id": media["file_id"]}})
                    _invalidate_start_settings_cache()
                except Exception:
                    log.warning("Could not cache legacy file ID")
        return result
    except Exception:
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
        elif has_vars and override_text is None:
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
        return _media_send("sendVideoNote", video_payload, original_file_id, media_id)
    if content_type == "sticker":
        sticker_payload = {"chat_id": int(destination_chat_id), "sticker": original_file_id or "attach://mediafile"}
        if markup:
            sticker_payload["reply_markup"] = markup
        return _media_send("sendSticker", sticker_payload, original_file_id, media_id)
    # Reuse Telegram's file_id to avoid downloading and re-uploading media on every /start.
    # This keeps normal photo layout and is much faster; GridFS remains the durable fallback.
    media_key = {"photo":"photo", "video":"video", "document":"document", "animation":"animation", "audio":"audio", "voice":"voice"}.get(content_type)
    method = {"photo":"sendPhoto", "video":"sendVideo", "document":"sendDocument", "animation":"sendAnimation", "audio":"sendAudio", "voice":"sendVoice"}.get(content_type)
    if not media_key or not method:
        return {"ok": False, "description": f"Unsupported saved media type: {content_type}"}
    payload[media_key] = original_file_id if original_file_id else "attach://mediafile"
    if doc.get("has_media_spoiler"):
        payload["has_spoiler"] = True
    if doc.get("show_caption_above_media"):
        payload["show_caption_above_media"] = True
    if caption is not None:
        if override_text is not None and override_parse_mode:
            payload["caption"] = caption
            payload["parse_mode"] = override_parse_mode
        elif has_vars and override_text is None:
            payload["caption"], payload["caption_entities"] = _replace_vars_with_entities(caption, doc.get("caption_entities"), user, chat)
        else:
            payload["caption"] = caption
            if doc.get("caption_entities"):
                payload["caption_entities"] = doc["caption_entities"]
    if markup:
        payload["reply_markup"] = markup
    return _media_send(method, payload, original_file_id, media_id)


def _media_send(method, payload, file_id, media_id):
    if file_id:
        result = tg(method, payload)
        if not media_id or not _invalid_file(result):
            return result
    return _send_stored_media(method, payload, media_id)


def _invalid_file(result):
    text = str(result.get("description", "")).lower()
    return result.get("error_code") == 400 and any(
        marker in text for marker in ("file identifier", "file_id", "file reference", "file_reference"))

def _message_metadata(message):
    """Retain Telegram file references and the original formatting."""
    media_fields = ("photo", "video", "animation", "document", "audio", "voice", "video_note", "sticker")
    content_type = next((k for k in media_fields if message.get(k)), "text" if message.get("text") is not None else "other")
    if content_type == "other":
        return None
    metadata = {
        "saved_at": datetime.now(timezone.utc).replace(tzinfo=None),
        "text": message.get("text"),
        "entities": message.get("entities"),
        "caption": message.get("caption"),
        "caption_entities": message.get("caption_entities"),
        "reply_markup": message.get("reply_markup"),
        "content_type": content_type,
    }
    if content_type != "text":
        item = message.get(content_type) or {}
        if content_type == "photo":
            photos = message.get("photo") or []
            file_id = photos[-1].get("file_id") if photos else None
        else:
            file_id = item.get("file_id")
        if not file_id:
            return None
        for flag in ("has_media_spoiler", "show_caption_above_media"):
            if message.get(flag):
                metadata[flag] = True
        metadata["telegram_file_id"] = file_id
        if content_type == "photo":
            metadata["media_file_unique_id"] = (photos[-1].get("file_unique_id") if photos else None)
        else:
            metadata["media_file_unique_id"] = item.get("file_unique_id")
    return metadata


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


def _button_style(button):
    return {k: button[k] for k in ("style", "icon_custom_emoji_id") if k in button}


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
                values.append({"text": button.get("text") or "Open", **_button_style(button), "url": button["url"], "enabled": True})
            if len(values) == 4:
                return values
    return values


def _migrate_legacy_start_settings():
    with config_lock:
        _split_legacy()
        if mongo_ready and not legacy_start_migration_checked:
            raise PyMongoError("Incomplete legacy settings")


def _split_legacy():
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
            media = {k: v for k, v in legacy.items() if k != "_id"}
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
                        urls.append({"text": button.get("text") or "Open", **_button_style(button),
                                     "url": button["url"], "enabled": True})
                    if len(urls) == 4:
                        break
                if len(urls) == 4:
                    break
            if urls and not _replace_settings_document("start_buttons", {"buttons": urls}):
                return
        mongo_db.settings.update_one({"_id":"start_message"}, {"$set":{"split":True}})
        _invalidate_start_settings_cache()
        legacy_start_migration_checked = True
        log.info("Migrated legacy Start configuration into separate caption, media, and button settings")
    except Exception:
        log.error("Could not migrate legacy Start configuration; keeping the original document")


def _start_prompt_text(kind, slot=None, step=None):
    variables = (
        "\n\n<i><b>Available variables</b></i>\n"
        "<code>{user_name}</code> — <i>your Telegram display name</i>\n"
        "<code>{mention}</code> — <i>your clickable Telegram mention</i>\n"
        "<code>{bot_name}</code> — <i>the bot's display name</i>\n"
        "<code>{bot_mention}</code> — <i>the bot's clickable profile link</i>"
    )
    if kind == "caption":
        return "<i>Send the new welcome caption as a text message.</i>" + variables
    if kind == "media":
        return "<i>Only GIFs and images are supported. Send the new start media here.</i>"
    if step == "url":
        return f"<i>Send the full website URL to open when someone taps button {slot}.</i>"
    return f"<i>Send the label to display on button {slot} in your welcome message.</i>"


def _input_prompt(uid, text):
    """Keep the previous prompt usable until its replacement is confirmed."""
    old = set(page_messages.get(uid, ()))
    result = send_text(uid, text, parse_mode="HTML")
    fresh = _sent(result)
    if fresh:
        if uid in joinmessage_pending:
            settings_prompts[uid] = fresh
        old.discard(fresh)
        page_messages.setdefault(uid, set()).difference_update(old)
        _delete(uid, old)
    return result


def _open_setup(setup):
    uid, kind = setup["chat_id"], setup["kind"]
    parent = "buttons" if kind == "button" else kind
    title = kind.upper()
    if kind == "button":
        title = "BUTTON LABEL"
        if setup["step"] == "url":
            parent = f"button:{setup['slot']}"
            title = "BUTTON URL"
    body = {
        "CAPTION": "This caption appears alongside the media in your welcome message.",
        "MEDIA": "Your welcome message can include a custom image or animation.",
        "BUTTON LABEL": "This label appears on the link button below your welcome message.",
        "BUTTON URL": "This link opens when someone taps your custom welcome button.",
    }[title]
    result = tg(
        "editMessageText",
        {
            "chat_id": uid,
            "message_id": setup["message_id"],
            "text": f"<b><u>EDIT {title}</u></b>\n\n<i>{body}</i>",
            "parse_mode": "HTML",
            "reply_markup": _route(
                {"inline_keyboard": [[{"text": "❮❮ ʙᴀᴄᴋ", "callback_data": "startcfg:" + parent}]]}, uid
            ),
            "disable_web_page_preview": True,
        },
        timeout=10,
        panel=True,
    )
    if not result.get("ok") and "not modified" not in result.get("description", "").lower():
        return
    setup["message_id"] = settings_panels.get(uid, setup["message_id"])
    prompt = _input_prompt(uid, _start_prompt_text(kind, setup.get("slot"), setup.get("step")))
    if _sent(prompt):
        start_setup_pending[uid] = setup
    elif not prompt.get("unknown"):
        restored = _edit_start_panel(uid, setup["message_id"], "buttons" if kind == "button" else kind)
        if restored and restored.get("ok"):
            _leave_page(uid)


def _clear_start_setup(user_id):
    start_setup_pending.pop(int(user_id), None)


def _delete_user_input(message):
    chat_id, message_id = (message.get("chat") or {}).get("id"), message.get("message_id")
    if chat_id and message_id:
        tg("deleteMessage", {"chat_id": int(chat_id), "message_id": int(message_id)}, timeout=8)


def _save_start_button(slot, value):
    with config_lock:
        return _write_slot(slot, value)


def _write_slot(slot, value):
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
        log.error("Could not remove Start button settings")
        return False


def _default_about_text():
    """Render the About copy owned exclusively by about.py."""
    return build_about_text(_bot_mention())


def _about_page_keyboard(callback_data="about:back"):
    """Show only the stateless Back button while an About page is open."""
    return {"inline_keyboard": [[{"text": "❮❮ ʙᴀᴄᴋ", "callback_data": callback_data}]]}


def _about_enabled():
    if not mongo_ready:
        return True
    record = _db_get("about_enabled")
    return bool(record.get("enabled", True)) if record else True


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
                row.append({"text": item["text"], "url": item["url"], **_button_style(item)})
        if row:
            rows.append(row)
    if _about_enabled():
        rows.append([{"text": "ᴀʙᴏᴜᴛ", "callback_data": "about:open"}])
    return {"inline_keyboard": rows}


def _start_settings_keyboard(page="main", back_to_settings=False):
    buttons = _start_button_records()
    if page == "caption":
        return {"inline_keyboard": [
            [{"text": "ᴇᴅɪᴛ", "callback_data": "startcfg:caption_edit"},
             {"text": "sᴇᴇ", "callback_data": "startcfg:caption_show"}],
            [{"text": "ᴅᴇғᴀᴜʟᴛ", "callback_data": "startcfg:caption_default"}],
            [{"text": "❮❮ ʙᴀᴄᴋ", "callback_data": "startcfg:main"}],
        ]}
    if page == "media":
        row = [{"text": "✚ ᴀᴅᴅ", "callback_data": "startcfg:media_edit"}]
        if _start_media_record():
            row.append({"text": "ʀᴇᴍᴏᴠᴇ", "callback_data": "startcfg:media_remove"})
        return {"inline_keyboard": [
            row,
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
                "<i>Edit the welcome caption or restore the default text for /start.</i>")
    elif page == "media":
        body = ("<b><u>MEDIA</u></b>\n\n"
                "<i>Choose an image or GIF to display with your welcome message.</i>")
    elif page == "buttons":
        states = []
        for index in range(4):
            item = buttons[index] if index < len(buttons) else {}
            state = "ON ✅" if _start_button_enabled(item) else "OFF ❌"
            states.append(f"<i>Button {index + 1}: <b><i>{state}</i></b></i>")
        body = ("<b><u>START BUTTONS</u></b>\n\n"
                "<i>Choose which buttons appear below your welcome message.</i>\n\n" + "\n".join(states))
    else:
        about_state = "Enabled ✅" if _about_enabled() else "Disabled ❌"
        body = ("<b><u>START MESSAGE</u></b>\n\n"
                "<i>Customize your bot's start message using the following options.</i>\n\n"
                f"<i>Caption: <b><i>{caption_state}</i></b></i>\n"
                f"<i>Media: <b><i>{media_state}</i></b></i>\n"
                f"<i>About: <b><i>{about_state}</i></b></i>")
    return (f"<i>{html.escape(notice)}</i>\n\n" if notice else "") + body


def _route(markup, owner):
    # Carry the root in the callback itself, including after a process restart.
    if owner in nested_panels:
        for row in markup["inline_keyboard"]:
            for button in row:
                if button["callback_data"].startswith("startcfg:"):
                    button["callback_data"] = "nested:" + button["callback_data"]
    return markup


def _edit_start_panel(chat_id, message_id, page="main", notice=None):
    return tg("editMessageText", {
        "chat_id": int(chat_id), "message_id": int(message_id),
        "text": _start_panel_text(page, notice), "parse_mode": "HTML",
        "reply_markup": _route(_start_settings_keyboard(page, back_to_settings=(page == "main" and chat_id in nested_panels)), chat_id), "disable_web_page_preview": True,
    }, panel=True)


def _start_keyboard_for_edit(callback_data="about:open"):
    """Rebuild the exact current Start keyboard and replace only its final About callback."""
    rows = [list(row) for row in _start_button_keyboard().get("inline_keyboard", [])]
    if rows and rows[-1] and rows[-1][0].get("callback_data") == "about:open":
        rows[-1][0]["callback_data"] = callback_data
    return {"inline_keyboard": rows}


def _start_content_for_edit(user, caption_doc):
    """Recreate the active Start caption/text for stateless About -> Back navigation."""
    if caption_doc and caption_doc.get("text") is not None:
        raw = caption_doc.get("text") or ""
        value, entities = _replace_vars_with_entities(raw, caption_doc.get("entities"), user, None)
        parse_mode = None
    else:
        value, entities, parse_mode = _replace_vars_html(DEFAULT_START, user), None, "HTML"
    return value, entities, parse_mode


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
    with config_lock:
        caption = _start_caption_record()
        keyboard = _start_keyboard_for_edit()
    original_text, entities, parse_mode = _start_content_for_edit(user, caption)
    content_field = "text" if message.get("text") is not None else "caption"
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


default_photo = None


@lru_cache(maxsize=1)
def _asset_key(path):
    with open(path, "rb") as source:
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    return f"default_photo:{BOT_TOKEN.partition(':')[0]}:{digest}"


def _default_send(path, payload):
    global default_photo
    while True:
        current = default_photo
        if current:
            result = tg("sendPhoto", dict(payload, photo=current))
            if not _invalid_file(result):
                return result
        with asset_lock:
            if default_photo != current:
                continue
            key = _asset_key(path)
            if not current and mongo_ready:
                cached = mongo_db.settings.find_one({"_id":key}, {"file_id":1})
                if cached and cached.get("file_id"):
                    default_photo = cached["file_id"]
                    continue
            data = {k: json.dumps(v, ensure_ascii=False) if isinstance(v,(dict,list)) else v
                    for k,v in payload.items()}
            with open(path, "rb") as source:
                raw = source.read()
            png = raw.startswith(b"\x89PNG")
            photo = ("default_start.png" if png else "default_start.jpg", raw, "image/png" if png else "image/jpeg")
            result = retry(_once, "sendPhoto", data, 25, {"photo":photo}, stop=stop, cancel=getattr(joining,"cancel",None))
            photos = (result.get("result") or {}).get("photo") or []
            if result.get("ok") and photos:
                default_photo = photos[-1]["file_id"]
                if mongo_ready:
                    try:
                        mongo_db.settings.update_one({"_id":key},{"$set":{"file_id":default_photo}},upsert=True)
                    except PyMongoError:
                        log.warning("Default file reference cached locally only")
            return result


def _send_saved_start(chat_id, user):
    """Send the active caption/media configuration and the four fixed URL button slots."""
    with config_lock:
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
        payload = {"chat_id": chat_id, "caption": caption, "reply_markup": keyboard}
        if parse_mode:
            payload["parse_mode"] = parse_mode
        elif entities:
            payload["caption_entities"] = entities
        result = _default_send(image_path, payload)
        if result.get("ok") or result.get("unknown") or result.get("error_code") != 400:
            return result
    if parse_mode:
        return tg("sendMessage", dict(chat_id=chat_id, text=caption, parse_mode="HTML", disable_web_page_preview=True, reply_markup=keyboard))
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
        text = "<i>" + html.escape(plain) + "</i>"
        kwargs["parse_mode"] = "HTML"
    payload = {"chat_id": int(chat_id), "text": text}
    payload.update(kwargs)
    return _remember(chat_id, tg("sendMessage", payload, panel=bool(payload.get("reply_markup"))))


def is_global_admin(user_id):
    return int(user_id or 0) in ADMIN_IDS


def _send_owner_commands_panel(chat_id, user_id):
    """Send the fresh command panel first, then clean up the previous panel."""
    panel_text = (
        "<i><b><u>OWNER COMMANDS</u></b>\n\n"
        "<b>/start</b> — Show the welcome message\n"
        "<b>/settings</b> — Open bot settings\n"
        "<b>/setstart</b> — Configure the Start message\n"
        "<b>/default</b> — Restore built-in Start defaults\n"
        "<b>/joinmessage</b> — Configure the approval message\n"
        "<b>/empty</b> — Remove the saved approval message\n"
        "<b>/broadcast</b> — Copy a message to registered users\n"
        "<b>/pbroadcast</b> — Broadcast and pin a message in user chats\n"
        "<b>/stats</b> — View bot statistics\n"
        "<b>/cancel</b> — Cancel setup or an active broadcast\n"
        "<b>/commands</b> — Refresh this command panel</i>"
    )
    result = send_text(chat_id, panel_text, parse_mode="HTML", disable_web_page_preview=True)
    return result


def _sent(result):
    return (result.get("result") or {}).get("message_id") if result and result.get("ok") else None


def _delete(chat, ids):
    ids = list(dict.fromkeys(i for i in ids if i))
    for start in range(0, len(ids), 100):
        tg("deleteMessages", {"chat_id": chat, "message_ids": ids[start:start+100]})


def _remember(chat, result):
    mid = _sent(result)
    if mid and chat in OWNER_IDS:
        messages = page_messages.setdefault(chat, set())
        messages.add(mid)
        if len(messages) > 64:
            oldest = min(messages)
            messages.remove(oldest)
            _delete(chat, [oldest])
    return result


def _forget_inputs(uid):
    timer = broadcast_timers.pop(uid, None)
    if timer:
        timer.cancel()
    broadcast_pending.discard(uid)
    broadcast_prompts.pop(uid, None)
    broadcast_modes.pop(uid, None)
    settings_prompts.pop(uid, None)
    joinmessage_pending.discard(uid)
    _clear_start_setup(uid)


def _leave_page(uid):
    _forget_inputs(uid)
    _delete(uid, page_messages.pop(uid, set()))


def _broadcast_wait_expired(uid, expected):
    with owner_locks[uid]:
        if broadcast_prompts.get(uid) != expected:
            return
        _forget_inputs(uid)
        if _sent(send_text(uid, "Broadcast cancelled because no message arrived within 30 seconds.")):
            _delete(uid, [expected])
            page_messages.get(uid, set()).discard(expected)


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
    return {"inline_keyboard": [
        [{"text": "sᴛᴀʀᴛ", "callback_data": "settings:start"}],
        [{"text": "ᴊᴏɪɴ ᴍᴇssᴀɢᴇ", "callback_data": "settings:join"}],
    ]}
def _settings_page_text(page="main"):
    if page == "join":
        state = "Enabled ✅" if get_join_message() else "Not Set ❌"
        return ("<b><u>JOIN MESSAGE</u></b>\n\n"
                f"<i>Status: <b>{state}</b></i>\n\n"
                "<i>Manage the message delivered after a join request is approved.</i>")
    return ("<b><u>SETTINGS</u></b>\n\n"
            f"<i>✰ Name: {_bot_mention()}</i>\n\n"
            "<i>Manage the welcome message and the message sent after approval.</i>")


def _show_settings_panel(chat_id, user_id, page="main", direct=False):
    fields = dict(text=_settings_page_text(page), parse_mode="HTML",
                  reply_markup=_settings_keyboard(page, user_id in nested_panels and not direct),
                  disable_web_page_preview=True)
    if direct:
        return send_text(chat_id, **fields)
    return tg("editMessageText", dict(chat_id=chat_id, message_id=settings_panels[user_id], **fields), panel=True)


def _command(uid, user, command):
    chat_id = uid
    if command != "/start" and not is_global_admin(uid):
        return
    if command == "/start":
        result = _send_saved_start(uid, user)
        try:
            _record_start_activity(uid)
        except PyMongoError:
            joining.uncertain = True
            log.warning("Start accounting needs review")
        return result
    if command == "/commands":
        return _send_owner_commands_panel(uid, uid)
    if command in ("/settings", "/joinmessage"):
        return _show_settings_panel(uid, uid, "join" if command == "/joinmessage" else "main", direct=True)
    if command == "/setstart":
        _migrate_legacy_start_settings()
        return send_text(uid, _start_panel_text(), parse_mode="HTML",
                         reply_markup=_start_settings_keyboard(), disable_web_page_preview=True)
    if command == "/default":
        if not mongo_ready:
            return send_text(uid, "The database is temporarily unavailable. Please try again later.")
        try:
            mongo_db.settings.delete_many({"_id": {"$in": ["start_message", "start_caption", "start_media", "start_buttons"]}})
            _invalidate_start_settings_cache()
        except Exception:
            log.error("Could not restore default /start message")
            return send_text(uid, "Could not restore the default welcome message.")
        return send_text(uid, "✨ The default welcome message has been restored.")
    if command == "/stats":
        if not mongo_ready or registry is None:
            return send_text(uid, "Statistics are temporarily unavailable. Please try again.")
        stats = mongo_db.stats.find_one({"_id": "global"}, {"counting":0})
        uptime = max(0, int(time.time() - started_at))
        hours, rem = divmod(uptime, 3600)
        mins = rem // 60
        user_count = registry.count()
        lines = [
            "<b><u>JOINBOT STATISTICS</u></b>",
            "",
            f"🗄️ <i>Database</i>  <b>{'🟢 Connected' if mongo_ready else '🔴 Unavailable'}</b>",
            f"👥 <i>Registered users</i>  <b>{user_count:,}</b>",
            "",
            f"📥 <i>Join requests</i>  <b>{(stats or {}).get('requests', 0):,}</b>",
            f"✅ <i>Successfully approved</i>  <b>{(stats or {}).get('approved', 0):,}</b>",
            f"⚠️ <i>Failed approvals</i>  <b>{(stats or {}).get('failed', 0):,}</b>",
            f"❔ <i>Unconfirmed approvals</i>  <b>{(stats or {}).get('unresolved', 0):,}</b>",
            f"✉️ <i>Start commands</i>  <b>{(stats or {}).get('starts', 0):,}</b>",
            "",
            f"⏱ <i>Process uptime</i>  <b>{hours}h {mins}m</b>",
        ]
        if mongo_ready:
            report = mongo_db.broadcasts.find_one({"_id": uid}, {"state":1,"delivered":1,"failed":1,"pin_failed":1})
            if report:
                lines.extend(["", f"Last broadcast ({report['state']})",
                              f"Delivered: {report['delivered']:,} · Failed: {report['failed']:,} · Pin failures: {report['pin_failed']:,}"])
        return send_text(chat_id, "<i>" + "\n".join(lines).replace("<i>", "").replace("</i>", "") + "</i>", parse_mode="HTML")
    if command == "/cancel":
        _forget_inputs(uid)
        if broadcasts is None:
            return send_text(uid, "Setup closed. Broadcast cancellation could not be confirmed. Please retry.")
        receipt = getattr(joining, "receipt", None) or {}
        stopped = broadcasts.cancel(uid, receipt["_id"]) if receipt else broadcasts.cancel(uid)
        return send_text(uid, "✨ Broadcast cancelled." if stopped else "✨ Setup cancelled. Your saved settings are unchanged.")
    if command == "/empty":
        if clear_join_message():
            return send_text(uid, "✨ The saved join message has been disabled.")
        return send_text(uid, "Could not remove the join message. Please try again later.")
    if command in ("/broadcast", "/pbroadcast"):
        return send_text(uid, "Send the message to broadcast to all registered users. "
                         + ("It will be pinned in each chat. " if command == "/pbroadcast" else "")
                         + "Formatting, media and inline buttons will be preserved. Reply within 30 seconds or send /cancel.")


def _valid_url(value):
    try:
        parsed = urlsplit(value)
        return bool(len(value) <= 2048 and parsed.scheme in ("http", "https")
                    and parsed.hostname and parsed.username is None and parsed.port != 0
                    and not re.search(r"[\\\\\s\x00-\x1f\x7f]", value))
    except ValueError:
        return False


def _finish_command(user_id, command, source, fresh, old, previous):
    """Commit a new interface only after Telegram confirms its message ID."""
    _forget_inputs(user_id)
    nested_panels.discard(user_id)
    page_messages.pop(user_id, None)
    settings_panels.pop(user_id, None)
    if command in ("/settings", "/setstart", "/joinmessage"):
        settings_panels[user_id] = fresh
    elif is_global_admin(user_id):
        page_messages[user_id] = {fresh}
    if command in ("/broadcast", "/pbroadcast"):
        broadcast_pending.add(user_id)
        broadcast_modes[user_id] = command == "/pbroadcast"
        broadcast_prompts[user_id] = fresh
        timer = threading.Timer(30, _broadcast_wait_expired, args=(user_id, fresh))
        timer.daemon = True
        broadcast_timers[user_id] = timer
        timer.start()
    if mongo_ready:
        try:
            prior = (
                mongo_db.ui_replies.find_one_and_update(
                    {"_id": user_id}, {"$set": {"reply": fresh}}, upsert=True
                )
                or {}
            )
            if prior.get("reply"):
                old.add(prior["reply"])
        except Exception:
            log.warning("Unable to save the latest reply ID")
    _delete(user_id, [source, previous, *sorted(old - {fresh})])


def handle_admin_message(message):
    chat = message.get("chat") or {}
    user = message.get("from") or {}
    user_id = chat_id = user.get("id")
    if not user_id or chat.get("type") != "private" or chat.get("id") != user_id:
        return
    text = (message.get("text") or "").strip()
    if text.startswith("/"):
        command = text.split()[0].split("@", 1)[0].lower()
        if command != "/start" and not is_global_admin(user_id):
            return
        with owner_locks.get(user_id,threading.RLock()):
            old = set(page_messages.get(user_id, ()))
            previous = settings_panels.get(user_id)
            try:
                result = _command(user_id, user, command)
            except PyMongoError:
                send_text(user_id, "Storage is temporarily unavailable. Please try again.")
                return
            fresh = _sent(result)
            if not fresh:
                return
            _finish_command(user_id, command, message["message_id"], fresh, old, previous)
        return
    if not is_global_admin(user_id):
        return
    revision = panel_tokens.get(user_id)
    if revision and revision[1] != config_revision and (user_id in start_setup_pending or user_id in joinmessage_pending):
        _forget_inputs(user_id)
        send_text(user_id,"Settings changed. Open the page again before sending new content.")
        return
    with owner_locks.get(user_id,threading.RLock()):
        if user_id in broadcast_pending:
            if not broadcasts or not mongo_ready:
                send_text(user_id, "The database is temporarily unavailable. Try again later.")
                return
            recipients = get_registered_user_ids()
            if not registry.count():
                send_text(user_id, "No registered users are available for this broadcast.")
                return
            created = broadcasts.create(user_id, message, recipients, broadcast_modes[user_id])
            _leave_page(user_id)
            if not created:
                send_text(user_id, "A broadcast is already active or needs review. Use /cancel to stop it.")
                return
            try:
                result = tg("sendMessage", {"chat_id":user_id, "parse_mode":"HTML",
                    "text":"<i>✨ Broadcast started. Use /cancel to stop delivery or /stats to check progress.</i>"})
                if _sent(result):
                    broadcasts.progress(user_id, message["message_id"], _sent(result))
            finally:
                broadcasts.start(user_id)
            return

    setup = start_setup_pending.get(user_id)
    if setup:
        kind = setup.get("kind")
        if kind == "caption":
            if message.get("text") is None:
                _input_prompt(user_id, "<i>Please send the caption as a text message.</i>" + _start_prompt_text("caption"))
                return
            if _utf16_len(message.get("text", "")) > 1024:
                _input_prompt(user_id, "<i>The caption exceeds Telegram's 1,024-character media limit. Please try again.</i>" + _start_prompt_text("caption"))
                return
            if _replace_settings_document("start_caption", {
                "text": message.get("text", ""), "entities": message.get("entities") or [],
            }):
                _delete_user_input(message)
                _forget_inputs(user_id)
                _edit_start_panel(setup["chat_id"], setup["message_id"], "caption")
                _input_prompt(chat_id, "<i>✨ Welcome caption updated.</i>")
            else:
                _input_prompt(user_id, "<i>Could not save the caption. Please try again.</i>" + _start_prompt_text("caption"))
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
                _input_prompt(user_id, "<i>Only GIFs and images are supported. Send the new start media here.</i>")
                return
            if not _message_metadata_precheck(message):
                _input_prompt(user_id, "<i>Choose a welcome image or GIF no larger than 10 MiB and send it again.</i>")
                return
            metadata = _message_metadata(message)
            if not metadata or metadata.get("content_type") == "text":
                _input_prompt(user_id, "<i>Could not save this welcome media. Please try another image or GIF.</i>")
                return
            metadata["caption"] = None
            metadata["caption_entities"] = None
            if _replace_settings_document("start_media", metadata):
                _delete_user_input(message)
                _forget_inputs(user_id)
                _edit_start_panel(setup["chat_id"], setup["message_id"], "media")
                _input_prompt(chat_id, "<i>✨ Welcome media added.</i>")
            else:
                _input_prompt(user_id, "<i>Could not save the welcome media. Please send the image or GIF again.</i>")
            return
        if kind == "button" and setup.get("step") == "text":
            value = str(message.get("text") or "")
            if not value.strip() or _utf16_len(value) > 64:
                _input_prompt(user_id, f"<i>Button text must contain 1–64 characters. Send the text for Button {setup['slot']} again.</i>")
                return
            _open_setup(dict(setup,step="url",button_text=value,label_id=message["message_id"]))
            return
        if kind == "button" and setup.get("step") == "url":
            value = str(message.get("text") or "").strip()
            if not _valid_url(value):
                _input_prompt(user_id, "<i>Please send a valid http:// or https:// URL.</i>" +
                                         _start_prompt_text("button", setup["slot"], "url"))
                return
            slot = int(setup["slot"])
            if _save_start_button(slot, {"text": setup["button_text"], "url": value, "enabled": True}):
                _delete(user_id,[setup.get("label_id"),message["message_id"]])
                _forget_inputs(user_id)
                _edit_start_panel(setup["chat_id"], setup["message_id"], "buttons")
                _input_prompt(chat_id, f"<i>✨ Welcome button {slot} added.</i>")
            else:
                _input_prompt(user_id, "<i>Could not save the button URL. Please try again.</i>" +
                                         _start_prompt_text("button", slot, "url"))
            return

    with joinmessage_lock:
        pending = user_id in joinmessage_pending
    if not pending:
        return
    if not mongo_ready:
        _input_prompt(chat_id,"<i>Storage is temporarily unavailable. Please try again.</i>")
        return
    if not _message_metadata_precheck(message):
        send_text(chat_id, "❌ Media save failed. Ensure the file is 10 MiB or smaller, then try again.")
        return
    saved = save_join_message_from_admin(message)
    if saved:
        _delete_user_input(message)
        with joinmessage_lock:
            joinmessage_pending.discard(user_id)
        _forget_inputs(user_id)
        if user_id in settings_panels:
            _show_settings_panel(chat_id, user_id, "join")
        _input_prompt(chat_id, "<i>✨ Join message saved successfully.</i>")
    else:
        _input_prompt(chat_id, "<i>Could not save the join message. Please try again.</i>")


def _send_personalized_join_message(saved, user, chat, user_chat_id):
    """Send the exact saved join-message document through the same formatter as /start."""
    if not saved or not user_chat_id:
        return
    # Use the already-loaded saved document so caption, entities, media and inline
    # keyboard all come from the same configuration snapshot.
    result = _copy_saved_message(saved, user_chat_id, user, chat)
    if not result or not (result.get("ok") or result.get("wait")):
        log.warning("Join Message delivery unconfirmed or refused")
    return result


def _welcome_once(*args):
    joining.active = True
    try:
        return _send_personalized_join_message(*args)
    finally:
        joining.active = False


def handle_join_request(update):
    joins.accept([update])


def handle_callback_query(callback):
    data = str(callback.get("data") or "")
    user = callback.get("from") or {}
    user_id = int(user.get("id") or 0)
    message = callback.get("message") or {}
    chat_id = int((message.get("chat") or {}).get("id") or 0)
    message_id = int(message.get("message_id") or 0)
    if not user_id or chat_id != user_id or not message_id:
        return
    if data.startswith("v|"):
        parts = data.split("|", 2)
        current = panel_tokens.get(user_id)
        if (len(parts) != 3 or not current or current[:2] != (parts[1],config_revision)
                or data not in current[2]):
            tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                "text":"This page has changed. Reopen it with the command.", "show_alert":True})
            return
        data = parts[2]
    elif user_id in panel_tokens and data.startswith(("settings:", "startcfg:", "nested:", "joincfg:")):
        return
    if data.startswith("joincfg:"):
        data = {"open": "settings:join", "set": "settings:join_set", "preview": "settings:join_preview",
                "remove": "settings:join_remove"}.get(data.split(":")[1], "")
    nested = data.startswith("nested:")
    data = data.removeprefix("nested:")
    if (data not in {"about:open", "startcfg:caption_show", "startcfg:caption_default",
                      "startcfg:media_remove", "startcfg:about_toggle"}
            and not data.startswith("startcfg:button:")):
        answer = tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
        if answer and answer.get("cancelled"):
            return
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
            log.warning("Could not edit Start/About message in place")
        return
    if not is_global_admin(user_id) or not data.startswith(("settings:", "startcfg:")):
        return

    if settings_panels.get(user_id) != message_id:
        return
    if nested or data in ("settings:join", "settings:start"):
        nested_panels.add(user_id)
    elif data.startswith("startcfg:") or data == "settings:main":
        nested_panels.discard(user_id)
    elif data.startswith("settings:join_"):
        rows = (message.get("reply_markup") or {}).get("inline_keyboard", [])
        if any(b.get("callback_data") == "settings:main" for row in rows for b in row):
            nested_panels.add(user_id)
    if data.startswith("settings:"):
        action = data.split(":", 1)[1]
        if action in ("main", "join", "start"):
            if action == "start":
                _migrate_legacy_start_settings()
                result = _edit_start_panel(chat_id, message_id)
            else:
                result = _show_settings_panel(chat_id, user_id, action)
            if result.get("ok") or "not modified" in result.get("description", "").lower():
                _leave_page(user_id)
        elif action == "join_set":
            prompt = _input_prompt(chat_id,
                "<i>Send the text or media post to deliver after approval. Formatting and inline buttons are preserved. "
                "Use </i><code>{mention}</code><i>, </i><code>{chat}</code><i> or </i><code>{bot_mention}</code><i>. Send /cancel to stop.</i>")
            if _sent(prompt):
                joinmessage_pending.add(user_id)
                settings_prompts[user_id] = _sent(prompt)
        elif action == "join_preview":
            saved = get_join_message()
            if saved:
                previous = set(page_messages.get(user_id, set())) - {settings_prompts.get(user_id)}
                result = _remember(user_id, _copy_saved_message(saved, chat_id, user))
                if _sent(result):
                    page_messages.get(user_id,set()).difference_update(previous)
                    _delete(user_id,previous)
                if not result or not result.get("ok"):
                    send_text(chat_id, "<i>Could not preview the saved Join Message.</i>", parse_mode="HTML")
            else:
                send_text(chat_id, "<i>No Join Message is currently saved.</i>", parse_mode="HTML")
        elif action == "join_remove":
            if clear_join_message():
                _leave_page(user_id)
                _show_settings_panel(chat_id, user_id, "join")
                send_text(chat_id, "<i>✨ Saved Join Message removed.</i>", parse_mode="HTML")
            else:
                send_text(chat_id, "<i>Could not remove the Join Message. Check the database connection.</i>", parse_mode="HTML")
        return

    if data.startswith("startcfg:"):
        action = data.split(":", 1)[1]
        if action in ("main", "caption", "media", "buttons"):
            result = _edit_start_panel(chat_id, message_id, action)
            if result.get("ok") or "not modified" in result.get("description", "").lower():
                _leave_page(user_id)
        elif action == "about_toggle":
            enabled = not _about_enabled()
            if _db_set("about_enabled", {"enabled": enabled}):
                _edit_start_panel(chat_id, message_id, "main")
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
            else:
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                    "text": "Could not update About availability.", "show_alert": True})
        elif action == "caption_edit":
            _open_setup({"kind":"caption","chat_id":chat_id,"message_id":message_id})
        elif action == "caption_show":
            import html
            caption_record = _start_caption_record() or {}
            current = caption_record.get("text")
            if current is None:
                current = _replace_vars_html(DEFAULT_START, user)
            else:
                current, _ = _replace_vars_with_entities(current, caption_record.get("entities") or [], user, None)
            visible = html.unescape(re.sub(r"</?[^>]+>", "", str(current))) if caption_record.get("text") is None else current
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
                        "text": "✨ Default caption restored.", "show_alert": True})
                except Exception:
                    log.error("Could not restore the default Start caption")
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                        "text": "Could not restore the default caption.", "show_alert": True})
            else:
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                    "text": "Could not restore the default caption. Database unavailable.", "show_alert": True})
        elif action == "media_edit":
            _open_setup({"kind":"media","chat_id":chat_id,"message_id":message_id})
        elif action == "media_remove":
            if mongo_ready:
                try:
                    mongo_db.settings.delete_one({"_id": "start_media"})
                    _invalidate_start_settings_cache()
                    _leave_page(user_id)
                    _edit_start_panel(chat_id, message_id, "media")
                    send_text(chat_id, "<i>✨ Welcome media removed.</i>", parse_mode="HTML")
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
                except Exception:
                    log.error("Could not remove custom Start media")
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                        "text": "Could not remove the media. Please try again.", "show_alert": True})
            else:
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                    "text": "Could not remove the media. Database unavailable.", "show_alert": True})
        elif action.startswith("button:"):
            raw_slot = action.split(":", 1)[1]
            slot = int(raw_slot) if raw_slot in ("1", "2", "3", "4") else 0
            if not 1 <= slot <= 4:
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                    "text": "Invalid button slot.", "show_alert": True})
                return
            buttons = list(_start_button_records())
            while len(buttons) < 4:
                buttons.append({})
            current = buttons[slot - 1] if isinstance(buttons[slot - 1], dict) else {}
            if _start_button_enabled(current):
                saved = _save_start_button(slot, {})
                if saved:
                    _leave_page(user_id)
                    _edit_start_panel(chat_id, message_id, "buttons")
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
                else:
                    tg("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                        "text": "Could not update this button. Please try again.", "show_alert": True})
            else:
                _open_setup({"kind":"button","step":"text","slot":slot,"chat_id":chat_id,"message_id":message_id})
                tg("answerCallbackQuery", {"callback_query_id": callback.get("id")})
        return

def process_update(update):
    if update.get("callback_query") is not None:
        handle_callback_query(update["callback_query"])
    elif update.get("chat_join_request") is not None:
        handle_join_request(update)
    elif update.get("message"):
        handle_admin_message(update["message"])


poller_state = {"alive": False, "last_success": None, "last_error": None, "tick": 0, "waiting": 0}
owner_locks = {uid:threading.RLock() for uid in OWNER_IDS}


def _actor(update):
    item = update.get("message") or update.get("callback_query") or {}
    return (item.get("from") or {}).get("id")


_commands = {
    "start",
    "setstart",
    "default",
    "joinmessage",
    "empty",
    "broadcast",
    "pbroadcast",
    "stats",
    "cancel",
    "commands",
    "settings",
}
cancellations = {uid: threading.Event() for uid in OWNER_IDS}
review_days = 30


def _expires(days):
    return datetime.now(timezone.utc) + timedelta(days=days)


class Inbox:
    """Mongo holds the backlog. At most four actors per lane can run at once."""

    def __init__(self, pool, lane):
        self.pool = pool
        self.lane = lane
        self.lock = threading.Lock()
        self.busy = set()
        self.runners = 0
        self.epoch = 0

    def kick(self):
        with self.lock:
            self.epoch += 1
            if self.runners >= 4:
                return
            self.runners += 1
        self.pool.submit(self.run)

    def run(self):
        while True:
            with self.lock:
                if stop.is_set():
                    self.runners -= 1
                    return
                version, busy = self.epoch, list(self.busy)
            try:
                row = mongo_db.receipts.find_one(
                    {"state": "pending", "lane": self.lane, "destination": {"$nin": busy}}, sort=[("_id", 1)]
                )
            except PyMongoError:
                stop.wait(3)
                continue
            with self.lock:
                if not row:
                    if version != self.epoch:
                        continue
                    self.runners -= 1
                    return
                uid = row["destination"]
                if uid in self.busy:
                    continue
                self.busy.add(uid)
            try:
                _run_actor(row)
            finally:
                with self.lock:
                    self.busy.remove(uid)
                    self.epoch += 1


lanes = {"owner": Inbox(owners, "owner"), "public": Inbox(public, "public")}


def _resume_wait(row):
    """Finish exactly one interrupted API step, never replay the owner mutation."""
    cancel = joining.cancel
    while (delay := row["due"] - time.time()) > 0:
        if (cancel or stop).wait(min(delay, threading.TIMEOUT_MAX)):
            return
    op = row["resume"]
    files = None
    if attachment := op.get("file"):
        if attachment["media_id"] is not None:
            reader = media_bucket.open_download_stream(ObjectId(attachment["media_id"]))
        else:
            reader = open(os.path.join(os.path.dirname(__file__), "assets", "default_start.jpg"), "rb")
        try:
            data = reader.read(MAX_MEDIA_BYTES + 1)
        finally:
            reader.close()
        if hashlib.sha256(data).hexdigest() != attachment["digest"]:
            raise ValueError("Pending asset has changed")
        files = {attachment["field"]: (attachment["filename"], data, attachment["mime"])}
    result = retry(_once, op["method"], op["payload"], op["timeout"], files, stop=stop, cancel=cancel)
    command = row["operation"]
    if command.startswith("/") and op["method"].startswith("send") and (fresh := _sent(result)):
        uid = row["destination"]
        if command == "/start":
            _record_start_activity(uid)
        if command in ("/settings", "/setstart", "/joinmessage"):
            keyboard = op["payload"].get("reply_markup", {}).get("inline_keyboard", [])
            actions = frozenset(b["callback_data"] for line in keyboard for b in line)
            if actions:
                token = next(iter(actions)).split("|")[1]
                panel_tokens[uid] = (token, config_revision, actions)
        _finish_command(
            uid, command, row.get("source"), fresh, set(page_messages.get(uid, ())), settings_panels.get(uid)
        )
    # Session-only setup state cannot safely be fabricated after restart.
    if row["operation"] in ("input", "callback", "input_reference", "broadcast_source"):
        joining.uncertain = True


def _run_actor(row):
    key = {"_id": row["_id"]}
    uid = row["destination"]
    while not stop.is_set():
        try:
            stage = {"state": "waiting"} if "resume" in row else {"state": "running", "stage": "dispatch"}
            claim = mongo_db.receipts.update_one(dict(key, state="pending"), {"$set": stage})
            if not claim.matched_count:
                return
            break
        except PyMongoError:
            stop.wait(3)
    else:
        return
    event = row.get("command")
    joining.receipt = key
    joining.outcomes = row.get("outcomes", [])
    joining.uncertain = False
    # Only setup work belongs to a later /cancel. Never swallow unrelated
    # commands queued before it (especially /start and saved-setting resets).
    setup = row["operation"] in {
        "callback",
        "input",
        "input_reference",
        "broadcast_source",
        "/broadcast",
        "/pbroadcast",
    }
    joining.cancel = cancellations.get(uid) if setup else None
    try:
        if row["operation"] == "/cancel" and uid in cancellations:
            cancellations[uid].clear()
        if "resume" in row:
            if row["lane"] == "owner" and uid not in OWNER_IDS:
                raise PermissionError("Owner revoked")
            _resume_wait(row)
        elif not (joining.cancel and joining.cancel.is_set()):
            if row["operation"] in ("input", "input_reference", "broadcast_source"):
                with input_lock:
                    original = inputs.pop(row["_id"], None)
                if uid not in broadcast_pending and (
                    uid in start_setup_pending or uid in joinmessage_pending
                ):
                    if original is None:
                        send_text(
                            uid, "Your original input is still available. Please resend it to finish setup."
                        )
                        raise ValueError("Input unavailable")
                    event["message"].update(original)
            process_update(event)
        interrupted = joining.cancel and joining.cancel.is_set()
        state = "review" if joining.uncertain else ("cancelled" if interrupted else "done")
    except Exception as exc:
        log.error("Update requires review (%s)", type(exc).__name__)
        state = "review"
    finally:
        joining.cancel = joining.receipt = None
    change = {"state": state, "expires": _expires(review_days if state == "review" else 2)}
    remove = {"command": "", "resume": ""}
    with input_lock:
        inputs.pop(row["_id"], None)
    if state == "review":
        change["outcomes"] = joining.outcomes
        if joining.outcomes:
            unresolved = next((o for o in joining.outcomes if o["status"] == "unknown"), None)
            if unresolved:
                change.update(stage=unresolved["stage"], target=unresolved["target"])
    else:
        remove.update(
            destination="",
            source="",
            stage="",
            operation="",
            lane="",
            due="",
            target="",
            outcomes="",
            message_id="",
        )
    while not stop.is_set():
        try:
            mongo_db.receipts.update_one(key, {"$set": change, "$unset": remove})
            return
        except PyMongoError:
            stop.wait(3)


def _submit_user(uid, event, operation, source):
    lane = "owner" if uid in OWNER_IDS else "public"
    row = dict(
        state="pending",
        command=event,
        destination=uid,
        operation=operation,
        source=source,
        stage="queued",
        lane=lane,
    )
    old = mongo_db.receipts.find_one_and_update(
        {"_id": event["update_id"]}, {"$setOnInsert": row}, projection={"state": 1}, upsert=True
    )
    if old and old["state"] != "pending":
        if old["state"] in ("review", "done", "cancelled"):
            with input_lock:
                inputs.pop(event["update_id"], None)
        return
    if operation == "/cancel" and uid in cancellations:
        cancellations[uid].set()
        # The confirmation may have to wait behind a shared send cooldown.
        # Stop delivery independently, even if every owner worker is waiting.
        if broadcasts is not None:
            broadcasts.cancel(uid, event["update_id"])
    lanes[lane].kick()


# Editor content stays out of durable storage. The receipt retains a source
# reference for review if the process dies before an input can be consumed.
input_lock = threading.Lock()
inputs = {}


def dispatch_batch(batch):
    requests = [update for update in batch if "chat_join_request" in update]
    if requests:
        joins.accept(requests)
    for update in batch:
        uid = _actor(update)
        if not uid:
            continue
        callback = update.get("callback_query")
        message = (callback or {}).get("message") or update.get("message") or {}
        chat = message.get("chat") or {}
        if chat.get("id") != uid or not message.get("message_id") or chat.get("type", "private") != "private":
            continue
        source = message["message_id"]
        actor = (callback or message).get("from", {})
        user = {k: v for k, v in actor.items() if k in ("id", "first_name", "last_name", "username")}
        compact = {"chat": {"id": uid, "type": "private"}, "message_id": source}
        event = {"update_id": update["update_id"]}
        if callback:
            data = callback.get("data", "")
            if uid not in OWNER_IDS and data not in ("about:open", "about:back"):
                continue
            if message.get("text") is not None:
                compact["text"] = ""
            event["callback_query"] = {"id": callback["id"], "from": user, "data": data, "message": compact}
            operation = "callback"
        else:
            raw = (message.get("text") or "").strip()
            compact["from"] = user
            event["message"] = compact
            if raw.startswith("/"):
                operation = raw.split()[0].split("@", 1)[0].lower()
                if operation[1:] not in _commands or (operation != "/start" and uid not in OWNER_IDS):
                    continue
                compact["text"] = operation
            elif uid in OWNER_IDS:
                operation = "broadcast_source" if uid in broadcast_pending else "input"
                if message.get("reply_markup"):
                    compact["reply_markup"] = message["reply_markup"]
                # Route by session at execution time so taps and subsequent inputs
                # received together retain Telegram order.
                with input_lock:
                    if len(inputs) < 256:
                        inputs[update["update_id"]] = {k: message[k] for k in _INPUT_FIELDS if k in message}
            else:
                continue
        _submit_user(uid, event, operation, source)


_INPUT_FIELDS = (
    "text",
    "entities",
    "caption",
    "caption_entities",
    "reply_markup",
    "photo",
    "video",
    "audio",
    "animation",
    "document",
    "voice",
    "video_note",
    "sticker",
    "has_media_spoiler",
    "show_caption_above_media",
)


def _recover_receipts():
    rows = mongo_db.receipts
    rows.create_index([("state", 1), ("lane", 1), ("_id", 1)])
    # Retain the minimal identity of interrupted commands from older releases.
    rows.update_many(
        {"state": "running", "destination": {"$exists": False}, "command.message": {"$exists": True}},
        [
            {
                "$set": {
                    "destination": "$command.message.from.id",
                    "source": "$command.message.message_id",
                    "operation": "$command.message.text",
                    "stage": "legacy_dispatch",
                }
            }
        ],
    )
    # Session-bound input must never be applied to a different owner's later page.
    rows.update_many(
        {
            "state": "running",
            "command.message.text": "/cancel",
            "resume": {"$exists": False},
            "stage": "dispatch",
        },
        {"$set": {"state": "pending"}},
    )
    rows.update_many(
        {
            "$or": [
                {"state": "running"},
                {
                    "state": "pending",
                    "resume": {"$exists": False},
                    "operation": {"$in": ["input", "input_reference", "broadcast_source", "callback"]},
                },
            ]
        },
        {"$set": {"state": "review", "expires": _expires(review_days)}, "$unset": {"command": ""}},
    )
    rows.update_many({"state": "waiting", "resume": {"$exists": True}}, {"$set": {"state": "pending"}})
    for row in rows.find({"state": "pending", "lane": {"$exists": False}}):
        event = row.get("command")
        uid = _actor(event)
        rows.update_one(
            {"_id": row["_id"]},
            {
                "$set": {
                    "destination": uid,
                    "operation": event["message"]["text"],
                    "source": event["message"]["message_id"],
                    "lane": "owner" if uid in OWNER_IDS else "public",
                }
            },
        )
    for row in rows.find(
        {"state": "pending", "operation": "/cancel", "resume": {"$exists": False}}, {"destination": 1}
    ):
        uid = row["destination"]
        if uid in cancellations:
            cancellations[uid].set()
            broadcasts.cancel(uid, row["_id"])
    for lane in rows.distinct("lane", {"state": "pending"}):
        for _ in range(4):
            lanes[lane].kick()


def drain():
    if joins is not None:
        joins.drain()
    for pool in (approvals, followups, owners, public):
        pool.drain()


def _poll_wait(due):
    poller_state["waiting"] = time.monotonic() + max(0, due - time.time())
    while (remaining := due - time.time()) > 0:
        if stop.wait(min(threading.TIMEOUT_MAX, remaining)):
            break


def poll_loop():
    global offset
    poller_state["alive"] = True
    if mongo_ready:
        due = (mongo_db.runtime.find_one({"_id":"poll_wait"}) or {}).get("due",0)
        if due>time.time():
            _poll_wait(due)
    while not stop.is_set():
        try:
            result = _once("getUpdates", {"offset": offset, "timeout": 25,
                          "allowed_updates": ["message", "chat_join_request", "callback_query"]}, 35)
            if stop.is_set():
                return
            if result.get("connect_timeout"):
                poller_state["last_error"] = "connect"
                stop.wait(3)
                continue
            if result.get("wait"):
                due = result.get("until",time.time()+result["wait"])
                while mongo_ready and not stop.is_set() and time.time()<due:
                    try:
                        mongo_db.runtime.update_one({"_id":"poll_wait"},{"$max":{"due":due}},upsert=True)
                        break
                    except PyMongoError:
                        stop.wait(min(3,max(0,due-time.time())))
                _poll_wait(due)
                continue
            if not result.get("ok") or not isinstance(result.get("result"), list):
                code = result.get("error_code")
                poller_state["last_error"] = "conflict" if code == 409 else "poll"
                if code in (401, 404, 409):
                    return
                stop.wait(3)
                continue
            poller_state.update(last_success=datetime.now(timezone.utc).isoformat(),
                                tick=time.monotonic(), last_error=None)
            batch = result["result"]
            if batch:
                dispatch_batch(batch)
                offset = max(row["update_id"] for row in batch) + 1
        except Exception as exc:
            poller_state["last_error"] = "processing"
            log.warning("Polling interrupted (%s)", type(exc).__name__)
            stop.wait(3)


@app.get("/")
@app.get("/health")
def health():
    connected = bool(mongo_ready and mongo_client is not None and any(
        server.is_writable for server in mongo_client.topology_description.server_descriptions().values()))
    recent = time.monotonic() < max(poller_state["tick"] + 100, poller_state["waiting"] + 40)
    active = bool(poller_state["alive"] and not stop.is_set() and recent and (poller_state["last_success"] or poller_state["waiting"]>time.monotonic()))
    ok = bool(BOT_TOKEN and connected and active and not (joins and joins.failed)
              and not (broadcasts and broadcasts.failed))
    return jsonify(ok=ok, system="JoinBot", database_connected=connected,
                   polling_active=active, last_poll_success=poller_state["last_success"],
                   polling_error=bool(poller_state["last_error"])), 200 if ok else 503


def configure_bot_commands():
    """Publish the public menu and the priority-ordered owner menu."""
    public_commands = [
        {"command": "start", "description": "Hᴇʟʟᴏ Wᴏʀʟᴅ ✨"},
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
        {"command": "cancel", "description": "Cancel setup or broadcast"},
        {"command": "commands", "description": "Open the owner command panel"},
    ]

    # Keep the public menu minimal; admin commands are exposed only to configured admins.
    result = tg("setMyCommands", {"commands": public_commands}, timeout=10)
    if not result.get("ok"):
        log.warning("Could not set public Telegram commands")

    if mongo_ready:
        try:
            previous = mongo_db.settings.find_one_and_update(
                {"_id": "owner_menus"},
                {"$addToSet": {"ids": {"$each": sorted(ADMIN_IDS)}}}, upsert=True
            ) or {}
            for former in set(previous.get("ids", [])) - ADMIN_IDS:
                removed = tg("deleteMyCommands", {"scope": {"type": "chat", "chat_id": former}})
                if removed.get("ok"):
                    mongo_db.settings.update_one({"_id": "owner_menus"}, {"$pull": {"ids": former}})
        except Exception:
            log.error("Unable to reconcile previous owner menus")

    for admin_id in sorted(ADMIN_IDS):
        result = tg("setMyCommands", {
            "commands": admin_commands,
            "scope": {"type": "chat", "chat_id": admin_id},
        }, timeout=10)
        if not result.get("ok"):
            log.warning("Could not set an owner command menu")


def _acquire():
    now = time.time()
    try:
        mongo_db.runtime.update_one({"_id": "poller", "$or": [{"until": {"$lte": now}}, {"owner": lease_id}]},
                                    {"$set": {"owner": lease_id, "until": now + 90}}, upsert=True)
        return True
    except DuplicateKeyError:
        return False


def _renew():
    # Prevent overlap during Render replacement. Fail closed on loss of ownership.
    while not stop.wait(45):
        try:
            if _acquire():
                continue
        except PyMongoError:
            log.warning("Poller lease unavailable")
        stop.set()


def _serve():
    global joins
    while not stop.is_set():
        try:
            _connect()
            if not _acquire():
                stop.wait(10)
                continue
            break
        except Exception as exc:
            log.warning("Startup unavailable (%s)", type(exc).__name__)
            stop.wait(5)
    if stop.is_set():
        return
    threading.Thread(target=_renew, daemon=True, name="poller-lease").start()
    try:
        _restore_limits()
        mongo_db.broadcast_pages.create_index("generation")
        mongo_db.receipts.create_index("expires", expireAfterSeconds=0)
        mongo_db.receipts.create_index("state")
        _recover_receipts()
        joins = Joins(mongo_db, approvals, followups, _once, _welcome_once, get_join_message, stop)
        joins.recover()
        broadcasts.recover()
        threading.Thread(target=configure_bot_commands, daemon=True, name="commands").start()
        tg("deleteWebhook", {"drop_pending_updates": False})
        poll_loop()
    except Exception as exc:
        log.error("Polling stopped (%s)", type(exc).__name__)
    finally:
        poller_state["alive"] = False
        stop.set()


def shutdown():
    stop.set()
    for signal in cancellations.values():
        signal.set()
    if poll_thread:
        poll_thread.join(timeout=36)
    drain()
    if joins:
        joins.close()
    if mongo_ready and not (poll_thread and poll_thread.is_alive()):
        try:
            mongo_db.runtime.delete_one({"_id":"poller", "owner":lease_id})
        except PyMongoError:
            pass
    if mongo_client is not None:
        mongo_client.close()


poll_thread = None


def start_poller():
    global poller_started, poll_thread
    with poller_lock:
        if poller_started or not BOT_TOKEN or not MONGODB_URI:
            return
        poller_started = True
    poll_thread = threading.Thread(target=_serve, daemon=True, name="joinbot-poller")
    poll_thread.start()


start_poller()
