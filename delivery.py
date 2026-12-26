"""Telegram requests and restart-safe, single-owner broadcast checkpoints."""

import logging
import math
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from itertools import islice
from uuid import uuid4

import requests
from pymongo.errors import DuplicateKeyError, PyMongoError

log = logging.getLogger("joinbot")
FLOOD = re.compile(r"(?:retry[ _-]+after|flood[ _-]*wait)[ _:=-]*(\d+(?:\.\d+)?)", re.I)


def request_once(http, token, method, payload, timeout, files=None):
    args = {"data": payload, "files": files} if files else {"json": payload}
    try:
        response = http.post(
            f"https://api.telegram.org/bot{token}/{method}",
            timeout=(5, timeout),
            allow_redirects=False,
            **args,
        )
        try:
            result = response.json()
        except ValueError:
            result = {}
        if not isinstance(result, dict):
            result = {}
        if result.get("ok") is True and "result" in result:
            if method in {"approveChatJoinRequest", "pinChatMessage"} and result["result"] is not True:
                return {"ok": False, "unknown": True}
            if method.startswith(("send", "copy")) and (
                not isinstance(result["result"], dict) or not result["result"].get("message_id")
            ):
                return {"ok": False, "unknown": True}
            return result
        match = FLOOD.search(str(result.get("description", "")))
        params = result.get("parameters") if isinstance(result.get("parameters"), dict) else {}
        limited = response.status_code == 429 or result.get("error_code") == 429
        values = [
            params.get("retry_after"),
            match and match[1] if response.status_code < 500 or result.get("ok") is False else None,
        ]
        if limited or result.get("ok") is False:
            values.append(response.headers.get("Retry-After"))
        waits = []
        for value in values:
            try:
                seconds = float(value)
            except (ValueError, TypeError, OverflowError):
                continue
            if math.isfinite(seconds) and seconds > 0:
                waits.append(seconds)
        if waits or limited:
            # Telegram normally gives only a duration. Explicit global signals
            # must apply to every method, including unrelated destinations.
            description = str(result.get("description", "")).lower()
            scope = str(params.get("scope", "")).lower()
            result = {"ok": False, "wait": max(waits, default=1)}
            if (
                scope in ("bot", "global")
                or params.get("global") is True
                or re.search(r"\b(global|bot[- ]wide)\b", description)
            ):
                result["scope"] = "bot"
            elif scope in ("chat", "method"):
                result["scope"] = scope
            return result
        if result.get("ok") is False and response.status_code < 500:
            return result
    except requests.ConnectTimeout:
        return {"ok": False, "wait": 3, "connect_timeout": True}
    except requests.RequestException:
        log.warning("Telegram transport failure for %s", method)
    return {
        "ok": False,
        "unknown": True,
        "description": "Unconfirmed Telegram response",
    }


def retry(send, *args, stop=None, cancel=None):
    while not (stop and stop.is_set()) and not (cancel and cancel.is_set()):
        result = send(*args)
        if not result.get("wait"):
            return result
        if stop is None:
            time.sleep(result["wait"])
        else:
            deadline = time.monotonic() + max(
                0, result["until"] - time.time() if "until" in result else result["wait"]
            )
            while (delay := deadline - time.monotonic()) > 0:
                if (cancel or stop).wait(min(delay, threading.TIMEOUT_MAX)):
                    break
    return {"ok": False, "cancelled": True}


class Broadcasts:
    """Store IDs and keyboard only. A copy and its optional pin are separate steps."""

    def __init__(self, collection, send, owners, clock=time.time, stop=None):
        self.stop = stop or threading.Event()
        self.failed = False
        self.pages = collection.database.broadcast_pages
        self.cache = {}
        self.jobs = collection
        self.send = send
        self.owners = owners
        self.clock = clock
        self.events = {}
        self.lock = threading.Lock()

    def create(self, owner, message, recipients, pin):
        if owner not in self.owners:
            return False
        source = message["message_id"]
        generation = uuid4().hex
        # Registry streams unique IDs. Preserve duplicate filtering for legacy callers.
        stream = iter(dict.fromkeys(recipients) if isinstance(recipients, (list, tuple)) else recipients)
        count = 0
        try:
            while chunk := list(islice(stream, 1024)):
                self.pages.insert_one(
                    {"_id": f"{generation}:{count // 1024}", "generation": generation, "ids": chunk}
                )
                count += len(chunk)
        except Exception:
            self.pages.delete_many({"generation": generation})
            raise
        if not count:
            return False
        doc = dict(
            _id=owner,
            source=source,
            total=count,
            markup=message.get("reply_markup"),
            pin=pin,
            state="active",
            index=0,
            delivered=0,
            failed=0,
            pin_failed=0,
            due=0,
            lease=0,
            generation=generation,
            phase="copy",
        )
        try:
            self.jobs.replace_one(
                {
                    "_id": owner,
                    "state": {"$in": ["done", "cancelled"]},
                    "source": {"$lt": source},
                    "notice": {"$exists": False},
                },
                doc,
                upsert=True,
            )
        except DuplicateKeyError:
            self.pages.delete_many({"generation": generation})
            return False
        return True

    def progress(self, owner, source, mid):
        self.jobs.update_one(
            {"_id": owner, "source": source, "state": "active"},
            {"$set": {"progress": mid}},
        )

    def _archive_review(self, job, stage):
        """Keep just enough evidence when an owner closes or replaces a review."""
        if not job:
            return
        minimal = {
            k: job[k]
            for k in (
                "source",
                "destination",
                "index",
                "copied",
                "delivered",
                "failed",
                "pin_failed",
                "pinned",
                "flight",
                "progress",
            )
            if k in job
        }
        self.jobs.database.broadcast_reviews.update_one(
            {"_id": job["generation"] + ":" + stage},
            {
                "$setOnInsert": dict(
                    minimal,
                    owner=job["_id"],
                    stage=stage,
                    expires=datetime.now(timezone.utc) + timedelta(days=30),
                )
            },
            upsert=True,
        )

    def cancel(self, owner, update_id=None):
        result = self.jobs.find_one_and_update(
            {"_id": owner, "$or": [{"state": {"$in": ["active", "review"]}}, {"notice": {"$exists": True}}]},
            {
                "$set": {"state": "cancelled", "cancel_update": update_id},
                "$unset": {"ids": "", "markup": "", "notice": ""},
            },
        )
        with self.lock:
            event = self.events.get(owner)
            if event:
                event.set()
        if result:
            if result.get("flight") or result.get("state") == "review":
                self._archive_review(result, result["phase"])
            self.cleanup(result)
        if not result and update_id is not None:
            return bool(
                self.jobs.find_one(
                    {"_id": owner, "state": "cancelled", "cancel_update": update_id}, {"_id": 1}
                )
            )
        return bool(result)

    def cleanup(self, job):
        self.cache.pop(job["_id"], None)
        if "total" in job:
            self.pages.delete_many({"generation": job["generation"]})

    def recipient(self, job, key):
        index = job["index"]
        if "total" not in job:
            target = self.jobs.find_one(key, {"ids": {"$slice": [index, 1]}, "_id": 1})
            return target["ids"] if target else None
        if index == job["total"]:
            return []
        page, offset = divmod(index, 1024)
        name = f"{job['generation']}:{page}"
        chunk = self.cache.get(job["_id"])
        if not chunk or chunk["_id"] != name:
            chunk = self.pages.find_one({"_id": name})
            if not chunk or offset >= len(chunk["ids"]):
                self.jobs.update_one(key, {"$set": {"state": "review"}})
                return None
            self.cache[job["_id"]] = chunk
        return [chunk["ids"][offset]]

    def recover(self):
        self.jobs.database.broadcast_reviews.create_index("expires", expireAfterSeconds=0)
        for row in self.jobs.find({"$or": [{"state": "active"}, {"notice": {"$exists": True}}]}, {"_id": 1}):
            owner = row["_id"]
            if owner in self.owners:
                self.start(owner)
            else:
                self.cancel(owner)

    def start(self, owner):
        with self.lock:
            if owner in self.events:
                self.events[owner].set()
                return
            event = self.events[owner] = threading.Event()
        threading.Thread(target=self._worker, args=(owner, event), daemon=True).start()

    def _worker(self, owner, event):
        while not self.stop.is_set():
            event.clear()
            try:
                due = self.run(owner)
            except PyMongoError:
                log.warning("Broadcast checkpoint unavailable")
                due = self.clock() + 3
            except Exception:
                self.failed = True
                log.error("Broadcast worker stopped for review")
                with self.lock:
                    self.events.pop(owner, None)
                return
            if due is None:
                with self.lock:
                    if event.is_set():
                        continue
                    del self.events[owner]
                    return
            event.wait(min(threading.TIMEOUT_MAX, max(0, due - self.clock())))

    def run(self, owner):
        active = {"_id": owner, "state": "active"}
        while owner in self.owners and not self.stop.is_set():
            job = self.jobs.find_one(
                {"_id": owner, "$or": [{"state": "active"}, {"notice": {"$exists": True}}]}, {"ids": 0}
            )
            if not job:
                return
            if job.get("notice"):
                return self.notice(job)
            due = max(job["lease"], job["due"])
            if due > self.clock():
                return due
            key = dict(
                active,
                generation=job["generation"],
                index=job["index"],
                phase=job["phase"],
                lease=job["lease"],
                due=job["due"],
            )
            if job.get("flight"):
                # A crashed sender might have succeeded. Never blindly replay it.
                self.jobs.update_one(
                    key,
                    {
                        "$set": {
                            "state": "review",
                            "notice": "Delivery status is uncertain. Check the broadcast before sending again. Use /cancel to close it.",
                        }
                    },
                )
                continue
            phase = job["phase"]
            target = self.recipient(job, key)
            if target is None:
                return
            if not target:
                pinned = job["delivered"] - job["pin_failed"] if job["pin"] else 0
                summary = (
                    f"✨ Broadcast completed. Delivered: {job['delivered']:,}. "
                    f"Failed: {job['failed']:,}. Pinned: {pinned:,}. Pin failures: {job['pin_failed']:,}. "
                    f"Total registered: {job['index']:,}."
                )
                if self.jobs.update_one(
                    key,
                    {"$set": {"state": "done", "notice": summary}, "$unset": {"ids": "", "markup": ""}},
                ).matched_count:
                    self.cleanup(job)
                continue
            uid = target[0]
            if phase == "pin":
                method = "pinChatMessage"
                payload = dict(chat_id=uid, message_id=job["copied"], disable_notification=True)
            else:
                method = "copyMessage"
                payload = dict(chat_id=uid, from_chat_id=owner, message_id=job["source"])
                if job.get("markup"):
                    payload["reply_markup"] = job["markup"]
            flight = uuid4().hex
            if not self.jobs.update_one(
                key,
                {
                    "$set": {
                        "flight": flight,
                        "lease": self.clock() + 90,
                        "destination": uid,
                    }
                },
            ).matched_count:
                continue
            if self.stop.is_set():
                self.jobs.update_one(dict(active, flight=flight), {"$set": {"flight": None, "lease": 0}})
                return
            result = self.send(method, payload, 35)
            if result.get("cancelled"):
                self.jobs.update_one(dict(active, flight=flight), {"$set": {"flight": None, "lease": 0}})
                return
            change = {"lease": 0, "due": 0, "flight": None}
            increments = {}
            if result.get("wait"):
                change["due"] = result.get("until", self.clock() + result["wait"])
            elif result.get("unknown") or (
                phase == "copy" and result.get("ok") and not (result.get("result") or {}).get("message_id")
            ):
                change.update(
                    state="review",
                    flight=flight,
                    notice="Delivery is unconfirmed. Check the broadcast before sending again. Use /cancel to close it.",
                )
            else:
                if phase == "copy":
                    increments["delivered" if result.get("ok") else "failed"] = 1
                    if result.get("ok"):
                        change["copied"] = result["result"]["message_id"]
                else:
                    increments["pinned" if result.get("ok") else "pin_failed"] = 1
                if phase == "copy" and job["pin"] and result.get("ok"):
                    change.update(phase="pin", copied=result["result"]["message_id"])
                else:
                    change["phase"] = "copy"
                    increments["index"] = 1
            update = {"$set": change}
            if increments:
                update["$inc"] = increments
            while True:
                try:
                    self.jobs.update_one(dict(active, generation=job["generation"], flight=flight), update)
                    break
                except PyMongoError:
                    if self.stop.wait(3):
                        return
            if change["due"]:
                return change["due"]

    def notice(self, job):
        """Recover the final notification independently from recipient delivery."""
        owner = job["_id"]
        key = {"_id": owner, "generation": job["generation"], "notice": job["notice"]}
        if job.get("notifying"):
            # An interrupted notification may already be visible.
            if self.clock() < job["notice_lease"]:
                return job["notice_lease"]
            self._archive_review(job, "notice")
            self.jobs.update_one(
                dict(key, notifying=True), {"$unset": {"notice": ""}, "$set": {"report": "review"}}
            )
            return
        if job.get("notice_due", 0) > self.clock():
            return job["notice_due"]
        if not self.jobs.update_one(
            dict(key, notifying={"$ne": True}, notice_due=job.get("notice_due")),
            {"$set": {"notifying": True, "notice_lease": self.clock() + 90}},
        ).matched_count:
            return
        payload = {"chat_id": owner, "text": f"<i>{job['notice']}</i>", "parse_mode": "HTML"}
        method = "sendMessage"
        if job.get("progress"):
            method = "editMessageText"
            payload["message_id"] = job["progress"]
        result = self.send(method, payload, 35)
        if result.get("cancelled"):
            self.jobs.update_one(key, {"$set": {"notifying": False}})
            return
        if result.get("wait"):
            due = result.get("until", self.clock() + result["wait"])
            self.jobs.update_one(key, {"$set": {"notifying": False, "notice_due": due}})
            return due
        if (
            method == "editMessageText"
            and not result.get("ok")
            and result.get("error_code") == 400
            and (
                "not found" in result.get("description", "").lower()
                or "can't be edited" in result.get("description", "").lower()
            )
        ):
            self.jobs.update_one(key, {"$unset": {"progress": ""}, "$set": {"notifying": False}})
            return self.clock()
        if result.get("unknown"):
            self._archive_review(job, "notice")
        state = "sent" if result.get("ok") else ("review" if result.get("unknown") else "failed")
        self.jobs.update_one(key, {"$unset": {"notice": "", "notifying": ""}, "$set": {"report": state}})
