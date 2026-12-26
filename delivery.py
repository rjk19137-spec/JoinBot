"""Telegram requests and restart-safe, single-owner broadcast checkpoints."""

import logging
import math
import re
import threading
import time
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
            timeout=timeout,
            allow_redirects=False,
            **args,
        )
        try:
            result = response.json()
        except ValueError:
            result = {}
        if not isinstance(result, dict):
            result = {}
        if result.get("ok") and "result" in result:
            if method.startswith(("send", "copy")) and (
                not isinstance(result["result"], dict)
                or not result["result"].get("message_id")
            ):
                return {"ok": False, "unknown": True}
            return result
        match = FLOOD.search(str(result.get("description", "")))
        params = (
            result.get("parameters")
            if isinstance(result.get("parameters"), dict)
            else {}
        )
        limited = response.status_code == 429 or result.get("error_code") == 429
        values = [
            params.get("retry_after"),
            match and match[1]
            if response.status_code < 500 or result.get("ok") is False
            else None,
        ]
        if limited or result.get("ok") is False:
            values.append(response.headers.get("Retry-After"))
        for value in values:
            try:
                seconds = float(value)
            except (ValueError, TypeError, OverflowError):
                continue
            if math.isfinite(seconds) and seconds > 0:
                return {"ok": False, "wait": seconds}
        if limited:
            return {"ok": False, "wait": 1}
        if result.get("ok") is False and response.status_code < 500:
            return result
    except requests.RequestException:
        log.warning("Telegram transport failure for %s", method)
    return {
        "ok": False,
        "unknown": True,
        "description": "Unconfirmed Telegram response",
    }


def retry(send, *args):
    while True:
        result = send(*args)
        if not result.get("wait"):
            return result
        time.sleep(result["wait"])


class Broadcasts:
    """Store IDs and keyboard only. A copy and its optional pin are separate steps."""

    def __init__(self, collection, send, owners, clock=time.time):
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
        doc = dict(
            _id=owner,
            source=source,
            ids=list(dict.fromkeys(recipients)),
            markup=message.get("reply_markup"),
            pin=pin,
            state="active",
            index=0,
            delivered=0,
            failed=0,
            pin_failed=0,
            due=0,
            lease=0,
            generation=uuid4().hex,
            phase="copy",
        )
        try:
            self.jobs.replace_one(
                {
                    "_id": owner,
                    "state": {"$in": ["done", "cancelled"]},
                    "source": {"$lt": source},
                },
                doc,
                upsert=True,
            )
        except DuplicateKeyError:
            return False
        return True

    def progress(self, owner, source, mid):
        self.jobs.update_one(
            {"_id": owner, "source": source, "state": "active"},
            {"$set": {"progress": mid}},
        )

    def cancel(self, owner):
        result = self.jobs.update_one(
            {"_id": owner, "state": {"$in": ["active", "review"]}},
            {"$set": {"state": "cancelled"}, "$unset": {"ids": "", "markup": ""}},
        )
        with self.lock:
            event = self.events.get(owner)
            if event:
                event.set()
        return bool(result.modified_count)

    def recover(self):
        for row in self.jobs.find({"state": "active"}, {"_id": 1}):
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
        while True:
            event.clear()
            try:
                due = self.run(owner)
            except PyMongoError:
                log.exception("Broadcast checkpoint unavailable")
                due = self.clock() + 3
            if due is None:
                with self.lock:
                    if event.is_set():
                        continue
                    del self.events[owner]
                    return
            event.wait(min(threading.TIMEOUT_MAX, max(0, due - self.clock())))

    def run(self, owner):
        active = {"_id": owner, "state": "active"}
        while owner in self.owners:
            job = self.jobs.find_one(active, {"ids": 0})
            if not job:
                return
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
                if self.jobs.update_one(
                    key, {"$set": {"state": "review"}}
                ).matched_count:
                    self.notice(
                        job,
                        "Delivery status is uncertain. Review the broadcast before sending again. Use /cancel to close it.",
                    )
                return
            phase = job["phase"]
            target = self.jobs.find_one(
                key, {"ids": {"$slice": [job["index"], 1]}, "_id": 1}
            )
            if not target:
                continue
            if not target["ids"]:
                summary = (
                    f"✨ Broadcast completed. Delivered: {job['delivered']:,}. "
                    f"Failed: {job['failed']:,}. Pin failures: {job['pin_failed']:,}. "
                    f"Total registered: {job['index']:,}."
                )
                if self.jobs.update_one(
                    key,
                    {"$set": {"state": "done"}, "$unset": {"ids": "", "markup": ""}},
                ).matched_count:
                    self.notice(job, summary)
                return
            uid = target["ids"][0]
            if phase == "pin":
                method = "pinChatMessage"
                payload = dict(
                    chat_id=uid, message_id=job["copied"], disable_notification=True
                )
            else:
                method = "copyMessage"
                payload = dict(
                    chat_id=uid, from_chat_id=owner, message_id=job["source"]
                )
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
            result = self.send(method, payload, 35)
            change = {"lease": 0, "due": 0, "flight": None}
            increments = {}
            if result.get("wait"):
                change["due"] = self.clock() + result["wait"]
            elif result.get("unknown") or (
                phase == "copy"
                and result.get("ok")
                and not (result.get("result") or {}).get("message_id")
            ):
                change.update(state="review", flight=flight)
            else:
                if phase == "copy":
                    increments["delivered" if result.get("ok") else "failed"] = 1
                elif not result.get("ok"):
                    increments["pin_failed"] = 1
                if phase == "copy" and job["pin"] and result.get("ok"):
                    change.update(phase="pin", copied=result["result"]["message_id"])
                else:
                    change["phase"] = "copy"
                    increments["index"] = 1
            update = {"$set": change}
            if increments:
                update["$inc"] = increments
            if not self.jobs.update_one(
                dict(active, flight=flight), update
            ).matched_count:
                return
            if change.get("state") == "review":
                self.notice(
                    job,
                    f"Delivery to {uid} is unconfirmed. Review it before sending again. Use /cancel to close this broadcast.",
                )
                return
            if change["due"]:
                return change["due"]

    def notice(self, job, text):
        owner = job["_id"]
        if job.get("progress"):
            retry(
                self.send,
                "editMessageText",
                {
                    "chat_id": owner,
                    "message_id": job["progress"],
                    "text": f"<i>{text}</i>",
                    "parse_mode": "HTML",
                },
                35,
            )
            return
        retry(
            self.send,
            "sendMessage",
            {"chat_id": owner, "text": f"<i>{text}</i>", "parse_mode": "HTML"},
            35,
        )
