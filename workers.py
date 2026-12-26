"""Bounded execution and durable approval checkpoints for a single elected poller."""

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from queue import Empty, Queue

from pymongo import UpdateOne
from pymongo.errors import BulkWriteError, PyMongoError

log = logging.getLogger("joinbot")


class Pool:
    """Backpressure applies to submissions, never discard accepted work."""

    def __init__(self, name, workers, pending=100):
        self.executor = ThreadPoolExecutor(workers, thread_name_prefix=name)
        self.capacity = threading.BoundedSemaphore(pending + workers)
        self.condition = threading.Condition()
        self.pending = 0
        self.peak = 0

    def submit(self, fn, *args):
        self.capacity.acquire()
        with self.condition:
            self.pending += 1
            self.peak = max(self.peak, self.pending)
        future = self.executor.submit(fn, *args)
        future.add_done_callback(self._done)
        return future

    def _done(self, future):
        if future.exception():
            log.error("Worker failed (%s)", type(future.exception()).__name__)
        with self.condition:
            self.pending -= 1
            self.capacity.release()
            self.condition.notify_all()

    def drain(self):
        with self.condition:
            self.condition.wait_for(lambda: not self.pending)


class Joins:
    """Telegram can redeliver a whole unacknowledged batch. Claim before mutation.

    Only pending joins retain contact data. A crash in a mutation is ambiguous.
    Never replay that phase automatically. Retry deadlines wake a single scheduler.
    """

    def __init__(self, db, approve, follow, send, welcome, saved, stop, clock=time.time):
        self.rows = db.join_updates
        self.stats = db.stats
        self.approve, self.follow = approve, follow
        self.send, self.welcome, self.saved = send, welcome, saved
        self.stop, self.clock = stop, clock
        self.changed = threading.Condition()
        self.next_due = None
        self.failed = False
        self.results = Queue(maxsize=256)
        # Tickets cover queued work, results and follow-ups. A worker must never
        # block putting a result while the writer is scheduling the next phase.
        self.slots = threading.BoundedSemaphore(256)

    def recover(self):
        self.stats.update_one({"_id": "global"}, {"$setOnInsert": {"requests": 0}}, upsert=True)

        self.rows.create_index("expires", expireAfterSeconds=0)
        self.rows.create_index([("phase", 1), ("due", 1)])
        # Keep IDs for reconciliation, never the message body, name or template.
        for phase in ("approving", "sending"):
            self.rows.update_many(
                {"phase": phase},
                [
                    {
                        "$set": {
                            "phase": "review",
                            "stage": phase,
                            "destination": "$join.chat.id" if phase == "approving" else "$join.user_chat_id",
                            "subject": "$join.from.id",
                            "expires": datetime.now(timezone.utc) + timedelta(days=30),
                        }
                    },
                    {"$unset": ["join", "saved"]},
                ],
            )
        threading.Thread(target=self._writer, name="join-commit", daemon=True).start()
        for row in self.rows.find({"phase": "count"}):
            self.slots.acquire()
            self.results.put(("count", row, None))
        self.drain()
        if self.failed:
            raise RuntimeError("Recovery interrupted")
        # A crash after committing counters can leave guards for completed rows.
        self.stats.update_one({"_id": "global"}, {"$unset": {"counting": ""}})
        for row in self.rows.find({"phase": {"$in": ["approval", "welcome"]}}, {"phase": 1, "due": 1}):
            self.queue(row)
        threading.Thread(target=self._timer, name="join-retry", daemon=True).start()

    def queue(self, row):
        if row.get("due", 0) > self.clock():
            self.wake(row["due"])
        else:
            pool = self.approve if row["phase"] == "approval" else self.follow
            self.slots.acquire()
            pool.submit(self.resume, row["_id"], row["phase"])

    def wake(self, deadline):
        with self.changed:
            if self.next_due is None or deadline < self.next_due:
                self.next_due = deadline
                self.changed.notify()

    def _timer(self):
        while not self.stop.is_set():
            with self.changed:
                if self.next_due is None:
                    self.changed.wait()
                    continue
                delay = self.next_due - self.clock()
                if delay > 0:
                    self.changed.wait(min(delay, threading.TIMEOUT_MAX))
                    continue
                self.next_due = None
            try:
                for row in self.rows.find(
                    {"phase": {"$in": ["approval", "welcome"]}, "due": {"$gt": 0}}, {"phase": 1, "due": 1}
                ).sort("due", 1):
                    self.queue(row)
                    if row["due"] > self.clock():
                        break
            except PyMongoError:
                self.wake(self.clock() + 3)

    def prepare(self, update):
        join = update["chat_join_request"]
        if not all((join.get(k) or {}).get("id") for k in ("from", "chat")):
            log.warning("Malformed join update")
            return
        uid = update["update_id"]
        compact = {"user_chat_id": join.get("user_chat_id")}
        for field in ("from", "chat"):
            compact[field] = {
                k: join[field][k]
                for k in ("id", "first_name", "last_name", "username", "title", "is_bot")
                if k in join[field]
            }
        return {"_id": uid, "join": compact, "phase": "approval", "due": 0}

    def accept(self, batch):
        rows = [row for update in batch if (row := self.prepare(update))]
        if not rows:
            return
        try:
            self.rows.insert_many(rows, ordered=False)
        except BulkWriteError as exc:
            if exc.details.get("writeConcernErrors") or any(
                e["code"] != 11000 for e in exc.details["writeErrors"]
            ):
                raise
        for row in rows:
            self.queue(row)

    def resume(self, uid, phase):
        # Atomic claim also handles concurrent redelivery during a FloodWait.
        while not self.stop.is_set():
            try:
                row = self.rows.find_one_and_update(
                    {"_id": uid, "phase": phase, "due": {"$lte": self.clock()}},
                    {"$set": {"phase": "approving" if phase == "approval" else "sending", "due": 0}},
                )
                if row and self.stop.is_set():
                    self.rows.update_one({"_id": uid}, {"$set": {"phase": phase, "due": row["due"]}})
                    self.slots.release()
                    return
                if row:
                    self.perform(row, phase)
                else:
                    self.slots.release()
                return
            except PyMongoError:
                self.stop.wait(3)

        self.slots.release()

    def perform(self, row, phase):
        join = row["join"]
        try:
            if phase == "approval":
                result = self.send(
                    "approveChatJoinRequest",
                    {"chat_id": join["chat"]["id"], "user_id": join["from"]["id"]},
                    15,
                )
            else:
                result = self.welcome(row["saved"], join["from"], join["chat"], join["user_chat_id"])
        except Exception:
            log.error("Join operation requires review")
            result = {"unknown": True}
        if result.get("wait"):
            result = dict(result, due=result.get("until", self.clock() + result["wait"]))
        self.results.put((phase, row, result))

    def drain(self):
        self.approve.drain()
        self.results.join()
        self.follow.drain()
        self.results.join()

    def close(self):
        self.stop.set()
        self.wake(0)
        self.drain()
        self.results.put(None)

    def _writer(self):
        # Coalesce results already available, without waiting for a batch to fill.
        while True:
            item = self.results.get()
            if item is None:
                self.results.task_done()
                return
            batch = [item]
            while len(batch) < 100:
                try:
                    batch.append(self.results.get_nowait())
                except Empty:
                    break
            transferred = 0
            try:
                transferred = self._commit(batch)
            except Exception as exc:
                self.failed = True
                log.error("Join checkpoints need review (%s)", type(exc).__name__)
            finally:
                for _ in range(len(batch) - transferred):
                    self.slots.release()
                for _ in batch:
                    self.results.task_done()

    def _persist(self, operation, *args):
        while True:
            try:
                return operation(*args)
            except PyMongoError:
                if self.stop.wait(3):
                    raise

    @staticmethod
    def _change(row, phase, **values):
        update = {"$set": dict(values, phase=phase)}
        if phase in ("done", "review"):
            update["$unset"] = {"join": "", "saved": ""}
            if phase == "review":
                join = row["join"]
                approval = row.get("outcome") == "unresolved"
                update["$set"].update(
                    stage="approving" if approval else "sending",
                    destination=join["chat"]["id"] if approval else join.get("user_chat_id"),
                    subject=join["from"]["id"],
                )
            update["$set"]["expires"] = datetime.now(timezone.utc) + timedelta(
                days=30 if phase == "review" else 2
            )
        return UpdateOne({"_id": row["_id"]}, update)

    def _commit(self, batch):
        writes, counts, deadlines = [], [], []
        for phase, row, result in batch:
            if phase == "count":
                counts.append(row)
            elif result.get("cancelled"):
                writes.append(self._change(row, phase, due=0))
            elif "due" in result:
                writes.append(self._change(row, phase, due=result["due"]))
                deadlines.append(result["due"])
            elif phase == "approval":
                outcome = (
                    "unresolved"
                    if result.get("unknown")
                    else ("approved" if result.get("ok") and result.get("result") is True else "failed")
                )
                row["outcome"] = outcome
                writes.append(self._change(row, "count", outcome=outcome))
                counts.append(row)
            else:
                writes.append(
                    self._change(
                        row,
                        "review" if result.get("unknown") else "done",
                        delivered=bool(result.get("ok")),
                        message_id=(result.get("result") or {}).get("message_id"),
                    )
                )
        if writes:
            self._persist(self.rows.bulk_write, writes)
        if deadlines:
            self.wake(min(deadlines))
        if not counts:
            return 0
        # A single atomic pipeline counts each ID only once across a crash.
        ids = [row["_id"] for row in counts]
        guards = {"$ifNull": ["$counting", []]}
        fields = {"counting": {"$setUnion": [guards, ids]}}
        for key in ("requests", "approved", "failed", "unresolved"):
            affected = [row["_id"] for row in counts if key == "requests" or row["outcome"] == key]
            if affected:
                delta = {"$size": {"$setDifference": [affected, guards]}}
                fields[key] = {"$add": [{"$ifNull": ["$" + key, 0]}, delta]}
        self._persist(self.stats.update_one, {"_id": "global"}, [{"$set": fields}])
        writes, deliveries = [], []
        for row in counts:
            if row["outcome"] == "approved" and row["join"].get("user_chat_id"):
                saved = self._persist(self.saved)
                if saved:
                    row["saved"] = saved
                    writes.append(self._change(row, "welcome", saved=saved, due=0))
                    deliveries.append(row)
                    continue
            writes.append(self._change(row, "review" if row["outcome"] == "unresolved" else "done"))
        self._persist(self.rows.bulk_write, writes)
        self._persist(self.stats.update_one, {"_id": "global"}, {"$pull": {"counting": {"$in": ids}}})
        for row in deliveries:
            self.follow.submit(self.resume, row["_id"], "welcome")
        return len(deliveries)
