"""Local only. Run with PYTHONPATH set to the checkout being measured."""

import json
import logging
import os
import resource
import sys
import threading
import time
from collections import Counter
from uuid import uuid4

os.environ.update(BOT_TOKEN="", MONGODB_URI="", OWNER_IDS="11", BOT_USERNAME="demo", BOT_DISPLAY_NAME="Demo")
logging.disable(logging.CRITICAL)
now = time.perf_counter
t = now()
import bson  # noqa: E402
from pymongo import MongoClient, monitoring  # noqa: E402

import bot  # noqa: E402
from delivery import Broadcasts  # noqa: E402


class Meter(monitoring.CommandListener):
    def started(self, event):
        with lock:
            counters["db_tx"] += len(bson.BSON.encode(event.command))
            counters["db"] += 1

    def succeeded(self, event):
        with lock:
            counters["db_rx"] += len(bson.BSON.encode(event.reply))

    def failed(self, event):
        raise RuntimeError("database command failed")


def summary(samples):
    return (
        [round(sorted(samples)[int((len(samples) - 1) * p)] * 1000, 3) for p in (0.5, 0.95, 0.99)]
        if samples
        else []
    )


def send(m, p=None, *a, **kw):
    global peak
    r = {
        "ok": True,
        "result": True
        if m in ("approveChatJoinRequest", "pinChatMessage")
        else {"message_id": 13, "photo": [{"file_id": "cached"}]},
    }
    with lock:
        counters["tx"] += len(json.dumps(p).encode())
        if len(a) > 1 and a[1]:
            counters["upload"] = len(a[1]["photo"][1])
        counters["rx"] += len(json.dumps(r).encode())
        counters["calls"] += 1
        peak = max(peak, threading.active_count())
    if m == "approveChatJoinRequest":
        time.sleep(0.002)
        latency.append(now() - start)
    elif m in ("sendMessage", "sendPhoto"):
        time.sleep(0.001)
        follow.append(now() - start)
    return r


def join(i):
    return dict(update_id=i, chat_join_request={"chat": {"id": -1}, "from": {"id": i}, "user_chat_id": i})


def reset():
    global cpu, start, peak
    counters.clear()
    latency.clear()
    follow.clear()
    peak = threading.active_count()
    cpu = time.process_time()
    start = now()


def report(label):
    print(
        json.dumps(
            dict(
                case=label,
                ms=round(1000 * (now() - start), 2),
                cpu=round(1000 * (time.process_time() - cpu), 2),
                threads=peak,
                kib=resource.getrusage(0).ru_maxrss,
                approval=summary(latency),
                delivery=summary(follow),
                **counters,
            )
        ),
        flush=True,
    )


if __name__ == "__main__":
    print("import_ms", round((now() - t) * 1000, 2), flush=True)
    counters = Counter()
    lock = threading.Lock()
    latency, follow = [], []
    client = MongoClient(
        "mongodb://127.0.0.1:27081/?directConnection=true",
        event_listeners=[Meter()],
        serverSelectionTimeoutMS=2000,
    )
    db = client["test_" + uuid4().hex]
    bot.mongo_db, bot.mongo_ready, bot.users_collection = db, True, db.users
    bot.tg = bot._once = send
    db.settings.insert_one(dict(_id="join_message", enabled=True, content_type="text", text="Hello"))
    modern = hasattr(bot, "dispatch_batch")
    if modern:
        bot.registry = bot.Registry(db.users)
        bot.approvals = bot.Pool("approval", int(sys.argv[1]) if len(sys.argv) > 1 else 12)
        bot.joins = bot.Joins(
            db, bot.approvals, bot.followups, send, bot._welcome_once, bot.get_join_message, bot.stop
        )
        bot.joins.recover()
    reset()
    time.sleep(2)
    report("idle")
    base = 0
    for count in [1, 10, 50, 100, 500, 1000]:
        reset()
        if modern:
            for i in range(1, count + 1, 100):
                bot.dispatch_batch([join(base + n) for n in range(i, min(count + 1, i + 100))])
            bot.drain()
        else:
            for i in range(1, count + 1):
                bot.handle_join_request(join(base + i))
            while len(follow) < count and now() - start < 30:
                time.sleep(0.001)
        assert len(follow) == len(latency) == count
        if modern:
            counters["max_pool_pending"] = bot.approvals.peak

        report(count)
        assert db.stats.find_one({"_id": "global"})["approved"] == base + count
        base += count
    for kind in ("off", "media"):
        db.settings.update_one(
            {"_id": "join_message"},
            {
                "$set": {
                    "enabled": kind == "media",
                    "content_type": "photo",
                    "telegram_file_id": "f",
                    "caption": "Hi",
                }
            },
        )
        bot._invalidate_start_settings_cache()
        base += 1
        reset()
        bot.handle_join_request(join(base))
        if modern:
            bot.drain()
        else:
            while any(t.name.startswith("join-followup") for t in threading.enumerate()):
                time.sleep(0.001)
        report(kind)
    bot.default_photo = None
    for case, method, num in (
        ("cold", lambda: bot._send_saved_start(20, {"id": 20}), 1),
        ("start", lambda: bot._send_saved_start(20, {"id": 20}), 300),
        (
            "about",
            lambda: bot.handle_callback_query(
                {
                    "id": "x",
                    "data": "about:open",
                    "from": {"id": 20},
                    "message": {"chat": {"id": 20}, "message_id": 1},
                }
            ),
            300,
        ),
        ("settings", lambda: bot._show_settings_panel(11, 11, direct=True), 20),
    ):
        reset()
        times = []
        for _ in range(num):
            tick = now()
            method()
            times.append(now() - tick)
        report(case)
        print(case, summary(times))
    for pin in [False, True]:
        jobs = Broadcasts(db.broadcasts, send, {11})
        reset()
        assert jobs.create(11, {"message_id": 7 + pin}, range(1, 101), pin)
        jobs.run(11)
        report("pin" if pin else "normal")
    jobs = Broadcasts(db.broadcasts, lambda *a: {"wait": 60}, {11})
    jobs.create(11, {"message_id": 10}, [22], True)
    jobs.run(11)
    reset()
    assert jobs.run(11) > time.time()
    report("restart_wait")
    if modern:
        bot.stop.set()
    client.drop_database(db.name)
    client.close()
