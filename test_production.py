"""Production paths exercised only against local disposable data and fake Telegram."""

import os
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch
from uuid import uuid4

import requests
from gridfs import GridFSBucket
from pymongo import MongoClient
from pymongo.errors import AutoReconnect

from delivery import Broadcasts, request_once, retry
from registry import Registry
from workers import Joins, Pool

with patch.dict(os.environ, {"OWNER_IDS": "11,22", "BOT_TOKEN": "", "MONGODB_URI": ""}, clear=True):
    import bot

DURATIONS = (1, 10, 60, 300, 3600, 86400)
COMMANDS = (
    "start setstart default joinmessage empty broadcast pbroadcast stats cancel commands settings".split()
)


def event(i=1, uid=23):
    return {
        "update_id": i,
        "chat_join_request": {
            "chat": {"id": -i, "title": "A&B"},
            "from": {"id": uid, "first_name": "❤️"},
            "user_chat_id": (1 << 40) + uid,
        },
    }


def message(text, uid=11, mid=21):
    return {"text": text, "chat": {"id": uid, "type": "private"}, "from": {"id": uid}, "message_id": mid}


class Transport(unittest.TestCase):
    def test_exact_wait(self):
        for method in (
            "getUpdates approveChatJoinRequest sendMessage sendPhoto sendAnimation sendVideo "
            "copyMessage pinChatMessage editMessageText deleteMessages answerCallbackQuery setMyCommands"
        ).split():
            http = Mock()
            http.post.return_value.status_code = 200
            http.post.return_value.headers = {}
            value = {"message_id": 3} if method.startswith(("send", "copy")) else True
            http.post.return_value.json.side_effect = [
                {"ok": False, "error_code": 429, "parameters": {"retry_after": n}} for n in DURATIONS
            ] + [{"ok": True, "result": value}]
            with patch("delivery.time.sleep") as sleep:
                self.assertTrue(retry(request_once, http, "", method, {}, 10)["ok"])
                self.assertEqual([c.args[0] for c in sleep.call_args_list], list(DURATIONS))

    def test_transport_failures(self):
        http = Mock()
        response = http.post.return_value
        response.status_code = 502
        response.headers = {}
        response.json.side_effect = ValueError()
        self.assertTrue(request_once(http, "", "sendMessage", {}, 35)["unknown"])
        for exception in (requests.ReadTimeout, requests.ConnectionError, requests.ConnectTimeout):
            http.post.side_effect = exception
            self.assertTrue(
                request_once(http, "", "copyMessage", {}, 35)[
                    "wait" if exception == requests.ConnectTimeout else "unknown"
                ]
            )
        self.assertEqual(http.post.call_count, 4)

    def test_url(self):
        for bad in (
            "javascript:x",
            "https://[",
            "https://foo:bad",
            "https://x@foo",
            "http://a\nb",
            "https://\\test",
        ):
            self.assertFalse(bot._valid_url(bad), bad)
        self.assertTrue(bot._valid_url("https://example.com/a?b=1&x=2"))

    def test_unauthorized(self):
        with patch.object(bot, "tg") as api:
            for cmd in COMMANDS[1:]:
                bot.handle_admin_message(message("/" + cmd, 77))
                other = message("/" + cmd)
                other["chat"]["id"] = -11
                bot.handle_admin_message(other)
            api.assert_not_called()

    def test_invalid_configuration_health(self):
        response = bot.app.test_client().get("/health")
        self.assertEqual(response.status_code, 503)
        self.assertFalse(response.json["ok"])

    def test_order_on_checkpoint_error(self):
        stop = threading.Event()
        calls = []

        def fake(method, payload, timeout):
            calls.append(payload["offset"])
            if len(calls) == 3:
                stop.set()
            return {"ok": True, "result": [event(42)]}

        with (
            patch.multiple(bot, offset=0, stop=stop, _once=fake, poller_state={}),
            patch.object(bot, "dispatch_batch", side_effect=[AutoReconnect(), None, None]),
            patch.object(stop, "wait"),
        ):
            bot.poll_loop()
        self.assertEqual(calls, [0, 0, 43])


@unittest.skipUnless(os.environ.get("JOINBOT_LOCAL_TEST") == "1", "requires isolated local MongoDB")
class Local(unittest.TestCase):
    def setUp(self):
        self.client = MongoClient(
            "mongodb://127.0.0.1:27081/?directConnection=true", serverSelectionTimeoutMS=2000
        )
        self.db = self.client["test_" + uuid4().hex]
        self.addCleanup(self.client.close)
        self.addCleanup(self.client.drop_database, self.db.name)
        self.calls = []
        self.approve = Pool("test-approval", 4, 8)
        self.follow = Pool("test-delivery", 2, 4)
        self.addCleanup(self.approve.executor.shutdown)
        self.addCleanup(self.follow.executor.shutdown)
        self.queue = None
        self.now = 100
        self.responses = []
        self.saved = {"text": "A"}
        self.stop = threading.Event()
        self.addCleanup(self.stop.set)
        context = patch.multiple(
            bot,
            mongo_ready=True,
            mongo_client=self.client,
            mongo_db=self.db,
            registry=Registry(self.db.users),
            users_collection=self.db.users,
            media_bucket=GridFSBucket(self.db),
            broadcasts=Broadcasts(self.db.broadcasts, self.send, {11, 22}),
            _once=self.send,
            default_photo=None,
            legacy_start_migration_checked=False,
            stop=self.stop,
            _bot_mention=lambda: "JoinBot",
            panel_tokens={},
            settings_panels={},
            page_messages={},
            nested_panels=set(),
            start_setup_pending={},
            joinmessage_pending=set(),
            settings_prompts={},
        )
        context.start()
        self.addCleanup(context.stop)
        bot._invalidate_start_settings_cache()
        self.addCleanup(bot._forget_inputs, 11)

    def send(self, method, payload, *args):
        self.calls.append((method, payload))
        if self.responses:
            return self.responses.pop(0)
        return {
            "ok": True,
            "result": True
            if method == "approveChatJoinRequest"
            else {"message_id": 100 + len(self.calls), "photo": [{"file_id": "cached"}]},
        }

    def start(self):
        if self.queue:
            self.queue.stop.set()
            self.queue.wake(0)
        self.queue = Joins(
            self.db,
            self.approve,
            self.follow,
            self.send,
            lambda doc, u, c, d: self.send("welcome", (doc["text"], d)),
            lambda: self.saved,
            threading.Event(),
            lambda: self.now,
        )
        self.queue.recover()
        self.addCleanup(self.queue.close)
        self.queue.drain()
        return self.queue

    def test_registry(self):
        self.db.users.insert_many(
            [{"_id": "all_users", "id": " 10, 11,10, 900,invalid"}, {"_id": 25}, {"_id": "26"}]
        )
        registry = Registry(self.db.users)
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(registry.register, [26, 10, 12, 13] * 20))
        self.assertEqual(set(registry.ids()), {10, 11, 12, 13, 25, 26, 900})
        self.assertEqual(Registry(self.db.users).count(), 7)
        self.assertEqual(self.db.users.find_one({"_id": "all_users"})["id"], " 10, 11,10, 900,invalid")

    def test_join_retry(self):
        for i, n in enumerate(DURATIONS, 1):
            self.saved = {"text": "A"}
            self.responses = [{"wait": n}, {"ok": True, "result": True}, {"wait": n}]
            q = self.start()
            q.accept([event(i), event(i)])
            q.drain()
            self.assertEqual(self.db.join_updates.find_one({"_id": i})["due"], self.now + n)
            self.now += n
            self.start()
            self.saved = {"text": "B"}
            self.now += n
            self.start()
            self.assertEqual(self.calls[-1], ("welcome", ("A", (1 << 40) + 23)))
            self.assertEqual(self.db.stats.find_one()["approved"], i)
        self.assertEqual(len(self.calls), 4 * len(DURATIONS))

    def test_refused(self):
        q = self.start()
        for i, reason in enumerate(
            ["already a member", "pending request missing", "not enough rights", "user blocked"], 1
        ):
            self.responses = [{"ok": False, "description": reason, "error_code": 400}]
            q.accept([event(i)])
            q.drain()
        self.assertEqual(self.db.stats.find_one()["failed"], 4)
        self.assertEqual(len(self.calls), 4)
        self.assertNotIn("approved", self.db.stats.find_one())

    def test_ambiguous_recovery(self):
        self.db.join_updates.insert_many([dict(_id=1, phase="sending"), dict(_id=2, phase="approving")])
        self.responses = [{"unknown": True}]
        q = self.start()
        q.accept([event(3)])
        q.drain()
        self.start()
        self.assertEqual(self.db.join_updates.count_documents({"phase": "review"}), 3)
        self.assertEqual(len(self.calls), 1)

    def test_stats_recovery(self):
        self.db.stats.insert_one({"_id": "global", "requests": 1, "approved": 1, "counting": [3]})
        self.db.join_updates.insert_one(
            dict(_id=3, phase="count", outcome="approved", join=event(3)["chat_join_request"])
        )
        self.start()
        self.start()
        self.assertEqual(self.db.stats.find_one()["approved"], 1)
        self.assertEqual(len(self.calls), 1)

    def test_load(self):
        q = self.start()
        for start in range(1, 1001, 100):
            batch = [event(i) for i in range(start, start + 100)]
            q.accept(batch)
            q.accept(batch)
        q.drain()
        self.assertEqual(self.db.stats.find_one()["approved"], 1000)
        self.assertEqual(len(self.calls), 2000)
        self.assertLessEqual(self.approve.peak, 12)
        self.assertLessEqual(self.follow.peak, 6)
        self.assertEqual(
            self.db.join_updates.count_documents({"phase": "done", "join": {"$exists": False}}), 1000
        )

    def test_health_lease(self):
        self.assertTrue(bot._acquire())
        with patch.object(bot, "lease_id", "other"):
            self.assertFalse(bot._acquire())
        state = dict(alive=True, tick=time.monotonic(), waiting=0, last_error=None, last_success="now")
        with patch.multiple(bot, BOT_TOKEN="dummy", poller_state=state):
            self.assertEqual(bot.app.test_client().get("/health").status_code, 200)
            state["tick"] -= 200
            self.assertEqual(bot.app.test_client().get("/health").status_code, 503)

    def test_all_commands(self):
        for i, cmd in enumerate(COMMANDS, 1):
            self.calls.clear()
            bot.handle_admin_message(message("/" + cmd, mid=i))
            self.assertIn(self.calls[0][0], ("sendPhoto", "sendMessage"), cmd)
            self.assertIn(i, self.calls[-1][1]["message_ids"], cmd)
        self.assertEqual(self.db.stats.find_one()["starts"], 1)
        self.assertEqual(bot.registry.count(), 1)

    def test_asset_reuse(self):
        for _ in range(2):
            bot.default_photo = None
            bot.handle_admin_message(message("/start", 33))
        self.assertEqual(self.calls[2][1]["photo"], "cached")
        self.responses = [{"ok": False, "error_code": 400, "description": "wrong file identifier"}]
        bot._send_saved_start(33, {"id": 33})
        self.assertEqual([k for k, _ in self.calls].count("sendPhoto"), 4)

    def test_stale_and_repeated(self):
        bot.handle_admin_message(message("/setstart"))

        def click(key):
            bot.handle_callback_query(
                {
                    "from": {"id": 11},
                    "data": key,
                    "id": "test",
                    "message": {"chat": {"id": 11}, "message_id": bot.settings_panels[11]},
                }
            )

        token = self.calls[0][1]["reply_markup"]["inline_keyboard"][1][1]["callback_data"]
        click(token)
        click(token)
        self.assertFalse(bot._about_enabled())
        self.assertEqual(sum(method == "editMessageText" for method, _ in self.calls), 1)

    def test_scoped_resets(self):
        bot._replace_settings_document("start_caption", {"text": "Hi"})
        bot.save_join_message_from_admin({"text": "A"})
        self.assertEqual(bot.get_join_message()["text"], "A")
        bot.handle_admin_message(message("/empty"))
        self.assertIsNone(bot.get_join_message())
        self.assertEqual(bot._start_caption_record()["text"], "Hi")
        self.assertTrue(bot.save_join_message_from_admin({"text": "B"}))
        bot.handle_admin_message(message("/default"))
        self.assertEqual(bot.get_join_message()["text"], "B")
        self.assertIsNone(bot._start_caption_record())

    def test_legacy(self):
        media = bot.media_bucket.upload_from_stream("a.png", b"original")
        self.db.settings.insert_one(
            dict(_id="start_message", content_type="photo", mongo_media_id=media, caption="Hello")
        )
        bot._migrate_legacy_start_settings()
        bot._send_saved_start(11, {"id": 11})
        self.assertEqual(bot._start_media_record()["telegram_file_id"], "cached")
        bot.handle_admin_message(message("/default"))
        self.assertEqual(bot.media_bucket.open_download_stream(media).read(), b"original")

    def test_pin_cancel_and_pages(self):
        jobs = Broadcasts(self.db.broadcasts, self.send, {11}, lambda: self.now)
        self.assertTrue(jobs.create(11, message("source"), iter(range(1, 3000)), True))
        self.assertEqual(self.db.broadcast_pages.count_documents({}), 3)
        self.responses = [{"ok": True, "result": {"message_id": 90}}, {"wait": 86400}]
        self.assertEqual(jobs.run(11), 86500)
        self.assertEqual(self.db.broadcasts.find_one()["copied"], 90)
        self.assertTrue(jobs.cancel(11))
        self.now += 90000
        jobs.run(11)
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.db.broadcast_pages.count_documents({}), 0)

    def test_malformed_request(self):
        q = self.start()
        q.accept([event(0), event(1)])
        q.drain()
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.db.stats.find_one()["requests"], 1)

    def test_claim_after_db_failure(self):
        q = self.start()
        real = q.rows.bulk_write
        once = [True]

        def checkpoint(*args):
            result = real(*args)
            if once:
                once.pop()
                raise AutoReconnect()
            return result

        with (
            patch.object(q.rows, "bulk_write", side_effect=checkpoint),
            patch.object(q.stop, "wait", return_value=False),
        ):
            q.accept([event(1)])
            q.drain()
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.db.stats.find_one()["approved"], 1)

    def test_duplicate_start(self):
        update = {"update_id": 712, "message": message("/start", 77)}
        bot.dispatch_batch([update, update])
        bot.drain()
        bot.dispatch_batch([update])
        bot.drain()
        self.assertEqual(self.db.stats.find_one()["starts"], 1)
        self.assertEqual(self.db.receipts.find_one()["state"], "done")
        self.assertEqual([m for m, p in self.calls].count("sendPhoto"), 1)

    def test_owner_input_during_load(self):
        q = self.start()
        with patch.object(bot, "joins", q):
            bot.dispatch_batch(
                [event(i) for i in range(1, 101)]
                + [
                    {"update_id": 101, "message": message("/setstart", 11)},
                    {"update_id": 102, "message": message("/settings", 22)},
                ]
            )
            bot.drain()
            self.assertEqual(set(bot.settings_panels), {11, 22})
            self.assertEqual(self.db.stats.find_one()["approved"], 100)

    def test_failed_approval_and_failed_welcome(self):
        self.responses = [{"ok": True, "result": True}, {"ok": False, "error_code": 403}]
        q = self.start()
        q.accept([event(3)])
        q.drain()
        row = self.db.join_updates.find_one()
        self.assertEqual(row["outcome"], "approved")
        self.assertFalse(row["delivered"])
        self.assertEqual(row["phase"], "done")

    def test_conflict(self):
        with patch.multiple(bot, poller_state={}, _once=lambda *a: {"ok": False, "error_code": 409}):
            bot.poll_loop()
            self.assertEqual(bot.poller_state["last_error"], "conflict")

    def test_broadcast_checkpoint_loss(self):
        jobs = bot.broadcasts
        jobs.create(11, message("a"), [31, 32], True)
        update = jobs.jobs.update_one
        fail = [True]

        def uncertain(selector, change, *args, **kwargs):
            result = update(selector, change, *args, **kwargs)
            if fail and "flight" in selector and "$inc" in change:
                fail.pop()
                raise AutoReconnect()
            return result

        with (
            patch.object(jobs.jobs, "update_one", side_effect=uncertain),
            patch.object(self.stop, "wait", return_value=False),
        ):
            jobs.run(11)
        self.assertEqual([m for m, p in self.calls].count("copyMessage"), 2)
        self.assertEqual(self.db.broadcasts.find_one()["pinned"], 2)

    def test_concurrent_slots(self):
        with ThreadPoolExecutor(4) as threads:
            results = list(
                threads.map(
                    lambda n: bot._save_start_button(
                        n, {"text": str(n), "url": "https://example.org", "enabled": True}
                    ),
                    range(1, 5),
                )
            )
        self.assertTrue(all(results))
        self.assertEqual([b["text"] for b in bot._start_button_records()], list("1234"))

    def test_pending_pin_unknown(self):
        jobs = bot.broadcasts
        jobs.create(11, message("a"), [31, 32], True)
        self.responses = [{"ok": True, "result": {"message_id": 40}}, {"unknown": True}]
        jobs.run(11)
        jobs.run(11)
        row = self.db.broadcasts.find_one()
        self.assertEqual((row["state"], row["copied"], row["phase"]), ("review", 40, "pin"))
        self.assertEqual([m for m, p in self.calls].count("copyMessage"), 1)

    def test_external_markup_unchanged(self):
        markup = {"inline_keyboard": [[{"text": "Example", "callback_data": "settings:join"}]]}
        bot._copy_saved_message(
            {"text": "{mention}", "reply_markup": markup}, 11, {"id": 11, "first_name": "<x>"}
        )
        self.assertEqual(
            self.calls[-1][1]["reply_markup"]["inline_keyboard"][0][0]["callback_data"], "settings:join"
        )

    def test_notice_restart(self):
        q = Broadcasts(self.db.broadcasts, self.send, {11}, lambda: self.now)
        q.create(11, message("a"), [32], False)
        self.responses = [{"ok": True, "result": {"message_id": 41}}, {"wait": 300}]
        self.assertEqual(q.run(11), 400)
        q = Broadcasts(self.db.broadcasts, self.send, {11}, lambda: self.now)
        self.assertEqual(q.run(11), 400)
        self.now = 400
        q.run(11)
        self.assertEqual([m for m, p in self.calls], ["copyMessage", "sendMessage", "sendMessage"])
        self.assertEqual(self.db.broadcasts.find_one()["report"], "sent")

    def test_about_back(self):
        bot._replace_settings_document("start_caption", {"text": "Hello {mention}"})
        for data in ["about:open", "about:back"]:
            bot.handle_callback_query(
                {
                    "id": "x",
                    "data": data,
                    "from": {"id": 54, "first_name": "World"},
                    "message": {"chat": {"id": 54}, "message_id": 9, "photo": []},
                }
            )
        self.assertEqual(self.calls[-1][1]["caption"], "Hello World")
        self.assertEqual(self.calls[-1][1]["message_id"], 9)

    def test_replaced_settings(self):
        bot.handle_admin_message(message("/setstart"))
        token = self.calls[0][1]["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
        self.responses = [
            {"ok": True},
            {"ok": False, "error_code": 400, "description": "message to edit not found"},
        ]
        bot.handle_callback_query(
            {
                "from": {"id": 11},
                "data": token,
                "id": "x",
                "message": {"chat": {"id": 11}, "message_id": bot.settings_panels[11]},
            }
        )
        self.assertEqual(
            [m for m, p in self.calls][-3:], ["editMessageText", "sendMessage", "deleteMessages"]
        )
        self.assertNotEqual(bot.settings_panels[11], 101)

    def test_shutdown_before_send(self):
        jobs = bot.broadcasts
        jobs.create(11, message("a"), [31], False)
        self.responses = [{"cancelled": True}]
        jobs.run(11)
        row = self.db.broadcasts.find_one()
        self.assertEqual((row["state"], row["index"], row["failed"]), ("active", 0, 0))
        jobs.run(11)
        self.assertEqual(self.db.broadcasts.find_one()["delivered"], 1)
