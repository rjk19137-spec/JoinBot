"""Run with unittest. Set JOINBOT_LOCAL_TEST=1 for a disposable local MongoDB."""

import os
import re
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch
from uuid import uuid4

from pymongo import MongoClient
from delivery import Broadcasts, request_once, retry

with patch.dict(
    os.environ, {"OWNER_IDS": "11,22", "BOT_TOKEN": "", "MONGODB_URI": ""}, clear=True
):
    import bot


class Screens(unittest.TestCase):
    def setUp(self):
        self.calls = []
        for state in (
            bot.settings_panels,
            bot.page_messages,
            bot.nested_panels,
            bot.start_setup_pending,
            bot.settings_prompts,
            bot.joinmessage_pending,
        ):
            state.clear()

        def fake(method, payload=None, **kw):
            self.calls.append((method, payload))
            return {"ok": True, "result": {"message_id": 100 + len(self.calls)}}

        for target, value in (("tg", fake), ("_bot_mention", lambda: "JoinBot")):
            token = patch.object(bot, target, value)
            token.start()
            self.addCleanup(token.stop)

    def command(self, text, uid=11):
        bot.handle_admin_message(
            {
                "from": {"id": uid},
                "chat": {"id": uid, "type": "private"},
                "message_id": 7,
                "text": text,
            }
        )

    def tap(self, data, uid=11):
        bot.handle_callback_query(
            {
                "id": "x",
                "data": data,
                "from": {"id": uid},
                "message": {
                    "message_id": bot.settings_panels.get(uid, 101),
                    "chat": {"id": uid},
                },
            }
        )

    def test_menu_scopes(self):
        bot.configure_bot_commands()
        public, *owners = [p for m, p in self.calls if m == "setMyCommands"]
        self.assertEqual(
            public,
            {"commands": [{"command": "start", "description": "Hᴇʟʟᴏ Wᴏʀʟᴅ ✨"}]},
        )
        self.assertEqual(
            [p["scope"] for p in owners],
            [{"type": "chat", "chat_id": uid} for uid in (11, 22)],
        )
        for menu in owners:
            self.assertEqual(
                {c["command"] for c in menu["commands"]},
                {
                    "start",
                    "setstart",
                    "joinmessage",
                    "empty",
                    "broadcast",
                    "pbroadcast",
                    "stats",
                    "settings",
                    "commands",
                    "cancel",
                },
            )

    def test_owner_only_and_send_first(self):
        self.command("/commands", 33)
        self.tap("settings:start", 33)
        self.assertFalse(any(m.startswith(("send", "edit")) for m, p in self.calls))
        self.command("/settings")
        previous = bot.settings_panels[11]
        with patch.object(bot, "tg", return_value={"ok": False}) as fail:
            self.command("/stats")
            self.assertEqual(fail.call_count, 1)
            self.assertEqual(bot.settings_panels[11], previous)
        self.command("/commands")
        self.assertEqual(
            [m for m, p in self.calls[-2:]], ["sendMessage", "deleteMessages"]
        )
        self.assertEqual(self.calls[-1][1]["message_ids"], [7, previous])

    def test_static_back_and_same_message(self):
        self.command("/settings")
        self.tap("settings:start")
        self.command("/setstart", 22)
        self.assertNotIn("settings:main", str(self.calls[-2]))
        self.tap("nested:startcfg:caption")
        self.tap("nested:startcfg:caption_edit")
        self.assertIn("nested:startcfg:caption", str(self.calls[-2]))
        self.assertNotIn("Send the new", self.calls[-2][1]["text"])
        self.assertEqual(self.calls[-1][0], "sendMessage")
        self.assertIn("Send the new", self.calls[-1][1]["text"])
        self.assertNotIn("reply_markup", self.calls[-1][1])
        bot.nested_panels.clear()
        self.tap("nested:startcfg:caption")
        self.tap("nested:startcfg:main")
        self.assertIn("settings:main", str(self.calls[-1]))
        self.assertFalse(bot.start_setup_pending)
        self.assertEqual(
            {p["message_id"] for m, p in self.calls if m == "editMessageText"}, {101}
        )
        self.assertEqual(sum(m == "sendMessage" for m, p in self.calls), 3)

    def test_page_prompts(self):
        self.command("/settings")
        self.tap("settings:join")
        self.tap("settings:join_set")
        mid = bot.settings_prompts[11]
        self.tap("settings:main")
        self.assertEqual(self.calls[-1][1]["message_ids"], [mid])
        self.assertNotIn(11, bot.joinmessage_pending)

    def test_heading_width_and_format(self):
        internal_panels = [
            bot._settings_page_text(),
            bot._settings_page_text("join"),
            *(
                bot._start_panel_text(p)
                for p in ("main", "media", "caption", "buttons")
            ),
        ]
        for text in internal_panels:
            self.assertRegex(text, r"^<b><u>[A-Z][ᴀʙᴄᴅᴇғɢʜɪᴊᴋʟᴍɴᴏᴘǫʀsᴛᴜᴠᴡxʏᴢ ]+</u></b>\n\n<i>")

        with patch.object(bot, "_bot_mention", return_value='<a href="https://t.me/TestBot">Test</a>'):
            self.assertEqual(bot._settings_page_text(),
                             '<b><u>Sᴇᴛᴛɪɴɢs</u></b>\n\n<i>✰ ɴᴀᴍᴇ: <a href="https://t.me/TestBot">Test</a></i>\n\n'
                             '<i>Configure Bot Settings Using the Buttons Below.</i>')

        # Public Start and About retain their original branded headings.
        self.assertTrue(
            bot._default_about_text().startswith("<b>✨ ᴀʙᴏᴜᴛ ᴍᴇ</b>\n\n<i>")
        )
        self.assertTrue(
            bot.DEFAULT_START.startswith("✦ <b>𝐖𝐄𝐋𝐂𝐎𝐌𝐄 𝐓𝐎 𝐉𝐎𝐈𝐍 𝐁𝐎𝐓</b> ✦\n\n<i>")
        )

        for text in [*internal_panels, bot._default_about_text(), bot.DEFAULT_START]:
            self.assertGreaterEqual(
                len(re.sub("<[^>]*>", "", text.split("\n\n", 1)[1])), 48
            )

    def test_external_style(self):
        button = dict(
            text="MiXeD Case",
            url="https://example.com",
            style="primary",
            icon_custom_emoji_id="123",
        )
        with patch.object(
            bot, "_start_button_records", return_value=[dict(button, enabled=True)]
        ):
            self.assertEqual(
                bot._start_button_keyboard()["inline_keyboard"][0][0], button
            )

    def test_media(self):
        markup = {
            "inline_keyboard": [[{"text": "My ABC", "url": "https://example.org"}]]
        }
        source = dict(
            animation={"file_id": "a"},
            document={"file_id": "d"},
            caption="A&B",
            caption_entities=[dict(type="bold", offset=0, length=3)],
            reply_markup=markup,
            has_media_spoiler=True,
            show_caption_above_media=True,
        )
        doc = bot._message_metadata(source)
        bot._copy_saved_message(doc, 11, {})
        self.assertEqual(len(self.calls), 1)
        method, data = self.calls[0]
        self.assertEqual((method, data["animation"]), ("sendAnimation", "a"))
        for key in (
            "caption",
            "caption_entities",
            "reply_markup",
            "show_caption_above_media",
        ):
            self.assertEqual(data[key], source[key])

    def test_entity_spanning_two_placeholders(self):
        raw = "⭐ Hello {mention} in {chat}!"
        text, entities = bot._replace_vars_with_entities(
            raw,
            [{"type": "bold", "offset": 0, "length": bot._utf16_len(raw)}],
            {"id": 11, "first_name": "😀"},
            {"title": "🌍"},
        )
        self.assertEqual(text, "⭐ Hello 😀 in 🌍!")
        self.assertEqual(entities[0]["length"], bot._utf16_len(text))
        self.assertEqual(entities[1]["length"], 2)

    def test_transport(self):
        http = Mock()
        http.post.return_value.status_code = 429
        http.post.return_value.headers = {}
        http.post.return_value.json.side_effect = [
            {"parameters": {"retry_after": 99999}},
            {"description": "FLOOD_WAIT_2"},
            {"ok": True, "result": {"message_id": 42}},
        ]
        with patch("delivery.time.sleep") as sleep:
            result = retry(request_once, http, "fake", "copyMessage", {}, 35)
        self.assertTrue(result["ok"])
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [99999, 2])


@unittest.skipUnless(
    os.getenv("JOINBOT_LOCAL_TEST") == "1", "requires local test MongoDB"
)
class Durable(unittest.TestCase):
    def setUp(self):
        self.client = MongoClient(
            "mongodb://127.0.0.1:27081/?directConnection=true",
            serverSelectionTimeoutMS=2000,
        )
        self.db = self.client["test_" + uuid4().hex]
        self.addCleanup(self.client.close)
        self.addCleanup(self.client.drop_database, self.db.name)
        self.calls = []
        self.now = 100
        self.responses = []
        self.jobs = self.queue()
        self.assertTrue(self.jobs.create(11, {"message_id": 7}, [21, 22, 23, 23], True))
        self.assertFalse(self.jobs.create(11, {"message_id": 8}, [21], False))

    def queue(self):
        def send(method, payload, timeout):
            self.calls.append((method, payload["chat_id"]))
            return (
                self.responses.pop(0)
                if self.responses
                else {"ok": True, "result": {"message_id": 87}}
            )

        return Broadcasts(self.db.jobs, send, {11}, lambda: self.now)

    def test_menu_revocation(self):
        self.db.settings.insert_one({"_id": "owner_menus", "ids": [11, 33]})
        with (
            patch.multiple(bot, mongo_db=self.db, mongo_ready=True),
            patch.object(bot, "tg", return_value={"ok": True}) as api,
        ):
            bot.configure_bot_commands()
            api.assert_any_call(
                "deleteMyCommands", {"scope": {"type": "chat", "chat_id": 33}}
            )
            self.assertEqual(sorted(self.db.settings.find_one()["ids"]), [11, 22])

    def test_restart_pin(self):
        self.responses = [
            {"ok": True, "result": {"message_id": 84}},
            {"wait": 90000},
            {"wait": 45},
        ]
        self.assertEqual(self.jobs.run(11), 90100)
        self.now += 89999
        self.assertEqual(self.queue().run(11), 90100)
        self.now += 1
        self.assertEqual(self.queue().run(11), 90145)
        self.now += 45
        self.queue().run(11)
        self.assertEqual([u for m, u in self.calls if m == "copyMessage"], [21, 22, 23])
        self.assertEqual(self.db.jobs.find_one()["delivered"], 3)

    def test_cancel(self):
        self.responses = [{"wait": 600}]
        self.jobs.run(11)
        self.assertTrue(self.queue().cancel(11))
        self.now += 900
        self.queue().run(11)
        self.assertEqual(len(self.calls), 1)

    def test_uncertain(self):
        self.responses = [{"unknown": True}]
        self.jobs.run(11)
        self.queue().run(11)
        self.assertEqual(self.db.jobs.find_one()["state"], "review")
        self.assertEqual(sum(m == "copyMessage" for m, u in self.calls), 1)

    def test_race(self):
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(lambda n: self.queue().run(11), range(20)))
        self.assertEqual([u for m, u in self.calls if m == "copyMessage"], [21, 22, 23])
        self.assertEqual(
            [u for m, u in self.calls if m == "pinChatMessage"], [21, 22, 23]
        )
