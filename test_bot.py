"""Offline suite. Run python test_bot.py next to bot.py. Never connects to Discord."""

import asyncio
import os
import sqlite3
import tempfile
import unittest
import time
import inspect
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch
from types import SimpleNamespace as NS
from contextlib import closing
import discord

tmp = tempfile.TemporaryDirectory()
os.environ.update(
    DATA_DIR=tmp.name,
    PYTHON_DOTENV_DISABLED="1",
    VC_STAFF_ROLE_IDS="77",
    VC_STAFF_CHANNEL_ID="888",
    VC_BLOCKED_WORDS="bannedword",
)
db = Path(tmp.name) / "bot_database.db"
with closing(sqlite3.connect(db)) as c:
    c.executescript("""
    CREATE TABLE user_voice_presets(user_id INTEGER PRIMARY KEY,custom_name TEXT,user_limit INTEGER,
        default_locked INTEGER,default_hidden INTEGER);
    INSERT INTO user_voice_presets VALUES(7,'Squad',8,1,0);
    CREATE TABLE temp_voices(channel_id INTEGER PRIMARY KEY,guild_id INTEGER,owner_id INTEGER,
        control_message_id INTEGER,created_at INTEGER,last_active_at INTEGER,last_renamed_at INTEGER,
        is_locked INTEGER,is_hidden INTEGER);
    INSERT INTO temp_voices VALUES(90,17,7,67,1,1,100,1,0);
    CREATE TABLE scheduled_events(message_id INTEGER PRIMARY KEY,starts_at INTEGER,remind_before INTEGER,is_started INTEGER);
    INSERT INTO scheduled_events VALUES(918,12345,42,1);
    """)
import bot as b


class Person:
    def __init__(self, g, uid, vc):
        self.guild, self.id, self.bot = g, uid, False
        self.voice = NS(channel=vc)
        self.display_name = "Member"
        self.mention = f"<@{uid}>"
        self.guild_permissions = NS(administrator=False)
        self.roles = []
        self.move_to = AsyncMock()


class Checks(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        b.COOLDOWN.clear()
        b.RESTORED.clear()
        g = self.g = MagicMock()
        g.id, g.owner_id, g.unavailable, g.bitrate_limit = 17, 110, False, 96000
        vc = self.vc = MagicMock(spec=discord.VoiceChannel)
        vc.id, vc.guild, vc.name, vc.bitrate, vc.rtc_region, vc.user_limit = 92, g, "Room", 64000, None, 0
        self.users = {x: Person(g, x, vc) for x in range(10, 21)}
        g.me = Person(g, 999, vc)
        g.me.bot = True
        g.get_member.side_effect = self.users.get
        g.get_channel.return_value = vc
        vc.voice_states = {x: 1 for x in self.users}
        vc.members = list(self.users.values())
        vc.send = AsyncMock(return_value=NS(id=88))
        vc.get_partial_message.return_value.edit = AsyncMock()
        vc.edit = AsyncMock()
        vc.delete = AsyncMock()
        self.i = NS(guild=g, user=self.users[10], response=AsyncMock(), followup=AsyncMock(), message=NS(id=21))
        self.r = dict(
            owner_id=10,
            channel_id=92,
            guild_id=17,
            control_message_id=0,
            created_at=1,
            last_active_at=1,
            last_renamed_at=0,
            is_locked=False,
            is_hidden=False,
        )
        b.hydrate(self.r, dict(b.BASE, name="Room"))
        b.sql("DELETE FROM vc_state WHERE key LIKE 'profile:17:1%' OR key LIKE 'policy:%'")
        b.persist(self.r)
        b.load_rooms()

    async def act(self, a, v=None):
        b.COOLDOWN.clear()
        return await b.change(self.i, self.vc, self.r, a, v)

    def test_backup_migration(self):
        b.check_and_update_schema()
        backups = list(Path(tmp.name).glob("*.bak"))
        self.assertEqual(len(backups), 1)
        with closing(sqlite3.connect(backups[0])) as c:
            self.assertEqual(c.execute("SELECT custom_name FROM user_voice_presets").fetchone()[0], "Squad")
            self.assertIsNone(c.execute("SELECT name FROM sqlite_master WHERE name='vc_state'").fetchone())
        self.assertEqual(
            b.sql("SELECT start_ts,remind_minutes,started FROM scheduled_events WHERE message_id=918"),
            [(12345, 42, 1)],
        )
        self.assertEqual(b.profile(17, 7)["settings"]["limit"], 8)
        self.assertEqual(b.TEMP_VOICE_CACHE[90]["control_message_id"], 67)
        self.assertEqual(b.sql("PRAGMA journal_mode"), [("wal",)])
        with b.get_db() as c:
            pass
        with self.assertRaises(sqlite3.ProgrammingError):
            c.execute("SELECT 1")

    def test_filter(self):
        for s in [
            "@HERE",
            "@everyone",
            "discord.gg/xyz",
            "DISCORD.com/invite/a",
            "a\u200bb",
            "bannedword",
            "\u2800",
            "ＤＩＳＣＯＲＤ.gg/abc",
            "a" * 101,
        ]:
            with self.assertRaises(b.RoomError, msg=s):
                b.clean_voice(s)
        self.assertEqual(b.clean_voice("🎮 Squad"), "🎮 Squad")
        self.assertEqual(b.clean_voice("", 500, True), "")

    async def test_quota(self):
        await self.act("Rename", "Alpha")
        await self.act("Rename", "Beta")
        await self.act("Set status", "Ready")
        b.load_rooms()
        self.r = b.TEMP_VOICE_CACHE[92]
        with self.assertRaisesRegex(b.RoomError, "<t:"):
            await self.act("Rename", "Gamma")
        self.assertEqual(b.rename_window({"renames": [10, 20]}, 609), 610)
        self.assertEqual(b.rename_window({"renames": [10, 20]}, 610), 0)

    async def test_profile(self):
        await self.act("Trusted ±", self.users[11])
        await self.act("Block ±", self.users[12])
        await self.act("Limit", "7")
        await self.act("Soundboard")
        await self.act("Save 1")
        await self.act("Unlimited")
        await self.act("Apply 1")
        b.load_rooms()
        p = b.profile(17, 10)
        self.assertEqual((p["trusted"], p["blocked"]), ([11], [12]))
        self.assertFalse(p["slots"]["1"]["use_soundboard"])
        self.assertEqual(p["settings"]["limit"], 7)
        self.assertFalse(b.profile(18, 10)["blocked"])
        with self.assertRaises(b.RoomError):
            await self.act("Bitrate", "128")
        with self.assertRaises(b.RoomError):
            await self.act("Limit", "-1")

    async def test_creation(self):
        self.i.user = self.users[13]
        trigger = NS(id=777, category=None)
        self.i.user.voice.channel = trigger
        self.vc.id = 333
        b.forget(333)
        b.TEMP_VOICE_CACHE.pop(333, None)
        p = b.profile(17, 13)
        p["settings"].update(name="Favorite", slow=3, locked=True)
        with b.get_db() as c:
            b.put(c, "profile:17:13", p)

        async def create(**kw):
            inspect.signature(discord.Guild.create_voice_channel).bind(self.g, **kw)
            self.assertEqual(kw["name"], "Favorite")
            return self.vc

        self.g.create_voice_channel = AsyncMock(side_effect=create)
        await asyncio.gather(*(b.handle_join_to_create(self.i.user, trigger) for _ in range(10)))
        self.g.create_voice_channel.assert_awaited_once()
        self.assertEqual(b.TEMP_VOICE_CACHE[333]["renames"], [])
        self.vc.edit.assert_awaited_once_with(slowmode_delay=3)
        await b.retire(self.g, 333)

    def test_cooldown_and_ban(self):
        b.cooldown("x", 30, 100)
        with self.assertRaises(b.RoomError):
            b.cooldown("x", 30, 129)
        b.cooldown("x", 30, 130)
        self.assertTrue(b.policy(17, 10, {"until": 110}, now=100))
        self.assertIsNone(b.policy(17, 10, now=110))
        self.assertTrue(b.policy(17, 10, {"until": 0}))
        self.assertIsNone(b.policy(17, 10, {}))

    async def test_mute_and_access(self):
        u = self.users[11]
        await self.act("Mute", u)
        self.assertIs(self.vc.edit.await_args.kwargs["overwrites"][u].speak, False)
        await self.act("Unmute", u)
        self.assertNotIn(u, self.vc.edit.await_args.kwargs["overwrites"])
        u.roles = [NS(id=77)]
        with self.assertRaises(b.RoomError):
            await self.act("Ban", u)
        self.i.user = self.users[12]
        with self.assertRaises(b.RoomError):
            b.authorize(self.i, self.vc, self.r, "Permit")
        self.r["co"] = [12]
        b.authorize(self.i, self.vc, self.r, "Permit")
        with self.assertRaises(b.RoomError):
            b.authorize(self.i, self.vc, self.r, "Transfer")
        with self.assertRaises(b.RoomError):
            await self.act("Kick", self.users[10])

    async def test_recovery(self):
        self.r.update(co=[11, 12], absent=1)
        b.persist(self.r)
        b.load_rooms()
        self.vc.voice_states = {11: 1, 12: 1}
        await b.reconcile(self.g, 92)
        self.assertEqual(b.TEMP_VOICE_CACHE[92]["owner_id"], 11)
        self.vc.send.assert_awaited_once()
        b.RESTORED.clear()
        await b.reconcile(self.g, 92)
        self.vc.send.assert_awaited_once()
        self.vc.get_partial_message.return_value.edit.assert_awaited_once()

    async def test_orphan(self):
        self.vc.voice_states = {}
        self.vc.delete.side_effect = RuntimeError
        with self.assertRaises(RuntimeError):
            await b.reconcile(self.g, 92)
        b.load_rooms()
        self.assertIn(92, b.TEMP_VOICE_CACHE)
        self.vc.delete.side_effect = None
        await b.reconcile(self.g, 92)
        b.load_rooms()
        self.assertNotIn(92, b.TEMP_VOICE_CACHE)

    async def test_grace_claim(self):
        self.assertIsNone(b.next_owner(self.r, [], 100))
        self.assertIsNone(b.next_owner(self.r, [11], 174))
        self.assertIsNone(b.next_owner(self.r, [10], 175))
        self.assertEqual(self.r["absent"], 0)
        self.i.user = self.users[11]
        self.vc.voice_states = {11: 1}
        self.r["absent"] = int(time.time()) - 76
        await self.act("Claim")
        self.assertEqual(self.r["owner_id"], 11)

    async def test_knock(self):
        self.r["cfg"]["locked"] = True
        self.i.user = self.users[11]
        self.i.user.voice = None
        self.i.edit_original_response=AsyncMock()
        await self.act("Knock")
        self.i = NS(**vars(self.i))
        self.i.user = self.users[10]
        self.i.message = NS(id=88, edit=AsyncMock())
        await self.act("Accept")
        self.assertIn(11, self.r["permit"])
        self.i.edit_original_response.assert_awaited_once()
        with self.assertRaises(b.RoomError):
            await self.act("Accept")

    async def test_views(self):
        with patch.object(b.voice_rewards,"start"), patch.object(b.price_alerts, "start"), patch.object(b.voice_sweep, "start"), patch.object(b.background_scheduler, "start"):
            await b.bot.setup_hook()
        self.assertGreaterEqual(len(b.bot.persistent_views), 7)
        keys = [x.custom_id for v in b.bot.persistent_views for x in v.children if x.custom_id]
        self.assertEqual(len(keys), len(set(keys)))
        for cmd in b.bot.tree.get_commands():
            cmd.to_dict(b.bot.tree)
        for a in b.FIELDS:
            b.RoomModal(92, a, self.r["cfg"], self.g).to_components()
        self.assertEqual(len(b.VoiceControlView().to_components()), 2)
        view = b.VoiceControlView(92, self.r)
        self.assertEqual([len(x["components"]) for x in view.to_components()], [3, 2])
        self.assertEqual(len(b.RoomSettings(self.vc, self.r, self.i.user).to_components()), 5)
        self.assertEqual(b.panel(self.r, self.vc).fields[0].value, "11 / ∞")
        self.r["absent"] = int(time.time()) - 80
        self.assertEqual([len(x["components"]) for x in b.VoiceControlView(92,self.r).to_components()], [3,3])

    async def test_member_picker_and_stale_target(self):
        self.users[12].bot = True
        self.users[13].voice = None
        self.vc.members = [self.users[n] for n in (10, 11, 12, 13)]
        self.vc.voice_states = {10: 1, 11: 1, 12: 1}
        await b.VoiceControlView(92, self.r).click("Members", self.i)
        roster = self.i.response.send_message.await_args.kwargs["view"]
        self.assertEqual(roster.ids, {11})
        self.assertEqual(roster.to_components()[0]["components"][0]["type"], 3)
        self.i.data = {"values": ["11"]}
        self.i.edit_original_response = AsyncMock()
        await roster.pick(self.i)
        controls = self.i.edit_original_response.await_args.kwargs["view"]
        self.assertIn("Kick", [getattr(x, "label", None) for x in controls.children])
        self.users[11].voice = NS(channel=NS(id=88))
        for action in b.IN_ROOM:
            with self.assertRaises(b.RoomError):
                await self.act(action, self.users[11])
        self.users[11].move_to.assert_not_awaited()
        self.vc.edit.assert_not_awaited()

    async def test_room_pages(self):
        for uid in range(100, 160):
            self.users[uid] = Person(self.g, uid, self.vc)
        self.vc.members = list(self.users.values())
        self.vc.voice_states = {u: 1 for u in self.users}
        pages = [b.RoomPeople(self.vc, self.r, self.i.user, n) for n in range(3)]
        self.assertEqual([len(v.ids) for v in pages], [25, 25, 20])
        self.assertEqual(set.union(*(v.ids for v in pages)), set(self.users) - {10})
        self.vc.members = [self.i.user]
        self.assertFalse(b.RoomPeople(self.vc, self.r, self.i.user).ids)

    async def test_room_helper_controls(self):
        self.r["co"] = [11, 12]
        self.users[13].roles = [NS(id=77)]
        view = b.RoomPeople(self.vc, self.r, self.users[11], selected=14)
        self.assertFalse(view.ids & {10, 11, 12, 13})
        labels = {getattr(x, "label", None) for x in view.children}
        self.assertTrue({"Kick", "Mute"} <= labels)
        self.assertFalse({"Ban", "Transfer", "Block forever"} & labels)

    async def test_saved_list_removal_and_invite(self):
        m = self.users[12]
        m.name = "example"
        await self.act("Trusted ±", m)
        m.voice = None
        view = b.SavedAccess(self.vc, self.r, b.profile(17, 10), "Trusted")
        self.assertEqual(view.ids, [12])
        await self.act("Remove entry", ("trusted", 12))
        self.assertEqual(b.profile(17, 10)["trusted"], [])
        await self.act("Permit", m)
        self.assertIn(12, self.r["permit"])
        await b.VoiceControlView(92, self.r).click("Permit", self.i)
        view = self.i.response.send_message.await_args.kwargs["view"]
        self.assertIsInstance(view.children[0], discord.ui.UserSelect)

    async def test_member_button_mute(self):
        self.i.edit_original_response = AsyncMock()
        controls = b.RoomPeople(self.vc, self.r, self.i.user, selected=11)
        mute = next(x for x in controls.children if getattr(x, "label", None) == "Mute")
        with patch.object(b,"queue_refresh"):
            await mute.callback(self.i)
        self.assertIn(11,b.TEMP_VOICE_CACHE[92]["muted"])
        self.i.edit_original_response.assert_awaited_once()
        self.i.followup.send.assert_not_awaited()


    async def test_poll_deadline(self):
        b.sql("INSERT OR REPLACE INTO polls(message_id,options_packed,ends_at) VALUES(21,?,1)", ("a\nb",))
        with self.assertRaisesRegex(b.RoomError, "ended"):
            await b.handle_poll_vote(self.i, 0)
        b.LAST_VALUE_WEB_SYNC = time.time()
        await b.scheduler_tick()
        self.assertEqual(b.sql("SELECT is_closed FROM polls WHERE message_id=21"), [(1,)])

    async def test_parallel_votes(self):
        b.sql("DELETE FROM poll_votes WHERE message_id=22")
        b.sql(
            "INSERT OR REPLACE INTO polls(message_id,options_packed) VALUES(22,?)", ("A\\nB".replace("\\n", "\n"),)
        )
        self.i.message.id = 22
        with patch.object(b, "schedule_debounced_poll_refresh"):
            await asyncio.gather(*(b.handle_poll_vote(self.i, 0) for _ in range(31)))
        self.assertEqual(b.sql("SELECT COUNT(*) FROM poll_votes WHERE message_id=22"), [(1,)])

    def test_sql_bindings(self):
        import ast

        tree = ast.parse(Path(b.__file__).read_text(encoding="utf8"))
        checked = 0
        with b.get_db() as c:
            for n in ast.walk(tree):
                if not isinstance(n, ast.Call) or getattr(n.func, "attr", "") != "execute" or not n.args:
                    continue
                q = getattr(n.args[0], "value", None)
                if not isinstance(q, str) or not q.strip().upper().startswith(
                    ("SELECT", "INSERT", "UPDATE", "DELETE")
                ):
                    continue
                if ":" in q:
                    continue
                count = q.count("?")
                if len(n.args) > 1 and isinstance(n.args[1], ast.Tuple):
                    self.assertEqual(count, len(n.args[1].elts), q)
                c.execute("EXPLAIN " + q, [None] * count)
                checked += 1
        self.assertGreater(checked, 60)

    async def test_admin_settings_reload(self):
        gid = 9123
        await asyncio.gather(
            b.save_voice_option(gid, "roles", [123]),
            b.save_voice_option(gid, "channel", 234),
            b.save_voice_option(gid, "words", b.parse_voice_words("New WORD, example\nEXAMPLE")),
        )
        b.VOICE_OPTIONS.clear()
        await asyncio.to_thread(b.warm_settings)
        self.assertEqual(b.voice_staff_roles(gid), [123])
        self.assertEqual(b.voice_alert_channel(gid), 234)
        self.assertEqual(b.voice_words(gid), ["newword", "example"])
        with self.assertRaises(b.RoomError):
            b.clean_voice("New_word", gid=gid)
        self.assertEqual(b.clean_voice("New_word", gid=9124), "New_word")
        await b.save_voice_option(gid, "channel", None)
        await b.save_voice_option(gid, "roles", [])
        await b.save_voice_option(gid, "words", [])
        b.load_voice_options()
        self.assertIsNone(b.voice_alert_channel(gid))
        self.assertFalse(b.voice_staff_roles(gid))
        self.assertFalse(b.voice_words(gid))

    async def test_admin_panel(self):
        self.g.id = 3456
        self.g.get_role.return_value = None
        self.i.edit_original_response = AsyncMock()
        setup = b.TempVoiceSetupView(self.g.id)
        self.assertLessEqual(len(setup.to_components()), 5)
        view = b.VoiceAdminView(self.g)
        with self.assertRaises(b.RoomError):
            await view.interaction_check(self.i)
        self.i.user.guild_permissions.administrator = True
        self.assertTrue(await view.interaction_check(self.i))
        self.assertEqual(len(view.to_components()), 4)
        await setup.staff_settings.callback(self.i)
        self.i.response.edit_message.assert_awaited_once()
        with self.assertRaises(b.RoomError):
            await b.save_voice_option(self.g.id, "roles", [self.g.id])
        await view.disable_alerts.callback(self.i)
        self.i.edit_original_response.assert_awaited_once()
        modal = b.VoiceWordsModal(self.g.id)
        self.i.user.guild_permissions.administrator = False
        with self.assertRaises(b.RoomError):
            await modal.on_submit(self.i)

    async def test_staff_access_update(self):
        self.g.id = 6712
        self.r["guild_id"] = self.g.id
        b.TEMP_VOICE_CACHE[92] = self.r
        b.RESTORED.add(92)
        role = MagicMock(spec=discord.Role)
        role.id = 987
        self.g.get_role.return_value = role
        self.i.user.roles = [role]
        await b.save_voice_option(self.g.id, "roles", [role.id])
        self.assertNotIn(92, b.RESTORED)
        self.assertTrue(b.staff(self.i.user))
        self.assertTrue(b.access(self.g,self.r,b.profile(self.g.id,10))[role].connect)
        self.assertEqual(len(b.VoiceAdminView(self.g).roles.default_values), 1)
        await b.save_voice_option(self.g.id, "roles", [])
        self.assertFalse(b.staff(self.i.user))

    async def test_value_announcement_channels(self):
        panel = b.ValueSetupView(self.g.id)
        rows = panel.to_components()
        for row in rows[:2]:
            self.assertEqual(set(row["components"][0]["channel_types"]), {0, 5})
        channel = MagicMock(spec=discord.TextChannel)
        channel.id, channel.type = 99342, discord.ChannelType.news
        self.g.get_channel.return_value = channel
        with patch.object(b, "scan_signs_channel_history", new=AsyncMock(return_value=(0, 0))) as scan:
            for select in (panel.select_val_channel, panel.select_signs_channel):
                select._values = [channel]
                await select.callback(self.i)
            scan.assert_awaited_once_with(channel)
        b.SETTINGS_CACHE.pop(self.g.id, None)
        settings = b.get_guild_settings(self.g.id)
        self.assertEqual(settings["value_channel_id"], channel.id)
        self.assertEqual(settings["signs_channel_id"], channel.id)
        self.i.user.display_avatar = NS(url="https://example.com/avatar.png")
        channel.send = AsyncMock(return_value=NS(jump_url="https://discord.com/"))
        changes = [{"name": "Test", "trend": "up", "lines": ["10 -> 20"]}]
        with patch.object(b, "parse_and_apply_value_changelog", return_value=changes):
            await b.ValueChangelogModal().on_submit(self.i)
        channel.send.assert_awaited_once()

    def test_regressions(self):
        for value in ("-10", "1e999", "inf", "NaN", "9" * 500):
            self.assertIsNone(b.parse_numeric_value(value))
        self.assertEqual(b.parse_numeric_value("1,000 - 2,000"), 1500)
        self.assertFalse(b.valid_site("https://127.0.0.1"))
        self.assertTrue(b.valid_site(b.DEFAULT_VALUE_LIST_URL))
        e = b.SizedEmbed(description="x" * 5000)
        for _ in range(35):
            e.add_field(name="n", value="v" * 2000)
        d = e.to_dict()
        self.assertLessEqual(len(discord.Embed.from_dict(d)), 6000)
        self.assertLessEqual(len(d["fields"]), 25)
        for k in range(75):
            b.record(self.r, str(k))
        self.assertEqual(len(self.r["log"]), 60)

    def test_guest_handoff(self):
        self.r.update(arrival_order=[13, 11, 14], absent=100)
        self.assertEqual(b.next_owner(self.r, {11, 13, 14}, 200), 0)
        with patch.dict(b.VOICE_OPTIONS, {17: {"tools": {"fallback_host": True}}}):
            self.assertEqual(b.next_owner(self.r, {11, 13, 14}, 200), 13)
            self.r["co"] = [14]
            self.assertEqual(b.next_owner(self.r, {11, 13, 14}, 200), 14)

    async def test_quick_room_controls(self):
        self.i.edit_original_response = AsyncMock()
        view = b.QuickRoom(self.vc, self.r, self.i.user)
        self.assertIn("Duo · 2", [getattr(v, "label", None) for v in view.children])
        guest = b.QuickRoom(self.vc, self.r, self.users[11])
        self.assertEqual([v.label for v in guest.children], ["Watch Together", "Report", "My level"])
        with patch.object(b, "queue_refresh"):
            await view.children[0].callback(self.i)
        self.assertEqual(b.TEMP_VOICE_CACHE[92]["cfg"]["limit"], 2)
        with patch.dict(
            b.VOICE_OPTIONS,
            {17: {"tools": {"themes": False, "quick": False, "ghost": False, "friends": False}}},
        ):
            self.assertEqual(len(b.QuickRoom(self.vc, self.r, self.i.user).children), 5)
            with self.assertRaises(b.RoomError):
                await self.act("Hide / Show")
            with self.assertRaises(b.RoomError):
                await self.act("Trusted ±", self.users[11])

    async def test_squad_privacy(self):
        self.vc.permissions_for.return_value.view_channel = True
        self.vc.permissions_for.return_value.connect = True
        self.vc.voice_states = {}
        self.i.user.voice = None
        builder = b.LfgBuilderView(self.vc, self.r, [NS(id=55, name="lfg"), NS(id=56, name="squads")])
        self.assertEqual(len(builder.to_components()), 5)
        b.TEMP_VOICE_CACHE[92]["cfg"]["hidden"] = True
        with self.assertRaises(b.RoomError):
            await b.join_squad(self.i, 92)
        b.TEMP_VOICE_CACHE[92]["cfg"]["hidden"] = False
        await b.join_squad(self.i, 92)
        self.i.response.send_message.assert_awaited_once()
        self.assertIn((92, 10), b.LFG_INTEREST)
        self.vc.user_limit = 1
        self.vc.voice_states = {11: 1}
        self.assertFalse(b.valid_squad(self.g, self.i.user, 92))
        self.assertTrue(b.SquadLink(True, True).children[0].disabled)
        self.assertEqual(b.SquadLink(True).children[0].label, "Request to join")

    async def test_guest_lifetime(self):
        b.sql("DELETE FROM usage_daily WHERE guild=17")
        self.r.update(tracked_host=10, created_at=int(time.time()) - 600)
        await b.save_room(self.r)
        with patch.object(b, "queue_refresh"):
            await b.reconcile(self.g, 92, "Joined", guest=True)
        self.assertTrue(b.TEMP_VOICE_CACHE[92]["had_guest"])
        await b.retire(self.g, 92)
        self.assertIn("100% with guests", b.usage_report(17).fields[4].value)
        samples = b.sql("SELECT hits FROM usage_daily WHERE guild=17 AND metric='guest_samples'")
        self.assertEqual(samples, [(1,)])
        self.assertIn("Rooms with guests · 1", b.usage_report(17).fields[-2].value)

    async def test_publish_squad(self):
        ch = MagicMock(spec=discord.TextChannel)
        ch.id, ch.name = 55, "squads"
        ch.send = AsyncMock(return_value=NS(id=813, jump_url="https://discord.com"))
        builder = b.LfgBuilderView(self.vc, self.r, [ch])
        builder.seats = "12"
        with (
            patch.dict(b.LFG_POST_COOLDOWNS, {}, clear=True),
            patch.object(b, "queue_refresh"),
            patch.object(b, "get_guild_settings", return_value={"lfg_channel_1_id": 55}),
            patch.object(b, "update_voice_channel_status_text"),
        ):
            await builder.publish_lfg(self.i, "Need support")
            ch.send.assert_awaited_once()
            self.assertIn("11/12", ch.send.await_args.kwargs["embed"].description)
            self.assertIn("Need support", ch.send.await_args.kwargs["embed"].description)
            self.assertEqual(b.sql("SELECT voice_channel_id FROM lfg_posts WHERE message_id=813"), [(92,)])
            await self.act("Hide / Show")
            self.assertFalse(b.sql("SELECT voice_channel_id FROM lfg_posts WHERE message_id=813"))

    async def test_open_room_keeps_bans(self):
        self.r["cfg"].update(locked=True, hidden=True)
        self.r["bans"] = [15]
        await self.act("Open room")
        self.assertFalse(self.r["cfg"]["locked"] or self.r["cfg"]["hidden"])
        self.assertEqual(self.r["bans"], [15])
        self.assertFalse(self.vc.edit.await_args.kwargs["overwrites"][self.users[15]].connect)
        self.i.user = self.users[12]
        with self.assertRaises(b.RoomError):
            await self.act("Open room")

    async def test_invite_dm_and_cooldown(self):
        m = self.users[13]
        m.voice = None
        m.send = AsyncMock()
        with patch.object(b, "queue_refresh"):
            await b.invite_member(self.i, 92, m, True)
            with self.assertRaises(b.RoomError):
                await b.invite_member(self.i, 92, m, True)
        m.send.assert_awaited_once()
        self.assertIn(13, b.TEMP_VOICE_CACHE[92]["permit"])
        self.assertEqual(
            m.send.await_args.kwargs["view"].children[0].url, "https://discord.com/channels/17/92"
        )
        with patch.dict(b.VOICE_OPTIONS, {17: {"activity": {"invite_dm": False}}}):
            with self.assertRaises(b.RoomError):
                await b.invite_member(self.i, 92, m, True)

    async def test_link_does_not_grant(self):
        self.r["cfg"]["locked"] = True
        view = b.RoomInvite(self.vc, self.r, self.i.user)
        self.assertEqual(len(view.to_components()), 2)
        await view.link(self.i)
        self.assertIn("channels/17/92", self.i.response.send_message.await_args.args[0])
        self.assertTrue(self.i.response.send_message.await_args.kwargs["ephemeral"])
        self.assertFalse(self.r["permit"])
        self.vc.edit.assert_not_awaited()

    async def test_activity_panel(self):
        self.assertEqual(len(b.ActivityAdmin(17).to_components()), 4)
        self.assertEqual(len(b.ActivityDefaults(17).to_components()), 5)
        self.assertEqual(b.clean_voice(b.activity(17, "lobby_name")), "➕ Create Your Voice")
        with patch.dict(b.VOICE_OPTIONS, {17: {"activity": {"role_ids": [110, 0, 0]}}}):
            self.assertEqual(len(b.RewardRoles(17).to_components()), 3)
        with self.assertRaises(b.RoomError):
            await b.ActivityAdmin(17).interaction_check(self.i)
        await b.set_activity(417, daily_cap=88, levels=False)
        b.load_voice_options()
        self.assertEqual(b.activity(417, "daily_cap"), 88)
        self.assertFalse(b.activity(417, "levels"))

    async def test_guide_reuses_message(self):
        guild = MagicMock()
        guild.id = 889
        lobby = MagicMock(spec=discord.VoiceChannel, id=880, mention="<#880>")
        ch = MagicMock(spec=discord.TextChannel, id=881)
        guild.get_channel.side_effect = {880: lobby, 881: ch}.get
        ch.send = AsyncMock(return_value=NS(id=8181))
        msg = NS(edit=AsyncMock(), delete=AsyncMock())
        ch.get_partial_message.return_value = msg
        with patch.object(b, "get_guild_settings", return_value={"jtc_channel_id": 880}):
            await b.manage_guide(guild, ch)
            await b.manage_guide(guild, ch)
            ch.send.assert_awaited_once()
            msg.edit.assert_awaited_once()
            self.assertEqual(
                msg.edit.await_args.kwargs["view"].children[0].url, "https://discord.com/channels/889/880"
            )
            await b.manage_guide(guild)
            msg.delete.assert_awaited_once()

    async def test_rewards_only_shared_voice(self):
        members = [self.users[10], self.users[11]]
        self.vc.members = members + [self.g.me]
        for m in members:
            m.voice = NS(channel=self.vc, self_deaf=False, deaf=False, suppress=False)
        self.assertEqual(b.eligible_voice(self.vc), {10, 11})
        with patch.dict(b.VOICE_SAMPLES, {}, clear=True):
            self.assertEqual(b.sample_voice(17, 92, {10, 11}, 100), [])
            self.assertEqual(dict(b.sample_voice(17, 92, {10, 11}, 130)), {10: 30, 11: 30})
            self.assertEqual(b.sample_voice(17, 92, {10, 11}, 300), [])
            before = members[1].voice
            members[1].voice = NS(channel=self.vc, self_deaf=True, deaf=False, suppress=False)
            b.reset_voice_interval(members[1], before, members[1].voice)
            self.assertFalse(b.eligible_voice(self.vc))
            self.assertFalse(b.VOICE_SAMPLES)
        self.g.afk_channel = self.vc
        self.assertFalse(b.eligible_voice(self.vc))

    async def test_level_cap_rollover_and_style(self):
        day = int(time.time() // 86400)
        b.sql("DELETE FROM voice_levels WHERE guild=17")
        b.credit_voice(17, [(10, 1790)], day, 30)
        b.credit_voice(17, [(10, 60)], day, 30)
        self.assertEqual(b.level_progress(17, 10)[:3], (1800, day, 1800))
        await b.show_level(self.i)
        view = self.i.response.send_message.await_args.kwargs["view"]
        self.assertEqual([opt.label for opt in view.children[0].options], ["Default", "Lagoon"])
        self.assertEqual(b.credit_voice(17, [(10, 30)], day + 1, 30), {10: 1830})
        with patch.dict(b.VOICE_STYLES, {(17, 10): "Lagoon"}):
            self.assertEqual(b.panel(self.r, self.vc).colour.value, 0x189FAD)

    async def test_cosmetic_grants(self):
        role = MagicMock(spec=discord.Role)
        role.id, role.guild, role.permissions, role.managed = 250, self.g, discord.Permissions.none(), False
        role.is_default.return_value = False
        role.is_assignable.return_value = True
        self.g.get_role.return_value = role
        self.g.me.guild_permissions.manage_roles = True
        self.g.channels = [self.vc]
        self.vc.overwrites_for.return_value = discord.PermissionOverwrite()
        self.assertTrue(b.cosmetic_role(self.g, role))
        self.vc.overwrites_for.return_value = discord.PermissionOverwrite(view_channel=True)
        self.assertFalse(b.cosmetic_role(self.g, role))
        self.vc.overwrites_for.return_value = discord.PermissionOverwrite()
        role.permissions.administrator = True
        self.assertFalse(b.cosmetic_role(self.g, role))
        role.permissions.administrator = False
        self.i.user.add_roles = AsyncMock()
        await b.award_roles(self.g, {10: 1800})
        self.i.user.add_roles.assert_not_awaited()
        with patch.dict(b.VOICE_OPTIONS, {17: {"activity": {"role_rewards": True, "role_ids": [250, 0, 0]}}}):
            await b.award_roles(self.g, {10: 1799})
            self.i.user.add_roles.assert_not_awaited()
            await b.award_roles(self.g, {10: 1800})
            self.i.user.add_roles.assert_awaited_once()

    async def test_value_post_shortcuts(self):
        v = b.ValueChangelogVoteView(4, 2, 17)
        self.assertEqual([len(x["components"]) for x in v.to_components()], [2, 2])
        self.assertTrue(b.PostActions().is_persistent())
        await v.children[2].callback(self.i)
        self.assertIsInstance(self.i.response.send_modal.await_args.args[0], b.QuickValueLookupModal)
        with patch.dict(b.VOICE_OPTIONS, {17: {"activity": {"post_buttons": False}}}):
            self.assertEqual(len(b.ValueChangelogVoteView(4, 2, 17).children), 2)
            with self.assertRaises(b.RoomError):
                await v.children[2].callback(self.i)

    async def test_value_replies_opt_in(self):
        msg = NS(id=67889, guild=self.g, edited_at=None, author=self.i.user, reply=AsyncMock())
        with patch.object(b, "import_value_message", return_value=True):
            await b.sync_value_channel(None, msg)
            msg.reply.assert_not_awaited()
            with patch.dict(b.VOICE_OPTIONS, {17: {"activity": {"post_reply": True}}}):
                await b.sync_value_channel(None, msg)
                msg.edited_at = True
                await b.sync_value_channel(None, msg)
                msg.reply.assert_awaited_once()

    async def test_hourly_counts(self):
        now = 20000 * 86400 + 12 * 3600
        with b.get_db() as db:
            b.record_hour(db, 617, "created", now - 3600, 4)
            b.record_hour(db, 617, "guest", now - 86400 - 3600, 3)
            b.record_hour(db, 617, "duration", now - 3600, 1000)
            b.record_hour(db, 617, "cmd/value", now + 1, 5)
            b.record_hour(db, 618, "guest", now - 3600, 3)
            self.assertIn("4 today / 3 yesterday (+1)", b.hourly_activity(db, 617, now))
            self.assertIn("No completed hours", b.hourly_activity(db, 617, now - 43200))


class SuiteTests(unittest.IsolatedAsyncioTestCase):
    async def test_panel_switches_are_boolean(self):
        gid = 7521
        for panel in (b.ToolsAdmin, b.ActivityAdmin):
            for option in panel(gid).children[0].options:
                self.assertIsInstance(option.default, bool)
        with patch.dict(b.VOICE_OPTIONS, {gid: {"tools": {"themes": False}}}):
            self.assertFalse(b.pref(gid, "themes_enabled"))
            self.assertIsInstance(b.pref(gid, "themes"), list)
            opts = b.VOICE_OPTIONS[gid]["tools"]
            opts.update(themes=["Duo"], themes_enabled=False)
            self.assertEqual(b.pref(gid, "themes"), ["Duo"])
            self.assertFalse(b.pref(gid, "themes_enabled"))

    async def test_tools_admin(self):
        gid = 751
        self.assertEqual(len(b.DefaultsModal(gid).to_components()), 5)
        self.assertEqual(len(b.ToolsAdmin(gid).to_components()), 3)
        self.assertEqual(b.list_setting("Duo, Chill, Duo"), ["Duo", "Chill"])
        for bad in ("", "@everyone", "a" * 33):
            with self.assertRaises(b.RoomError):
                b.list_setting(bad)
        i = NS(guild=NS(id=gid), user=NS(guild_permissions=NS(administrator=False)))
        with self.assertRaises(b.RoomError):
            await b.ToolsAdmin(gid).interaction_check(i)
        with patch.object(b.bot, "get_guild", return_value=None):
            await b.update_tools(gid, size=6, watch=False, grace=60)
        b.load_voice_options()
        self.assertEqual(b.pref(gid, "size"), 6)
        self.assertFalse(b.pref(gid, "watch"))
        self.assertIn("60s", b.admin_summary(gid))
        self.assertNotIn("Watchlist", [v.label for v in b.AssistantHub(gid).children])
        self.assertTrue(b.AssistantHub().is_persistent())
        self.assertTrue(b.SquadLink().is_persistent())

    async def test_hub(self):
        ch = MagicMock(spec=discord.TextChannel)
        ch.id = 68
        ch.send = AsyncMock(return_value=NS(id=778))
        msg = NS(edit=AsyncMock(), delete=AsyncMock())
        ch.get_partial_message.return_value = msg
        g = NS(id=385, get_channel=lambda cid: ch)
        await b.sync_hub(g, ch)
        await b.sync_hub(g, ch)
        self.assertEqual(ch.send.await_count, 1)
        msg.edit.assert_awaited_once()
        await b.sync_hub(g, remove=True)
        msg.delete.assert_awaited_once()
        self.assertIsNone(b.VOICE_OPTIONS[385]["hub"])

    async def test_inventory(self):
        item = b.find_value_item("Spider Tv")
        key = item["item_key"]
        rows = b.edit_collection(701, 2, "inventory", key, 2)
        self.assertEqual(rows[key], "2")
        self.assertIn("Spider Tv", b.holdings(rows).description)
        self.assertFalse(b.edit_collection(701, 3, "inventory"))
        self.assertFalse(b.edit_collection(702, 2, "inventory"))
        self.assertFalse(b.edit_collection(701, 2, "inventory", key, 0))
        self.assertIn("Price history", b.history_chart(item).title)
        self.assertEqual(len(b.UnitTools(701, item, b.DEFAULT_VALUE_LIST_URL).children), 4)
        i = NS(guild=NS(id=701), user=NS(id=44), response=AsyncMock())
        await b.compare_cmd.callback(i, "Spider Tv", "Engineer Cameraman")
        self.assertTrue(i.response.send_message.await_args.kwargs["ephemeral"])
        await b.calculator(i, "Spider Tv")
        modal = i.response.send_modal.await_args.args[0]
        self.assertTrue(modal.private)
        self.assertEqual(modal.give_input.default, "Spider Tv")

    async def test_watch_delivery(self):
        key = b.find_value_item("Spider Tv")["item_key"]
        b.edit_collection(711, 2, "watch", key)
        b.sql("UPDATE collections SET amount='100' WHERE guild=711")
        member = NS(send=AsyncMock())
        with patch.object(b.bot, "get_guild", return_value=NS(name="CMTD", get_member=lambda uid: member)):
            with patch.dict(b.VOICE_OPTIONS, {711: {"tools": {"watch": False}}}):
                await b.deliver_alerts()
                member.send.assert_not_awaited()
            await b.deliver_alerts()
            await b.deliver_alerts()
            member.send.assert_awaited_once()
        self.assertFalse(b.edit_collection(711, 2, "watch", key))

    async def test_retention(self):
        with patch.object(b.time, "time", return_value=time.time() - 86400):
            b.record_usage(555, 23, "guest")
            b.record_usage(555, 24, "guest")
        b.record_usage(555, 23, "matched")
        report = b.usage_report(555)
        self.assertIn("2 new · 1 came back", report.fields[5].value)
        self.assertIn("1 unique", report.fields[4].value)
        with patch.dict(b.VOICE_OPTIONS, {555: {"tools": {"metrics": False}}}):
            await b.track_usage(555, 23, "trigger")
        self.assertEqual(b.sql("SELECT hits FROM usage_daily WHERE guild=555 AND metric='trigger'"), [])


class ValueAnnouncements(unittest.IsolatedAsyncioTestCase):
    async def test_report(self):
        fence = chr(96) * 3
        changes = b.import_value_report(f"{fence}py\n{b.DEC29_REPORT}{fence}")
        self.assertEqual(len(changes), 7)
        item = b.find_value_item("gilbert")
        self.assertEqual(item["name"], "Gilbert Cameraman")
        self.assertEqual(item["demand_text"], "7/10")
        self.assertEqual(item["stability_text"], "Overpaid | Manipulated")
        self.assertEqual(b.parse_numeric_value(item["value_text"]), 350000)
        self.assertEqual(b.parse_value_range("1.5k - 2K"), (1500, 2000, False))
        self.assertEqual((await b.unit_name_autocomplete(None, "Gilbert"))[0].value, item["name"])
        b.upsert_value_item(item["name"], value_text="1", source="auto-check")
        self.assertEqual(b.find_value_item("Gilbert")["value_text"], "350k")
        self.assertEqual(b.find_value_item("Chaos Cameraman")["value_text"], "6500")
        self.assertEqual(b.import_value_report("hello world"), [])


class PrivateUsage(unittest.IsolatedAsyncioTestCase):
    async def test_report(self):
        for metric in ("cmd/value", "cmd/value", "created", "trigger", "return"):
            await b.track_usage(521, 31, metric)
        await b.track_usage(521, 32, "guest")
        await b.track_usage(521, b.BOT_OWNER_ID, "guest")
        await b.track_usage(522, 33, "guest")
        with patch.object(b.time, "time", return_value=time.time()-8*86400):
            b.record_usage(521, 34, "guest")
        report = b.usage_report(521)
        self.assertIn("**2** commands", report.fields[0].value)
        self.assertIn("1 command users", report.fields[0].value)
        self.assertIn("**2** voice users", report.fields[1].value)
        self.assertIn("1 guest joins", report.fields[1].value)
        self.assertIn("2 guest joins", report.fields[2].value)
        self.assertIn("value", report.fields[3].value)

    async def test_owner_only(self):
        i = NS(guild_id=521, user=NS(id=32), response=AsyncMock(), followup=AsyncMock())
        await b.stats_cmd.callback(i)
        i.followup.send.assert_not_awaited()
        self.assertTrue(i.response.send_message.await_args.kwargs["ephemeral"])
        i.user.id = b.BOT_OWNER_ID
        await b.stats_cmd.callback(i)
        self.assertEqual(len(i.followup.send.await_args.kwargs["embeds"]), 2)
        self.assertTrue(i.followup.send.await_args.kwargs["ephemeral"])


if __name__ == "__main__":
    try:
        unittest.main(verbosity=2)
    finally:
        tmp.cleanup()
