import os
import re
import sys
import difflib
import html as html_lib
import time
import asyncio
import sqlite3
import hashlib
import secrets

from datetime import datetime, timezone, timedelta
from typing import Optional, Dict, Any, List, Tuple, Set, Union

try:
    from zoneinfo import ZoneInfo
    MSK_TZ = ZoneInfo("Europe/Moscow")
except Exception:
    MSK_TZ = timezone(timedelta(hours=3))

# -------------------------------------------------------------
import math
import weakref
import json
from urllib.parse import urlsplit
from contextlib import closing
import discord
from discord import app_commands
from discord.ext import commands, tasks
import aiohttp


try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

START_TIME = time.time()
BOT_OWNER_ID = 1145605899239563304

# -------------------------------------------------------------
# 2. High-Performance SQLite Database (WAL Mode + RAM Cache)
# -------------------------------------------------------------
DATA_DIR = os.getenv("DATA_DIR", "/app/data" if os.path.exists("/app") else ".")
os.makedirs(DATA_DIR, exist_ok=True)
DB_PATH = os.path.join(DATA_DIR, "bot_database.db")

SETTINGS_CACHE: Dict[int, Dict[str, Any]] = {}
WFL_EMOJI_CACHE: Dict[int, List[Any]] = {}
APP_EMOJIS_CACHE: List[Any] = []
WFL_QUEUES: Dict[int, asyncio.Queue] = {}
WFL_WORKERS: Dict[int, asyncio.Task] = {}
STARBOARD_LOCKS: Dict[int, asyncio.Lock] = {}
POLL_UPDATE_TASKS: Dict[int, asyncio.Task] = {}
VALUE_VOTE_UPDATE_TASKS: Dict[int, asyncio.Task] = {}
SIGN_VOTE_UPDATE_TASKS: Dict[int, asyncio.Task] = {}
LOCKDOWN_IN_PROGRESS: Set[int] = set()
WFL_BACKOFF_UNTIL: Dict[int, float] = {}
HTTP_SESSION: Optional["aiohttp.ClientSession"] = None

# Value List & Sign Partners RAM Caches (O(1) lookup for 80k+ members)
VALUE_ITEMS_CACHE: Dict[str, Dict[str, Any]] = {}
VALUE_ALIAS_MAP: Dict[str, str] = {}
SIGN_PARTNERS_CACHE: Dict[str, Dict[str, Any]] = {}
SIGN_ALIAS_MAP: Dict[str, str] = {}

LAST_VALUE_WEB_SYNC: float = 0.0
LAST_VALUE_SYNC_STATS: Dict[str, int] = {"checked": 0, "changed": 0, "ts": 0}
VALUE_SYNC_INTERVAL_SECONDS = 120  # Check website every 2 minutes
VALUE_SYNC_IN_PROGRESS = False
DEFAULT_VALUE_LIST_URL = "https://cameraman-td.vaultedvaluesx.com/value-list"

# Trade Calculator & LFG Anti-Spam Cooldowns
CALC_COOLDOWNS: Dict[int, float] = {}
CALC_COOLDOWN_SECONDS = 10.0
LFG_POST_COOLDOWNS: Dict[int, float] = {}
LFG_COOLDOWN_SECONDS = 25.0
CLAN_TAG_CHECK_COOLDOWNS: Dict[int, float] = {}

# Temporary Voice RAM State (Deletes only when empty or closed by owner)
TEMP_VOICE_CACHE: Dict[int, Dict[str, Any]] = {}


WFL_EMOJI_NAMES = ("w1_win", "w1_fair", "w1_lose")
POLL_NUM_EMOJIS = ("1️⃣", "2️⃣", "3️⃣", "4️⃣", "5️⃣")
YOUTUBE_ACTIVITY_ID = 880218394199220334  # Discord Watch Together Activity

LFG_GAME_MODES: List[Tuple[str, str, int]] = [
    ("Easy", "🟢", 0x2ECC71),
    ("Medium", "🟡", 0xF1C40F),
    ("Hard", "🟠", 0xE67E22),
    ("Insane", "🔴", 0xE74C3C),
    ("Nightmare", "💀", 0x8E44AD),
    ("Easy Halloween", "🎃", 0xFF8C00),
    ("Hard Halloween", "👻", 0x9B59B6),
]

LFG_MODIFIERS: List[Tuple[str, str]] = [
    ("No Modifiers", "➖"),
    ("X2 HP Enemies", "❤️"),
    ("X2 Speed Enemies", "⚡"),
]


import threading
from functools import wraps
cache_write_lock = threading.RLock()


def serialized(fn):
    @wraps(fn)
    def wrapped(*args,**kwargs):
        with cache_write_lock:
            return fn(*args,**kwargs)
    return wrapped


class ClosingDB(sqlite3.Connection):
    def __exit__(self,*args):
        try:
            return super().__exit__(*args)
        finally:
            self.close()


def get_db():
    db = sqlite3.connect(DB_PATH,timeout=8,factory=ClosingDB)
    db.execute("PRAGMA synchronous=NORMAL")
    return db


def check_and_update_schema():
    with closing(sqlite3.connect(DB_PATH,timeout=8)) as db:
        tables = {x[0] for x in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if tables and "vc_state" not in tables:
            path = DB_PATH + ".pre-jtc-" + str(time.time_ns()) + ".bak"
            with closing(sqlite3.connect(path+".tmp")) as dest:
                db.backup(dest)
                if dest.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                    raise RuntimeError("Backup verification failed")
            os.replace(path+".tmp",path)
        db.execute("PRAGMA journal_mode=WAL")
    init_db()


def init_db():
    with get_db() as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("""CREATE TABLE IF NOT EXISTS collections (
            guild INTEGER, member INTEGER, kind TEXT, unit TEXT, amount TEXT,
            PRIMARY KEY(guild, member, kind, unit))""")
        conn.execute("""CREATE TABLE IF NOT EXISTS voice_levels (
            guild INTEGER, member INTEGER, seconds INTEGER DEFAULT 0, day INTEGER DEFAULT 0,
            today INTEGER DEFAULT 0, style TEXT DEFAULT 'Default', PRIMARY KEY(guild,member))""")
        conn.execute("""CREATE TABLE IF NOT EXISTS usage_hours (
            day INTEGER,hour INTEGER,guild INTEGER,hits INTEGER,PRIMARY KEY(day,hour,guild))""")
        conn.execute("""CREATE TABLE IF NOT EXISTS usage_daily (
            day INTEGER, guild INTEGER, metric TEXT, visitor TEXT, hits INTEGER NOT NULL,
            PRIMARY KEY(day, guild, metric, visitor))""")
        c = conn.cursor()
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS guild_settings (
                guild_id INTEGER PRIMARY KEY,
                ideas_channel_id INTEGER,
                showcase_channel_id INTEGER,
                star_threshold INTEGER DEFAULT 12,
                booster_role_id INTEGER,
                autorole_id INTEGER,
                wfl_channel_id INTEGER,
                jtc_channel_id INTEGER,
                antiscam_enabled INTEGER DEFAULT 0,
                antiscam_log_channel_id INTEGER,
                antiscam_timeout_mins INTEGER DEFAULT 60,
                value_channel_id INTEGER,
                value_ping_role_id INTEGER,
                value_list_url TEXT,
                value_manager_role_ids TEXT,
                wfl_smart_filter INTEGER DEFAULT 1,
                signs_channel_id INTEGER,
                lfg_channel_1_id INTEGER,
                lfg_channel_2_id INTEGER,
                clan_tag_enabled INTEGER DEFAULT 0,
                clan_tag_role_id INTEGER
            )
            """
        )
        c.execute("PRAGMA table_info(guild_settings)")
        cols = {row[1] for row in c.fetchall()}
        extra_cols = {
            "booster_role_id": "INTEGER",
            "autorole_id": "INTEGER",
            "wfl_channel_id": "INTEGER",
            "jtc_channel_id": "INTEGER",
            "antiscam_enabled": "INTEGER DEFAULT 0",
            "antiscam_log_channel_id": "INTEGER",
            "antiscam_timeout_mins": "INTEGER DEFAULT 60",
            "value_channel_id": "INTEGER",
            "value_ping_role_id": "INTEGER",
            "value_list_url": "TEXT",
            "value_manager_role_ids": "TEXT",
            "wfl_smart_filter": "INTEGER DEFAULT 1",
            "signs_channel_id": "INTEGER",
            "lfg_channel_1_id": "INTEGER",
            "lfg_channel_2_id": "INTEGER",
            "clan_tag_enabled": "INTEGER DEFAULT 0",
            "clan_tag_role_id": "INTEGER",
        }
        for col_name, col_type in extra_cols.items():
            if col_name not in cols:
                c.execute(f"ALTER TABLE guild_settings ADD COLUMN {col_name} {col_type}")

        # Bot Metadata
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS bot_meta (
                meta_key TEXT PRIMARY KEY,
                meta_value TEXT
            )
            """
        )

        # Value List Items, History & Changelog Votes
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS value_items (
                item_key TEXT PRIMARY KEY,
                name TEXT,
                aliases TEXT,
                category TEXT,
                value_text TEXT,
                prev_value_text TEXT,
                demand_text TEXT,
                stability_text TEXT,
                sign_value_text TEXT,
                image_url TEXT,
                updated_at INTEGER
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS value_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                item_name TEXT,
                field_changed TEXT,
                old_val TEXT,
                new_val TEXT,
                source TEXT,
                changed_at INTEGER
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS value_post_votes (
                message_id INTEGER,
                user_id INTEGER,
                vote INTEGER,
                PRIMARY KEY (message_id, user_id)
            )
            """
        )

        # Partner Sign Values & Changelog Votes
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS sign_partners (
                partner_key TEXT PRIMARY KEY,
                display_name TEXT,
                roblox_username TEXT,
                aliases TEXT,
                sign_text TEXT,
                prev_sign_text TEXT,
                note_text TEXT,
                updated_at INTEGER
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS sign_post_votes (
                message_id INTEGER,
                user_id INTEGER,
                vote INTEGER,
                PRIMARY KEY (message_id, user_id)
            )
            """
        )

        # Temporary Voice Rooms, Presets & Linked LFG Posts
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS temp_voices (
                channel_id INTEGER PRIMARY KEY,
                guild_id INTEGER,
                owner_id INTEGER,
                control_message_id INTEGER DEFAULT 0,
                created_at INTEGER,
                last_active_at INTEGER,
                last_renamed_at INTEGER DEFAULT 0,
                is_locked INTEGER DEFAULT 0,
                is_hidden INTEGER DEFAULT 0,
                warned_inactive INTEGER DEFAULT 0
            )
            """
        )
        c.execute("PRAGMA table_info(temp_voices)")
        tv_cols = {row[1] for row in c.fetchall()}
        if "warned_inactive" not in tv_cols:
            c.execute("ALTER TABLE temp_voices ADD COLUMN warned_inactive INTEGER DEFAULT 0")

        c.execute(
            """
            CREATE TABLE IF NOT EXISTS user_voice_presets (
                user_id INTEGER PRIMARY KEY,
                custom_name TEXT,
                user_limit INTEGER DEFAULT 0,
                default_locked INTEGER DEFAULT 0,
                default_hidden INTEGER DEFAULT 0
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS lfg_posts (
                message_id INTEGER PRIMARY KEY,
                channel_id INTEGER,
                guild_id INTEGER,
                voice_channel_id INTEGER,
                owner_id INTEGER,
                game_mode TEXT,
                modifiers TEXT,
                note TEXT,
                created_at INTEGER
            )
            """
        )

        # Lockdown Snapshots & Whitelist
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS lockdown_snapshots (
                guild_id INTEGER,
                channel_id INTEGER,
                prev_send_messages INTEGER,
                prev_send_in_threads INTEGER,
                prev_create_threads INTEGER,
                PRIMARY KEY (guild_id, channel_id)
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS lockdown_role_snapshots (
                guild_id INTEGER,
                channel_id INTEGER,
                role_id INTEGER,
                prev_send_messages INTEGER,
                prev_send_in_threads INTEGER,
                prev_create_threads INTEGER,
                prev_connect INTEGER,
                PRIMARY KEY (guild_id, channel_id, role_id)
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS lockdown_whitelist (
                guild_id INTEGER,
                target_id INTEGER,
                target_type TEXT,
                PRIMARY KEY (guild_id, target_id)
            )
            """
        )

        # Starboard / Showcase
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS starboard_entries (
                orig_message_id INTEGER PRIMARY KEY,
                showcase_message_id INTEGER UNIQUE,
                guild_id INTEGER,
                channel_id INTEGER,
                stars_count INTEGER DEFAULT 0
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS starboard_votes (
                orig_message_id INTEGER,
                user_id INTEGER,
                PRIMARY KEY (orig_message_id, user_id)
            )
            """
        )

        # Custom Posts
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS custom_posts (
                message_id INTEGER PRIMARY KEY,
                channel_id INTEGER,
                guild_id INTEGER,
                style TEXT,
                title TEXT,
                description TEXT,
                image_url TEXT,
                footer_text TEXT,
                button_label TEXT,
                button_url TEXT
            )
            """
        )

        # Scheduled Events
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS scheduled_events (
                message_id INTEGER PRIMARY KEY,
                channel_id INTEGER,
                guild_id INTEGER,
                role_id INTEGER,
                title TEXT,
                subtitle TEXT,
                description TEXT,
                image_url TEXT,
                start_ts INTEGER,
                remind_minutes INTEGER DEFAULT 10,
                reminded INTEGER DEFAULT 0,
                started INTEGER DEFAULT 0
            )
            """
        )
        c.execute("PRAGMA table_info(scheduled_events)")
        ev_cols = {row[1] for row in c.fetchall()}
        ev_migrations = {
            "channel_id": "INTEGER",
            "guild_id": "INTEGER",
            "role_id": "INTEGER",
            "title": "TEXT",
            "subtitle": "TEXT",
            "description": "TEXT",
            "image_url": "TEXT",
            "start_ts": "INTEGER DEFAULT 0",
            "remind_minutes": "INTEGER DEFAULT 10",
            "reminded": "INTEGER DEFAULT 0",
            "started": "INTEGER DEFAULT 0",
        }
        for col_name, col_def in ev_migrations.items():
            if col_name not in ev_cols:
                c.execute(f"ALTER TABLE scheduled_events ADD COLUMN {col_name} {col_def}")
        for legacy_ts_col in ("starts_at", "start_time", "event_time", "timestamp"):
            if legacy_ts_col in ev_cols:
                c.execute(
                    f"UPDATE scheduled_events SET start_ts = COALESCE({legacy_ts_col}, 0) "
                    "WHERE start_ts IS NULL OR start_ts = 0"
                )
                break
        if "remind_before" in ev_cols:
            c.execute(
                "UPDATE scheduled_events SET remind_minutes = COALESCE(remind_before, 10) "
                f"WHERE {1 if 'remind_minutes' not in ev_cols else 0} OR remind_minutes IS NULL"
            )
        if "is_started" in ev_cols:
            c.execute(
                "UPDATE scheduled_events SET started = COALESCE(is_started, 0) "
                f"WHERE {1 if 'started' not in ev_cols else 0} OR started IS NULL"
            )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS event_followers (
                message_id INTEGER,
                user_id INTEGER,
                PRIMARY KEY (message_id, user_id)
            )
            """
        )

        # Polls
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS polls (
                message_id INTEGER PRIMARY KEY,
                channel_id INTEGER,
                guild_id INTEGER,
                creator_id INTEGER,
                question TEXT,
                description TEXT,
                options_packed TEXT,
                image_url TEXT,
                allow_multiple INTEGER DEFAULT 0,
                ends_at INTEGER DEFAULT 0,
                is_closed INTEGER DEFAULT 0
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS poll_votes (
                message_id INTEGER,
                user_id INTEGER,
                option_index INTEGER,
                PRIMARY KEY (message_id, user_id, option_index)
            )
            """
        )

        c.execute("CREATE INDEX IF NOT EXISTS idx_starboard_showcase ON starboard_entries(showcase_message_id)")
        # Exclusive Reaction Roles (Last-Clicked Wins + Optional Required Roles)
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS reaction_role_panels (
                message_id INTEGER PRIMARY KEY,
                channel_id INTEGER,
                guild_id INTEGER,
                title TEXT,
                description TEXT,
                image_url TEXT,
                color INTEGER DEFAULT 5793266,
                required_role_ids TEXT DEFAULT ''
            )
            """
        )
        c.execute("PRAGMA table_info(reaction_role_panels)")
        rr_cols = {row[1] for row in c.fetchall()}
        if "required_role_ids" not in rr_cols:
            c.execute("ALTER TABLE reaction_role_panels ADD COLUMN required_role_ids TEXT DEFAULT ''")

        c.execute(
            """
            CREATE TABLE IF NOT EXISTS reaction_role_items (
                message_id INTEGER,
                emoji_key TEXT,
                emoji_raw TEXT,
                role_id INTEGER,
                label TEXT,
                PRIMARY KEY (message_id, emoji_key)
            )
            """
        )
        c.execute("CREATE TABLE IF NOT EXISTS vc_state(key TEXT PRIMARY KEY,data TEXT NOT NULL)")
        c.execute("CREATE INDEX IF NOT EXISTS lfg_by_voice ON lfg_posts(voice_channel_id)")
        c.execute("CREATE INDEX IF NOT EXISTS poll_due ON polls(is_closed,ends_at)")
        c.execute("CREATE INDEX IF NOT EXISTS event_due ON scheduled_events(started,start_ts)")
        conn.execute("INSERT OR IGNORE INTO bot_meta(meta_key,meta_value) VALUES('usage_key',?)",
                     (secrets.token_hex(32),))
        conn.execute("INSERT OR IGNORE INTO bot_meta(meta_key,meta_value) VALUES('usage_start',?)",
                     (str(int(time.time())),))
        conn.execute("INSERT OR IGNORE INTO bot_meta(meta_key,meta_value) VALUES('hours_start',?)",(str(int(time.time())),))
        conn.execute("DELETE FROM usage_hours WHERE day < ?",(int(time.time()//86400)-29,))
        conn.execute("DELETE FROM usage_daily WHERE day < ?", (int(time.time() // 86400)-29,))
        conn.commit()
    print(f"[Database] Ready (WAL Mode) at: {DB_PATH}")


check_and_update_schema()


def get_bot_meta(key: str) -> str:
    with get_db() as conn:
        c = conn.cursor()
        c.execute("SELECT meta_value FROM bot_meta WHERE meta_key = ?", (key,))
        row = c.fetchone()
        return row[0] if (row and row[0]) else ""


def set_bot_meta(key: str, value: str):
    with get_db() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO bot_meta (meta_key, meta_value) VALUES (?, ?)",
            (key, value),
        )
        conn.commit()


def get_guild_settings(guild_id: int) -> Dict[str, Any]:
    if guild_id in SETTINGS_CACHE:
        return SETTINGS_CACHE[guild_id]
    with get_db() as conn:
        c = conn.cursor()
        c.execute(
            """
            SELECT ideas_channel_id, showcase_channel_id, star_threshold,
                   booster_role_id, autorole_id, wfl_channel_id, jtc_channel_id,
                   antiscam_enabled, antiscam_log_channel_id, antiscam_timeout_mins,
                   value_channel_id, value_ping_role_id, value_list_url, value_manager_role_ids,
                   wfl_smart_filter, signs_channel_id, lfg_channel_1_id, lfg_channel_2_id,
                   clan_tag_enabled, clan_tag_role_id
            FROM guild_settings WHERE guild_id = ?
            """,
            (guild_id,),
        )
        row = c.fetchone()
        data = {
            "ideas_channel_id": row[0] if row else None,
            "showcase_channel_id": row[1] if row else None,
            "star_threshold": row[2] if (row and row[2] is not None) else 12,
            "booster_role_id": row[3] if row else None,
            "autorole_id": row[4] if row else None,
            "wfl_channel_id": row[5] if row else None,
            "jtc_channel_id": row[6] if row else None,
            "antiscam_enabled": bool(row[7]) if row else False,
            "antiscam_log_channel_id": row[8] if row else None,
            "antiscam_timeout_mins": row[9] if (row and row[9] is not None) else 60,
            "value_channel_id": row[10] if row else None,
            "value_ping_role_id": row[11] if row else None,
            "value_list_url": (row[12] if (row and row[12]) else DEFAULT_VALUE_LIST_URL),
            "value_manager_role_ids": (row[13] if (row and row[13]) else ""),
            "wfl_smart_filter": bool(row[14]) if (row and row[14] is not None) else True,
            "signs_channel_id": row[15] if row else None,
            "lfg_channel_1_id": row[16] if row else None,
            "lfg_channel_2_id": row[17] if row else None,
            "clan_tag_enabled": bool(row[18]) if (row and row[18] is not None) else False,
            "clan_tag_role_id": row[19] if row else None,
        }
        SETTINGS_CACHE[guild_id] = data
        return data


@serialized
def update_guild_settings(guild_id: int, **kwargs):
    current = dict(get_guild_settings(guild_id))
    current.update(kwargs)

    with get_db() as conn:
        c = conn.cursor()
        c.execute(
            """
            INSERT INTO guild_settings (
                guild_id, ideas_channel_id, showcase_channel_id,
                star_threshold, booster_role_id, autorole_id, wfl_channel_id, jtc_channel_id,
                antiscam_enabled, antiscam_log_channel_id, antiscam_timeout_mins,
                value_channel_id, value_ping_role_id, value_list_url, value_manager_role_ids,
                wfl_smart_filter, signs_channel_id, lfg_channel_1_id, lfg_channel_2_id,
                clan_tag_enabled, clan_tag_role_id
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(guild_id) DO UPDATE SET
                ideas_channel_id = excluded.ideas_channel_id,
                showcase_channel_id = excluded.showcase_channel_id,
                star_threshold = excluded.star_threshold,
                booster_role_id = excluded.booster_role_id,
                autorole_id = excluded.autorole_id,
                wfl_channel_id = excluded.wfl_channel_id,
                jtc_channel_id = excluded.jtc_channel_id,
                antiscam_enabled = excluded.antiscam_enabled,
                antiscam_log_channel_id = excluded.antiscam_log_channel_id,
                antiscam_timeout_mins = excluded.antiscam_timeout_mins,
                value_channel_id = excluded.value_channel_id,
                value_ping_role_id = excluded.value_ping_role_id,
                value_list_url = excluded.value_list_url,
                value_manager_role_ids = excluded.value_manager_role_ids,
                wfl_smart_filter = excluded.wfl_smart_filter,
                signs_channel_id = excluded.signs_channel_id,
                lfg_channel_1_id = excluded.lfg_channel_1_id,
                lfg_channel_2_id = excluded.lfg_channel_2_id,
                clan_tag_enabled = excluded.clan_tag_enabled,
                clan_tag_role_id = excluded.clan_tag_role_id
            """,
            (
                guild_id,
                current["ideas_channel_id"],
                current["showcase_channel_id"],
                current["star_threshold"],
                current["booster_role_id"],
                current["autorole_id"],
                current["wfl_channel_id"],
                current["jtc_channel_id"],
                1 if current["antiscam_enabled"] else 0,
                current["antiscam_log_channel_id"],
                current["antiscam_timeout_mins"],
                current["value_channel_id"],
                current["value_ping_role_id"],
                current["value_list_url"],
                current["value_manager_role_ids"],
                1 if current["wfl_smart_filter"] else 0,
                current["signs_channel_id"],
                current["lfg_channel_1_id"],
                current["lfg_channel_2_id"],
                1 if current["clan_tag_enabled"] else 0,
                current["clan_tag_role_id"],
            ),
        )
        conn.commit()
    SETTINGS_CACHE[guild_id] = current


def get_value_manager_role_ids(guild_id: int) -> List[int]:
    raw = get_guild_settings(guild_id).get("value_manager_role_ids", "") or ""
    role_ids: List[int] = []
    for part in raw.split(","):
        part = part.strip()
        if part.isdigit():
            role_ids.append(int(part))
    return role_ids


def has_value_manager_access(member: discord.abc.User) -> bool:
    if not isinstance(member, discord.Member):
        return False
    if member.guild_permissions.administrator:
        return True
    allowed_ids = set(get_value_manager_role_ids(member.guild.id))
    if allowed_ids:
        return any(r.id in allowed_ids for r in member.roles)
    return member.guild_permissions.manage_messages


def parse_message_reference(raw: str, default_channel_id: int) -> Tuple[Optional[int], Optional[int]]:
    raw = raw.strip()
    link_match = re.search(r"channels/(?:\d+|@me)/(\d+)/(\d+)", raw)
    if link_match:
        return int(link_match.group(1)), int(link_match.group(2))
    if raw.isdigit():
        return default_channel_id, int(raw)
    return None, None


# -------------------------------------------------------------
# 3. Value List & Partner Signs System (Strict Prefix Resolver + Aliases)
# -------------------------------------------------------------
DISTINCT_VARIANT_TOKENS: Set[str] = {
    "baker", "upgraded", "hyper", "golden", "gold", "dark", "corrupted",
    "halloween", "hallow", "chef", "santa", "shiny", "devsigned", "signed",
    "reinforced", "large", "prototype", "headless", "jetpack", "vampire",
    "glitch", "videotaper", "spider", "cinema", "cinemaman", "executioner",
    "chaos", "pharaoh", "hacked", "engineer", "scientist", "laser", "ninja",
    "dragon", "repair", "drone", "woman", "speakerwoman", "tvwoman",
    "crate", "pass", "lucky", "money", "candy", "speed",
}

KNOWN_UNIT_ALIASES: Dict[str, List[str]] = {
    "upgraded titan tv man": ["uttv", "upgraded titan tv", "ttv"],
    "upgraded titan cameraman": ["utc", "upgraded titan cam", "tcm"],
    "upgraded titan speakerman": ["uts", "upgraded titan speaker", "tsm"],
    "baker titan speakerman": ["baker", "baker tts", "baker tsm", "baker speaker"],
    "engineer cameraman": ["eng", "engineer cam", "engineer"],
    "hacked cameraman": ["hacked cam", "hacked"],
    "executioner tv man": ["exectioner tv man", "exec", "executioner"],
    "reinforced titan cameraman": ["rtc", "reinforced tcm"],
    "reinforced titan speakerman": ["rts", "reinforced tsm"],
    "large scientist cameraman": ["lsc", "large scientist"],
    "large laser cameraman": ["llc", "large laser"],
    "camera attack helicopter": ["cah", "attack heli"],
    "cinemaman titan": ["cinemaman", "cinema"],
    "pharaoh cameraman": ["pharaoh"],
    "chaos cameraman": ["chaos"],
    "spider tv": ["spider"],
    "devsigned engineer": ["devsigned eng", "signed engineer"],
    "devsigned pumpkin farm": ["devsigned pumpkin", "signed pumpkin"],
    "devsigned scientist": ["signed scientist"],
}

INITIAL_VALUE_SEED: List[Tuple[str, str, str, str, str]] = [
    ("Pharaoh Cameraman", "Godly", "23,000", "8.5/10", "Fluctuating"),
    ("Spider Tv", "Exclusive", "14,000 – 15,000", "9.5/10", "Unstable"),
    ("Engineer Cameraman", "Exclusive", "6,350", "8/10", "Fluctuating"),
    ("Chaos Cameraman", "Mythic", "5,000", "9.5/10", "Heavily Overpaid"),
    ("Upgraded Titan TV Man", "Godly", "4,650", "8/10", "Slowly Dropping | Underpaid"),
    ("Baker Titan Speakerman", "Exclusive", "3,750", "8.5/10", "Fluctuating"),
    ("Upgraded Titan Cameraman", "Godly", "2,800", "7/10", "Underpaid | Stable"),
    ("x2 Candy", "Gamepasses", "2,350", "8/10", "Overpaid"),
    ("2x Money", "Gamepasses", "2,200", "9/10", "Overpaid"),
    ("Hacked Cameraman", "Exclusive", "2,000", "9/10", "Fluctuating"),
    ("Premium Pass", "Gamepasses", "1,900", "6/10", "Overpaid"),
    ("2x Lucky", "Gamepasses", "1,800", "7/10", "Stable"),
    ("Executioner TV Man", "Exclusive", "1,700", "8/10", "Stable"),
    ("Reinforced Titan Cameraman", "Exclusive", "1,100", "4/10", "Dropping"),
    ("2X Speed", "Gamepasses", "1,050", "7/10", "Stable"),
    ("Vampire Camera Man", "Exclusive", "750", "1/10", "Dropping"),
    ("Reinforced Titan Speakerman", "Exclusive", "700", "5/10", "Slowly Dropping"),
    ("Prototype Duo", "Exclusive", "500", "4/10", "Fluctuating | Underpaid"),
    ("Scientist Crate", "Crates", "425", "7/10", "Stable"),
    ("Headless TV Man", "Exclusive", "400", "1/10", "Stable | Underpaid"),
    ("Jetpack Cameraman", "Exclusive", "350", "3/10", "Underpaid | Slowly Dropping"),
    ("Large Scientist Cameraman", "Exclusive", "350", "5/10", "Underpaid"),
    ("Camera Attack Helicopter", "Mythic", "300", "2/10", "Slowly Dropping"),
    ("CinemaMan Titan", "Mythic", "300", "5.5/10", "Unstable"),
    ("Large Laser Cameraman", "Mythic", "240", "4/10", "Dropping"),
    ("Sand Coffin Crate", "Crates", "235", "2/10", "Fluctuating"),
    ("TV Woman", "Mythic", "235", "2/10", "Stable"),
    ("Large Prototype Titan", "Mythic", "220", "3.5/10", "Unstable"),
    ("Upgraded Titan Speakerman", "Mythic", "160", "2.9/10", "Stable"),
    ("Glitch Plungerman", "Mythic", "150", "4.5/10", "Slowly Dropping"),
    ("Videotaper Titan", "Mythic", "150", "3/10", "Slowly Dropping"),
    ("Scientist Cameraman", "Exclusive", "115", "6/10", "Overpaid"),
    ("Spider Crate", "Crates", "70", "4.5/10", "Stable"),
    ("Dark Speakerman", "Legendary", "35", "2/10", "Stable"),
    ("Speaker Helicopter", "Legendary", "35", "1/10", "Stable"),
    ("Camera Repair Drone", "Legendary", "25", "4/10", "Stable"),
    ("Camera Spider", "Exclusive", "15", "2/10", "Stable"),
    ("Halloween Crate", "Crates", "15", "3.5/10", "Stable"),
    ("Pumpkin Farmer", "Epic", "10", "3/10", "Stable"),
    ("Woman Crate", "Crates", "7", "1.8/10", "Stable"),
    ("SpeakerWoman", "Legendary", "3", "1.5/10", "Unstable"),
    ("Dragon Cameraman", "Legendary", "2", "1/10", "Slowly Dropping"),
    ("Laser Cameraman Car", "Legendary", "2", "1/10", "Stable"),
    ("Ninja Cameraman", "Legendary", "2", "1.8/10", "Stable"),
    ("Titan Cameraman", "Legendary", "2", "1.5/10", "Stable"),
    ("Titan TV Man", "Legendary", "2", "1.5/10", "Stable"),
    ("Titan Speakerman", "Legendary", "1", "1/10", "Stable"),
    ("DevSigned Engineer", "Signed", "o/c", "9/10", "Unstable"),
    ("DevSigned Pumpkin Farm", "Signed", "o/c", "8/10", "Stable"),
    ("DevSigned Scientist", "Signed", "o/c", "7/10", "Unstable"),
]

INITIAL_SIGN_SEED: List[Tuple[str, str, str, List[str]]] = [
    ("Meddyson", "Meddyson", "+220%", ["meddyson"]),
    ("Kaptoxa274", "Kaptoxa274", "+75%", ["kaptoxa274", "kaptoxa", "картоха"]),
    ("Bloxbusters", "BloxBuxters", "+75%", ["bloxbusters", "bloxbuxters"]),
    ("RedCapture", "redcapture_official", "+75%", ["redcapture", "redcapture_official", "red"]),
    ("vivlos", "TTD_OnlyMy", "+65%", ["vivlos", "ttd_onlymy"]),
    ("Кафулька", "Itz_sinduchok", "+60%", ["кафулька", "kafylka", "itz_sinduchok"]),
    ("kabullet", "Roblt137", "+40%", ["kabullet", "roblt137"]),
    ("Amir", "AmirRB_official", "+40%", ["amir", "amirrb_official"]),
    ("IDK", "Violetbonie_n1k", "+35%", ["idk", "violetbonie_n1k"]),
    ("Stefrim", "TheStefrim", "+30-35%", ["stefrim", "thestefrim"]),
    ("Derk", "Real_Derk", "+30%", ["derk", "real_derk"]),
    ("Foxyhohhj", "Mrbog_fly666", "+30%", ["foxyhohhj", "foxy", "mrbog_fly666"]),
    ("Whatenix", "WhatenixTT", "+25%", ["whatenix", "whatenixtt", "whx"]),
    ("Ex-Dev (szszjfbdbdj)", "szszjfbdbdj", "o/c", ["szszjfbdbdj", "exdev", "ex dev"]),
]


def normalize_unit_key(name: str) -> str:
    return re.sub(r"\s+", " ", name.strip().lower())


def _extract_variant_tokens(text: str) -> Set[str]:
    words = {w for w in re.split(r"[^a-z0-9а-яё]+", normalize_unit_key(text)) if w}
    return words & DISTINCT_VARIANT_TOKENS


def build_aliases_for_unit(name: str, existing_aliases: str = "") -> str:
    key = normalize_unit_key(name)
    aliases: Set[str] = {key}
    for raw_a in existing_aliases.split(","):
        cleaned = normalize_unit_key(raw_a)
        if cleaned:
            aliases.add(cleaned)
    for known_key, extra_list in KNOWN_UNIT_ALIASES.items():
        if key == known_key:
            aliases.add(known_key)
            for item in extra_list:
                aliases.add(normalize_unit_key(item))
    words = [w for w in re.split(r"[^a-z0-9а-яё]+", key) if w]
    if len(words) >= 3:
        acronym = "".join(w[0] for w in words)
        if len(acronym) >= 3:
            aliases.add(acronym)
    return ",".join(sorted(aliases))


def rebuild_alias_map():
    global VALUE_ALIAS_MAP
    aliases_new = {}
    for item_key, item in VALUE_ITEMS_CACHE.items():
        for alias in item.get("aliases", "").split(","):
            a_clean = normalize_unit_key(alias)
            if a_clean and a_clean != item_key:
                aliases_new[a_clean] = item_key
    for item_key in VALUE_ITEMS_CACHE:
        aliases_new[item_key] = item_key
    VALUE_ALIAS_MAP = aliases_new


def reload_value_cache():
    VALUE_ITEMS_CACHE.clear()
    VALUE_ALIAS_MAP.clear()
    with get_db() as conn:
        c = conn.cursor()
        c.execute(
            """
            SELECT item_key, name, aliases, category, value_text, prev_value_text,
                   demand_text, stability_text, sign_value_text, image_url, updated_at
            FROM value_items
            """
        )
        for row in c.fetchall():
            item = {
                "item_key": row[0],
                "name": row[1],
                "aliases": row[2] or row[0],
                "category": row[3] or "Unit",
                "value_text": row[4] or "N/A",
                "prev_value_text": row[5] or "",
                "demand_text": row[6] or "N/A",
                "stability_text": row[7] or "Stable",
                "sign_value_text": row[8] or "",
                "image_url": row[9] or "",
                "updated_at": row[10] or int(time.time()),
            }
            VALUE_ITEMS_CACHE[row[0]] = item
    rebuild_alias_map()


def seed_initial_values_if_empty():
    with get_db() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*) FROM value_items")
        if c.fetchone()[0] == 0:
            now_ts = int(time.time())
            rows = []
            for name, cat, val, dem, stab in INITIAL_VALUE_SEED:
                key = normalize_unit_key(name)
                aliases = build_aliases_for_unit(name)
                rows.append((key, name, aliases, cat, val, "", dem, stab, "", "", now_ts))
            c.executemany(
                """
                INSERT OR IGNORE INTO value_items (
                    item_key, name, aliases, category, value_text, prev_value_text,
                    demand_text, stability_text, sign_value_text, image_url, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            conn.commit()
    reload_value_cache()


seed_initial_values_if_empty()


# --- Partner Signs Cache & Full-History Parser ---
def rebuild_sign_alias_map():
    global SIGN_ALIAS_MAP
    aliases_new = {}
    for p_key, partner in SIGN_PARTNERS_CACHE.items():
        aliases_new[p_key] = p_key
        for alias in partner.get("aliases", "").split(","):
            a_clean = normalize_unit_key(alias)
            if a_clean:
                aliases_new[a_clean] = p_key
    SIGN_ALIAS_MAP = aliases_new


def reload_sign_cache():
    SIGN_PARTNERS_CACHE.clear()
    SIGN_ALIAS_MAP.clear()
    with get_db() as conn:
        c = conn.cursor()
        c.execute(
            """
            SELECT partner_key, display_name, roblox_username, aliases,
                   sign_text, prev_sign_text, note_text, updated_at
            FROM sign_partners
            """
        )
        for row in c.fetchall():
            SIGN_PARTNERS_CACHE[row[0]] = {
                "partner_key": row[0],
                "display_name": row[1],
                "roblox_username": row[2] or "",
                "aliases": row[3] or row[0],
                "sign_text": row[4] or "+0%",
                "prev_sign_text": row[5] or "",
                "note_text": row[6] or "",
                "updated_at": row[7] or int(time.time()),
            }
    rebuild_sign_alias_map()


def seed_initial_signs_if_empty():
    with get_db() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*) FROM sign_partners")
        if c.fetchone()[0] == 0:
            now_ts = int(time.time())
            rows = []
            for d_name, r_user, s_val, extra_aliases in INITIAL_SIGN_SEED:
                p_key = normalize_unit_key(d_name)
                all_a = {p_key, normalize_unit_key(r_user)}
                for ea in extra_aliases:
                    if ea.strip():
                        all_a.add(normalize_unit_key(ea))
                rows.append((p_key, d_name, r_user, ",".join(sorted(all_a)), s_val, "", "", now_ts))
            c.executemany(
                """
                INSERT OR IGNORE INTO sign_partners (
                    partner_key, display_name, roblox_username, aliases,
                    sign_text, prev_sign_text, note_text, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            conn.commit()
    reload_sign_cache()


seed_initial_signs_if_empty()


def find_sign_partner(query: str) -> Optional[Dict[str, Any]]:
    q = normalize_unit_key(query.lstrip("@"))
    if not q:
        return None
    if q in SIGN_ALIAS_MAP:
        return SIGN_PARTNERS_CACHE.get(SIGN_ALIAS_MAP[q])
    for alias, key in SIGN_ALIAS_MAP.items():
        if len(q) >= 3 and (alias.startswith(q) or q in alias):
            return SIGN_PARTNERS_CACHE.get(key)
    if len(q) >= 4 and SIGN_ALIAS_MAP:
        close = difflib.get_close_matches(q, list(SIGN_ALIAS_MAP.keys()), n=1, cutoff=0.80)
        if close:
            return SIGN_PARTNERS_CACHE.get(SIGN_ALIAS_MAP[close[0]])
    return None


@serialized
def delete_sign_partner(query: str) -> Optional[Dict[str, Any]]:
    target = find_sign_partner(query)
    if not target:
        return None
    p_key = target["partner_key"]
    with get_db() as conn:
        conn.execute("DELETE FROM sign_partners WHERE partner_key = ?", (p_key,))
        conn.commit()
    SIGN_PARTNERS_CACHE.pop(p_key, None)
    rebuild_sign_alias_map()
    return target


def normalize_sign_value_str(raw: str) -> str:
    s = raw.strip()
    if not s:
        return "+0%"
    low = s.lower()
    if "o/c" in low or low == "oc":
        return "o/c"
    m = re.search(r"([+-]?\d+(?:\.\d+)?(?:\s*[-–]\s*\d+(?:\.\d+)?)?)\s*%?", s)
    if m:
        num_part = re.sub(r"\s+", "", m.group(1))
        if not num_part.startswith(("+", "-")):
            num_part = "+" + num_part
        return num_part + "%"
    return s


def safe_numbers(text):
    text = re.sub(r"(?<=\d)([kmb])\s*-\s*(?=\d)", r"\1 – ", text, flags=re.I)
    if re.search(r"(?:^|[^\d\s]\s*)[-−]\s*\d|(?:nan|inf)|\d[eE][+-]?\d",text,re.I) or text.lstrip().startswith(("-", "−")):
        return []
    scales = {"": 1, "k": 1000, "m": 10**6, "b": 10**9}
    nums = [float(x.replace(",", "")) * scales[unit.lower()]
            for x, unit in re.findall(r"(\d[\d,]*(?:\.\d+)?)(?:\s*([kmb])\b)?", text, re.I)]
    return nums if all(math.isfinite(x) and x<=1e20 for x in nums) else []


def valid_site(url):
    try:
        u = urlsplit(url)
        hosts = {"cameraman-td.vaultedvaluesx.com", *os.getenv("VALUE_ALLOWED_HOSTS","").lower().split(",")}
        return bool(u.hostname and u.scheme=="https" and u.hostname in hosts and not u.username
                    and not u.password and u.port in (None,443) and "\\" not in url)
    except ValueError:
        return False


def parse_sign_percentage_range(sign_str: str) -> Tuple[Optional[float], Optional[float], bool]:
    if not sign_str:
        return 0.0, 0.0, False
    low = sign_str.strip().lower()
    if "o/c" in low or low == "oc":
        return None, None, True
    nums = safe_numbers(low)
    if not nums:
        return 0.0, 0.0, False
    if len(nums) >= 2 and any(sep in low for sep in ("-", "–", "to")):
        return min(nums[:2]), max(nums[:2]), False
    return nums[0], nums[0], False


@serialized
def upsert_sign_partner(
    display_name: str,
    roblox_username: str = "",
    sign_text: str = "+0%",
    prev_sign_text: Optional[str] = None,
    note_text: str = "",
    extra_aliases: Optional[List[str]] = None,
    source: str = "manual",
) -> Tuple[Dict[str, Any], bool]:
    clean_disp = display_name.strip().lstrip("@")
    clean_rblx = roblox_username.strip().lstrip("@")
    if clean_disp.startswith("<@") and clean_rblx:
        clean_disp = clean_rblx

    existing = find_sign_partner(clean_disp) or (find_sign_partner(clean_rblx) if clean_rblx else None)
    norm_sign = normalize_sign_value_str(sign_text)
    now_ts = int(time.time())
    changed = False

    if existing:
        p_key = existing["partner_key"]
        final_disp = clean_disp if (clean_disp and not clean_disp.startswith("<@")) else existing["display_name"]
        final_rblx = clean_rblx or existing["roblox_username"]
        alias_set = {a.strip() for a in existing.get("aliases", "").split(",") if a.strip()}
        if final_disp and not final_disp.startswith("<@"):
            alias_set.add(normalize_unit_key(final_disp))
        if final_rblx:
            alias_set.add(normalize_unit_key(final_rblx))
        for ea in (extra_aliases or []):
            if ea.strip() and not ea.strip().startswith("<@"):
                alias_set.add(normalize_unit_key(ea))
        final_prev = prev_sign_text if prev_sign_text is not None else (
            existing["sign_text"] if existing["sign_text"] != norm_sign else existing["prev_sign_text"]
        )
        final_note = note_text.strip() if note_text.strip() else existing["note_text"]
        if existing["sign_text"] != norm_sign:
            changed = True
    else:
        base_name = clean_disp if (clean_disp and not clean_disp.startswith("<@")) else clean_rblx
        p_key = normalize_unit_key(base_name)
        final_disp = base_name
        final_rblx = clean_rblx
        alias_set = {p_key}
        if final_rblx:
            alias_set.add(normalize_unit_key(final_rblx))
        for ea in (extra_aliases or []):
            if ea.strip() and not ea.strip().startswith("<@"):
                alias_set.add(normalize_unit_key(ea))
        final_prev = prev_sign_text or ""
        final_note = note_text.strip()
        changed = True

    aliases_packed = ",".join(sorted(alias_set))
    eff_ts = now_ts if changed else (existing["updated_at"] if existing else now_ts)

    with get_db() as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO sign_partners (
                partner_key, display_name, roblox_username, aliases,
                sign_text, prev_sign_text, note_text, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (p_key, final_disp, final_rblx, aliases_packed, norm_sign, final_prev, final_note, eff_ts),
        )
        if changed:
            old_v = existing["sign_text"] if existing else "—"
            conn.execute(
                """
                INSERT INTO value_history (item_name, field_changed, old_val, new_val, source, changed_at)
                VALUES (?, 'Sign Value', ?, ?, ?, ?)
                """,
                (f"Sign: {final_disp}", old_v, norm_sign, source, now_ts),
            )
        conn.commit()

    partner_dict = {
        "partner_key": p_key,
        "display_name": final_disp,
        "roblox_username": final_rblx,
        "aliases": aliases_packed,
        "sign_text": norm_sign,
        "prev_sign_text": final_prev,
        "note_text": final_note,
        "updated_at": eff_ts,
    }
    SIGN_PARTNERS_CACHE[p_key] = partner_dict
    for a in aliases_packed.split(","):
        if a.strip():
            SIGN_ALIAS_MAP[a.strip()] = p_key
    return partner_dict, changed


SIGN_CHATTER_LINES = {
    "now", "needed", "no needed to ping", "sorry for ping guys", "update", "updated",
    "ok", "okay", "yes", "no", "bump", "fixed", "wip", "soon", "test",
}

SIGN_VALUE_LINE_RE = re.compile(
    r"^(?:sign\s*val(?:ue)?|sign\s*percent(?:age)?|sign|val(?:ue)?)\s*:\s*(.+)$",
    re.IGNORECASE,
)
SIGN_SINGLE_LINE_RE = re.compile(
    r"^(@?[^\s:|-][^:|-]{1,45}?)\s*(?::|-|—|–)\s*([+-]?\d+(?:\.\d+)?(?:\s*[-–]\s*\d+(?:\.\d+)?)?\s*%|o/c)\s*$",
    re.IGNORECASE,
)


def _extract_header_and_meta(header_raw: str) -> Tuple[str, str, List[str]]:
    header_line = header_raw.lstrip("-•*# ").strip()
    extra_aliases: List[str] = []
    note_tag = ""

    if "|" in header_line:
        h_left, h_right = header_line.split("|", 1)
        header_line = h_left.strip()
        note_tag = h_right.strip()

    bracket_m = re.search(r"\[([^\]]+)\]", header_line)
    if bracket_m:
        note_tag = bracket_m.group(1).strip()
        header_line = re.sub(r"\s*\[[^\]]+\]\s*", " ", header_line).strip()

    paren_m = re.search(r"\(([^)]+)\)", header_line)
    if paren_m:
        in_paren = paren_m.group(1).strip().lstrip("@")
        if in_paren and not in_paren.startswith("<@"):
            extra_aliases.append(in_paren)
        header_line = re.sub(r"\s*\([^)]+\)\s*", " ", header_line).strip()

    return header_line.lstrip("@").strip(), note_tag, extra_aliases


def parse_and_apply_sign_changelog(
    raw_text: str,
    guild: Optional[discord.Guild] = None,
    mentions: Optional[List[discord.abc.User]] = None,
    source: str = "sign-changelog",
) -> List[Dict[str, Any]]:
    resolved_text = raw_text
    mention_map: Dict[int, str] = {}
    if mentions:
        for u in mentions:
            mention_map[u.id] = u.display_name or u.name

    def _replace_user_mention(m: re.Match) -> str:
        uid = int(m.group(1))
        if uid in mention_map:
            return f"@{mention_map[uid]}"
        if guild:
            mem = guild.get_member(uid)
            if mem:
                return f"@{mem.display_name or mem.name}"
        return m.group(0)

    resolved_text = re.sub(r"<@!?(\d+)>", _replace_user_mention, resolved_text)

    results: List[Dict[str, Any]] = []
    low_full = resolved_text.lower()
    ex_dev_match = re.search(r"ex\s*dev\s*sign\s*is\s*:\s*([a-z0-9_.-]+)", low_full)
    if ex_dev_match and "o/c" in low_full:
        r_user = ex_dev_match.group(1)
        upsert_sign_partner(
            display_name=f"Ex-Dev ({r_user})",
            roblox_username=r_user,
            sign_text="o/c",
            extra_aliases=[r_user, "exdev", "ex dev"],
            source=source,
        )
        results.append(
            {
                "name": f"Ex-Dev ({r_user})",
                "roblox": r_user,
                "trend": "neutral",
                "line": "**Sign Value:** **`o/c`** *(Non-Partner)*",
            }
        )

    raw_lines = resolved_text.splitlines()
    pending_lines: List[str] = []
    idx = 0

    while idx < len(raw_lines):
        s = raw_lines[idx].strip()
        idx += 1

        if not s:
            if pending_lines:
                pending_lines.clear()
            continue

        if re.fullmatch(r"(?:<@&\d+>|@everyone|@here|@\[.*?\]\s*.*)", s, re.IGNORECASE):
            continue
        if s.startswith(("http://", "https://")) or s.lower() in SIGN_CHATTER_LINES:
            continue

        m_sign = SIGN_VALUE_LINE_RE.match(s)
        if m_sign and pending_lines:
            raw_sign_val = m_sign.group(1).strip()

            desc_after = ""
            if idx < len(raw_lines):
                nxt = raw_lines[idx].strip()
                if re.match(r"^(?:desc(?:ription)?|note)\s*:", nxt, re.IGNORECASE):
                    d_val = nxt.split(":", 1)[1].strip()
                    if d_val.lower() not in ("ok", "none", "-"):
                        desc_after = d_val
                    idx += 1

            display_name, note_tag, extra_aliases = _extract_header_and_meta(pending_lines[0])
            roblox_user = ""
            desc_note = desc_after or note_tag

            for mid_ln in pending_lines[1:]:
                if re.match(r"^user(?:name)?\s*:", mid_ln, re.IGNORECASE):
                    roblox_user = mid_ln.split(":", 1)[1].strip().lstrip("@")
                elif re.match(r"^(?:desc(?:ription)?|note)\s*:", mid_ln, re.IGNORECASE):
                    d_val = mid_ln.split(":", 1)[1].strip()
                    if d_val.lower() not in ("ok", "none", "-"):
                        desc_note = d_val
                elif ":" not in mid_ln and not roblox_user and len(mid_ln) <= 45:
                    roblox_user = mid_ln.strip().lstrip("@")

            if display_name.startswith("<@") and roblox_user:
                display_name = roblox_user

            pending_lines.clear()

            if not display_name or display_name.startswith("<@") or len(display_name) > 55:
                continue

            arrow_parts = re.split(r"\s*(?:->|➔|→|=>)\s*", raw_sign_val, maxsplit=1)
            trend = "neutral"

            if len(arrow_parts) == 2:
                old_s = normalize_sign_value_str(arrow_parts[0])
                new_s = normalize_sign_value_str(arrow_parts[1])
                old_min, old_max, _ = parse_sign_percentage_range(old_s)
                new_min, new_max, _ = parse_sign_percentage_range(new_s)
                if old_min is not None and new_min is not None:
                    old_avg = (old_min + (old_max or old_min)) / 2.0
                    new_avg = (new_min + (new_max or new_min)) / 2.0
                    if new_avg > old_avg:
                        trend = "up"
                    elif new_avg < old_avg:
                        trend = "down"
                formatted_line = f"**Sign Value:** `{old_s}` ➔ **`{new_s}`**"
            else:
                old_s = None
                new_s = normalize_sign_value_str(raw_sign_val)
                formatted_line = f"**Sign Value:** **`{new_s}`**"

            upsert_sign_partner(
                display_name=display_name,
                roblox_username=roblox_user,
                sign_text=new_s,
                prev_sign_text=old_s,
                note_text=desc_note,
                extra_aliases=extra_aliases,
                source=source,
            )
            results.append(
                {
                    "name": display_name,
                    "roblox": roblox_user,
                    "trend": trend,
                    "line": formatted_line,
                }
            )
            continue

        if not pending_lines:
            m_single = SIGN_SINGLE_LINE_RE.match(s)
            if m_single:
                display_name, note_tag, extra_aliases = _extract_header_and_meta(m_single.group(1))
                new_s = normalize_sign_value_str(m_single.group(2))
                if display_name and not display_name.startswith("<@"):
                    upsert_sign_partner(
                        display_name=display_name,
                        roblox_username="",
                        sign_text=new_s,
                        note_text=note_tag,
                        extra_aliases=extra_aliases,
                        source=source,
                    )
                    results.append(
                        {
                            "name": display_name,
                            "roblox": "",
                            "trend": "neutral",
                            "line": f"**Sign Value:** **`{new_s}`**",
                        }
                    )
                    continue

        if len(pending_lines) >= 3:
            pending_lines.pop(0)
        pending_lines.append(s)

    return results


def _collect_message_full_text(msg: discord.Message) -> str:
    parts: List[str] = []
    if msg.content:
        parts.append(msg.content)
    for emb in msg.embeds:
        if emb.title:
            parts.append(emb.title)
        if emb.description:
            parts.append(emb.description)
        for fld in emb.fields:
            if fld.name:
                parts.append(fld.name)
            if fld.value:
                parts.append(fld.value)
    return "\n".join(parts)


async def scan_signs_channel_history(channel: discord.TextChannel) -> Tuple[int, int]:
    messages_scanned = 0
    updated_partners: Set[str] = set()
    try:
        cursor_key = f"sign_history:{channel.id}"
        last = await asyncio.to_thread(get_bot_meta,cursor_key)
        after = discord.Object(int(last)) if last.isdecimal() else None
        latest = 0
        async for msg in channel.history(limit=None, oldest_first=True,after=after):
            latest = msg.id
            if bot.user and msg.author.id == bot.user.id:
                continue
            full_text = _collect_message_full_text(msg)
            if not full_text.strip():
                continue
            messages_scanned += 1
            parsed = await asyncio.to_thread(parse_and_apply_sign_changelog,
                full_text,
                guild=channel.guild,
                mentions=list(msg.mentions),
                source="signs-channel-sync",
            )
            for entry in parsed:
                updated_partners.add(entry["name"])
        if latest:
            await asyncio.to_thread(set_bot_meta,cursor_key,str(latest))
    except Exception as e:
        print(f"[SignsSync] Error scanning #{channel.name}: {type(e).__name__}")
    return messages_scanned, len(updated_partners)


def build_sign_partners_embed(guild: Optional[discord.Guild]) -> discord.Embed:
    partners = list(SIGN_PARTNERS_CACHE.values())
    partners.sort(
        key=lambda p: (
            -1.0 if parse_sign_percentage_range(p["sign_text"])[2] else (parse_sign_percentage_range(p["sign_text"])[0] or 0.0)
        ),
        reverse=True,
    )

    lines: List[str] = []
    for p in partners:
        rblx_part = f" (`{p['roblox_username']}`)" if p.get("roblox_username") and p["roblox_username"].lower() != p["display_name"].lower() else ""
        prev_part = f" *(was `{p['prev_sign_text']}`)*" if p.get("prev_sign_text") and p["prev_sign_text"] != p["sign_text"] else ""
        lines.append(f"• **{p['display_name']}**{rblx_part} — **`{p['sign_text']}`**{prev_part}")

    desc_body = "\n".join(lines) if lines else "*No partner sign values recorded yet.*"
    if len(desc_body) > 3700:
        desc_body = desc_body[:3690] + "\n*...and more*"

    embed = SizedEmbed(
        title="✍️ Official Partner Sign Values",
        description=(
            "You can type any partner's Discord name or Roblox username in `/value` or `/calc` (e.g. `Whatenix Pharaoh` or `2x TTD_OnlyMy UTTV`):\n\n"
            + desc_body
        ),
        color=0x9B59B6,
        timestamp=datetime.now(timezone.utc),
    )
    embed.set_footer(
        text=f"{guild.name if guild else 'CMTD'} • {len(SIGN_PARTNERS_CACHE)} Tracked Sign Partners",
        icon_url=guild.icon.url if (guild and guild.icon) else None,
    )
    return embed


def _is_variant_compatible(query_str: str, candidate_str: str) -> bool:
    q_vars = _extract_variant_tokens(query_str)
    c_vars = _extract_variant_tokens(candidate_str)
    if not q_vars.issubset(c_vars):
        return False
    if len(q_vars) == 0 and len(c_vars) > 0 and len(query_str.split()) >= 2:
        return False
    return True


def find_value_item(query: str, strict_exact: bool = False) -> Optional[Dict[str, Any]]:
    q = normalize_unit_key(query)
    if not q:
        return None

    if q in VALUE_ITEMS_CACHE:
        return VALUE_ITEMS_CACHE[q]

    if q in VALUE_ALIAS_MAP:
        return VALUE_ITEMS_CACHE.get(VALUE_ALIAS_MAP[q])

    if strict_exact:
        return None

    prefix_matches: List[Tuple[int, str]] = []
    for alias, key in VALUE_ALIAS_MAP.items():
        if alias.startswith(q) and _is_variant_compatible(q, alias):
            prefix_matches.append((len(alias), key))
    if prefix_matches:
        prefix_matches.sort(key=lambda x: x[0])
        return VALUE_ITEMS_CACHE.get(prefix_matches[0][1])

    if len(q) >= 4:
        sub_matches: List[Tuple[int, str]] = []
        for alias, key in VALUE_ALIAS_MAP.items():
            if q in alias and _is_variant_compatible(q, alias):
                sub_matches.append((len(alias), key))
        if sub_matches:
            sub_matches.sort(key=lambda x: x[0])
            return VALUE_ITEMS_CACHE.get(sub_matches[0][1])

    if len(q) >= 5 and VALUE_ALIAS_MAP:
        close = difflib.get_close_matches(q, list(VALUE_ALIAS_MAP.keys()), n=5, cutoff=0.84)
        for c_alias in close:
            if _is_variant_compatible(q, c_alias):
                return VALUE_ITEMS_CACHE.get(VALUE_ALIAS_MAP[c_alias])

    return None


@serialized
def add_custom_unit_alias(unit_query: str, new_alias: str) -> Optional[Dict[str, Any]]:
    target = find_value_item(unit_query)
    if not target:
        return None
    clean_alias = normalize_unit_key(new_alias)
    if not clean_alias:
        return None

    alias_set = {normalize_unit_key(a) for a in target.get("aliases", "").split(",") if normalize_unit_key(a)}
    alias_set.add(clean_alias)
    packed = ",".join(sorted(alias_set))
    target["aliases"] = packed

    with get_db() as conn:
        conn.execute(
            "UPDATE value_items SET aliases = ? WHERE item_key = ?",
            (packed, target["item_key"]),
        )
        conn.commit()

    rebuild_alias_map()
    return target


@serialized
def delete_value_item(query: str) -> Optional[Dict[str, Any]]:
    q = normalize_unit_key(query)
    if not q:
        return None
    target = VALUE_ITEMS_CACHE.get(q)
    if not target and q in VALUE_ALIAS_MAP:
        target = VALUE_ITEMS_CACHE.get(VALUE_ALIAS_MAP[q])
    if not target:
        for item in VALUE_ITEMS_CACHE.values():
            if normalize_unit_key(item["name"]) == q:
                target = item
                break
    if not target:
        return None

    item_key = target["item_key"]
    with get_db() as conn:
        conn.execute("DELETE FROM value_items WHERE item_key = ?", (item_key,))
        conn.commit()

    VALUE_ITEMS_CACHE.pop(item_key, None)
    rebuild_alias_map()
    return target


@serialized
def upsert_value_item(
    name: str,
    category: Optional[str] = None,
    value_text: Optional[str] = None,
    prev_value_text: Optional[str] = None,
    demand_text: Optional[str] = None,
    stability_text: Optional[str] = None,
    sign_value_text: Optional[str] = None,
    image_url: Optional[str] = None,
    source: str = "manual",
) -> Tuple[Dict[str, Any], bool]:
    clean_display = name.strip()
    exact_key = normalize_unit_key(clean_display)
    existing = VALUE_ITEMS_CACHE.get(exact_key)
    if not existing and source in ("changelog", "manual"):
        existing = find_value_item(clean_display, strict_exact=False)

    now_ts = int(time.time())
    changed_fields: List[Tuple[str, str, str]] = []

    # Allow a day for the website to catch up with the team's announcements.
    if source == "announcement":
        fields = {"value": value_text, "demand": demand_text, "status": stability_text}
        key = "announcement:" + exact_key
        locks = json.loads(get_bot_meta(key) or "{}")
        locks.update({k: now_ts + 86400 for k, v in fields.items() if v is not None})
        set_bot_meta(key, json.dumps(locks))
    elif existing and source == "auto-check":
        locks = json.loads(get_bot_meta("announcement:" + exact_key) or "{}")
        if locks.get("value", 0) > now_ts:
            value_text = prev_value_text = None
        if locks.get("demand", 0) > now_ts:
            demand_text = None
        if locks.get("status", 0) > now_ts:
            stability_text = None

    if existing:
        item_key = existing["item_key"]
        final_name = clean_display if (source == "auto-check" and clean_display) else existing["name"]
        final_aliases = build_aliases_for_unit(final_name, existing.get("aliases", ""))
        final_cat = category if category else existing["category"]
        final_val = value_text if value_text is not None else existing["value_text"]
        final_prev = prev_value_text if prev_value_text is not None else existing["prev_value_text"]
        final_dem = demand_text if demand_text is not None else existing["demand_text"]
        final_stab = stability_text if stability_text is not None else existing["stability_text"]
        final_sign = sign_value_text if sign_value_text is not None else existing["sign_value_text"]
        final_img = image_url if image_url else existing["image_url"]

        if value_text is not None and value_text != existing["value_text"]:
            changed_fields.append(("Value", existing["value_text"], value_text))
        if demand_text is not None and demand_text != existing["demand_text"]:
            changed_fields.append(("Demand", existing["demand_text"], demand_text))
        if stability_text is not None and stability_text != existing["stability_text"]:
            changed_fields.append(("Stability", existing["stability_text"], stability_text))
        if sign_value_text is not None and sign_value_text != existing["sign_value_text"]:
            changed_fields.append(("Sign Value", existing["sign_value_text"] or "None", sign_value_text))
    else:
        item_key = exact_key
        final_name = clean_display
        final_aliases = build_aliases_for_unit(final_name)
        final_cat = category or "Unit"
        final_val = value_text or "N/A"
        final_prev = prev_value_text or ""
        final_dem = demand_text or "N/A"
        final_stab = stability_text or "Stable"
        final_sign = sign_value_text or ""
        final_img = image_url or ""
        changed_fields.append(("New Unit", "—", final_val))

    effective_ts = now_ts if changed_fields else (existing["updated_at"] if existing else now_ts)

    with get_db() as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO value_items (
                item_key, name, aliases, category, value_text, prev_value_text,
                demand_text, stability_text, sign_value_text, image_url, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                item_key,
                final_name,
                final_aliases,
                final_cat,
                final_val,
                final_prev,
                final_dem,
                final_stab,
                final_sign,
                final_img,
                effective_ts,
            ),
        )
        if changed_fields:
            conn.executemany(
                """
                INSERT INTO value_history (item_name, field_changed, old_val, new_val, source, changed_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [(final_name, fld, old_v, new_v, source, now_ts) for fld, old_v, new_v in changed_fields],
            )
            conn.execute(
                "DELETE FROM value_history WHERE id NOT IN (SELECT id FROM value_history ORDER BY id DESC LIMIT 200)"
            )
        conn.commit()

    item_dict = {
        "item_key": item_key,
        "name": final_name,
        "aliases": final_aliases,
        "category": final_cat,
        "value_text": final_val,
        "prev_value_text": final_prev,
        "demand_text": final_dem,
        "stability_text": final_stab,
        "sign_value_text": final_sign,
        "image_url": final_img,
        "updated_at": effective_ts,
    }
    VALUE_ITEMS_CACHE[item_key] = item_dict
    rebuild_alias_map()
    return item_dict, bool(changed_fields)


async def get_http_session() -> Optional["aiohttp.ClientSession"]:
    global HTTP_SESSION
    if not aiohttp:
        return None
    if HTTP_SESSION is None or HTTP_SESSION.closed:
        timeout = aiohttp.ClientTimeout(total=15)
        HTTP_SESSION = aiohttp.ClientSession(
            timeout=timeout,
            headers={
                "User-Agent": "Mozilla/5.0 (compatible; CMTDBot/10.3; +https://discord.com)",
                "Accept": "text/html,application/xhtml+xml,application/json",
                "Cache-Control": "no-cache",
            },
        )
    return HTTP_SESSION


def _parse_and_apply_website_html(raw_html: str) -> Tuple[int, int]:
    img_map: Dict[str, str] = {}
    for m in re.finditer(r'<img[^>]+alt="([^"]+?)\s+artwork"[^>]+src="([^"]+)"', raw_html, re.IGNORECASE):
        u_name = normalize_unit_key(html_lib.unescape(m.group(1)))
        src = html_lib.unescape(m.group(2))
        if src.startswith("/"):
            src = "https://cameraman-td.vaultedvaluesx.com" + src
        img_map[u_name] = src
    for m in re.finditer(r'<img[^>]+src="([^"]+)"[^>]+alt="([^"]+?)\s+artwork"', raw_html, re.IGNORECASE):
        src = html_lib.unescape(m.group(1))
        u_name = normalize_unit_key(html_lib.unescape(m.group(2)))
        if src.startswith("/"):
            src = "https://cameraman-td.vaultedvaluesx.com" + src
        img_map.setdefault(u_name, src)

    parsed_records: Dict[str, Dict[str, Optional[str]]] = {}

    json_pattern = re.compile(
        r'"name"\s*:\s*"([^"]{2,60})"[^}]{0,400}?"value"\s*:\s*"?([0-9,.\s–\-]+|o/c)"?',
        re.IGNORECASE,
    )
    for jm in json_pattern.finditer(raw_html):
        j_name = html_lib.unescape(jm.group(1)).strip()
        j_val = html_lib.unescape(jm.group(2)).strip()
        if j_name and j_val and not j_name.startswith(("http", "/")):
            parsed_records[normalize_unit_key(j_name)] = {
                "name": j_name,
                "category": None,
                "value_text": j_val,
                "demand_text": None,
                "stability_text": None,
            }

    text_only = re.sub(r"<script[^>]*>.*?</script>", "\n", raw_html, flags=re.DOTALL | re.IGNORECASE)
    text_only = re.sub(r"<style[^>]*>.*?</style>", "\n", text_only, flags=re.DOTALL | re.IGNORECASE)
    text_only = re.sub(r"<[^>]+>", "\n", text_only)
    lines = [html_lib.unescape(ln).strip() for ln in text_only.splitlines() if html_lib.unescape(ln).strip()]

    categories_set = {
        "Godly", "Exclusive", "Mythic", "Legendary", "Epic", "Rare",
        "Uncommon", "Common", "Gamepasses", "Crates", "Signed",
    }
    i = 0
    while i < len(lines):
        if lines[i] == "Value" and i + 1 < len(lines):
            val_str = lines[i + 1]
            cand_name = ""
            cand_cat = None
            for back in range(1, 4):
                if i - back < 0:
                    break
                prev_ln = lines[i - back]
                if prev_ln in categories_set:
                    cand_cat = prev_ln
                elif prev_ln not in ("Filter", "Quick scan", "Full cards") and not prev_ln.endswith("artwork"):
                    cand_name = prev_ln
                    break

            dem_str = None
            stab_str = None
            for fwd in range(2, 7):
                if i + fwd >= len(lines):
                    break
                if lines[i + fwd] == "Demand" and i + fwd + 1 < len(lines):
                    dem_str = lines[i + fwd + 1]
                elif lines[i + fwd] == "Stability" and i + fwd + 1 < len(lines):
                    stab_str = lines[i + fwd + 1]
                elif lines[i + fwd] == "Value":
                    break

            if cand_name and len(cand_name) <= 60:
                parsed_records[normalize_unit_key(cand_name)] = {
                    "name": cand_name,
                    "category": cand_cat,
                    "value_text": val_str,
                    "demand_text": dem_str,
                    "stability_text": stab_str,
                }
        i += 1

    checked_count = 0
    changed_count = 0
    for key, rec in parsed_records.items():
        cand_name = rec["name"] or key
        val_str = rec["value_text"]
        existing = VALUE_ITEMS_CACHE.get(normalize_unit_key(cand_name))
        prev_val = None
        if existing and val_str and existing["value_text"] != val_str:
            prev_val = existing["value_text"]
        img_url = img_map.get(normalize_unit_key(cand_name))
        _, did_change = upsert_value_item(
            name=cand_name,
            category=rec["category"],
            value_text=val_str,
            prev_value_text=prev_val,
            demand_text=rec["demand_text"],
            stability_text=rec["stability_text"],
            image_url=img_url,
            source="auto-check",
        )
        checked_count += 1
        if did_change:
            changed_count += 1

    return checked_count, changed_count


async def sync_value_list_from_website(url: str = DEFAULT_VALUE_LIST_URL) -> Tuple[int, int]:
    global LAST_VALUE_WEB_SYNC, LAST_VALUE_SYNC_STATS, VALUE_SYNC_IN_PROGRESS
    if not valid_site(url):
        return 0, 0
    if VALUE_SYNC_IN_PROGRESS:
        return LAST_VALUE_SYNC_STATS["checked"], LAST_VALUE_SYNC_STATS["changed"]

    session = await get_http_session()
    if not session:
        return 0, 0

    VALUE_SYNC_IN_PROGRESS = True
    try:
        sep = "&" if "?" in url else "?"
        bust_url = f"{url}{sep}_t={int(time.time() // 30)}"
        async with session.get(bust_url,allow_redirects=False) as resp:
            if resp.status != 200:
                return 0, 0
            buffer = bytearray()
            async for chunk in resp.content.iter_chunked(65536):
                buffer.extend(chunk)
                if len(buffer)>8*1024*1024:
                    return 0,0
            raw_html = buffer.decode("utf8","replace")

        checked, changed = await asyncio.to_thread(_parse_and_apply_website_html, raw_html)
        now_f = time.time()
        LAST_VALUE_WEB_SYNC = now_f
        LAST_VALUE_SYNC_STATS = {"checked": checked, "changed": changed, "ts": int(now_f)}
        if changed > 0:
            print(f"[ValueSync] 2-min check updated {changed}/{checked} unit(s)!")
        return checked, changed
    except Exception:
        LAST_VALUE_WEB_SYNC = time.time()
        return 0, 0
    finally:
        LAST_VALUE_WEB_SYNC = time.time()
        VALUE_SYNC_IN_PROGRESS = False


def parse_numeric_value(val_str: str) -> Optional[float]:
    if not val_str:
        return None
    cleaned = val_str.strip().lower()
    if cleaned in ("o/c", "oc", "n/a", "none", "tbd", "?"):
        return None
    nums = safe_numbers(cleaned)
    if not nums:
        return None
    if len(nums) >= 2 and any(sep in cleaned for sep in ("–", "-", "to")):
        return (nums[0] + nums[1]) / 2.0
    return nums[0]


def parse_value_range(val_str: str) -> Tuple[Optional[float], Optional[float], bool]:
    if not val_str:
        return None, None, False
    cleaned = val_str.strip().lower()
    if "o/c" in cleaned or cleaned == "oc":
        return None, None, True
    nums = safe_numbers(cleaned)
    if not nums:
        return None, None, False
    if len(nums) >= 2 and any(sep in cleaned for sep in ("–", "-", "to")):
        return min(nums[:2]), max(nums[:2]), False
    return nums[0], nums[0], False


def apply_partner_sign_to_range(
    vmin: Optional[float],
    vmax: Optional[float],
    unit_is_oc: bool,
    partner: Optional[Dict[str, Any]],
) -> Tuple[Optional[float], Optional[float], bool]:
    if unit_is_oc:
        return None, None, True
    if vmin is None or vmax is None:
        return None, None, False
    if not partner:
        return vmin, vmax, False

    s_min, s_max, sign_is_oc = parse_sign_percentage_range(partner["sign_text"])
    if sign_is_oc:
        return None, None, True
    mult_min = 1.0 + ((s_min or 0.0) / 100.0)
    mult_max = 1.0 + ((s_max or 0.0) / 100.0)
    return round(vmin * mult_min), round(vmax * mult_max), False


def parse_and_apply_value_changelog(raw_text: str, *, announcement=False) -> List[Dict[str, Any]]:
    blocks = [b.strip() for b in re.split(r"\n\s*\n", raw_text.strip()) if b.strip()]
    parsed_changes: List[Dict[str, Any]] = []

    for block in blocks:
        raw_lines = [ln.strip() for ln in block.splitlines() if ln.strip()]
        lines = [
            ln for ln in raw_lines
            if not re.fullmatch(r"(?:<@&?\d+>|@everyone|@here|@\[.*?\]\s*.*)", ln, re.IGNORECASE)
        ]
        if not lines:
            continue

        unit_header = lines[0].lstrip("-•*# ").strip()
        if ":" in unit_header and len(lines) == 1:
            continue
        if not unit_header or len(unit_header) > 70:
            continue

        if announcement:
            unit_header = {"chaos cam": "Chaos Cameraman"}.get(unit_header.lower(), unit_header)
        existing = find_value_item(unit_header, strict_exact=announcement)
        display_name = existing["name"] if existing else unit_header

        new_val: Optional[str] = None
        prev_val: Optional[str] = None
        new_dem: Optional[str] = None
        new_stab: Optional[str] = None
        new_sign: Optional[str] = None
        trend = "neutral"
        formatted_lines: List[str] = []

        for attr_line in lines[1:]:
            if ":" not in attr_line:
                formatted_lines.append(attr_line)
                continue

            k_raw, v_raw = attr_line.split(":", 1)
            k = k_raw.strip().lower()
            v = v_raw.strip()

            arrow_parts = re.split(r"\s*(?:->|➔|→|=>)\s*", v, maxsplit=1)
            has_arrow = len(arrow_parts) == 2

            if k.startswith("val"):
                if has_arrow:
                    old_v, new_val = arrow_parts[0].strip(), arrow_parts[1].strip()
                    prev_val = old_v
                    old_num = parse_numeric_value(old_v)
                    new_num = parse_numeric_value(new_val)
                    diff_tag = ""
                    if old_num is not None and new_num is not None:
                        diff = new_num - old_num
                        if diff > 0:
                            trend = "up"
                            diff_tag = f" (`+{diff:,.0f}`)"
                        elif diff < 0:
                            trend = "down"
                            diff_tag = f" (`{diff:,.0f}`)"
                    formatted_lines.append(f"**Value:** `{old_v}` ➔ **`{new_val}`**{diff_tag}")
                else:
                    new_val = v
                    if existing and existing["value_text"] != new_val:
                        prev_val = existing["value_text"]
                    formatted_lines.append(f"**Value:** **`{new_val}`**")

            elif k.startswith("dem"):
                if has_arrow:
                    old_d, new_dem = arrow_parts[0].strip(), arrow_parts[1].strip()
                    formatted_lines.append(f"**Demand:** `{old_d}` ➔ **`{new_dem}`**")
                else:
                    new_dem = v
                    formatted_lines.append(f"**Demand:** **`{new_dem}`**")

            elif k.startswith(("stat", "stab")):
                if has_arrow:
                    old_s, new_stab = arrow_parts[0].strip(), arrow_parts[1].strip()
                    formatted_lines.append(f"**Status:** `{old_s}` ➔ **`{new_stab}`**")
                else:
                    new_stab = v
                    formatted_lines.append(f"**Status:** **`{new_stab}`**")

            elif k.startswith("sign"):
                if has_arrow:
                    old_sg, new_sign = arrow_parts[0].strip(), arrow_parts[1].strip()
                    formatted_lines.append(f"**Sign Value:** `{old_sg}` ➔ **`{new_sign}`**")
                else:
                    new_sign = v
                    formatted_lines.append(f"**Sign Value:** **`{new_sign}`**")
            else:
                formatted_lines.append(f"**{k_raw.strip()}:** {v}")

        upsert_value_item(
            name=display_name,
            value_text=new_val,
            prev_value_text=prev_val,
            demand_text=new_dem,
            stability_text=new_stab,
            sign_value_text=new_sign,
            source="announcement" if announcement else "changelog",
        )
        parsed_changes.append(
            {
                "name": display_name,
                "trend": trend,
                "lines": formatted_lines if formatted_lines else ["*Updated in value list*"],
            }
        )

    return parsed_changes


DEC29_REPORT = """Spider Tv
Value: 10000 -> 8900

Astro UTC
Status: Overpaid | Unstable

Engineer Cameraman
Value: 7500 -> 7000

Chaos Cam
Value: 7000 -> 6500

Scientist Tv
Value: 8200 -> 8000

Gilbert Cameraman
Value: 350k
Demand: 7/10
Status: Overpaid | Manipulated

Hacked Cameraman
Value: 1400 -> 1000"""


def import_value_report(text):
    blocks = []
    current = None
    for line in text.splitlines():
        line = line.strip(" *~"+chr(96))
        if re.fullmatch(r"(?:value|demand|status|stability):\s*[^<>@]{1,60}(?:>\s*[^<>@]{1,60})?", line, re.I):
            if current is not None:
                current.append(line)
        elif re.fullmatch(r"[\w .()'&+-]{1,70}", line):
            current = [line]
            blocks.append(current)
        else:
            current = None
    raw = "\n\n".join("\n".join(b) for b in blocks if len(b)>1)
    return parse_and_apply_value_changelog(raw, announcement=True)


def apply_dec29_report():
    if not get_bot_meta("cmtd_report_20261229"):
        changes = import_value_report(DEC29_REPORT)
        set_bot_meta("cmtd_report_20261229", "done")
        print(f"[ValueChannel] Applied {len(changes)} units from Dec 29")


value_channel_lock = asyncio.Lock()


async def import_value_message(message):
    if message.author.bot or not has_value_manager_access(message.author):
        return
    if message.channel.id != get_guild_settings(message.guild.id).get("value_channel_id"):
        return
    key = f"value_cursor:{message.channel.id}"
    cursor = tuple(map(int, (await asyncio.to_thread(get_bot_meta, key) or "0:0").split(":")))
    version = (message.id, int(message.edited_at.timestamp()*1000) if message.edited_at else 0)
    if version <= cursor:
        return
    changes = await asyncio.to_thread(import_value_report, message.content)
    if changes:
        await asyncio.to_thread(set_bot_meta, key, f"{version[0]}:{version[1]}")
        print(f"[ValueChannel] Imported {len(changes)} units from {message.id}")
        return True


async def sync_value_channel(channel, message=None):
    async with value_channel_lock:
        if message:
            imported=await import_value_message(message)
            if (imported and not message.edited_at and activity(message.guild.id,"post_buttons")
                    and activity(message.guild.id,"post_reply")):
                try:
                    await message.reply(view=PostActions(),mention_author=False,
                                        allowed_mentions=discord.AllowedMentions.none())
                except discord.HTTPException as exc:
                    report("value shortcuts",exc)
        elif isinstance(channel, discord.TextChannel):
            try:
                recent = [m async for m in channel.history(limit=50)]
                for m in reversed(recent):
                    if m.created_at.timestamp() >= time.time() - 3600:
                        await import_value_message(m)
            except discord.HTTPException as exc:
                print(f"[ValueChannel] History unavailable ({exc.status})")


def check_calc_cooldown(user_id: int) -> float:
    now = time.time()
    if len(CALC_COOLDOWNS) > 3000:
        cutoff = now - (CALC_COOLDOWN_SECONDS * 2)
        for uid in [u for u, ts in CALC_COOLDOWNS.items() if ts < cutoff]:
            CALC_COOLDOWNS.pop(uid, None)
    last_ts = CALC_COOLDOWNS.get(user_id, 0.0)
    elapsed = now - last_ts
    if elapsed < CALC_COOLDOWN_SECONDS:
        return CALC_COOLDOWN_SECONDS - elapsed
    CALC_COOLDOWNS[user_id] = now
    return 0.0


def extract_unit_and_sign_from_phrase(phrase: str) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    cleaned = re.sub(r"\s+", " ", phrase.strip())
    if not cleaned:
        return None, None

    direct_unit = find_value_item(cleaned)
    low_cleaned = normalize_unit_key(cleaned)
    if direct_unit and low_cleaned in VALUE_ALIAS_MAP:
        return direct_unit, None

    paren_m = re.search(r"\(([^)]+)\)", cleaned)
    if paren_m:
        inside = re.sub(r"^(?:signed|sign)\s*(?:by)?\s*", "", paren_m.group(1), flags=re.IGNORECASE).strip()
        partner = find_sign_partner(inside)
        if partner:
            unit_part = re.sub(r"\s*\([^)]+\)\s*", " ", cleaned).strip()
            unit = find_value_item(unit_part)
            if unit:
                return unit, partner

    sign_kw_after = re.match(r"^(.+?)\s+(?:signed|sign)\s*(?:by)?\s+@?([^\s]+)$", cleaned, re.IGNORECASE)
    if sign_kw_after:
        partner = find_sign_partner(sign_kw_after.group(2))
        unit = find_value_item(sign_kw_after.group(1))
        if unit and partner:
            return unit, partner

    sign_kw_before = re.match(r"^@?([^\s]+)\s+(?:signed|sign)\s+(.+)$", cleaned, re.IGNORECASE)
    if sign_kw_before:
        partner = find_sign_partner(sign_kw_before.group(1))
        unit = find_value_item(sign_kw_before.group(2))
        if unit and partner:
            return unit, partner

    words = cleaned.split()
    if len(words) >= 2:
        first_partner = find_sign_partner(words[0])
        if first_partner and normalize_unit_key(words[0]) in SIGN_ALIAS_MAP:
            rest_unit = find_value_item(" ".join(words[1:]))
            if rest_unit:
                return rest_unit, first_partner

        last_partner = find_sign_partner(words[-1])
        if last_partner and normalize_unit_key(words[-1]) in SIGN_ALIAS_MAP:
            rest_unit = find_value_item(" ".join(words[:-1]))
            if rest_unit:
                return rest_unit, last_partner

    return direct_unit, None


def parse_trade_side(raw_text: str) -> Dict[str, Any]:
    tokens = [t.strip() for t in re.split(r"[\n,;+]+", raw_text) if t.strip()]
    matched: List[Tuple[Dict[str, Any], int, Optional[Dict[str, Any]]]] = []
    unknown: List[str] = []

    for token in tokens:
        qty = 1
        name_part = token
        low_tok = normalize_unit_key(token)

        if low_tok in VALUE_ALIAS_MAP:
            matched.append((VALUE_ITEMS_CACHE[VALUE_ALIAS_MAP[low_tok]], 1, None))
            continue

        m_pre = re.match(r"^(?:[xх*]\s*(\d+)|(\d+)\s*[xх*]?)\s+(.+)$", token, re.IGNORECASE)
        m_pre_paren = re.match(r"^\(\s*[xх*]?\s*(\d+)\s*[xх*]?\s*\)\s*(.+)$", token, re.IGNORECASE)
        m_suf = re.match(r"^(.+?)\s+(?:[xх*]\s*(\d+)|(\d+)\s*[xх*]?)$", token, re.IGNORECASE)
        m_suf_paren = re.match(r"^(.+?)\s*\(\s*[xх*]?\s*(\d+)\s*[xх*]?\s*\)$", token, re.IGNORECASE)

        if m_pre:
            raw_qty = m_pre.group(1) or m_pre.group(2)
            qty = min(max(int(raw_qty), 1), 99)
            name_part = m_pre.group(3).strip()
        elif m_pre_paren:
            qty = min(max(int(m_pre_paren.group(1)), 1), 99)
            name_part = m_pre_paren.group(2).strip()
        elif m_suf:
            name_part = m_suf.group(1).strip()
            raw_qty = m_suf.group(2) or m_suf.group(3)
            qty = min(max(int(raw_qty), 1), 99)
        elif m_suf_paren:
            name_part = m_suf_paren.group(1).strip()
            qty = min(max(int(m_suf_paren.group(2)), 1), 99)

        unit, partner = extract_unit_and_sign_from_phrase(name_part)
        if unit:
            matched.append((unit, qty, partner))
        else:
            unknown.append(token)

    total_min = 0.0
    total_max = 0.0
    oc_count = 0

    for unit, qty, partner in matched:
        base_min, base_max, base_oc = parse_value_range(unit["value_text"])
        eff_min, eff_max, eff_oc = apply_partner_sign_to_range(base_min, base_max, base_oc, partner)
        if eff_oc:
            oc_count += qty
        elif eff_min is not None and eff_max is not None:
            total_min += eff_min * qty
            total_max += eff_max * qty

    avg_val = (total_min + total_max) / 2.0

    return {
        "raw": raw_text,
        "matched": matched,
        "unknown": unknown,
        "total_min": total_min,
        "total_max": total_max,
        "avg_val": avg_val,
        "oc_count": oc_count,
    }


def format_trade_side_total(side: Dict[str, Any]) -> str:
    if side["total_min"] == side["total_max"]:
        base = f"{side['total_min']:,.0f}"
    else:
        base = f"{side['total_min']:,.0f} – {side['total_max']:,.0f}"
    if side["oc_count"] > 0:
        base += f" + {side['oc_count']} o/c"
    return base


def build_trade_comparison_embed(
    guild: Optional[discord.Guild],
    user: discord.abc.User,
    give_side: Dict[str, Any],
    get_side: Dict[str, Any],
) -> discord.Embed:
    diff = get_side["avg_val"] - give_side["avg_val"]
    denom = max(give_side["avg_val"], get_side["avg_val"], 1.0)
    pct_diff = abs(diff / denom) * 100.0

    if diff > 0:
        diff_summary = f"📥 **You Get** is **`+{diff:,.0f}`** (`{pct_diff:.1f}%`) higher in value"
    elif diff < 0:
        diff_summary = f"📤 **You Give** is **`+{abs(diff):,.0f}`** (`{pct_diff:.1f}%`) higher in value"
    else:
        diff_summary = "⚖️ Both sides have **equal** numeric value (`0` difference)"

    if any(x["unknown"] or x["oc_count"] or not x["matched"] or
           any(parse_numeric_value(unit["value_text"]) is None for unit,_,_ in x["matched"])
           for x in (give_side,get_side)):
        diff_summary = "No verdict · Some units have no comparable price."
    else:
        diff_summary = ("Win" if diff>0 else "Loss" if diff<0 else "Fair") + " · " + diff_summary

    def _format_lines(side: Dict[str, Any]) -> str:
        if not side["matched"]:
            return "*No recognized units*"
        out = []
        for unit, qty, partner in side["matched"]:
            base_min, base_max, base_oc = parse_value_range(unit["value_text"])
            eff_min, eff_max, eff_oc = apply_partner_sign_to_range(base_min, base_max, base_oc, partner)

            sign_badge = f" `[✍️ {partner['display_name']} {partner['sign_text']}]`" if partner else ""
            qty_prefix = f"{qty}x " if qty > 1 else ""

            if eff_oc:
                val_part = "`o/c`"
            elif eff_min is not None and eff_max is not None:
                single_str = f"{eff_min:,.0f}" if eff_min == eff_max else f"{eff_min:,.0f} – {eff_max:,.0f}"
                if qty > 1:
                    tot_str = f"{eff_min * qty:,.0f}" if eff_min == eff_max else f"{eff_min * qty:,.0f} – {eff_max * qty:,.0f}"
                    val_part = f"`{single_str}` each = **`{tot_str}`**"
                else:
                    val_part = f"**`{single_str}`**"
            else:
                val_part = f"`{unit['value_text']}`"

            out.append(f"• **{qty_prefix}{unit['name']}**{sign_badge} — {val_part}")
        out.append(f"\n**Total Value:** `{format_trade_side_total(side)}`")
        return "\n".join(out)

    embed = SizedEmbed(
        title="⚖️ Trade Value Comparison",
        description=f"Calculated for {user.mention}\n{diff_summary}",
        color=0x5865F2,
        timestamp=datetime.now(timezone.utc),
    )
    embed.add_field(name="📤 You Give", value=_format_lines(give_side), inline=False)
    embed.add_field(name="📥 You Get", value=_format_lines(get_side), inline=False)

    all_unknown = give_side["unknown"] + get_side["unknown"]
    if all_unknown:
        embed.add_field(
            name="⚠️ Unrecognized Items",
            value=f"`{', '.join(all_unknown[:8])}`",
            inline=False,
        )

    embed.set_footer(
        text=f"{guild.name if guild else 'CMTD'} • Live Value & Sign Calculator",
        icon_url=guild.icon.url if (guild and guild.icon) else None,
    )
    return embed


def report(where,exc):
    print(f"[{datetime.now(MSK_TZ):%Y-%m-%d %H:%M:%S} MSK] {where} {type(exc).__name__}")


async def failure(i,exc):
    exc = getattr(exc,"original",exc)
    if not isinstance(exc,RoomError):
        report("interaction",exc)
    msg = str(exc) if isinstance(exc,RoomError) else "Action failed. Check permissions and try again."
    try:
        if i.response.is_done():
            await i.followup.send(msg[:1900],ephemeral=True)
        else:
            await i.response.send_message(msg[:1900],ephemeral=True)
    except (discord.HTTPException,discord.InteractionResponded):
        pass


class SafeView(discord.ui.View):
    async def interaction_check(self,i):
        if not i.guild:
            await i.response.send_message("Use this in a server.",ephemeral=True)
            return False
        if isinstance(self,(ControlPanelView,TempVoiceSetupView,AntiScamSetupView,ValueSetupView,LockdownSetupView)):
            require(i.user.guild_permissions.administrator,"Administrator access required.")
        if isinstance(self,(ReactionRoleBuilderView,ReactionRoleRequiredView,ReactionRoleQuickEmojiSelectView)):
            require(i.permissions.manage_roles,"Manage Roles required.")
        return True

    async def on_error(self,interaction,error,item):
        await failure(interaction,error)


class SafeModal(discord.ui.Modal):
    def __init__(self,**opts):
        opts.setdefault("timeout",300)
        super().__init__(**opts)

    async def on_error(self,interaction,error):
        await failure(interaction,error)


def safe_role(role,actor=None):
    if not role or not role.is_assignable() or is_staff_or_bot_role(role.guild,role):
        return False
    if role.permissions.manage_roles or role.permissions.manage_guild or role.permissions.manage_webhooks:
        return False
    return actor is None or actor.id==role.guild.owner_id or actor.top_role>role


class GuildTree(app_commands.CommandTree):
    async def interaction_check(self,i):
        if not i.guild:
            await i.response.send_message("Use this command in a server.",ephemeral=True)
            return False
        return True


class SizedEmbed(discord.Embed):
    def to_dict(self):
        data = super().to_dict()
        budget = 6000
        def trim(obj,key,limit):
            nonlocal budget
            if key in obj:
                obj[key] = str(obj[key])[:min(limit,budget)]
                budget -= len(obj[key])
        trim(data,"title",256)
        trim(data.get("author",{}),"name",256)
        trim(data,"description",4096)
        fields = []
        for field in data.get("fields",[])[:25]:
            trim(field,"name",256)
            trim(field,"value",1024)
            if field.get("name") and field.get("value"):
                fields.append(field)
        if "fields" in data:
            data["fields"] = fields
        trim(data.get("footer",{}),"text",2048)
        return data


class TradeCalcResultView(SafeView):
    def __init__(self, author_id: int, give_raw: str, get_raw: str):
        super().__init__(timeout=300)
        self.author_id = author_id
        self.give_raw = give_raw
        self.get_raw = get_raw

    @discord.ui.button(label="Edit Offer", style=discord.ButtonStyle.secondary, emoji="✏️")
    async def edit_offer_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        if interaction.user.id != self.author_id:
            return await interaction.response.send_message(
                "❌ Only the user who started this calculation can edit it.",
                ephemeral=True,
            )
        await interaction.response.send_modal(
            TradeCalcModal(
                author_id=self.author_id,
                default_give=self.give_raw,
                default_get=self.get_raw,
                orig_message=interaction.message,
            )
        )


class TradeCalcModal(SafeModal, title="CMTD Trade Calculator"):
    give_input = discord.ui.TextInput(
        label="You Give (Units / Partner Signs)",
        style=discord.TextStyle.paragraph,
        required=True,
        max_length=500,
        placeholder="x2 hacked, Whatenix Baker, Scientist Crate",
    )
    get_input = discord.ui.TextInput(
        label="You Get (Units / Partner Signs)",
        style=discord.TextStyle.paragraph,
        required=True,
        max_length=500,
        placeholder="Pharaoh Cameraman, 2x Lucky",
    )

    def __init__(
        self,
        author_id: Optional[int] = None,
        default_give: str = "",
        default_get: str = "",
        orig_message: Optional[discord.Message] = None,
    ):
        super().__init__()
        self.author_id = author_id
        self.orig_message = orig_message
        if default_give:
            self.give_input.default = default_give
        if default_get:
            self.get_input.default = default_get

    async def on_submit(self, interaction: discord.Interaction):
        owner_id = self.author_id or interaction.user.id
        give_side = parse_trade_side(self.give_input.value)
        get_side = parse_trade_side(self.get_input.value)

        if not give_side["matched"] and not get_side["matched"]:
            return await interaction.response.send_message(
                "❌ Could not recognize any units. Check unit names, partner signs (`Whatenix`, `Meddyson`, etc.), or shortcuts (`Baker`, `UTTV`, `UTC`).",
                ephemeral=True,
            )

        embed = build_trade_comparison_embed(interaction.guild, interaction.user, give_side, get_side)
        view = TradeCalcResultView(owner_id, self.give_input.value, self.get_input.value)

        if self.orig_message:
            try:
                await self.orig_message.edit(embed=embed, view=view)
                return await interaction.response.send_message("✅ Trade calculation updated!", ephemeral=True)
            except Exception:
                pass

        await interaction.response.send_message(
            embed=embed,
            view=None if getattr(self,"private",False) else view,
            ephemeral=getattr(self,"private",False),
        )


def parse_freeform_trade_message(raw_text: str) -> Tuple[str, str]:
    cleaned = re.sub(r"<@!?\d+>|<@&\d+>|<#\d+>", " ", raw_text)
    cleaned = re.sub(
        r"\b(?:trading|lf|looking\s+for|offering|offer|my|me|their|them|for|w/f/l|wfl|worl|nlf|adds?|plz|pls|fast|quick)\b\s*:?",
        lambda m: " ||SPLIT|| " if m.group(0).strip().lower().rstrip(":") in ("for", "lf", "looking for", "their", "them") else " ",
        cleaned,
        flags=re.IGNORECASE,
    )
    for sep in ("->", "➔", "→", "=>", " vs ", "||SPLIT||"):
        if sep in cleaned:
            parts = cleaned.split(sep, 1)
            left = parts[0].replace("||SPLIT||", " ").strip(" :-|")
            right = parts[1].replace("||SPLIT||", " ").strip(" :-|")
            if left and right:
                return left, right
    return cleaned.replace("||SPLIT||", " ").strip(), ""


def build_unit_value_embed(
    guild: Optional[discord.Guild],
    item: Dict[str, Any],
    site_url: str,
    partner: Optional[Dict[str, Any]] = None,
) -> discord.Embed:
    stab_lower = item["stability_text"].lower()
    if "overpaid" in stab_lower:
        color = 0x2ECC71
    elif "dropping" in stab_lower or "underpaid" in stab_lower:
        color = 0xE74C3C
    elif "fluctuating" in stab_lower or "unstable" in stab_lower:
        color = 0xF39C12
    else:
        color = 0x3498DB

    val_display = f"**`{item['value_text']}`**"
    if item.get("prev_value_text") and item["prev_value_text"] != item["value_text"]:
        val_display += f"\n*(Previously: `{item['prev_value_text']}`)*"

    title_str = f"💎 {item['name']}"
    if partner:
        title_str += f" [✍️ {partner['display_name']}]"

    embed = SizedEmbed(
        title=title_str,
        color=color,
        timestamp=datetime.fromtimestamp(item["updated_at"], tz=timezone.utc),
    )
    embed.add_field(name="💰 Base Value", value=val_display, inline=True)

    if partner:
        base_min, base_max, base_oc = parse_value_range(item["value_text"])
        eff_min, eff_max, eff_oc = apply_partner_sign_to_range(base_min, base_max, base_oc, partner)
        if eff_oc:
            signed_val_str = "`o/c`"
        elif eff_min is not None and eff_max is not None:
            signed_val_str = f"**`{eff_min:,.0f}`**" if eff_min == eff_max else f"**`{eff_min:,.0f} – {eff_max:,.0f}`**"
        else:
            signed_val_str = f"`{item['value_text']}`"
        embed.add_field(
            name=f"✍️ Signed ({partner['display_name']} {partner['sign_text']})",
            value=signed_val_str,
            inline=True,
        )

    embed.add_field(name="🔥 Demand", value=f"**`{item['demand_text']}`**", inline=True)
    embed.add_field(name="🏷️ Category", value=f"`{item['category']}`", inline=True)
    embed.add_field(name="📊 Stability / Status", value=f"**{item['stability_text']}**", inline=True)

    if item.get("sign_value_text"):
        embed.add_field(name="✨ Unit Sign Note", value=f"**`{item['sign_value_text']}`**", inline=True)

    short_aliases = [
        a for a in item.get("aliases", "").split(",")
        if a and a != item["item_key"] and len(a) <= 18
    ]
    if short_aliases:
        embed.add_field(
            name="⌨️ Shortcuts",
            value=", ".join(f"`{a}`" for a in short_aliases[:6]),
            inline=False,
        )

    if item.get("image_url") and item["image_url"].startswith(("http://", "https://")):
        embed.set_thumbnail(url=item["image_url"])

    embed.set_footer(
        text=f"{guild.name if guild else 'CMTD'} • Official Value & Sign List",
        icon_url=guild.icon.url if (guild and guild.icon) else None,
    )
    return embed


def build_top_values_embed(guild: Optional[discord.Guild]) -> discord.Embed:
    items = list(VALUE_ITEMS_CACHE.values())
    items.sort(
        key=lambda x: (parse_numeric_value(x["value_text"]) or -1.0),
        reverse=True,
    )
    top_items = items[:15]
    lines: List[str] = []
    for idx, it in enumerate(top_items, start=1):
        medal = "🥇" if idx == 1 else ("🥈" if idx == 2 else ("🥉" if idx == 3 else f"`#{idx}`"))
        lines.append(
            f"{medal} **{it['name']}** — **`{it['value_text']}`** "
            f"• Demand: `{it['demand_text']}` • *{it['stability_text']}*"
        )

    embed = SizedEmbed(
        title="🏆 Top 15 Highest Value Units",
        description="\n".join(lines) if lines else "*No units tracked yet.*",
        color=0xF1C40F,
        timestamp=datetime.now(timezone.utc),
    )
    embed.set_footer(
        text=f"{guild.name if guild else 'CMTD'} • {len(VALUE_ITEMS_CACHE)} total tracked units",
        icon_url=guild.icon.url if (guild and guild.icon) else None,
    )
    return embed


def build_recent_value_changes_embed(guild: Optional[discord.Guild]) -> discord.Embed:
    with get_db() as conn:
        c = conn.cursor()
        c.execute(
            """
            SELECT item_name, field_changed, old_val, new_val, source, changed_at
            FROM value_history
            ORDER BY id DESC LIMIT 15
            """
        )
        rows = c.fetchall()

    lines: List[str] = []
    for item_name, field, old_v, new_v, src, ts in rows:
        tag = "🌐" if src == "auto-check" else ("✍️" if "sign" in src else "📊")
        lines.append(f"{tag} **{item_name}** — `{field}`: `{old_v}` ➔ **`{new_v}`** (<t:{ts}:R>)")

    last_ts = LAST_VALUE_SYNC_STATS.get("ts", 0)
    sync_line = f"Last website check: <t:{last_ts}:R> (auto-checks every **2 min**)" if last_ts else "Auto-checks every **2 min**"

    embed = SizedEmbed(
        title="📈 Recent Value & Sign Changes",
        description=f"{sync_line}\n\n" + ("\n".join(lines) if lines else "*No recent changes recorded yet.*"),
        color=0x2ECC71,
        timestamp=datetime.now(timezone.utc),
    )
    embed.set_footer(
        text=f"{guild.name if guild else 'CMTD'} • Live Value & Sign Monitor",
        icon_url=guild.icon.url if (guild and guild.icon) else None,
    )
    return embed


def get_value_post_vote_counts(message_id: int) -> Tuple[int, int]:
    with get_db() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*) FROM value_post_votes WHERE message_id = ? AND vote = 1", (message_id,))
        up = c.fetchone()[0]
        c.execute("SELECT COUNT(*) FROM value_post_votes WHERE message_id = ? AND vote = -1", (message_id,))
        down = c.fetchone()[0]
    return up, down


class ValueChangelogVoteView(SafeView):
    def __init__(self, up_count: int = 0, down_count: int = 0, gid=None):
        super().__init__(timeout=None)
        total = up_count + down_count
        up_pct = round((up_count / total) * 100) if total > 0 else 0
        down_pct = round((down_count / total) * 100) if total > 0 else 0

        up_btn = discord.ui.Button(
            style=discord.ButtonStyle.success,
            label=f"W Changes ({up_count} • {up_pct}%)",
            emoji="👍",
            custom_id="val_vote:up",
        )
        down_btn = discord.ui.Button(
            style=discord.ButtonStyle.danger,
            label=f"L Changes ({down_count} • {down_pct}%)",
            emoji="👎",
            custom_id="val_vote:down",
        )
        up_btn.callback = self.on_vote_up
        down_btn.callback = self.on_vote_down
        self.add_item(up_btn)
        self.add_item(down_btn)
        if gid and activity(gid,"post_buttons"):
            add_post_actions(self)

    async def _handle_vote(self, interaction: discord.Interaction, vote_val: int):
        if not interaction.message:
            return
        msg_id = interaction.message.id
        user_id = interaction.user.id

        await interaction.response.defer(ephemeral=True,thinking=True)
        def vote_value_db():
            with get_db() as conn:
                conn.execute("BEGIN IMMEDIATE")
                c = conn.cursor()
                c.execute(
                    "SELECT vote FROM value_post_votes WHERE message_id = ? AND user_id = ?",
                    (msg_id, user_id),
                )
                row = c.fetchone()
                if row and row[0] == vote_val:
                    c.execute(
                        "DELETE FROM value_post_votes WHERE message_id = ? AND user_id = ?",
                        (msg_id, user_id),
                    )
                    feedback = "➖ Your feedback vote was removed."
                else:
                    c.execute(
                        "INSERT OR REPLACE INTO value_post_votes (message_id, user_id, vote) VALUES (?, ?, ?)",
                        (msg_id, user_id, vote_val),
                    )
                    feedback = "👍 Voted **W Changes**!" if vote_val == 1 else "👎 Voted **L Changes**!"
                conn.commit()
            return feedback
        feedback = await asyncio.to_thread(vote_value_db)


        await interaction.followup.send(feedback, ephemeral=True)
        schedule_debounced_value_vote_refresh(interaction.message)

    async def on_vote_up(self, interaction: discord.Interaction):
        await self._handle_vote(interaction, 1)

    async def on_vote_down(self, interaction: discord.Interaction):
        await self._handle_vote(interaction, -1)


def schedule_debounced_value_vote_refresh(message: discord.Message):
    msg_id = message.id
    existing = VALUE_VOTE_UPDATE_TASKS.get(msg_id)
    if existing and not existing.done():
        return

    async def _worker():
        await asyncio.sleep(1.5)
        try:
            up, down = await asyncio.to_thread(get_value_post_vote_counts,msg_id)
            await message.edit(view=ValueChangelogVoteView(up_count=up, down_count=down,gid=message.guild.id))
        except Exception:
            pass
        finally:
            VALUE_VOTE_UPDATE_TASKS.pop(msg_id, None)

    VALUE_VOTE_UPDATE_TASKS[msg_id] = asyncio.create_task(_worker())


def get_sign_post_vote_counts(message_id: int) -> Tuple[int, int]:
    with get_db() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*) FROM sign_post_votes WHERE message_id = ? AND vote = 1", (message_id,))
        up = c.fetchone()[0]
        c.execute("SELECT COUNT(*) FROM sign_post_votes WHERE message_id = ? AND vote = -1", (message_id,))
        down = c.fetchone()[0]
    return up, down


class SignChangelogVoteView(SafeView):
    def __init__(self, up_count: int = 0, down_count: int = 0):
        super().__init__(timeout=None)
        total = up_count + down_count
        up_pct = round((up_count / total) * 100) if total > 0 else 0
        down_pct = round((down_count / total) * 100) if total > 0 else 0

        up_btn = discord.ui.Button(
            style=discord.ButtonStyle.success,
            label=f"W Sign ({up_count} • {up_pct}%)",
            emoji="✅",
            custom_id="sign_vote:up",
        )
        down_btn = discord.ui.Button(
            style=discord.ButtonStyle.danger,
            label=f"L Sign ({down_count} • {down_pct}%)",
            emoji="❌",
            custom_id="sign_vote:down",
        )
        up_btn.callback = self.on_vote_up
        down_btn.callback = self.on_vote_down
        self.add_item(up_btn)
        self.add_item(down_btn)

    async def _handle_vote(self, interaction: discord.Interaction, vote_val: int):
        if not interaction.message:
            return
        msg_id = interaction.message.id
        user_id = interaction.user.id

        await interaction.response.defer(ephemeral=True,thinking=True)
        def vote_sign_db():
            with get_db() as conn:
                conn.execute("BEGIN IMMEDIATE")
                c = conn.cursor()
                c.execute(
                    "SELECT vote FROM sign_post_votes WHERE message_id = ? AND user_id = ?",
                    (msg_id, user_id),
                )
                row = c.fetchone()
                if row and row[0] == vote_val:
                    c.execute(
                        "DELETE FROM sign_post_votes WHERE message_id = ? AND user_id = ?",
                        (msg_id, user_id),
                    )
                    feedback = "➖ Your vote was removed."
                else:
                    c.execute(
                        "INSERT OR REPLACE INTO sign_post_votes (message_id, user_id, vote) VALUES (?, ?, ?)",
                        (msg_id, user_id, vote_val),
                    )
                    feedback = "✅ Voted **W Sign**!" if vote_val == 1 else "❌ Voted **L Sign**!"
                conn.commit()
            return feedback
        feedback = await asyncio.to_thread(vote_sign_db)


        await interaction.followup.send(feedback, ephemeral=True)
        schedule_debounced_sign_vote_refresh(interaction.message)

    async def on_vote_up(self, interaction: discord.Interaction):
        await self._handle_vote(interaction, 1)

    async def on_vote_down(self, interaction: discord.Interaction):
        await self._handle_vote(interaction, -1)


def schedule_debounced_sign_vote_refresh(message: discord.Message):
    msg_id = message.id
    existing = SIGN_VOTE_UPDATE_TASKS.get(msg_id)
    if existing and not existing.done():
        return

    async def _worker():
        await asyncio.sleep(1.5)
        try:
            up, down = await asyncio.to_thread(get_sign_post_vote_counts,msg_id)
            await message.edit(view=SignChangelogVoteView(up_count=up, down_count=down))
        except Exception:
            pass
        finally:
            SIGN_VOTE_UPDATE_TASKS.pop(msg_id, None)

    SIGN_VOTE_UPDATE_TASKS[msg_id] = asyncio.create_task(_worker())


class QuickValueLookupModal(SafeModal, title="Check Unit Value"):
    unit_input = discord.ui.TextInput(
        label="Unit or Partner Sign + Unit",
        style=discord.TextStyle.short,
        required=True,
        max_length=80,
        placeholder="Baker, UTTV, Whatenix Pharaoh, TTD_OnlyMy UTTV...",
    )

    async def on_submit(self, interaction: discord.Interaction):
        item, partner = extract_unit_and_sign_from_phrase(self.unit_input.value)
        if not item:
            return await interaction.response.send_message(
                f"❌ Unit `{self.unit_input.value}` was not found in the value list.",
                ephemeral=True,
            )
        site_url = get_guild_settings(interaction.guild.id)["value_list_url"] if interaction.guild else DEFAULT_VALUE_LIST_URL
        embed = build_unit_value_embed(interaction.guild, item, site_url, partner=partner)
        view = UnitTools(interaction.guild.id,item,site_url,partner)
        await interaction.response.send_message(embed=embed, view=view, ephemeral=True)
        await track_usage(interaction.guild.id,interaction.user.id,"unit/"+item["name"])


class ValueHubView(SafeView):
    def __init__(self, site_url: str = DEFAULT_VALUE_LIST_URL):
        super().__init__(timeout=None)
        self.add_item(
            discord.ui.Button(
                style=discord.ButtonStyle.link,
                label="Open Official Value List",
                emoji="🔗",
                url=site_url,
                row=0,
            )
        )
        check_btn = discord.ui.Button(
            style=discord.ButtonStyle.primary,
            label="Check Unit Value",
            emoji="🔍",
            custom_id="val_hub:check_unit",
            row=0,
        )
        check_btn.callback = self.on_check_click
        self.add_item(check_btn)

        calc_btn = discord.ui.Button(
            style=discord.ButtonStyle.success,
            label="Trade Calculator",
            emoji="⚖️",
            custom_id="val_hub:trade_calc",
            row=0,
        )
        calc_btn.callback = self.on_calc_click
        self.add_item(calc_btn)

        signs_btn = discord.ui.Button(
            style=discord.ButtonStyle.secondary,
            label="Sign Partners",
            emoji="✍️",
            custom_id="val_hub:sign_partners",
            row=1,
        )
        signs_btn.callback = self.on_signs_click
        self.add_item(signs_btn)

        top_btn = discord.ui.Button(
            style=discord.ButtonStyle.secondary,
            label="Top Values",
            emoji="🏆",
            custom_id="val_hub:top_values",
            row=1,
        )
        top_btn.callback = self.on_top_click
        self.add_item(top_btn)

        recent_btn = discord.ui.Button(
            style=discord.ButtonStyle.secondary,
            label="Recent Changes",
            emoji="📈",
            custom_id="val_hub:recent_changes",
            row=1,
        )
        recent_btn.callback = self.on_recent_click
        self.add_item(recent_btn)

    async def on_check_click(self, interaction: discord.Interaction):
        await interaction.response.send_modal(QuickValueLookupModal())

    async def on_calc_click(self, interaction: discord.Interaction):
        remaining = check_calc_cooldown(interaction.user.id)
        if remaining > 0:
            return await interaction.response.send_message(
                f"⏳ Please wait **{remaining:.1f}s** before using the Trade Calculator again.",
                ephemeral=True,
            )
        await interaction.response.send_modal(TradeCalcModal(author_id=interaction.user.id))

    async def on_signs_click(self, interaction: discord.Interaction):
        embed = build_sign_partners_embed(interaction.guild)
        await interaction.response.send_message(embed=embed, ephemeral=True)

    async def on_top_click(self, interaction: discord.Interaction):
        site_url = get_guild_settings(interaction.guild.id)["value_list_url"] if interaction.guild else DEFAULT_VALUE_LIST_URL
        embed = build_top_values_embed(interaction.guild)
        view = build_link_view("Open Full Value List", site_url)
        await interaction.response.send_message(embed=embed, view=view, ephemeral=True)

    async def on_recent_click(self, interaction: discord.Interaction):
        site_url = get_guild_settings(interaction.guild.id)["value_list_url"] if interaction.guild else DEFAULT_VALUE_LIST_URL
        embed = await asyncio.to_thread(build_recent_value_changes_embed,interaction.guild)
        view = build_link_view("Open Full Value List", site_url)
        await interaction.response.send_message(embed=embed, view=view, ephemeral=True)


# -------------------------------------------------------------
# 4. Reliable W/F/L Emoji Resolver & Adaptive Reaction Queue
# -------------------------------------------------------------
async def resolve_wfl_emojis(guild: discord.Guild, force_refresh: bool = False) -> List[Any]:
    global APP_EMOJIS_CACHE
    if not force_refresh and guild.id in WFL_EMOJI_CACHE and len(WFL_EMOJI_CACHE[guild.id]) == 3:
        return WFL_EMOJI_CACHE[guild.id]

    guild_map = {e.name.lower(): e for e in guild.emojis}
    bot_map = {e.name.lower(): e for e in bot.emojis}
    app_map = {e.name.lower(): e for e in APP_EMOJIS_CACHE}

    found = []
    for name in WFL_EMOJI_NAMES:
        em = guild_map.get(name) or bot_map.get(name) or app_map.get(name)
        if em:
            found.append(em)

    if len(found) < 3:
        try:
            fetched_guild_emojis = await guild.fetch_emojis()
            for e in fetched_guild_emojis:
                guild_map[e.name.lower()] = e
        except Exception:
            pass

        if len(guild_map) < 3 or any(n not in guild_map and n not in bot_map for n in WFL_EMOJI_NAMES):
            try:
                APP_EMOJIS_CACHE = await bot.fetch_application_emojis()
                app_map = {e.name.lower(): e for e in APP_EMOJIS_CACHE}
            except Exception:
                pass

        found = []
        for name in WFL_EMOJI_NAMES:
            em = guild_map.get(name) or bot_map.get(name) or app_map.get(name)
            if em:
                found.append(em)

    if len(found) == 3:
        WFL_EMOJI_CACHE[guild.id] = found
    return found


WFL_CHATTER_WORDS = {
    "w", "f", "l", "win", "fair", "lose", "loss", "wfl", "worl",
    "bw", "bl", "sw", "sl", "big w", "huge w", "massive w",
    "big l", "huge l", "massive l", "small w", "small l",
    "fairish", "add", "adds", "no", "nah", "yes", "yep", "cap",
    "idk", "ty", "thx", "thanks", "bradar", "bro", "ok", "okay",
    "dont", "dont do it", "scam", "overpay", "underpay", "op", "up",
}

TRADE_OFFER_MARKERS = (
    "w/f/l", "wfl", "worl", "w or l", "win or lose",
    "me:", "them:", "my:", "their:", "you:", "him:", "her:",
    "offering", "offer", "for my", "for his", "for her",
    "->", "➔", "→", "=>", " vs ", "should i", "worth", "quick", "fast",
)


def should_react_wfl_message(message: discord.Message, smart_filter: bool = True) -> bool:
    if message.attachments or message.embeds:
        return True

    raw = message.content.strip()
    if not raw:
        return False

    low = raw.lower()
    cleaned = re.sub(r"[^a-z0-9\s]", "", low).strip()
    cleaned = re.sub(r"\s+", " ", cleaned)

    if cleaned in WFL_CHATTER_WORDS:
        return False

    if not smart_filter:
        return True

    if message.reference is not None:
        return False

    if "?" in low or any(marker in low for marker in TRADE_OFFER_MARKERS):
        return True

    if len(cleaned) >= 14 and (" or " in f" {cleaned} " or " for " in f" {cleaned} " or any(ch.isdigit() for ch in cleaned)):
        return True

    words = cleaned.split()
    if len(words) >= 2:
        for w in words:
            if len(w) >= 3 and w in VALUE_ALIAS_MAP:
                return True
        for idx in range(len(words) - 1):
            bigram = f"{words[idx]} {words[idx + 1]}"
            if bigram in VALUE_ALIAS_MAP:
                return True

    return False


async def _wfl_queue_worker(guild_id: int):
    queue = WFL_QUEUES[guild_id]
    while True:
        message, enqueued_at = await queue.get()
        try:
            if time.time() - enqueued_at > 60:
                continue
            if not message.guild:
                continue

            now = time.time()
            backoff_until = WFL_BACKOFF_UNTIL.get(guild_id, 0.0)
            if backoff_until > now:
                await asyncio.sleep(min(backoff_until - now, 4.0))

            emojis = await resolve_wfl_emojis(message.guild)
            if not emojis:
                continue

            for emoji in emojis:
                try:
                    await message.add_reaction(emoji)
                    await asyncio.sleep(0.45)
                except (discord.NotFound, discord.Forbidden):
                    break
                except discord.HTTPException as e:
                    retry_after = float(getattr(e, "retry_after", 1.5) or 1.5)
                    WFL_BACKOFF_UNTIL[guild_id] = time.time() + min(retry_after + 0.5, 6.0)
                    await asyncio.sleep(retry_after + 0.5)
                    try:
                        await message.add_reaction(emoji)
                        await asyncio.sleep(0.55)
                    except Exception:
                        break
        except Exception:
            pass
        finally:
            queue.task_done()


def enqueue_wfl_reactions(message: discord.Message, smart_filter: bool = True):
    if not message.guild:
        return
    if not should_react_wfl_message(message, smart_filter=smart_filter):
        return

    guild_id = message.guild.id
    queue = WFL_QUEUES.get(guild_id)
    if queue is None:
        queue = asyncio.Queue(maxsize=35)
        WFL_QUEUES[guild_id] = queue

    worker = WFL_WORKERS.get(guild_id)
    if worker is None or worker.done():
        WFL_WORKERS[guild_id] = asyncio.create_task(_wfl_queue_worker(guild_id))

    if queue.full():
        try:
            queue.get_nowait()
            queue.task_done()
        except asyncio.QueueEmpty:
            pass

    try:
        queue.put_nowait((message, time.time()))
    except asyncio.QueueFull:
        pass


# -------------------------------------------------------------
# 5. Smart Anti-Scam & Phishing Shield
# -------------------------------------------------------------
URL_EXTRACT_RE = re.compile(r"https?://([a-zA-Z0-9.-]+)", re.IGNORECASE)

SAFE_DOMAINS = {
    "roblox.com",
    "www.roblox.com",
    "web.roblox.com",
    "devforum.roblox.com",
    "create.roblox.com",
    "corp.roblox.com",
    "discord.com",
    "www.discord.com",
    "discord.gg",
    "discordapp.com",
    "cdn.discordapp.com",
    "media.discordapp.net",
    "youtube.com",
    "www.youtube.com",
    "youtu.be",
    "twitter.com",
    "x.com",
    "tenor.com",
    "giphy.com",
    "imgur.com",
    "i.imgur.com",
    "cameraman-td.vaultedvaluesx.com",
    "vaultedvaluesx.com",
}

PHISHING_DOMAIN_PATTERNS = (
    re.compile(r"(^|\.)rob[il1]ox", re.IGNORECASE),
    re.compile(r"(^|\.)r[o0]b[il1][o0]x", re.IGNORECASE),
    re.compile(r"roblox\.com\.[a-z]{2,}", re.IGNORECASE),
    re.compile(r"roblox-[a-z0-9-]+\.", re.IGNORECASE),
    re.compile(r"(^|\.)d[il1]sc[o0]rd(?!app\.com$|a\.com$|\.com$|\.gg$|\.media$|\.gift$)", re.IGNORECASE),
    re.compile(r"discord-?nitro", re.IGNORECASE),
    re.compile(r"steamcommun[il1]ty", re.IGNORECASE),
)


def detect_phishing_domain(content: str) -> Optional[str]:
    if "http://" not in content.lower() and "https://" not in content.lower():
        return None
    for match in URL_EXTRACT_RE.finditer(content):
        domain = match.group(1).lower().rstrip(".")
        if domain in SAFE_DOMAINS:
            continue
        for pat in PHISHING_DOMAIN_PATTERNS:
            if pat.search(domain):
                return domain
    return None


async def handle_antiscam_check(message: discord.Message, settings: Dict[str, Any]) -> bool:
    if not settings.get("antiscam_enabled"):
        return False
    if not message.guild or not isinstance(message.author, discord.Member):
        return False
    if message.author.guild_permissions.manage_messages or message.author.guild_permissions.administrator:
        return False

    bad_domain = detect_phishing_domain(message.content)
    if not bad_domain:
        return False

    try:
        await message.delete()
        deletion = "Message deleted."
    except discord.HTTPException:
        deletion = "Message removal failed."

    timeout_mins = settings.get("antiscam_timeout_mins", 60)
    action_note = deletion
    if timeout_mins and timeout_mins > 0:
        try:
            await message.author.timeout(
                timedelta(minutes=timeout_mins),
                reason=f"Anti-Scam Shield: phishing domain ({bad_domain})",
            )
            action_note = f"{deletion} **{timeout_mins}m timeout** applied."
        except Exception:
            action_note = deletion + " Timeout failed."

    log_ch_id = settings.get("antiscam_log_channel_id")
    if log_ch_id:
        log_ch = message.guild.get_channel(log_ch_id)
        if isinstance(log_ch, discord.TextChannel):
            embed = SizedEmbed(
                title="🛡️ Anti-Scam Shield Triggered",
                color=0xE74C3C,
                timestamp=datetime.now(timezone.utc),
            )
            embed.add_field(
                name="👤 Offender",
                value=f"{message.author.mention} (`{message.author.id}`)",
                inline=True,
            )
            embed.add_field(name="📍 Channel", value=message.channel.mention, inline=True)
            embed.add_field(name="🚨 Flagged Domain", value=f"`{bad_domain}`", inline=True)
            embed.add_field(name="⚡ Action Taken", value=action_note, inline=False)
            safe_preview = discord.utils.escape_markdown(message.content[:500])
            embed.add_field(name="📝 Blocked Content", value=f"```{safe_preview}```", inline=False)
            try:
                await log_ch.send(embed=embed)
            except Exception:
                pass
    return True


# -------------------------------------------------------------
# 6. Opt-In Server Clan Tag Reward (Disabled by Default)
# -------------------------------------------------------------
async def check_and_sync_member_clan_tag(member: discord.Member, settings: Dict[str, Any]):
    if not settings.get("clan_tag_enabled"):
        return
    role_id = settings.get("clan_tag_role_id")
    if not role_id:
        return
    role = member.guild.get_role(role_id)
    if not safe_role(role) or not member.guild.me or member.guild.me.top_role <= role:
        return

    now = time.time()
    last_chk = CLAN_TAG_CHECK_COOLDOWNS.get(member.id, 0.0)
    if now - last_chk < 45.0:
        return
    CLAN_TAG_CHECK_COOLDOWNS[member.id] = now

    pg = getattr(member, "primary_guild", None)
    wearing_tag = bool(
        pg is not None
        and getattr(pg, "id", None) == member.guild.id
        and getattr(pg, "identity_enabled", True)
    )

    has_role = role in member.roles
    try:
        if wearing_tag and not has_role:
            await member.add_roles(role, reason="Wearing server Clan Tag")
        elif not wearing_tag and has_role:
            await member.remove_roles(role, reason="Removed server Clan Tag")
    except Exception:
        pass


# -------------------------------------------------------------
# 7. Bot Client Initialization & Persistent Views Setup
# -------------------------------------------------------------
def warm_settings():
    load_voice_options()
    VOICE_STYLES.update({(g,m):style for g,m,style in sql("SELECT guild,member,style FROM voice_levels WHERE style!='Default'")})
    for gid, in sql("SELECT guild_id FROM guild_settings"):
        get_guild_settings(gid)


class CommunityBot(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True
        intents.members = True
        intents.guilds = True
        intents.voice_states = True
        intents.emojis_and_stickers = True
        super().__init__(
            command_prefix="!",
            intents=intents,
            help_command=None,
            tree_cls=GuildTree,
            allowed_mentions=discord.AllowedMentions.none(),
            max_messages=2500,
        )

    async def setup_hook(self):
        await asyncio.to_thread(warm_settings)
        self.add_view(ValueChangelogVoteView())
        self.add_view(PostActions())
        if not voice_rewards.is_running():
            voice_rewards.start()
        self.add_view(SignChangelogVoteView())
        self.add_view(ValueHubView())
        self.add_view(KnockView())
        self.add_view(AssistantHub())
        self.add_view(SquadLink())
        if not price_alerts.is_running():
            price_alerts.start()
        if not voice_sweep.is_running():
            voice_sweep.start()
        self.add_view(VoiceControlView())
        self.add_view(PollView())
        self.add_view(EventFollowView())
        if not background_scheduler.is_running():
            background_scheduler.start()

    async def close(self):
        global HTTP_SESSION
        for task in (voice_sweep,background_scheduler,price_alerts,voice_rewards):
            task.cancel()
        for pool in (WFL_WORKERS,REFRESH,POLL_UPDATE_TASKS,SIGN_VOTE_UPDATE_TASKS,VALUE_VOTE_UPDATE_TASKS):
            for task in list(pool.values()):
                task.cancel()

        if HTTP_SESSION and not HTTP_SESSION.closed:
            try:
                await HTTP_SESSION.close()
            except Exception:
                pass
            HTTP_SESSION = None
        await super().close()


bot = CommunityBot()


# -------------------------------------------------------------
# 8. Full Server Lockdown System (/closeall, /openall, /lockdown_ignore)
# -------------------------------------------------------------
def is_lockdown_active(guild_id: int) -> bool:
    with get_db() as conn:
        c = conn.cursor()
        c.execute("SELECT 1 FROM lockdown_role_snapshots WHERE guild_id = ? LIMIT 1", (guild_id,))
        if c.fetchone() is not None:
            return True
        c.execute("SELECT 1 FROM lockdown_snapshots WHERE guild_id = ? LIMIT 1", (guild_id,))
        return c.fetchone() is not None


def get_lockdown_whitelist(guild_id: int) -> Dict[int, str]:
    with get_db() as conn:
        c = conn.cursor()
        c.execute("SELECT target_id, target_type FROM lockdown_whitelist WHERE guild_id = ?", (guild_id,))
        return dict(c.fetchall())


@serialized
def toggle_lockdown_whitelist(guild_id: int, target_id: int, target_type: str) -> bool:
    with get_db() as conn:
        c = conn.cursor()
        c.execute(
            "SELECT 1 FROM lockdown_whitelist WHERE guild_id = ? AND target_id = ?",
            (guild_id, target_id),
        )
        exists = c.fetchone() is not None
        if exists:
            c.execute(
                "DELETE FROM lockdown_whitelist WHERE guild_id = ? AND target_id = ?",
                (guild_id, target_id),
            )
            conn.commit()
            return False
        else:
            c.execute(
                "INSERT INTO lockdown_whitelist (guild_id, target_id, target_type) VALUES (?, ?, ?)",
                (guild_id, target_id, target_type),
            )
            conn.commit()
            return True


def encode_perm_bool(val: Optional[bool]) -> int:
    if val is True:
        return 1
    if val is False:
        return 0
    return -1


def decode_perm_bool(code: int) -> Optional[bool]:
    if code == 1:
        return True
    if code == 0:
        return False
    return None


def is_staff_or_bot_role(guild: discord.Guild, role: discord.Role) -> bool:
    if role.managed or role.id in voice_staff_roles(guild.id):
        return True
    if guild.me and role in guild.me.roles:
        return True
    perms = role.permissions
    return (
        perms.administrator
        or perms.manage_messages
        or perms.manage_channels
        or perms.moderate_members
        or perms.kick_members
        or perms.ban_members
    )


def snapshot_role(row):
    with get_db() as db:
        db.execute("INSERT OR IGNORE INTO lockdown_role_snapshots VALUES(?,?,?,?,?,?,?)",row)


def get_all_lockable_channels(guild: discord.Guild) -> List[discord.abc.GuildChannel]:
    channels: List[discord.abc.GuildChannel] = []
    channels.extend(guild.text_channels)
    channels.extend(guild.voice_channels)
    channels.extend(guild.forums)
    channels.extend(guild.stage_channels)
    return channels


@bot.tree.command(name="closeall", description="Lock ALL open text, voice & forum channels while keeping read-only channels untouched")
@app_commands.describe(
    reason="Reason shown in locked channels (optional)",
    announce="Send a lock notice message into locked channels (default: True)",
    disconnect_voice="Disconnect non-staff members currently inside voice channels (default: True)",
)
@app_commands.default_permissions(administrator=True)
@app_commands.checks.has_permissions(administrator=True)
async def closeall_cmd(
    interaction: discord.Interaction,
    reason: str = "Temporary server lockdown by administration.",
    announce: bool = True,
    disconnect_voice: bool = True,
):
    if not interaction.guild:
        return
    guild = interaction.guild

    if guild.id in LOCKDOWN_IN_PROGRESS:
        return await interaction.response.send_message(
            "⏳ A lockdown operation is already running on this server. Please wait.",
            ephemeral=True,
        )


    LOCKDOWN_IN_PROGRESS.add(guild.id)
    try:
        await interaction.response.defer(ephemeral=True,thinking=True)
        require(not await asyncio.to_thread(is_lockdown_active,guild.id),"Run /openall before locking again.")
        await interaction.followup.send(
            "🔒 Scanning all text, voice, forum & stage channels and starting full lockdown...",
            ephemeral=True,
        )


        whitelist = await asyncio.to_thread(get_lockdown_whitelist,guild.id)
        everyone = guild.default_role
        all_channels = get_all_lockable_channels(guild)

        targets_to_lock: List[Tuple[discord.abc.GuildChannel, List[discord.Role]]] = []
        skipped_readonly = 0
        skipped_whitelisted = 0

        for ch in all_channels:
            if ch.id in whitelist or (ch.category_id and ch.category_id in whitelist):
                skipped_whitelisted += 1
                continue

            is_voice_type = isinstance(ch, (discord.VoiceChannel, discord.StageChannel))
            eff_everyone = ch.permissions_for(everyone)

            if is_voice_type:
                everyone_can_use = bool(eff_everyone.connect or eff_everyone.send_messages)
            else:
                everyone_can_use = bool(
                    eff_everyone.send_messages
                    or eff_everyone.send_messages_in_threads
                    or eff_everyone.create_public_threads
                )

            open_custom_roles: List[discord.Role] = []
            for target_obj, ow in ch.overwrites.items():
                if not isinstance(target_obj, discord.Role) or target_obj.is_default():
                    continue
                if is_staff_or_bot_role(guild, target_obj):
                    continue
                if (
                    ow.send_messages is True
                    or ow.send_messages_in_threads is True
                    or ow.create_public_threads is True
                    or (is_voice_type and ow.connect is True)
                ):
                    open_custom_roles.append(target_obj)

            if not everyone_can_use and not open_custom_roles:
                skipped_readonly += 1
                continue

            targets_to_lock.append((ch, open_custom_roles))

        if not targets_to_lock:
            return await interaction.edit_original_response(
                content=(
                    f"ℹ️ No open channels needed locking.\n"
                    f"• Read-only / already locked skipped: `{skipped_readonly}`\n"
                    f"• Whitelisted skipped: `{skipped_whitelisted}`"
                )
            )

        role_snapshot_rows = []
        locked_text_count = 0
        locked_voice_count = 0
        disconnected_users = 0
        failed_count = 0

        notice_embed = SizedEmbed(
            title="🔒 Channel Temporarily Locked",
            description=f"**Reason:** {reason.strip()}",
            color=0xE74C3C,
            timestamp=datetime.now(timezone.utc),
        )
        notice_embed.set_footer(text=guild.name, icon_url=guild.icon.url if guild.icon else None)

        for idx, (ch, open_roles) in enumerate(targets_to_lock, start=1):
            is_voice_type = isinstance(ch, (discord.VoiceChannel, discord.StageChannel))
            roles_to_modify = [everyone] + open_roles
            channel_locked_ok = False

            for role_obj in roles_to_modify:
                ow = ch.overwrites_for(role_obj)
                role_snapshot_rows.append(
                    (
                        guild.id,
                        ch.id,
                        role_obj.id,
                        encode_perm_bool(ow.send_messages),
                        encode_perm_bool(ow.send_messages_in_threads),
                        encode_perm_bool(ow.create_public_threads),
                        encode_perm_bool(ow.connect),
                    )
                )

                if role_obj.is_default():
                    ow.send_messages = False
                    ow.send_messages_in_threads = False
                    ow.create_public_threads = False
                    if is_voice_type:
                        ow.connect = False
                else:
                    if ow.send_messages is True:
                        ow.send_messages = False
                    if ow.send_messages_in_threads is True:
                        ow.send_messages_in_threads = False
                    if ow.create_public_threads is True:
                        ow.create_public_threads = False
                    if is_voice_type and ow.connect is True:
                        ow.connect = False

                await asyncio.to_thread(snapshot_role,role_snapshot_rows[-1])
                try:
                    await ch.set_permissions(
                        role_obj,
                        overwrite=ow,
                        reason=f"Full Lockdown by {interaction.user}: {reason[:70]}",
                    )
                    channel_locked_ok = True
                except Exception:
                    failed_count += 1

            if channel_locked_ok:
                if is_voice_type:
                    locked_voice_count += 1
                    if disconnect_voice:
                        for m in list(ch.members):
                            if m.bot:
                                continue
                            if (
                                m.guild_permissions.administrator
                                or m.guild_permissions.manage_channels
                                or m.guild_permissions.move_members
                            ):
                                continue
                            try:
                                await m.move_to(None, reason=f"Server lockdown by {interaction.user}")
                                disconnected_users += 1
                            except Exception:
                                pass
                else:
                    locked_text_count += 1

                if announce and isinstance(ch, (discord.TextChannel, discord.VoiceChannel)):
                    try:
                        if guild.me and ch.permissions_for(guild.me).send_messages:
                            await ch.send(embed=notice_embed)
                    except Exception:
                        pass

            await asyncio.sleep(0.35)
            if idx % 6 == 0 and idx < len(targets_to_lock):
                try:
                    await interaction.edit_original_response(
                        content=f"🔒 Locking all open channels... (**{idx}/{len(targets_to_lock)}**)"
                    )
                except Exception:
                    pass


        summary = SizedEmbed(
            title="🔒 Full Server Lockdown Complete",
            color=0xE74C3C,
            timestamp=datetime.now(timezone.utc),
        )
        summary.add_field(name="💬 Text / Forum Locked", value=f"`{locked_text_count}`", inline=True)
        summary.add_field(name="🔊 Voice / Stage Locked", value=f"`{locked_voice_count}`", inline=True)
        summary.add_field(name="🛡️ Read-Only Preserved", value=f"`{skipped_readonly}`", inline=True)
        if disconnected_users:
            summary.add_field(name="👢 Voice Disconnected", value=f"`{disconnected_users}`", inline=True)
        if skipped_whitelisted:
            summary.add_field(name="📋 Whitelisted Skipped", value=f"`{skipped_whitelisted}`", inline=True)
        if failed_count:
            summary.add_field(name="⚠️ Permission Errors", value=f"`{failed_count}`", inline=True)
        summary.add_field(name="📝 Reason", value=reason.strip(), inline=False)
        summary.set_footer(text="Run /openall when ready to restore exact permissions for all roles & channels.")
        await interaction.edit_original_response(content=None, embed=summary)
    finally:
        LOCKDOWN_IN_PROGRESS.discard(guild.id)


@bot.tree.command(name="openall", description="Restore all text & voice channels locked by /closeall")
@app_commands.describe(announce="Send an unlock notice into restored channels (default: True)")
@app_commands.default_permissions(administrator=True)
@app_commands.checks.has_permissions(administrator=True)
async def openall_cmd(interaction: discord.Interaction, announce: bool = True):
    if not interaction.guild:
        return
    guild = interaction.guild

    if guild.id in LOCKDOWN_IN_PROGRESS:
        return await interaction.response.send_message(
            "⏳ A lockdown operation is currently in progress. Please wait.",
            ephemeral=True,
        )

    LOCKDOWN_IN_PROGRESS.add(guild.id)
    try:
        await interaction.response.defer(ephemeral=True,thinking=True)
        def read_snapshot():
            with get_db() as conn:
                c = conn.cursor()
                c.execute(
                    """
                    SELECT channel_id, role_id, prev_send_messages, prev_send_in_threads, prev_create_threads, prev_connect
                    FROM lockdown_role_snapshots WHERE guild_id = ?
                    """,
                    (guild.id,),
                )
                role_rows = c.fetchall()

                c.execute(
                    """
                    SELECT channel_id, prev_send_messages, prev_send_in_threads, prev_create_threads
                    FROM lockdown_snapshots WHERE guild_id = ?
                    """,
                    (guild.id,),
                )
                legacy_rows = c.fetchall()
            return role_rows,legacy_rows
        role_rows,legacy_rows = await asyncio.to_thread(read_snapshot)
        if not role_rows and not legacy_rows:
            return await interaction.followup.send(
                "ℹ️ No active lockdown snapshot found for this server.",
                ephemeral=True,
            )

        by_channel: Dict[int, List[Tuple[int, int, int, int, int]]] = {}
        for ch_id, role_id, p_send, p_thr, p_cre, p_conn in role_rows:
            by_channel.setdefault(ch_id, []).append((role_id, p_send, p_thr, p_cre, p_conn))

        everyone_id = guild.default_role.id
        for ch_id, p_send, p_thr, p_cre in legacy_rows:
            if ch_id not in by_channel:
                by_channel[ch_id] = [(everyone_id, p_send, p_thr, p_cre, -1)]


        await interaction.followup.send(
            f"🔓 Restoring permissions for **{len(by_channel)}** channels from snapshot...",
            ephemeral=True,
        )


        restored_count = 0
        failed_channels = set()
        missing_count = 0

        unlock_embed = SizedEmbed(
            title="🔓 Channel Unlocked",
            description="Channel permissions have been restored by administration.",
            color=0x2ECC71,
            timestamp=datetime.now(timezone.utc),
        )
        unlock_embed.set_footer(text=guild.name, icon_url=guild.icon.url if guild.icon else None)

        channel_items = list(by_channel.items())
        for idx, (ch_id, role_entries) in enumerate(channel_items, start=1):
            ch = guild.get_channel(ch_id)
            if not isinstance(ch, (discord.TextChannel, discord.VoiceChannel, discord.ForumChannel, discord.StageChannel)):
                missing_count += 1
                continue

            ch_restored = False
            for role_id, prev_send, prev_threads, prev_create, prev_connect in role_entries:
                role_obj = guild.default_role if role_id == everyone_id else guild.get_role(role_id)
                if not role_obj:
                    continue

                ow = ch.overwrites_for(role_obj)
                ow.send_messages = decode_perm_bool(prev_send)
                ow.send_messages_in_threads = decode_perm_bool(prev_threads)
                ow.create_public_threads = decode_perm_bool(prev_create)
                ow.connect = decode_perm_bool(prev_connect)

                try:
                    if ow.is_empty():
                        await ch.set_permissions(role_obj, overwrite=None, reason=f"Lockdown lifted by {interaction.user}")
                    else:
                        await ch.set_permissions(role_obj, overwrite=ow, reason=f"Lockdown lifted by {interaction.user}")
                    ch_restored = True
                except Exception:
                    failed_channels.add(ch_id)
                    pass

            if ch_restored:
                restored_count += 1
                if announce and isinstance(ch, (discord.TextChannel, discord.VoiceChannel)):
                    try:
                        if guild.me and ch.permissions_for(guild.me).send_messages:
                            await ch.send(embed=unlock_embed)
                    except Exception:
                        pass
            else:
                missing_count += 1

            await asyncio.sleep(0.35)
            if idx % 6 == 0 and idx < len(channel_items):
                try:
                    await interaction.edit_original_response(
                        content=f"🔓 Restoring channels... (**{idx}/{len(channel_items)}**)"
                    )
                except Exception:
                    pass

        def purge_restored():
            with get_db() as conn:
                for channel_id in by_channel.keys()-failed_channels:
                    for table in ("lockdown_role_snapshots","lockdown_snapshots"):
                        conn.execute(f"DELETE FROM {table} WHERE guild_id=? AND channel_id=?",(guild.id,channel_id))
        await asyncio.to_thread(purge_restored)


        summary = SizedEmbed(
            title="🔓 Server Lockdown Lifted",
            description=f"Retry with /openall for {len(failed_channels)} failed channels.",
            color=0x2ECC71,
            timestamp=datetime.now(timezone.utc),
        )
        summary.add_field(name="🔓 Channels Restored", value=f"`{restored_count}`", inline=True)
        if missing_count:
            summary.add_field(name="⚠️ Skipped / Deleted", value=f"`{missing_count}`", inline=True)
        await interaction.edit_original_response(content=None, embed=summary)
    finally:
        LOCKDOWN_IN_PROGRESS.discard(guild.id)


@bot.tree.command(name="lockdown_ignore", description="Add or remove a text/voice channel or category from /closeall lockdown")
@app_commands.describe(
    channel="Text, Voice, Forum or Stage channel to ignore/unignore during /closeall",
    category="Entire category to ignore/unignore during /closeall",
)
@app_commands.default_permissions(administrator=True)
@app_commands.checks.has_permissions(administrator=True)
async def lockdown_ignore_cmd(
    interaction: discord.Interaction,
    channel: Optional[Union[discord.TextChannel, discord.VoiceChannel, discord.ForumChannel, discord.StageChannel]] = None,
    category: Optional[discord.CategoryChannel] = None,
):
    if not interaction.guild:
        return
    guild = interaction.guild
    actions = []

    if channel:
        added = await asyncio.to_thread(toggle_lockdown_whitelist,guild.id, channel.id, "channel")
        actions.append(f"{'✅ Added' if added else '🗑️ Removed'} channel {channel.mention}")
    if category:
        added = await asyncio.to_thread(toggle_lockdown_whitelist,guild.id, category.id, "category")
        actions.append(f"{'✅ Added' if added else '🗑️ Removed'} category **{category.name}**")

    wl = await asyncio.to_thread(get_lockdown_whitelist,guild.id)
    items_desc = []
    for tid, ttype in wl.items():
        if ttype == "category":
            cat = guild.get_channel(tid)
            items_desc.append(f"📁 **{cat.name if cat else tid}** (Category)")
        else:
            items_desc.append(f"💬/🔊 <#{tid}>")

    embed = SizedEmbed(
        title="📋 Lockdown Whitelist (Ignored by /closeall)",
        description="\n".join(items_desc) if items_desc else "*No channels or categories whitelisted yet.*",
        color=0x5865F2,
    )
    header = "\n".join(actions) if actions else "Pass a `channel` or `category` parameter to toggle it in this list."
    await interaction.response.send_message(content=header, embed=embed, ephemeral=True)


# -------------------------------------------------------------
# 9. Private Temporary Voice Channels 2.0 + Linked Squad LFG
# -------------------------------------------------------------
def get_user_voice_preset(user_id: int) -> Dict[str, Any]:
    with get_db() as conn:
        c = conn.cursor()
        c.execute(
            "SELECT custom_name, user_limit, default_locked, default_hidden FROM user_voice_presets WHERE user_id = ?",
            (user_id,),
        )
        row = c.fetchone()
    if not row:
        return {
            "custom_name": None,
            "user_limit": 0,
            "default_locked": False,
            "default_hidden": False,
        }
    return {
        "custom_name": row[0],
        "user_limit": row[1] or 0,
        "default_locked": bool(row[2]),
        "default_hidden": bool(row[3]),
    }


def load_temp_voices_from_db():
    TEMP_VOICE_CACHE.clear()
    with get_db() as conn:
        c = conn.cursor()
        c.execute(
            """
            SELECT channel_id, guild_id, owner_id, control_message_id,
                   created_at, last_active_at, last_renamed_at, is_locked, is_hidden, warned_inactive
            FROM temp_voices
            """
        )
        for row in c.fetchall():
            TEMP_VOICE_CACHE[row[0]] = {
                "channel_id": row[0],
                "guild_id": row[1],
                "owner_id": row[2],
                "control_message_id": row[3] or 0,
                "created_at": row[4] or int(time.time()),
                "last_active_at": row[5] or int(time.time()),
                "last_renamed_at": row[6] or 0,
                "is_locked": bool(row[7]),
                "is_hidden": bool(row[8]),
                "warned_inactive": bool(row[9]),
            }


async def update_voice_channel_status_text(vc: discord.VoiceChannel, status_text: Optional[str]):
    try:
        if hasattr(vc, "edit"):
            await vc.edit(status=status_text[:500] if status_text else None)
    except Exception:
        pass


def build_lfg_embed(
    vc: discord.VoiceChannel,
    owner_id: int,
    game_mode: str,
    modifiers: str,
    note: str = "",
    is_locked: bool = False,
) -> discord.Embed:
    mode_color = 0x5865F2
    for m_name, _m_em, m_col in LFG_GAME_MODES:
        if m_name.lower() == game_mode.lower():
            mode_color = m_col
            break

    humans = [m for m in vc.members if not m.bot]
    cur_count = len(humans)
    max_slots = TEMP_VOICE_CACHE.get(vc.id,{}).get("cfg",{}).get("limit",vc.user_limit)

    slots = f"{cur_count}/{max_slots or '∞'}"
    status = "Full" if max_slots and cur_count>=max_slots else "By request" if is_locked else "Open"
    bar = ""
    if 0 < max_slots <= 10:
        filled = min(cur_count, max_slots)
        bar = "   "+"▰"*filled+"▱"*(max_slots-filled)
    parts = [f"{vc.mention}  ·  <@{owner_id}>",f"**{slots}**   {status}{bar}"]
    if modifiers and modifiers != "No Modifiers":
        parts.append(modifiers)
    if note:
        parts.append(discord.utils.escape_markdown(note))
    embed = SizedEmbed(title=game_mode,description="\n".join(parts),color=mode_color)
    return embed


def build_lfg_join_view(guild_id: int, vc_id: int) -> discord.ui.View:
    view = discord.ui.View()
    view.add_item(
        discord.ui.Button(
            style=discord.ButtonStyle.link,
            label="Join Voice Squad",
            emoji="🔊",
            url=f"https://discord.com/channels/{guild_id}/{vc_id}",
        )
    )
    return view


async def refresh_lfg_posts_for_voice(vc: discord.VoiceChannel):
    room = TEMP_VOICE_CACHE.get(vc.id)
    def get_posts_db():
        with get_db() as conn:
            c = conn.cursor()
            c.execute(
                "SELECT message_id, channel_id, owner_id, game_mode, modifiers, note FROM lfg_posts WHERE voice_channel_id = ?",
                (vc.id,),
            )
            rows = c.fetchall()
        return rows
    rows = await asyncio.to_thread(get_posts_db)


    if not rows:
        return

    if (not room or room.get("is_hidden") or not pref(vc.guild.id,"squads")
            or (room.get("is_locked") and not pref(vc.guild.id,"knock"))):
        await delete_lfg_posts_for_voice(vc.guild, vc.id)
        return
    owner_id = room["owner_id"] if room else rows[0][2]
    is_locked = room.get("is_locked", False) if room else False
    g_mode = rows[0][3]
    mods = rows[0][4]
    humans_cnt = len([m for m in vc.members if not m.bot])
    slots_txt = f"{humans_cnt}/{vc.user_limit}" if vc.user_limit > 0 else f"{humans_cnt} in squad"
    mod_suffix = f" • {mods}" if mods and mods != "No Modifiers" else ""
    if not (room or {}).get("cfg",{}).get("status"):
        await update_voice_channel_status_text(vc, f"🎮 {g_mode} [{slots_txt}]{mod_suffix}")

    for msg_id, ch_id, _row_owner, g_mode, mods, note in rows:
        target_ch = vc.guild.get_channel(ch_id)
        if not isinstance(target_ch, discord.TextChannel):
            continue
        try:
            msg = await target_ch.fetch_message(msg_id)
            embed = build_lfg_embed(
                vc=vc,
                owner_id=owner_id,
                game_mode=g_mode,
                modifiers=mods,
                note=note or "",
                is_locked=is_locked,
            )
            await msg.edit(embed=embed, view=SquadLink(is_locked, bool(vc.user_limit and humans_cnt>=vc.user_limit)))
        except discord.NotFound:
            def remove_post_db(msg_id=msg_id):
                with get_db() as conn:
                    conn.execute("DELETE FROM lfg_posts WHERE message_id = ?", (msg_id,))
                    conn.commit()
            await asyncio.to_thread(remove_post_db)


        except Exception:
            pass


async def delete_lfg_posts_for_voice(guild: discord.Guild, vc_id: int):
    def remove_posts_db():
        with get_db() as conn:
            c = conn.cursor()
            c.execute("SELECT message_id, channel_id FROM lfg_posts WHERE voice_channel_id = ?", (vc_id,))
            rows = c.fetchall()
            c.execute("DELETE FROM lfg_posts WHERE voice_channel_id = ?", (vc_id,))
            conn.commit()
        return rows
    rows = await asyncio.to_thread(remove_posts_db)


    for msg_id, ch_id in rows:
        target_ch = guild.get_channel(ch_id)
        if isinstance(target_ch, discord.TextChannel):
            try:
                msg = await target_ch.fetch_message(msg_id)
                await msg.delete()
            except Exception:
                pass


class LfgNoteModal(SafeModal, title="Squad LFG Note"):
    note_input = discord.ui.TextInput(
        label="Requirements or Goal (Optional)",
        style=discord.TextStyle.short,
        required=False,
        max_length=120,
        placeholder="e.g. Need wave 100+, bring farm & DPS!",
    )

    def __init__(self, builder_view: "LfgBuilderView"):
        super().__init__()
        self.builder_view = builder_view

    async def on_submit(self, interaction: discord.Interaction):
        await self.builder_view.publish_lfg(interaction, note=self.note_input.value.strip())


class LfgBuilderView(SafeView):
    def __init__(self, vc: discord.VoiceChannel, room: Dict[str, Any], lfg_channels: List[discord.TextChannel]):
        super().__init__(timeout=180)
        self.vc = vc
        self.room = room
        self.lfg_channels = lfg_channels
        modes = pref(vc.guild.id,"modes")
        self.selected_mode = "Nightmare" if "Nightmare" in modes else modes[0]
        self.seats = None
        self.selected_modifiers: List[str] = ["No Modifiers"]
        self.selected_target = str(lfg_channels[0].id)

        mode_options = [
            discord.SelectOption(
                label=m_name,
                value=m_name,
                default=(m_name == self.selected_mode),
            )
            for m_name in modes
        ]
        mode_select = discord.ui.Select(
            placeholder="Game mode",
            options=mode_options,
            row=0,
        )
        mode_select.callback = self.on_mode_select
        self.add_item(mode_select)

        mod_options = [
            discord.SelectOption(
                label=mod_name,
                value=mod_name,
                emoji=mod_em,
                default=(mod_name == "No Modifiers"),
            )
            for mod_name, mod_em in LFG_MODIFIERS
        ]
        mod_select = discord.ui.Select(
            placeholder="Modifiers",
            options=mod_options,
            min_values=1,
            max_values=len(mod_options),
            row=1,
        )
        mod_select.callback = self.on_mod_select
        self.add_item(mod_select)

        if len(lfg_channels) >= 2:
            ch_options = [
                discord.SelectOption(
                    label=f"#{lfg_channels[0].name[:99]}",
                    value=str(lfg_channels[0].id),
                    emoji="1️⃣",
                    default=True,
                ),
                discord.SelectOption(
                    label=f"#{lfg_channels[1].name[:99]}",
                    value=str(lfg_channels[1].id),
                    emoji="2️⃣",
                ),
                discord.SelectOption(
                    label="Both LFG Channels",
                    value="both",
                    emoji="📢",
                ),
            ]
            ch_select = discord.ui.Select(
                placeholder="Post in",
                options=ch_options,
                row=2,
            )
            ch_select.callback = self.on_channel_select
            self.add_item(ch_select)

        limits = discord.ui.Select(placeholder="Room size · keep current by default",row=3,
            options=[discord.SelectOption(label=f"{n} players",value=str(n))
                     for n in sorted({2,3,4,5,6,8,pref(vc.guild.id,"size")})])
        async def set_seats(i):
            self.seats = limits.values[0]
            await i.response.defer()
        limits.callback = set_seats
        self.add_item(limits)

        pub_btn = discord.ui.Button(
            style=discord.ButtonStyle.success,
            label="Post squad",
            row=4,
        )
        pub_btn.callback = self.on_publish_click
        self.add_item(pub_btn)

        note_btn = discord.ui.Button(
            style=discord.ButtonStyle.secondary,
            label="Add requirements & post",
            row=4,
        )
        note_btn.callback = self.on_note_click
        self.add_item(note_btn)

    async def on_mode_select(self, interaction: discord.Interaction):
        self.selected_mode = interaction.data["values"][0]
        await interaction.response.defer()

    async def on_mod_select(self, interaction: discord.Interaction):
        vals = interaction.data["values"]
        if len(vals) > 1 and "No Modifiers" in vals:
            vals = [v for v in vals if v != "No Modifiers"]
        self.selected_modifiers = vals
        await interaction.response.defer()

    async def on_channel_select(self, interaction: discord.Interaction):
        self.selected_target = interaction.data["values"][0]
        await interaction.response.defer()

    async def on_publish_click(self, interaction: discord.Interaction):
        await self.publish_lfg(interaction, note="")

    async def on_note_click(self, interaction: discord.Interaction):
        await interaction.response.send_modal(LfgNoteModal(self))

    async def publish_lfg(self, interaction: discord.Interaction, note: str = ""):
        now = time.time()
        last_lfg = LFG_POST_COOLDOWNS.get(interaction.user.id, 0.0)
        if now - last_lfg < LFG_COOLDOWN_SECONDS:
            left = LFG_COOLDOWN_SECONDS - (now - last_lfg)
            return await interaction.response.send_message(
                f"⏳ Anti-spam cooldown: please wait **{left:.0f}s** before reposting your squad.",
                ephemeral=True,
            )

        if self.vc.id not in TEMP_VOICE_CACHE:
            return await interaction.response.send_message("❌ This voice room is no longer active.", ephemeral=True)

        enabled(self.vc.guild.id,"squads")
        require(self.selected_mode in pref(self.vc.guild.id,"modes"),"Reopen Find squad.")
        mods_text = ", ".join(self.selected_modifiers) if self.selected_modifiers else "No Modifiers"

        if self.selected_target == "both":
            target_channels = self.lfg_channels
        else:
            target_channels = [ch for ch in self.lfg_channels if str(ch.id) == self.selected_target] or [self.lfg_channels[0]]

        await interaction.response.defer(ephemeral=True,thinking=True)
        async with vc_lock(self.vc.id):
            require(time.time()-LFG_POST_COOLDOWNS.get(interaction.user.id,0)>=LFG_COOLDOWN_SECONDS,
                    "Your squad was just posted.")
            vc, room = room_for(interaction,self.vc.id)
            authorize(interaction,vc,room,"Find Squad")
            require(not room["cfg"]["hidden"],"Show your room before recruiting.")
            require(not room["cfg"]["locked"] or pref(vc.guild.id,"knock"),"Unlock your room first.")
            settings = get_guild_settings(vc.guild.id)
            require(all(ch.id in [settings.get(f"lfg_channel_{n}_id") for n in (1,2)] for ch in target_channels),
                    "Posting channels changed. Reopen Find squad.")
            if self.seats is not None:
                require(int(self.seats)>=len(vc.voice_states),"Choose enough seats for everyone in this room.")
                await change(interaction,vc,room,"Limit",self.seats)
                queue_refresh(vc.id)
            self.room = room
            self.vc = vc
            await self.send_posts(interaction, note, mods_text, target_channels)

    async def send_posts(self,interaction,note,mods_text,target_channels):
        await delete_lfg_posts_for_voice(self.vc.guild, self.vc.id)

        embed = build_lfg_embed(
            vc=self.vc,
            owner_id=self.room["owner_id"],
            game_mode=self.selected_mode,
            modifiers=mods_text,
            note=note,
            is_locked=self.room.get("is_locked", False),
        )
        limit = self.room["cfg"]["limit"]
        view = SquadLink(self.room["cfg"]["locked"],bool(limit and len(self.vc.voice_states)>=limit))

        posted_links: List[str] = []
        now_ts = int(time.time())
        for ch in target_channels:
            try:
                sent = await ch.send(embed=embed, view=view)
                await asyncio.to_thread(sql,
                    """
                    INSERT OR REPLACE INTO lfg_posts (
                        message_id, channel_id, guild_id, voice_channel_id,
                        owner_id, game_mode, modifiers, note, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        sent.id,
                        ch.id,
                        self.vc.guild.id,
                        self.vc.id,
                        self.room["owner_id"],
                        self.selected_mode,
                        mods_text,
                        note,
                        now_ts,
                    ),
                )
                posted_links.append(f"{ch.mention} ([Jump]({sent.jump_url}))")
            except Exception:
                pass


        if not posted_links:
            return await interaction.followup.send(
                "❌ Failed to post LFG card (check bot permissions in the LFG channel).",
                ephemeral=True,
            )

        LFG_POST_COOLDOWNS[interaction.user.id] = int(time.time())
        humans_cnt = len([m for m in self.vc.members if not m.bot])
        slots_txt = f"{humans_cnt}/{self.vc.user_limit}" if self.vc.user_limit > 0 else f"{humans_cnt} in squad"
        mod_suffix = f" • {mods_text}" if mods_text != "No Modifiers" else ""
        if not self.room.get("cfg",{}).get("status"):
            await update_voice_channel_status_text(self.vc, f"🎮 {self.selected_mode} [{slots_txt}]{mod_suffix}")

        await interaction.followup.send(f"Squad posted in {', '.join(posted_links)}.", ephemeral=True)


async def get_or_create_watch_together_invite(vc: discord.VoiceChannel, user: discord.abc.User) -> str:
    try:
        for inv in await vc.invites():
            if inv.target_application and inv.target_application.id == YOUTUBE_ACTIVITY_ID:
                return inv.url
    except Exception:
        pass

    try:
        invite = await vc.create_invite(
            max_age=3600,
            unique=False,
            target_type=discord.InviteTarget.embedded_application,
            target_application_id=YOUTUBE_ACTIVITY_ID,
            reason=f"Watch Together launched by {user}",
        )
        return invite.url
    except discord.HTTPException as e:
        if e.code != 30016:
            raise

    raise RuntimeError("SERVER_INVITE_CAP_REACHED")


import unicodedata
from functools import partial
from copy import deepcopy

STAFF_ROLES = {int(x) for x in os.getenv("VC_STAFF_ROLE_IDS", "").split(",") if x.strip().isdecimal()}
STAFF_CHANNEL = int(os.getenv("VC_STAFF_CHANNEL_ID") or 0)
BASE_WORDS = ("nigger", "faggot", "хуй", "пизд", "ебан", "бля", "сука")
VOICE_OPTIONS = {}


def word_key(text):
    text = unicodedata.normalize("NFKC", text).casefold().replace("ё", "е")
    return re.sub(r"[\s_*~|\x60\\]+", "", text)


def parse_voice_words(text):
    return list(dict.fromkeys(key for entry in re.split(r"[\n,;]+", text) if (key := word_key(entry))))


ENV_WORDS = parse_voice_words(os.getenv("VC_BLOCKED_WORDS", ""))


def voice_staff_roles(gid):
    return VOICE_OPTIONS.get(gid, {}).get("roles", STAFF_ROLES)


def voice_alert_channel(gid):
    options = VOICE_OPTIONS.get(gid, {})
    if "channel" in options:
        return options["channel"]
    return STAFF_CHANNEL or get_guild_settings(gid).get("antiscam_log_channel_id")


def voice_words(gid):
    return VOICE_OPTIONS.get(gid, {}).get("words", ENV_WORDS)


def load_voice_options():
    rows = sql("SELECT key, data FROM vc_state WHERE key GLOB 'admin:*'")
    VOICE_OPTIONS.clear()
    VOICE_OPTIONS.update({int(k.split(":")[1]): json.loads(data) for k, data in rows})


def write_voice_option(gid, field, value):
    with get_db() as db:
        db.execute("BEGIN IMMEDIATE")
        key = f"admin:{gid}"
        options = kv(db, key, {})
        options[field] = value
        put(db, key, options)
    return options


async def save_voice_option(gid, field, value):
    async with vc_lock(("admin", gid)):
        if field == "roles":
            require(gid not in value and len(value) <= 25, "Select up to 25 staff roles, excluding @everyone.")
            require(gid not in LOCKDOWN_IN_PROGRESS and not await asyncio.to_thread(is_lockdown_active, gid),
                    "Change roles after the server lockdown ends.")
        options = await asyncio.to_thread(write_voice_option, gid, field, value)
        VOICE_OPTIONS[gid] = options
        if field == "roles":
            for cid, room in list(TEMP_VOICE_CACHE.items()):
                if room["guild_id"] == gid:
                    RESTORED.discard(cid)


GRACE = 75
MEDIA = {
    "Soundboard": "use_soundboard",
    "External sounds": "use_external_sounds",
    "Stream / Video": "stream",
    "Activities": "use_embedded_activities",
    "Chat": "send_messages",
}
REGIONS = [
    "Auto",
    "Rotterdam",
    "US East",
    "US Central",
    "US West",
    "US South",
    "Singapore",
    "Sydney",
    "Brazil",
    "Hong Kong",
    "India",
    "Japan",
    "South Africa",
]
BASE = dict(
    name="",
    status="",
    limit=0,
    locked=False,
    hidden=False,
    bitrate=64000,
    slow=0,
    region=None,
    **{k: True for k in MEDIA.values()},
)
LOCKS = weakref.WeakValueDictionary()
COOLDOWN, REFRESH = {}, {}
GATES = asyncio.Semaphore(3)
RESTORED = set()


def vc_lock(key):
    return LOCKS.setdefault(key, asyncio.Lock())


class RoomError(Exception):
    pass


def require(ok, msg="Only the room owner can do this."):
    if not ok:
        raise RoomError(msg)


def clean_voice(text, limit=100, optional=False, *, gid=None):
    s = unicodedata.normalize("NFKC", text)
    require(
        not any(
            unicodedata.category(c).startswith("C")
            or c in "\u2800\u3164\uffa0\u034f"
            or 0xFE00 <= ord(c) <= 0xFE0F
            for c in text + s
        ),
        "Invisible characters are not allowed.",
    )
    s = s.strip()
    flat = word_key(s)
    require(
        (optional or s)
        and len(s) <= limit
        and not re.search(r"@(?:here|everyone)|discord(?:app)?(?:\.gg|\.com/invite|\.me|\.io|\.invite)", flat)
        and not any(w in flat for w in BASE_WORDS)
        and not any(w in flat for w in voice_words(gid)),
        "Invalid name or status. Remove links, mentions or blocked words.",
    )
    return s


def cooldown(key, seconds, now=None):
    now = time.time() if now is None else now
    until = COOLDOWN.get(key, 0)
    require(now >= until, f"Try again <t:{math.ceil(until)}:R>.")
    COOLDOWN[key] = now + seconds


def rename_window(r, now):
    recent = sorted(t for t in r["renames"] if t > now - 600)
    return math.ceil(recent[-2] + 600) if len(recent) >= 2 else 0


def staff(m):
    return (
        m.id in (BOT_OWNER_ID, m.guild.owner_id)
        or m.guild_permissions.administrator
        or any(role.id != m.guild.id and role.id in voice_staff_roles(m.guild.id) for role in m.roles)
    )


def record(r, text):
    r["log"] = (r["log"] + [[int(time.time()), text[:200]]])[-60:]


def kv(c, key, default=None):
    row = c.execute("SELECT data FROM vc_state WHERE key=?", (key,)).fetchone()
    return json.loads(row[0]) if row else default


def put(c, key, value):
    c.execute("INSERT OR REPLACE INTO vc_state VALUES (?,?)", (key, json.dumps(value, ensure_ascii=False)))


def profile(gid, uid):
    with get_db() as c:
        p = kv(c, f"profile:{gid}:{uid}")
    if p is None:
        old = get_user_voice_preset(uid)
        cfg = dict(
            BASE,
            name=old["custom_name"] or "",
            limit=max(0, min(99, old["user_limit"])),
            locked=old["default_locked"],
            hidden=old["default_hidden"],
        )
        p = dict(settings=cfg, trusted=[], blocked=[], slots={})
    return p


def persist(r, p=None):
    with get_db() as c:
        c.execute("BEGIN IMMEDIATE")
        put(c, f"room:{r['channel_id']}", r)
        c.execute(
            """INSERT OR REPLACE INTO temp_voices(channel_id,guild_id,owner_id,control_message_id,
            created_at,last_active_at,last_renamed_at,is_locked,is_hidden,warned_inactive)
            VALUES (:channel_id,:guild_id,:owner_id,:control_message_id,:created_at,:last_active_at,
            :last_renamed_at,:is_locked,:is_hidden,0)""",
            r,
        )
        if p is not None:
            put(c, f"profile:{r['guild_id']}:{r['owner_id']}", p)


async def save_room(r, p=None):
    r["is_locked"], r["is_hidden"] = r["cfg"]["locked"], r["cfg"]["hidden"]
    await asyncio.to_thread(persist, r, p)
    TEMP_VOICE_CACHE[r["channel_id"]] = r


def hydrate(r, cfg):
    r.update(
        cfg=cfg,
        co=[],
        permit=[],
        bans=[],
        muted=[],
        log=[],
        requests={},
        absent=0,
        renames=[r["last_renamed_at"]] if r.get("last_renamed_at") else [],
        alert=0,
    )


def load_rooms():
    load_temp_voices_from_db()
    with get_db() as c:
        for cid, r in TEMP_VOICE_CACHE.items():
            r.update(kv(c, f"room:{cid}", {}))


load_rooms()


def forget(cid):
    with get_db() as c:
        c.execute("DELETE FROM temp_voices WHERE channel_id=?", (cid,))
        c.execute("DELETE FROM vc_state WHERE key=?", (f"room:{cid}",))


async def retire(g, cid, channel=None):
    if channel:
        try:
            await channel.delete(reason="Temporary voice closed")
        except discord.NotFound:
            pass
    await asyncio.to_thread(forget, cid)
    ended = TEMP_VOICE_CACHE.pop(cid, None)
    if ended and ended.get("tracked_host"):
        host = ended["tracked_host"]
        await track_usage(g.id,host,"closed")
        await track_usage(g.id,host,"duration",max(0,int(time.time())-ended["created_at"]))
        if ended.get("had_guest"):
            await track_usage(g.id,host,"social")
            if "first_guest_delay" in ended and activity(g.id,"wait_stats"):
                await track_usage(g.id,host,"guest_samples")
                await track_usage(g.id,host,"guest_seconds",ended["first_guest_delay"])
    RESTORED.discard(cid)
    await delete_lfg_posts_for_voice(g, cid)


def policy(gid, uid, value=None, now=None):
    key = f"policy:{gid}:{uid}"
    now = time.time() if now is None else now
    with get_db() as c:
        c.execute("BEGIN IMMEDIATE")
        if value is not None:
            put(c, key, value)
        data = kv(c, key)
        if data and (not data["until"] or data["until"] > now):
            return data
        if data is not None:
            c.execute("DELETE FROM vc_state WHERE key=?", (key,))


def access(g, r, p):
    cfg = r["cfg"]
    everyone = discord.PermissionOverwrite(connect=not cfg["locked"], view_channel=not cfg["hidden"])
    for flag in MEDIA.values():
        setattr(everyone, flag, None if cfg[flag] else False)
    out = {g.default_role: everyone}
    allow = discord.PermissionOverwrite(view_channel=True, connect=True)
    for rid in voice_staff_roles(g.id):
        role = g.get_role(rid)
        if role and role != g.default_role:
            out[role] = allow
    denied = set(p["blocked"] + r["bans"])
    allowed = set((p["trusted"] if pref(g.id,"friends") else []) + r["co"] + r["permit"])
    for uid in denied | allowed | set(r["muted"]) | {r["owner_id"], BOT_OWNER_ID, g.owner_id}:
        if not uid:
            continue
        m = g.get_member(uid)
        ow = discord.PermissionOverwrite()
        if uid in (r["owner_id"], BOT_OWNER_ID, g.owner_id) or (m and staff(m)):
            ow.view_channel = ow.connect = True
        else:
            if uid in denied:
                ow.connect = ow.view_channel = False
            elif uid in allowed:
                ow.connect = ow.view_channel = True
            if uid in r["muted"]:
                ow.speak = False
        out[m or discord.Object(id=uid, type=discord.Member)] = ow
    out[g.me] = discord.PermissionOverwrite(
        view_channel=True, connect=True, send_messages=True, read_message_history=True, embed_links=True
    )
    require(len(out) <= 100, "Room permission limit reached. Remove some entries.")
    return out


def here(member, cid):
    return bool(member.voice and member.voice.channel and member.voice.channel.id == cid)


def next_owner(r, ids, now):
    if r["owner_id"] in ids:
        r["absent"] = 0
    elif not r["absent"]:
        r["absent"] = now
    if not r["absent"] or now < r["absent"] + room_grace(r):
        return None
    if not pref(r.get("guild_id"),"handoff"):
        return 0
    fallback = next((uid for uid in r.get("arrival_order",[]) if uid in ids),0) if pref(r.get("guild_id"),"fallback_host") else 0
    return next((uid for uid in r["co"] if uid in ids), fallback)


def panel(r, vc):
    cfg = r["cfg"]
    count = sum(not m.bot for m in vc.members)
    state = "Hidden" if cfg["hidden"] else "Visible"
    access_label = "Locked" if cfg["locked"] else "Open"
    members = f"{count} / {cfg['limit'] or '∞'}"
    text = f"Host · <@{r['owner_id']}>"
    if r["co"]:
        text += "   •   Helpers " + ", ".join(f"<@{u}>" for u in r["co"])
    if cfg["status"]:
        text += "\n" + discord.utils.escape_markdown(cfg["status"])
    if r["absent"]:
        until = r["absent"] + room_grace(r)
        text += f"\nOwner away • Claim opens <t:{until}:R>" if time.time() < until else "\nOwner away • Claim available"
    e = SizedEmbed(title=cfg["name"], description=text,
                   color=0xE2A44A if cfg["locked"] or cfg["hidden"] else 0x37BD97)
    if activity(r["guild_id"],"levels") and activity(r["guild_id"],"styles"):
        style=VOICE_STYLES.get((r["guild_id"],r["owner_id"]))
        if style in ROOM_COLOURS and style!="Default":
            e.colour=ROOM_COLOURS[style]
    e.add_field(name="Members", value=members)
    e.add_field(name="Access", value=f"{access_label} · {state}")
    e.set_footer(text="More for setup  ·  /vc for private controls")
    return e


async def refresh(vc, r):
    kwargs = dict(embed=panel(r, vc), view=VoiceControlView(vc.id, r))
    if r["control_message_id"]:
        try:
            await vc.get_partial_message(r["control_message_id"]).edit(**kwargs)
            kwargs["view"].stop()  # global persistent view routes by interaction.channel_id
            return
        except discord.NotFound:
            pass
    msg = await vc.send(**kwargs)
    kwargs["view"].stop()
    r["control_message_id"] = msg.id
    await save_room(r)


def queue_refresh(cid):
    if cid in REFRESH:
        return

    async def later():
        try:
            await asyncio.sleep(2)
            async with vc_lock(cid):
                vc = bot.get_channel(cid)
                r = TEMP_VOICE_CACHE.get(cid)
                if vc and r and "cfg" in r:
                    await refresh(vc, r)
                    await refresh_lfg_posts_for_voice(vc)
        except Exception as exc:
            RESTORED.discard(cid)
            report("voice refresh", exc)
        finally:
            REFRESH.pop(cid, None)

    REFRESH[cid] = asyncio.create_task(later())


async def handle_join_to_create(member, trigger):
    g, uid = member.guild, member.id
    try:
        cooldown(("hop", g.id, uid), 6)
        async with vc_lock(("user", g.id, uid)):
            require(here(member, trigger.id))
            for cid, r in list(TEMP_VOICE_CACHE.items()):
                if r["guild_id"] == g.id and r["owner_id"] == uid and g.get_channel(cid):
                    require(here(member, trigger.id))
                    await member.move_to(g.get_channel(cid))
                    return
            cooldown(("create", g.id, uid), 30)
            require(not GATES.locked())
            async with GATES:
                require(not await asyncio.to_thread(policy, g.id, 0))
                require(not await asyncio.to_thread(policy, g.id, uid))
                require(g.id not in LOCKDOWN_IN_PROGRESS and not await asyncio.to_thread(is_lockdown_active, g.id))
                p = await asyncio.to_thread(profile, g.id, uid)
                cfg = p["settings"].copy()
                if not pref(g.id,"ghost"):
                    cfg["hidden"] = False
                try:
                    cfg["name"] = clean_voice(cfg["name"] or f"🔊 {member.display_name}'s Room", gid=g.id)
                except RoomError:
                    cfg["name"] = "Voice Room"
                try:
                    cfg["status"] = clean_voice(cfg["status"], 500, True, gid=g.id)
                except RoomError:
                    cfg["status"] = ""
                cfg["bitrate"] = min(cfg["bitrate"], int(g.bitrate_limit))
                now = int(time.time())
                r = dict(
                    owner_id=uid,
                    guild_id=g.id,
                    control_message_id=0,
                    created_at=now,
                    last_active_at=now,
                    last_renamed_at=0,
                )
                hydrate(r, cfg)
                require(here(member, trigger.id))
                async with vc_lock(("guild-create", g.id)):
                    await asyncio.sleep(max(0, COOLDOWN.get(("guild-create", g.id), 0) - time.time()))
                    COOLDOWN[("guild-create", g.id)] = time.time() + 0.6
                require(here(member, trigger.id))
                require(not await asyncio.to_thread(policy, g.id, 0))
                require(not await asyncio.to_thread(policy, g.id, uid))
                vc = await g.create_voice_channel(
                    name=cfg["name"],
                    category=trigger.category,
                    user_limit=cfg["limit"],
                    bitrate=cfg["bitrate"],
                    rtc_region=cfg["region"],
                    overwrites=access(g, r, p),
                    reason=f"JTC {uid}",
                )
                async with vc_lock(vc.id):
                    r["channel_id"] = vc.id
                    record(r, f"Created by <@{uid}>")
                    try:
                        await save_room(r)
                        require(here(member, trigger.id))
                        await member.move_to(vc)
                    except Exception:
                        await retire(g, vc.id, vc)
                        raise
                    if pref(g.id,"metrics") and uid != BOT_OWNER_ID:
                        r["tracked_host"] = uid
                        await save_room(r)
                    await track_usage(g.id, uid, "created")
                    if cfg["slow"]:
                        await vc.edit(slowmode_delay=cfg["slow"])
                    if cfg["status"]:
                        await update_voice_channel_status_text(vc, cfg["status"])
                    await refresh(vc, r)
                    RESTORED.add(vc.id)
    except RoomError:
        return


async def transfer(vc, r, uid):
    require(uid in vc.voice_states and uid != r["owner_id"], "Choose another current participant.")
    async with vc_lock(("user", vc.guild.id, uid)):
        require(
            not any(x["owner_id"] == uid and x["guild_id"] == vc.guild.id for x in TEMP_VOICE_CACHE.values()),
            "Already owns another room.",
        )
        p = await asyncio.to_thread(profile, vc.guild.id, uid)
        r.update(owner_id=uid, co=[], permit=[], bans=[], muted=[], requests={}, absent=0)
        record(r, f"Owner → <@{uid}>")
        require(uid in vc.voice_states, "Member left.")
        await vc.edit(overwrites=access(vc.guild, r, p))
        await save_room(r)
        for m in vc.members:
            if m.id in p["blocked"] and not staff(m):
                await m.move_to(None)


async def reconcile(g, cid, event=None, guest=False):
    async with vc_lock(cid):
        if g.unavailable or cid not in TEMP_VOICE_CACHE:
            return
        vc = g.get_channel(cid)
        if vc is None:
            try:
                vc = await g.fetch_channel(cid)
            except discord.NotFound:
                await retire(g, cid)
                return
        if not isinstance(vc, discord.VoiceChannel):
            return
        r = deepcopy(TEMP_VOICE_CACHE[cid])
        now = int(time.time())
        restore = cid not in RESTORED
        if "cfg" not in r:
            hydrate(
                r,
                dict(
                    BASE,
                    name=vc.name,
                    limit=vc.user_limit,
                    bitrate=vc.bitrate,
                    locked=r["is_locked"],
                    hidden=r["is_hidden"],
                    region=vc.rtc_region,
                ),
            )
            for obj, ow in vc.overwrites.items():
                if not isinstance(obj, discord.Role) and obj.id not in (g.me.id, r["owner_id"]):
                    if ow.connect is False:
                        r["bans"].append(obj.id)
                    elif ow.connect:
                        r["permit"].append(obj.id)
        ids = {uid for uid in vc.voice_states if not getattr(g.get_member(uid), "bot", False)}
        old = r["absent"]
        busy = {
            x["owner_id"] for x in TEMP_VOICE_CACHE.values() if x["guild_id"] == g.id and x["channel_id"] != cid
        }
        order = [uid for uid in r.get("arrival_order",[]) if uid in ids]
        r["arrival_order"] = order + [uid for uid in vc.voice_states if uid in ids and uid not in order]
        successor = next_owner(r, ids - busy, now)
        if not ids and (
            successor is not None or (restore and not event and not old and now - r["created_at"] > room_grace(r))
        ):
            await retire(g, cid, vc)
            return
        if guest and pref(g.id,"metrics"):
            if not r.get("had_guest") and activity(g.id,"wait_stats"):
                r["first_guest_delay"]=max(0,now-r["created_at"])
            r["had_guest"] = True
        if event:
            record(r, event)
            r["last_active_at"] = now
        if successor:
            if g.id in LOCKDOWN_IN_PROGRESS or await asyncio.to_thread(is_lockdown_active, g.id):
                await save_room(r)
                return
            target = g.get_member(successor)
            if target and not target.bot:
                await transfer(vc, r, successor)
        if restore:
            p = await asyncio.to_thread(profile, g.id, r["owner_id"])
            if g.id not in LOCKDOWN_IN_PROGRESS and not await asyncio.to_thread(is_lockdown_active, g.id):
                await vc.edit(overwrites=access(g, r, p))
                if r["cfg"]["status"]:
                    await update_voice_channel_status_text(vc, r["cfg"]["status"])
            await save_room(r)
            await refresh(vc, r)
            RESTORED.add(cid)
        elif (
            event
            or old != r["absent"]
            or successor
            or (r["absent"] and now >= r["absent"] + room_grace(r) and not r.get("claim_ready"))
        ):
            r["claim_ready"] = successor == 0
            await save_room(r)
            queue_refresh(cid)


@tasks.loop(seconds=5)
async def voice_sweep():
    if not bot.is_ready():
        return
    for key,(expiry,_) in list(REQUEST_REPLIES.items()):
        if expiry<=time.time():
            REQUEST_REPLIES.pop(key,None)
    for key,expiry in list(LFG_INTEREST.items()):
        if expiry<=time.time():
            LFG_INTEREST.pop(key,None)
    for key, expiry in list(COOLDOWN.items()):
        if expiry <= time.time():
            COOLDOWN.pop(key, None)
    for cid, room in list(TEMP_VOICE_CACHE.items()):
        g = bot.get_guild(room["guild_id"])
        if not g or g.unavailable or ("recover", cid) in COOLDOWN:
            continue
        owner = g.get_member(room["owner_id"])
        if (
            cid not in RESTORED
            or room.get("absent")
            or not g.get_channel(cid)
            or not owner
            or not here(owner, cid)
        ):
            try:
                await reconcile(g, cid)
            except Exception as exc:
                COOLDOWN[("recover", cid)] = time.time() + 60
                report("room recovery", exc)


@voice_sweep.before_loop
async def before_voice():
    await bot.wait_until_ready()


PEOPLE = ["Permit", "Ban", "Kick", "Mute", "Unmute", "Co-owner ±", "Transfer", "Trusted ±", "Block ±"]
FIELDS = {"Rename": 100, "Set status": 500, "Limit": 2, "Slowmode": 5, "Bitrate": 3}
IN_ROOM = {"Kick", "Ban", "Mute", "Unmute", "Transfer", "Co-owner ±", "Trusted ±", "Block ±"}
LIST_FIELDS = {
    "Helpers": "co",
    "Trusted": "trusted",
    "Blocked": "blocked",
    "Banned": "bans",
    "Muted": "muted",
    "Permitted": "permit",
}


SLOTS = [f"{a} {i}" for a in ("Save", "Apply") for i in range(1, 4)]
HELPER = {
    "Members",
    "Settings",
    "Permit",
    "Kick",
    "Mute",
    "Unmute",
    "Set status",
    "Accept",
    "Decline",
    "Blacklist",
}
PUBLIC = {"More", "Claim", "Call mod", "Watch Together", "Knock"}


def room_for(i, cid):
    g = i.guild
    vc = g and g.get_channel(cid)
    r = TEMP_VOICE_CACHE.get(cid)
    require(vc and r and "cfg" in r and r["guild_id"] == g.id, "Room unavailable.")
    return vc, deepcopy(r)


def authorize(i, vc, r, a):
    uid = i.user.id
    if a != "Knock":
        require(here(i.user, vc.id), "Join this room first.")
    require(a in PUBLIC or uid == r["owner_id"] or (uid in r["co"] and a in HELPER))


class RoomModal(SafeModal):
    def __init__(self, cid, a, cfg, g):
        super().__init__(title=a, timeout=150)
        self.cid, self.action = cid, a
        hint = {
            "Limit": "0–99 (0 = unlimited)",
            "Slowmode": "Seconds (0–21600)",
            "Bitrate": f"kbps (8–{int(g.bitrate_limit) // 1000})",
            "Set status": "Leave blank to clear",
        }
        self.field = discord.ui.TextInput(
            label=hint.get(a, a),
            max_length=FIELDS[a],
            required=a != "Set status",
            default={"Rename": cfg["name"], "Set status": cfg["status"]}.get(a),
            style=discord.TextStyle.paragraph if a == "Set status" else discord.TextStyle.short,
        )
        self.add_item(self.field)

    async def on_submit(self, i):
        await run_action(i, self.cid, self.action, self.field.value)


PRIMARY = discord.ButtonStyle.primary
DANGER = discord.ButtonStyle.danger
GREEN = discord.ButtonStyle.success
GRAY = discord.ButtonStyle.secondary


def room_button(view, row, label, emoji, callback, style=GRAY, key=None):
    opts = {"custom_id": "jtc3:" + key} if key else {}
    btn = discord.ui.Button(label=label, emoji=emoji, style=style, row=row, **opts)
    btn.callback = callback
    view.add_item(btn)
    return btn


def room_candidates(vc, r, actor):
    """Only participants the actor can manage. Never enumerate guild.members."""
    owner = actor.id == r["owner_id"]
    return sorted(
        (
            m
            for m in vc.members
            if not m.bot
            and m.id not in (actor.id, r["owner_id"])
            and here(m, vc.id)
            and (owner or (m.id not in r["co"] and not staff(m)))
        ),
        key=lambda m: (m.display_name.casefold(), m.id),
    )


def current_target(vc, r, actor, uid):
    member = vc.guild.get_member(uid)
    require(
        member and here(member, vc.id) and uid in vc.voice_states, "That member left this room. Refresh the list."
    )
    require(not member.bot and uid not in (actor.id, r["owner_id"]), "Invalid target.")
    require(actor.id == r["owner_id"] or (uid not in r["co"] and not staff(member)), "Protected member.")
    return member


def member_option(member, r):
    badges = []
    if member.id in r["co"]:
        badges.append("Helper")
    if member.id in r["muted"]:
        badges.append("Muted")
    if staff(member):
        badges.append("Staff")
    username = getattr(member, "name", None) or str(member.id)
    return discord.SelectOption(
        label=member.display_name[:100],
        value=str(member.id),
        description=" · ".join(["@" + username, *badges])[:100],
        emoji="🔇" if member.id in r["muted"] else "👤",
    )


class RoomPeople(SafeView):
    """An ephemeral, refreshable roster, with one page per 25 members."""

    def __init__(self, vc, r, actor, page=0, selected=None, trusted=False):
        super().__init__(timeout=150)
        self.cid = vc.id
        people = room_candidates(vc, r, actor)
        pages = max(1, (len(people) + 24) // 25)
        self.page = min(max(0, page), pages - 1)
        batch = people[self.page * 25 : self.page * 25 + 25]
        self.ids = {m.id for m in batch}
        self.text = f"**In this room**  ·  {len(people)} available"
        if pages > 1:
            self.text += f"  ·  Page {self.page + 1}/{pages}"
        if batch:
            menu = discord.ui.Select(
                placeholder="Choose a member in this room", options=[member_option(m, r) for m in batch], row=0
            )
            menu.callback = self.pick
            self.add_item(menu)
        else:
            self.text += "\nNo other members to manage. Use Invite to grant access."
        if selected and selected in self.ids:
            target = current_target(vc, r, actor, selected)
            self.text += f"\nManaging <@{selected}>"

            def action(row, name, label, icon, style=GRAY):
                room_button(self, row, label, icon, partial(self.act, name, selected), style)

            if not staff(target):
                muted = selected in r["muted"]
                name = "Unmute" if muted else "Mute"
                action(1, name, name, "🔊" if muted else "🔇", PRIMARY)
                action(1, "Kick", "Kick", "👢", DANGER)
                if actor.id == r["owner_id"]:
                    action(1, "Ban", "Ban", "⛔", DANGER)
            if actor.id == r["owner_id"]:
                action(2, "Co-owner ±", "Remove helper" if selected in r["co"] else "Add helper", "🛡️")
                action(2, "Transfer", "Transfer", "👑")
                if pref(vc.guild.id,"friends"):
                    action(3, "Trusted ±", "Untrust" if trusted else "Trust", "⭐")
                if not staff(target):
                    action(3, "Block ±", "Block forever", "🚫", DANGER)
        if self.page:
            room_button(self, 4, "Prev", "◀️", partial(self.reload, -1))
        room_button(self, 4, "Refresh", "🔄", partial(self.reload, 0))
        if self.page + 1 < pages:
            room_button(self, 4, "Next", "▶️", partial(self.reload, 1))

    async def show(self, i, page, uid=None):
        vc, r = room_for(i, self.cid)
        authorize(i, vc, r, "Members")
        if uid is not None:
            current_target(vc, r, i.user, uid)
            people = room_candidates(vc, r, i.user)
            page = next((idx // 25 for idx, m in enumerate(people) if m.id == uid), page)
        await i.response.defer()
        trusted = False
        if uid is not None and i.user.id == r["owner_id"]:
            profile_data = await asyncio.to_thread(profile, vc.guild.id, i.user.id)
            trusted = uid in profile_data["trusted"]
        vc, r = room_for(i, self.cid)
        authorize(i, vc, r, "Members")
        view = RoomPeople(vc, r, i.user, page, uid, trusted)
        await i.edit_original_response(content=view.text, view=view)

    async def reload(self, delta, i):
        await self.show(i, self.page + delta)

    async def pick(self, i):
        uid = int(i.data["values"][0])
        require(uid in self.ids, "Refresh the member list.")
        await self.show(i, self.page, uid)

    async def act(self, a, uid, i):
        vc, r = room_for(i, self.cid)
        authorize(i, vc, r, a)
        target = current_target(vc, r, i.user, uid)
        if a in ("Transfer", "Ban", "Block ±"):
            title = {
                "Transfer": "Transfer ownership to",
                "Ban": "Ban from this room:",
                "Block ±": "Block in this and future rooms:",
            }[a]
            return await confirm_room(i, self.cid, a, f"{title} <@{uid}>?", target)
        await run_action(i, self.cid, a, target, replace=True)


async def confirm_room(i, cid, a, prompt, target=None):
    view = SafeView(timeout=60)

    async def confirm(j):
        await run_action(j, cid, a, target, replace=True)

    async def cancel(j):
        await j.response.edit_message(content="Cancelled.", view=None)

    room_button(view, 0, "Confirm", "✅", confirm, DANGER)
    room_button(view, 0, "Cancel", None, cancel)
    await i.response.edit_message(content=prompt, view=view)


class SavedAccess(SafeView):
    """Only IDs already on this owner's lists, including users who have left."""

    def __init__(self, vc, r, p, field=None, page=0):
        super().__init__(timeout=120)
        self.cid, self.owner, self.field = vc.id, r["owner_id"], field
        self.text = "**Access lists** · Select a list, then an entry to remove."
        lists = {label: (p if key in p else r)[key] for label, key in LIST_FIELDS.items()}
        menu = discord.ui.Select(
            placeholder="Choose a list",
            row=0,
            options=[
                discord.SelectOption(label=f"{label} ({len(ids)})", value=label, default=label == field)
                for label, ids in lists.items()
            ],
        )
        menu.callback = self.pick
        self.add_item(menu)
        if field:
            ids = lists[field]
            if not ids:
                self.text += "\nThis list is empty."
                return
            page = min(page, (len(ids) - 1) // 25)
            self.ids = ids[page * 25 : page * 25 + 25]
            opts = []
            for uid in self.ids:
                m = vc.guild.get_member(uid)
                opts.append(
                    discord.SelectOption(
                        label=m.display_name if m else f"Former member {uid}",
                        description=f"@{m.name}" if m else None,
                        value=str(uid),
                    )
                )
            entries = discord.ui.Select(placeholder="Remove from " + field, options=opts, row=1)
            entries.callback = self.remove
            self.add_item(entries)
            if page:
                room_button(self, 2, "Prev", "◀️", partial(self.open, field, page - 1))
            if len(ids) > (page + 1) * 25:
                room_button(self, 2, "Next", "▶️", partial(self.open, field, page + 1))

    async def pick(self, i):
        await self.open(i.data["values"][0], 0, i)

    async def open(self, field, page, i):
        vc, r = room_for(i, self.cid)
        authorize(i, vc, r, "Lists")
        require(r["owner_id"] == self.owner and field in LIST_FIELDS, "Access list changed.")
        await i.response.defer()
        p = await asyncio.to_thread(profile, vc.guild.id, self.owner)
        view = SavedAccess(vc, r, p, field, page)
        await i.edit_original_response(content=view.text, view=view)

    async def remove(self, i):
        uid = int(i.data["values"][0])
        require(uid in self.ids, "Entry unavailable.")
        await run_action(i, self.cid, "Remove entry", (LIST_FIELDS[self.field], uid), replace=True)


class VoiceControlView(SafeView):
    def __init__(self, cid=None, r=None, private=False):
        super().__init__(timeout=180 if private else None)
        self.cid = cid
        cfg = r["cfg"] if r else BASE
        for row, key, label, emoji, style in [
            (0,"Lock / Unlock","Unlock" if cfg["locked"] else "Lock",None,GRAY),
            (0,"Members","Members",None,PRIMARY),
            (0,"Permit","Invite",None,GRAY),
            (1,"Find Squad","Find squad",None,GREEN),
            (1,"More","More",None,GRAY),
        ]:
            if key=="Find Squad" and r and not pref(r["guild_id"],"squads"):
                continue
            room_button(self,row,label,emoji,partial(self.click,key),style,key=key)
        if not r or (r["absent"] and time.time() >= r["absent"] + room_grace(r)):
            room_button(self,1,"Claim room",None,partial(self.click,"Claim"),GREEN,key="Claim")

    async def click(self, a, i):
        cid = self.cid or i.channel_id
        vc, r = room_for(i, cid)
        authorize(i, vc, r, a)
        if a=="More":
            return await i.response.send_message("Room options",view=QuickRoom(vc,r,i.user),ephemeral=True)
        if a == "Members":
            view = RoomPeople(vc, r, i.user)
            return await i.response.send_message(view.text, view=view, ephemeral=True)
        if a == "Settings" and i.user.id != r["owner_id"]:
            return await i.response.send_modal(RoomModal(cid, "Set status", r["cfg"], i.guild))
        if a == "Settings":
            return await i.response.send_message(
                "**Room settings**", view=RoomSettings(vc, r, i.user), ephemeral=True
            )
        if a == "Permit":
            return await i.response.send_message("**Invite** · Choose a friend to grant access.",
                view=RoomInvite(vc,r,i.user),ephemeral=True)
        if a == "Limit":
            view = SafeView(timeout=90)

            async def custom(j):
                channel, room = room_for(j, cid)
                authorize(j, channel, room, "Limit")
                await j.response.send_modal(RoomModal(cid, "Limit", room["cfg"], j.guild))

            room_button(view, 0, "Set limit", "🎚️", custom, PRIMARY)
            for action in ("−1", "+1", "Unlimited"):
                room_button(view, 0, action, None, partial(limit_step, cid, action))
            return await i.response.send_message(limit_text(r), view=view, ephemeral=True)
        if a == "Find Squad":
            enabled(vc.guild.id,"squads")
            require(not r["cfg"]["hidden"],"Show the room before recruiting.")
            s = get_guild_settings(i.guild.id)
            channels = [i.guild.get_channel(s.get(f"lfg_channel_{n}_id")) for n in (1, 2)]
            channels = list(dict.fromkeys(c for c in channels if isinstance(c, discord.TextChannel)))
            require(channels, "Configure LFG channels in /panel.")
            return await i.response.send_message(
                "Find Squad", view=LfgBuilderView(vc, r, channels), ephemeral=True
            )
        if self.cid and a in ("Lock / Unlock", "Hide / Show", "Claim"):
            return await run_action(i, cid, a, replace=True, keep="panel")
        await run_action(i, cid, a)


def limit_text(r):
    return f"**Room limit** · {r['cfg']['limit'] or 'Unlimited'}"


async def limit_step(cid, a, i):
    await run_action(i, cid, a, replace=True, keep="limit")


class RoomSettings(SafeView):
    def __init__(self, vc, r, actor):
        super().__init__(timeout=150)
        self.cid = vc.id
        cfg = r["cfg"]

        def add(row, action, label, icon, style=GRAY):
            room_button(self, row, label, icon, partial(self.click, action), style)

        add(0, "Set status", "Status", "💬", PRIMARY)
        if actor.id != r["owner_id"]:
            return
        add(0, "Rename", "Rename", "✏️")
        add(0, "Lists", "Access lists", "📋")
        add(1, "Bitrate", "Bitrate", "🎧")
        add(1, "RTC region", "Region", "🌐")
        add(1, "Slowmode", "Slowmode", "⏱️")
        for idx, (key, flag) in enumerate(MEDIA.items()):
            add(
                2 + idx // 3,
                key,
                ["Soundboard", "External", "Video", "Activities", "Chat"][idx],
                "🟢" if cfg[flag] else "⚫",
            )
        add(3, "Mute all ±", "Mute all" if not r["muted"] else "Toggle all", "🎙️")
        opts = [
            discord.SelectOption(
                label=f"{a.split()[0]} preset {a[-1]}", value=a, emoji="💾" if a.startswith("Save") else "🎛️"
            )
            for a in SLOTS if pref(vc.guild.id,"presets")
        ]
        opts += [discord.SelectOption(label=a, emoji="⚠️") for a in ("Clear bans", "Reset profile", "Delete room")]
        menu = discord.ui.Select(placeholder="Presets & room actions", options=opts, row=4)
        menu.callback = self.pick
        self.add_item(menu)

    async def pick(self, i):
        await self.click(i.data["values"][0], i)

    async def click(self, a, i):
        vc, r = room_for(i, self.cid)
        authorize(i, vc, r, a)
        if a in FIELDS:
            until = rename_window(r, time.time())
            require(a != "Rename" or not until, f"Rename available <t:{until}:R>.")
            return await i.response.send_modal(RoomModal(self.cid, a, r["cfg"], i.guild))
        if a == "Lists":
            await i.response.defer()
            p = await asyncio.to_thread(profile, vc.guild.id, r["owner_id"])
            view = SavedAccess(vc, r, p)
            return await i.edit_original_response(content=view.text, view=view)
        if a == "RTC region":
            view = SafeView(timeout=90)
            item = discord.ui.Select(
                placeholder="Choose a region", options=[discord.SelectOption(label=x) for x in REGIONS]
            )

            async def submit(j):
                await run_action(j, self.cid, a, j.data["values"][0], replace=True)

            item.callback = submit
            view.add_item(item)
            return await i.response.edit_message(content="**Voice region**", view=view)
        if a in ("Clear bans", "Reset profile", "Delete room"):
            return await confirm_room(i, self.cid, a, a + "?")
        await run_action(i, self.cid, a, replace=True, keep="settings")


class KnockView(SafeView):
    def __init__(self):
        super().__init__(timeout=None)
        for a, label in zip(
            ("Accept", "Decline", "Blacklist"), ("Accept", "Decline", "Block"), strict=True
        ):
            b = discord.ui.Button(label=label, custom_id="jtc2:knock:" + a)
            b.callback = partial(self.answer, a)
            self.add_item(b)

    async def answer(self, a, i):
        await run_action(i, i.channel_id, a)


async def run_action(i, cid, a, value=None, *, replace=False, keep=None):
    if replace:
        await i.response.defer()
    else:
        await i.response.defer(ephemeral=True, thinking=True)
    cooldown(("input", cid, i.user.id), 0.7)
    async with vc_lock(cid):
        vc, r = room_for(i, cid)
        authorize(i, vc, r, a)
        result = await change(i, vc, r, a, value)
        if cid in TEMP_VOICE_CACHE and a not in ("Knock", "Call mod", "Watch Together"):
            queue_refresh(cid)
    if replace:
        if keep == "panel":
            return await i.edit_original_response(embed=panel(r, vc), view=VoiceControlView(cid, r, True))
        if keep == "limit":
            return await i.edit_original_response(content=limit_text(r))
        if keep == "settings":
            return await i.edit_original_response(
                content=result or f"**Room settings** · {a} updated", view=RoomSettings(vc, r, i.user)
            )
        return await i.edit_original_response(content=result or f"{a} completed.", view=None)
    if a in ("Hide / Show", "Lock / Unlock"):
        result = (
            ("Room hidden." if r["cfg"]["hidden"] else "Room visible.")
            if a == "Hide / Show"
            else ("Room locked." if r["cfg"]["locked"] else "Room unlocked.")
        )
    await i.followup.send(result or f"{a} saved.", ephemeral=True)


def toggle(items, uid):
    if uid in items:
        items.remove(uid)
        return False
    items.append(uid)
    return True


async def change(i, vc, r, a, v):
    g, uid, cid = i.guild, i.user.id, vc.id
    now = int(time.time())
    cfg = r["cfg"]
    feature = {"Knock":"knock","Trusted ±":"friends","Watch Together":"games"}.get(a)
    if feature:
        enabled(g.id,feature)
    if a in SLOTS:
        enabled(g.id,"presets")
    if a=="Hide / Show" and not cfg["hidden"]:
        enabled(g.id,"ghost")
    if a == "Call mod":
        ch = g.get_channel(voice_alert_channel(g.id))
        require(ch, "Staff channel not configured.")
        require(now >= r["alert"], f"Try again <t:{r['alert']}:R>.")
        cooldown(("alert", g.id, uid), 300)
        r["alert"] = now + 300
        roster = " ".join(f"<@{x}>" for x in vc.voice_states)
        await ch.send(
            f"Moderator requested by <@{uid}> https://discord.com/channels/{g.id}/{cid}",
            embed=SizedEmbed(title="Participants", description=roster),
            allowed_mentions=discord.AllowedMentions.none(),
        )
        await save_room(r)
        return "Moderators notified."
    if a == "Delete room":
        await retire(g, cid, vc)
        return "Room deleted."
    if a == "Watch Together":
        require(cfg["use_embedded_activities"], "Activities disabled.")
        cooldown(("watch", cid), 15)
        return await get_or_create_watch_together_invite(vc, i.user)
    require(
        g.id not in LOCKDOWN_IN_PROGRESS and not await asyncio.to_thread(is_lockdown_active, g.id),
        "Server lockdown active.",
    )
    if a == "Claim":
        busy = {
            x["owner_id"] for x in TEMP_VOICE_CACHE.values() if x["guild_id"] == g.id and x["channel_id"] != cid
        }
        require(
            next_owner(r, set(vc.voice_states) - busy, now) == 0,
            "Owner present, grace active or co-owner available.",
        )
        await transfer(vc, r, uid)
        return "Ownership claimed."
    p = await asyncio.to_thread(profile, g.id, r["owner_id"])
    if a == "Knock":
        require(not vc.user_limit or len(vc.voice_states)<vc.user_limit,"This room is full.")
        require(
            cfg["locked"]
            and not cfg["hidden"]
            and vc.permissions_for(i.user).view_channel
            and uid not in p["blocked"] + r["bans"]
            and not here(i.user, cid),
            "Room unavailable.",
        )
        cooldown(("knock", g.id, uid), 90)
        cooldown(("door", cid), 12)
        managers = [r["owner_id"]] + r["co"]
        knock_view = KnockView()
        msg = await vc.send(
            " ".join(f"<@{u}>" for u in managers) + f" • <@{uid}> requests access <t:{now + 120}:R>",
            view=knock_view,
            allowed_mentions=discord.AllowedMentions(users=[discord.Object(x) for x in managers]),
        )
        knock_view.stop()
        r["requests"] = {k: t for k, t in r["requests"].items() if t[1] > now}
        r["requests"][str(msg.id)] = [uid, now + 120]
        await save_room(r)
        REQUEST_REPLIES[msg.id] = (now+120,i)
        return "Request sent. It expires in two minutes."
    cooldown(("edit", cid, uid), 1.5)
    request = a in ("Accept", "Decline", "Blacklist")
    if request:
        if a=="Accept":
            require(not cfg["hidden"] and (not vc.user_limit or len(vc.voice_states)<vc.user_limit),
                    "The room is hidden or full.")
        entry = r["requests"].pop(str(i.message.id), None)
        require(entry and entry[1] > now, "Request expired or resolved.")
        if a != "Decline":
            v = g.get_member(entry[0]) or await g.fetch_member(entry[0])
            a = "Permit" if a == "Accept" else "Ban"
    old = cfg.copy()
    target = None
    kick = False
    acl = False
    result = ""
    if a in PEOPLE:
        if a in IN_ROOM and not request:
            target = current_target(vc, r, i.user, v.id)
        else:
            target = g.get_member(v.id) or await g.fetch_member(v.id)
        u = target.id
        require(not target.bot and u not in (uid, r["owner_id"]), "Invalid target.")
        require(not staff(target) or a in ("Permit", "Trusted ±", "Transfer", "Co-owner ±"), "Protected staff.")
        require(u not in r["co"] or uid == r["owner_id"], "Protected co-owner.")
        if a == "Transfer":
            await transfer(vc, r, u)
            return "Transferred."
        if a == "Mute":
            require(u not in r["muted"], "Already muted.")
        if a == "Unmute":
            require(u in r["muted"], "Already unmuted.")
        acl = a != "Kick"
        if a == "Kick":
            kick = True
        elif a in ("Mute", "Unmute"):
            r["muted"] = [x for x in r["muted"] if x != u] + ([u] if a == "Mute" else [])
        elif a == "Ban" or a == "Block ±":
            if a == "Ban":
                if u not in r["bans"]:
                    r["bans"].append(u)
                kick = True
            else:
                kick = toggle(p["blocked"], u)
                result = "Blocked permanently." if kick else "Permanent block removed."
                if kick and u in p["trusted"]:
                    p["trusted"].remove(u)
            if kick:
                for key in ("co", "permit"):
                    if u in r[key]:
                        r[key].remove(u)
        else:
            require(u not in p["blocked"], "Remove the permanent block first.")
            if u in r["bans"]:
                require(uid == r["owner_id"])
                r["bans"].remove(u)
            if a == "Permit":
                if u not in r["permit"]:
                    r["permit"].append(u)
            elif a == "Co-owner ±":
                added = toggle(r["co"], u)
                require(len(r["co"]) <= 3, "Maximum three co-owners.")
                result = "Co-owner added." if added else "Co-owner removed."
            else:
                result = "Trusted friend added." if toggle(p["trusted"], u) else "Trusted friend removed."
        if not result:
            verb = {
                "Mute": "Muted",
                "Unmute": "Unmuted",
                "Kick": "Kicked",
                "Ban": "Banned",
                "Permit": "Granted access to",
            }.get(a, a)
            result = f"{verb} <@{u}>."
    elif a == "Remove entry":
        key, entry_id = v
        require(key in LIST_FIELDS.values(), "Unknown list.")
        entries = (p if key in p else r)[key]
        require(entry_id in entries, "This entry has already been removed.")
        entries.remove(entry_id)
        acl = True
        result = f"Removed <@{entry_id}> from the list."
    elif a == "Clear bans":
        r["bans"] = []
        acl = True
    elif a == "Mute all ±":
        ids = {m.id for m in vc.members if not m.bot and not staff(m) and m.id != uid}
        require(ids, "Nobody else to mute.")
        muted = set(r["muted"])
        r["muted"] = list(muted - ids if ids <= muted else muted | ids)
        result = "Everyone unmuted." if ids <= muted else "Everyone muted."
        acl = True
    elif a in MEDIA:
        cfg[MEDIA[a]] = not cfg[MEDIA[a]]
        result = f"{a} is now {'on' if cfg[MEDIA[a]] else 'off'}."
    elif a=="Open room":
        require(uid==r["owner_id"] and activity(g.id,"open_room"),"Opening is disabled.")
        cfg.update(locked=False,hidden=False)
        result="Room open and visible. Blocks and bans still apply."
    elif a in ("Lock / Unlock", "Hide / Show"):
        k = "locked" if a.startswith("Lock") else "hidden"
        cfg[k] = not cfg[k]
    elif a == "Rename":
        cfg["name"] = clean_voice(v, gid=g.id)
    elif a == "Set status":
        cfg["status"] = clean_voice(v, 500, True, gid=g.id)
    elif a in ("Slowmode", "Limit", "Bitrate"):
        key, lo, hi = {
            "Slowmode": ("slow", 0, 21600),
            "Limit": ("limit", 0, 99),
            "Bitrate": ("bitrate", 8, int(g.bitrate_limit) // 1000),
        }[a]
        require(v.isdecimal() and lo <= int(v) <= hi, f"Enter {lo}–{hi}.")
        cfg[key] = int(v) * (1000 if key == "bitrate" else 1)
    elif a in ("−1", "+1", "Unlimited"):
        cfg["limit"] = 0 if a == "Unlimited" else max(0, min(99, cfg["limit"] + (1 if a == "+1" else -1)))
    elif a == "RTC region":
        require(v in REGIONS)
        cfg["region"] = None if v == "Auto" else v.lower().replace(" ", "-")
    elif a == "Reset profile":
        p["settings"] = BASE.copy()
    elif a in SLOTS:
        if a.startswith("Save"):
            p["slots"][a[-1]] = cfg.copy()
        else:
            require(a[-1] in p["slots"], "Empty preset.")
            cfg.update(p["slots"][a[-1]])
            if not pref(g.id,"ghost"):
                cfg["hidden"] = False
            cfg["name"] = clean_voice(cfg["name"], gid=g.id)
            cfg["status"] = clean_voice(cfg["status"], 500, True, gid=g.id)
            cfg["bitrate"] = min(cfg["bitrate"], int(g.bitrate_limit))
    edits = {
        field: cfg[k]
        for k, field in {
            "name": "name",
            "limit": "user_limit",
            "slow": "slowmode_delay",
            "region": "rtc_region",
            "bitrate": "bitrate",
        }.items()
        if cfg[k] != old[k]
    }
    if acl or any(cfg[k] != old[k] for k in ("locked", "hidden", *MEDIA.values())):
        edits["overwrites"] = access(g, r, p)
    if "name" in edits:
        until = rename_window(r, time.time())
        require(not until, f"Rename available <t:{until}:R>.")
        r["renames"] = (r["renames"] + [time.time()])[-2:]
        r["last_renamed_at"] = now
    if a in IN_ROOM and not request:
        current_target(vc, r, i.user, target.id)
    if a == "Kick":
        await target.move_to(None, reason=f"JTC kick by {uid}")
        kick = False
    if edits:
        if "name" in edits:
            # Reserve before HTTP so a timeout or crash cannot bypass the rolling limit.
            reservation = deepcopy(TEMP_VOICE_CACHE[cid])
            reservation.update(renames=r["renames"], last_renamed_at=now)
            await save_room(reservation)
        await asyncio.wait_for(vc.edit(**edits), 12)
    if cfg != old and uid == r["owner_id"]:
        p["settings"] = cfg.copy()
    record(r, f"<@{uid}> {a} " + (target.mention if target else cfg["name"] if "name" in edits else ""))
    await save_room(r, p)
    if cfg["hidden"] and not old["hidden"]:
        await delete_lfg_posts_for_voice(g,cid)
    if kick and here(target, cid):
        await target.move_to(None, reason=f"JTC {a} by {uid}")
    if request:
        reply = REQUEST_REPLIES.pop(i.message.id,None)
        if reply and reply[1].user.id==entry[0]:
            try:
                if a=="Permit":
                    await reply[1].edit_original_response(content="Request accepted.",
                        view=build_link_view("Join voice",f"https://discord.com/channels/{g.id}/{cid}"))
                else:
                    await reply[1].edit_original_response(content="Request declined.",view=None)
            except discord.HTTPException:
                pass
        await i.message.edit(content=f"Request resolved by <@{uid}> • {a}", view=None)
    if cfg["status"] != old["status"] or a == "Set status":
        try:
            await vc.edit(status=cfg["status"] or None)
        except discord.HTTPException:
            cfg["status"] = old["status"]
            if uid == r["owner_id"]:
                p["settings"]["status"] = old["status"]
            await save_room(r, p)
            queue_refresh(cid)
            raise
    return result


@bot.tree.command(name="vc", description="Room controls • choose knock to request access")
async def vc_cmd(interaction: discord.Interaction, knock: Optional[discord.VoiceChannel] = None):
    if knock:
        return await run_action(interaction, knock.id, "Knock")
    state = interaction.user.voice
    vc, r = room_for(interaction, state.channel.id if state and state.channel else 0)
    await interaction.response.send_message(embed=panel(r, vc), view=VoiceControlView(vc.id, r, True), ephemeral=True)


async def staff_check(i):
    require(i.guild and staff(i.user), "Staff only.")
    await i.response.defer(ephemeral=True, thinking=True)


@bot.tree.command(name="vc_inspect", description="Staff • view the room journal")
async def inspect_room(interaction: discord.Interaction, channel: Optional[discord.VoiceChannel] = None):
    await staff_check(interaction)
    channel = channel or getattr(interaction.user.voice, "channel", None)
    vc, r = room_for(interaction, getattr(channel, "id", 0))
    header = f"{vc.mention} • Owner <@{r['owner_id']}> • Co-owners " + ", ".join(map(str, r["co"]))
    lines = [header] + [f"<t:{ts}:f> <t:{ts}:R> {event}" for ts, event in reversed(r["log"])]
    body = ""
    for line in lines:
        if len(body) + len(line) > 3900:
            await interaction.followup.send(embed=SizedEmbed(description=body), ephemeral=True)
            body = ""
        body += line + "\n"
    await interaction.followup.send(embed=SizedEmbed(description=body), ephemeral=True)


@bot.tree.command(name="vc_close", description="Staff • close a temporary room")
async def close_room(interaction: discord.Interaction, channel: Optional[discord.VoiceChannel] = None):
    await staff_check(interaction)
    channel = channel or getattr(interaction.user.voice, "channel", None)
    require(channel, "Choose a room.")
    async with vc_lock(channel.id):
        vc, _ = room_for(interaction, channel.id)
        await retire(interaction.guild, vc.id, vc)
    await interaction.followup.send("Room closed.", ephemeral=True)


@bot.tree.command(
    name="vc_ban", description="Staff • stop room creation. Duration examples 30m, 4h, 7d. Omit for permanent."
)
async def ban_creator(
    interaction: discord.Interaction,
    user: discord.Member,
    duration: Optional[str] = None,
    reason: app_commands.Range[str, 1, 300] = "No reason supplied",
):
    await staff_check(interaction)
    require(not staff(user) and not user.bot, "Protected member.")
    until = 0
    if duration:
        m = re.fullmatch(r"([1-9]\d{0,3})([mhd])", duration.lower())
        require(m, "Use 30m, 4h or 7d.")
        until = int(time.time()) + int(m[1]) * {"m": 60, "h": 3600, "d": 86400}[m[2]]
    await asyncio.to_thread(
        policy, interaction.guild.id, user.id, dict(until=until, reason=reason, actor=interaction.user.id)
    )
    await interaction.followup.send(
        f"Creation blocked for {user.mention} " + (f"until <t:{until}:R>" if until else "permanently."),
        ephemeral=True,
    )


@bot.tree.command(name="vc_unban", description="Staff • allow room creation")
async def unban_creator(interaction: discord.Interaction, user: discord.Member):
    await staff_check(interaction)
    await asyncio.to_thread(policy, interaction.guild.id, user.id, {})
    await interaction.followup.send("Creation ban removed.", ephemeral=True)


@bot.tree.command(name="vc_lockdown", description="Staff • pause or resume room creation")
async def lockdown_voice(interaction: discord.Interaction, enabled: bool):
    await staff_check(interaction)
    await asyncio.to_thread(policy, interaction.guild.id, 0, {"until": 0} if enabled else {})
    await interaction.followup.send("Creation paused." if enabled else "Creation enabled.", ephemeral=True)


# -------------------------------------------------------------
# 10. Post Studio Presets & Builders
# -------------------------------------------------------------
POST_STYLES: Dict[str, Dict[str, Any]] = {
    "announcement": {
        "name": "📢 Announcement",
        "color": 0xF1C40F,
        "badge": "📢 OFFICIAL ANNOUNCEMENT",
    },
    "update": {
        "name": "🚀 Update / Patch Notes",
        "color": 0x2ECC71,
        "badge": "🚀 UPDATE & PATCH NOTES",
    },
    "event": {
        "name": "🎉 Event / Giveaway",
        "color": 0xEB459E,
        "badge": "🎉 SPECIAL EVENT",
    },
    "guide": {
        "name": "📘 Guide / Info",
        "color": 0x3498DB,
        "badge": "📘 INFORMATION & GUIDE",
    },
    "alert": {
        "name": "⚠️ Urgent Alert",
        "color": 0xE74C3C,
        "badge": "⚠️ IMPORTANT NOTICE",
    },
    "minimal": {
        "name": "🖤 Minimalist Dark",
        "color": 0x2B2D31,
        "badge": None,
    },
}


def build_post_embed(
    guild: Optional[discord.Guild],
    style_key: str,
    title: str,
    description: str,
    image_url: str = "",
    footer_text: str = "",
) -> discord.Embed:
    style = POST_STYLES.get(style_key, POST_STYLES["announcement"])
    embed = SizedEmbed(
        title=title.strip() if title.strip() else None,
        description=description.strip(),
        color=style["color"],
        timestamp=datetime.now(timezone.utc),
    )
    if style["badge"] and guild:
        embed.set_author(
            name=style["badge"],
            icon_url=guild.icon.url if guild.icon else None,
        )
    elif style["badge"]:
        embed.set_author(name=style["badge"])

    if image_url and image_url.strip().startswith(("http://", "https://")):
        embed.set_image(url=image_url.strip())

    if footer_text and footer_text.strip():
        embed.set_footer(
            text=footer_text.strip(),
            icon_url=guild.icon.url if (guild and guild.icon) else None,
        )
    elif guild:
        embed.set_footer(text=guild.name, icon_url=guild.icon.url if guild.icon else None)

    return embed


def build_link_view(button_label: str, button_url: str) -> Optional[discord.ui.View]:
    if button_label and button_url and button_url.strip().startswith(("http://", "https://")):
        view = discord.ui.View()
        view.add_item(
            discord.ui.Button(
                style=discord.ButtonStyle.link,
                label=button_label.strip()[:80],
                url=button_url.strip(),
            )
        )
        return view
    return None


def save_custom_post(
    message_id: int,
    channel_id: int,
    guild_id: int,
    style: str,
    title: str,
    description: str,
    image_url: str,
    footer_text: str,
    button_label: str,
    button_url: str,
):
    with get_db() as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO custom_posts
            (message_id, channel_id, guild_id, style, title, description,
             image_url, footer_text, button_label, button_url)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                message_id,
                channel_id,
                guild_id,
                style,
                title,
                description,
                image_url,
                footer_text,
                button_label,
                button_url,
            ),
        )
        conn.commit()


def load_post_data_from_message(message: discord.Message) -> Dict[str, Any]:
    with get_db() as conn:
        c = conn.cursor()
        c.execute(
            """
            SELECT style, title, description, image_url, footer_text, button_label, button_url
            FROM custom_posts WHERE message_id = ?
            """,
            (message.id,),
        )
        row = c.fetchone()
    if row:
        return {
            "style": row[0] or "announcement",
            "title": row[1] or "",
            "description": row[2] or "",
            "image_url": row[3] or "",
            "footer_text": row[4] or "",
            "button_label": row[5] or "",
            "button_url": row[6] or "",
        }
    require(not any(getattr(component,"custom_id",None) for row in message.components
                    for component in getattr(row,"children",[])),"Interactive panels cannot be edited as posts.")
    emb = message.embeds[0] if message.embeds else None
    btn_label, btn_url = "", ""
    for row_comp in message.components:
        for child in getattr(row_comp, "children", []):
            if getattr(child, "url", None):
                btn_label = getattr(child, "label", "") or ""
                btn_url = child.url
                break
    return {
        "style": "announcement",
        "title": (emb.title or "") if emb else "",
        "description": (emb.description or message.content or "") if emb else (message.content or ""),
        "image_url": (emb.image.url if (emb and emb.image) else ""),
        "footer_text": (emb.footer.text if (emb and emb.footer) else ""),
        "button_label": btn_label,
        "button_url": btn_url,
    }


class PostComposerModal(SafeModal):
    def __init__(
        self,
        style_key: str,
        target_channel: discord.TextChannel,
        ping_role: Optional[discord.Role] = None,
        edit_message: Optional[discord.Message] = None,
        defaults: Optional[Dict[str, str]] = None,
    ):
        modal_title = "Edit Bot Post" if edit_message else f"Create Post ({POST_STYLES[style_key]['name'][:22]})"
        super().__init__(title=modal_title[:45])
        self.style_key = style_key
        self.target_channel = target_channel
        self.ping_role = ping_role
        self.edit_message = edit_message
        d = defaults or {}

        self.title_input = discord.ui.TextInput(
            label="Post Title (Optional)",
            style=discord.TextStyle.short,
            required=False,
            max_length=150,
            default=d.get("title", ""),
            placeholder="e.g. Season 4 Update is Live!",
        )
        self.desc_input = discord.ui.TextInput(
            label="Message Content",
            style=discord.TextStyle.paragraph,
            required=True,
            max_length=3500,
            default=d.get("description", ""),
            placeholder="Write your announcement using Discord Markdown...",
        )
        self.image_input = discord.ui.TextInput(
            label="Banner Image URL (Optional)",
            style=discord.TextStyle.short,
            required=False,
            max_length=500,
            default=d.get("image_url", ""),
            placeholder="https://...",
        )
        self.footer_input = discord.ui.TextInput(
            label="Footer Text (Optional)",
            style=discord.TextStyle.short,
            required=False,
            max_length=100,
            default=d.get("footer_text", ""),
            placeholder="Leave empty for server name",
        )
        default_btn = (
            f"{d['button_label']} | {d['button_url']}"
            if d.get("button_label") and d.get("button_url")
            else ""
        )
        self.button_input = discord.ui.TextInput(
            label="Link Button: Label | URL",
            style=discord.TextStyle.short,
            required=False,
            max_length=300,
            default=default_btn,
            placeholder="Play Now | https://roblox.com/...",
        )

        self.add_item(self.title_input)
        self.add_item(self.desc_input)
        self.add_item(self.image_input)
        self.add_item(self.footer_input)
        self.add_item(self.button_input)

    async def on_submit(self, interaction: discord.Interaction):
        btn_label, btn_url = "", ""
        raw_btn = self.button_input.value.strip()
        if "|" in raw_btn:
            parts = raw_btn.split("|", 1)
            btn_label, btn_url = parts[0].strip(), parts[1].strip()

        embed = build_post_embed(
            guild=interaction.guild,
            style_key=self.style_key,
            title=self.title_input.value,
            description=self.desc_input.value,
            image_url=self.image_input.value,
            footer_text=self.footer_input.value,
        )
        view = build_link_view(btn_label, btn_url)

        await interaction.response.defer(ephemeral=True,thinking=True)
        if self.edit_message:
            try:
                await self.edit_message.edit(embed=embed, view=view)
                await asyncio.to_thread(save_custom_post,
                    self.edit_message.id,
                    self.edit_message.channel.id,
                    interaction.guild.id,
                    self.style_key,
                    self.title_input.value,
                    self.desc_input.value,
                    self.image_input.value,
                    self.footer_input.value,
                    btn_label,
                    btn_url,
                )
                await interaction.followup.send(
                    f"✅ Post updated! [Jump to Message]({self.edit_message.jump_url})",
                    ephemeral=True,
                )
            except Exception as e:
                await interaction.followup.send(f"❌ Failed to edit post: `{type(e).__name__}`", ephemeral=True)
            return

        content = self.ping_role.mention if self.ping_role else None
        allowed = discord.AllowedMentions(roles=True) if self.ping_role else discord.AllowedMentions.none()
        try:
            sent = await self.target_channel.send(content=content, embed=embed, view=view, allowed_mentions=allowed)
            await asyncio.to_thread(save_custom_post,
                sent.id,
                self.target_channel.id,
                interaction.guild.id,
                self.style_key,
                self.title_input.value,
                self.desc_input.value,
                self.image_input.value,
                self.footer_input.value,
                btn_label,
                btn_url,
            )
            await interaction.followup.send(
                f"✅ Published in {self.target_channel.mention}! [Jump to Post]({sent.jump_url})",
                ephemeral=True,
            )
        except Exception as e:
            await interaction.followup.send(f"❌ Could not send post: `{type(e).__name__}`", ephemeral=True)


class StyleSwitcherView(SafeView):
    def __init__(self, target_message: discord.Message, post_data: Dict[str, Any]):
        super().__init__(timeout=120)
        self.target_message = target_message
        self.post_data = post_data

        options = [
            discord.SelectOption(
                label=info["name"],
                value=key,
                default=(key == post_data.get("style")),
            )
            for key, info in POST_STYLES.items()
        ]
        select = discord.ui.Select(placeholder="🎨 Choose a new visual preset...", options=options)
        select.callback = self.on_style_selected
        self.add_item(select)

    async def on_style_selected(self, interaction: discord.Interaction):
        await interaction.response.defer()
        new_style = interaction.data["values"][0]
        self.post_data["style"] = new_style
        embed = build_post_embed(
            guild=interaction.guild,
            style_key=new_style,
            title=self.post_data["title"],
            description=self.post_data["description"],
            image_url=self.post_data["image_url"],
            footer_text=self.post_data["footer_text"],
        )
        view = build_link_view(self.post_data["button_label"], self.post_data["button_url"])
        await self.target_message.edit(embed=embed, view=view)
        await asyncio.to_thread(save_custom_post,
            self.target_message.id,
            self.target_message.channel.id,
            interaction.guild.id,
            new_style,
            self.post_data["title"],
            self.post_data["description"],
            self.post_data["image_url"],
            self.post_data["footer_text"],
            self.post_data["button_label"],
            self.post_data["button_url"],
        )
        await interaction.edit_original_response(
            content=f"✅ Style changed to **{POST_STYLES[new_style]['name']}**!",
            view=None,
        )

    @discord.ui.button(label="Pin / Unpin", style=discord.ButtonStyle.secondary, emoji="📌", row=1)
    async def pin_post_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer(ephemeral=True,thinking=True)
        try:
            if self.target_message.pinned:
                await self.target_message.unpin()
                await interaction.followup.send("📌 Post unpinned.", ephemeral=True)
            else:
                await self.target_message.pin()
                await interaction.followup.send("📌 Post pinned!", ephemeral=True)
        except discord.Forbidden:
            await interaction.followup.send("❌ Missing `Manage Messages` permission to pin.", ephemeral=True)

    @discord.ui.button(label="Delete Post", style=discord.ButtonStyle.danger, emoji="🗑️", row=1)
    async def delete_post_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()
        await self.target_message.delete()
        await asyncio.to_thread(sql,"DELETE FROM custom_posts WHERE message_id=?",(self.target_message.id,))
        await interaction.edit_original_response(content="Post deleted.",view=None)


# -------------------------------------------------------------
# 11. Live Interactive Polls System (/poll)
# -------------------------------------------------------------
def pack_options(options: List[str]) -> str:
    return "\n".join(opt.replace("\n", " ").strip() for opt in options if opt.strip())


def unpack_options(packed: str) -> List[str]:
    return [line.strip() for line in packed.split("\n") if line.strip()]


def build_poll_embed(
    guild: Optional[discord.Guild],
    question: str,
    description: str,
    options: List[str],
    vote_counts: List[int],
    allow_multiple: bool,
    ends_at: int,
    is_closed: bool,
    image_url: str = "",
) -> discord.Embed:
    total_votes = sum(vote_counts)
    max_votes = max(vote_counts) if vote_counts else 0

    lines: List[str] = []
    if description.strip():
        lines.append(f"*{description.strip()}*\n")

    for idx, opt_text in enumerate(options):
        count = vote_counts[idx] if idx < len(vote_counts) else 0
        pct = (count / total_votes * 100.0) if total_votes > 0 else 0.0
        filled = round((count / total_votes) * 12) if total_votes > 0 else 0
        bar = "█" * filled + "░" * (12 - filled)
        winner_badge = " 🏆" if (is_closed and max_votes > 0 and count == max_votes) else ""
        lines.append(
            f"{POLL_NUM_EMOJIS[idx]} **{opt_text}**{winner_badge}\n"
            f"`{bar}` **{pct:.1f}%** (`{count}`)"
        )

    meta_parts = [f"🗳️ **{total_votes}** vote{'s' if total_votes != 1 else ''}"]
    meta_parts.append("Multiple Choice" if allow_multiple else "Single Choice")
    if is_closed:
        meta_parts.append("🔒 **Closed**")
    elif ends_at > 0:
        meta_parts.append(f"⏳ Ends <t:{ends_at}:R>")

    lines.append(f"\n{' • '.join(meta_parts)}")

    embed = SizedEmbed(
        title=f"📊 {question.strip()}",
        description="\n".join(lines)[:4096],
        color=0x95A5A6 if is_closed else 0x5865F2,
        timestamp=datetime.now(timezone.utc),
    )
    if image_url and image_url.startswith(("http://", "https://")):
        embed.set_image(url=image_url)
    if guild:
        embed.set_footer(
            text=f"{guild.name} • Community Poll",
            icon_url=guild.icon.url if guild.icon else None,
        )
    return embed


class PollView(SafeView):
    def __init__(self, option_count: int = 5, closed: bool = False):
        super().__init__(timeout=None)
        for idx in range(min(max(option_count, 2), 5)):
            btn = discord.ui.Button(
                style=discord.ButtonStyle.secondary,
                emoji=POLL_NUM_EMOJIS[idx],
                custom_id=f"poll_vote:{idx}",
                disabled=closed,
                row=0,
            )
            btn.callback = self._make_vote_callback(idx)
            self.add_item(btn)

        close_btn = discord.ui.Button(
            style=discord.ButtonStyle.danger,
            label="End",
            emoji="🔒",
            custom_id="poll_close",
            disabled=closed,
            row=1,
        )
        close_btn.callback = self._close_callback
        self.add_item(close_btn)

    def _make_vote_callback(self, option_idx: int):
        async def callback(interaction: discord.Interaction):
            await handle_poll_vote(interaction, option_idx)
        return callback

    async def _close_callback(self, interaction: discord.Interaction):
        await handle_poll_close(interaction)


def get_poll_state(message_id: int) -> Optional[Dict[str, Any]]:
    with get_db() as conn:
        c = conn.cursor()
        c.execute(
            """
            SELECT channel_id, guild_id, creator_id, question, description,
                   options_packed, image_url, allow_multiple, ends_at, is_closed
            FROM polls WHERE message_id = ?
            """,
            (message_id,),
        )
        row = c.fetchone()
        if not row:
            return None
        options = unpack_options(row[5])
        c.execute(
            "SELECT option_index, COUNT(*) FROM poll_votes WHERE message_id = ? GROUP BY option_index",
            (message_id,),
        )
        counts_map = dict(c.fetchall())
        counts = [counts_map.get(i, 0) for i in range(len(options))]
        return {
            "message_id": message_id,
            "channel_id": row[0],
            "guild_id": row[1],
            "creator_id": row[2],
            "question": row[3],
            "description": row[4] or "",
            "options": options,
            "image_url": row[6] or "",
            "allow_multiple": bool(row[7]),
            "ends_at": row[8] or 0,
            "is_closed": bool(row[9]),
            "counts": counts,
        }


async def refresh_poll_message(guild: Optional[discord.Guild], message: discord.Message, state: Dict[str, Any]):
    embed = build_poll_embed(
        guild=guild,
        question=state["question"],
        description=state["description"],
        options=state["options"],
        vote_counts=state["counts"],
        allow_multiple=state["allow_multiple"],
        ends_at=state["ends_at"],
        is_closed=state["is_closed"],
        image_url=state["image_url"],
    )
    view = PollView(option_count=len(state["options"]), closed=state["is_closed"])
    await message.edit(embed=embed, view=view)


def schedule_debounced_poll_refresh(guild: Optional[discord.Guild], message: discord.Message):
    msg_id = message.id
    existing = POLL_UPDATE_TASKS.get(msg_id)
    if existing and not existing.done():
        return

    async def _worker():
        await asyncio.sleep(1.5)
        try:
            state = await asyncio.to_thread(get_poll_state,msg_id)
            if state:
                await refresh_poll_message(guild, message, state)
        except Exception:
            pass
        finally:
            POLL_UPDATE_TASKS.pop(msg_id, None)

    POLL_UPDATE_TASKS[msg_id] = asyncio.create_task(_worker())


async def handle_poll_vote(interaction: discord.Interaction, option_idx: int):
    if not interaction.message:
        return
    msg_id = interaction.message.id
    user_id = interaction.user.id

    await interaction.response.defer(ephemeral=True,thinking=True)
    def cast_vote_db():
        with get_db() as conn:
            conn.execute("BEGIN IMMEDIATE")
            c = conn.cursor()
            c.execute("SELECT options_packed, allow_multiple, is_closed, ends_at FROM polls WHERE message_id = ?", (msg_id,))
            row = c.fetchone()
            if not row:
                raise RoomError("❌ Poll data not found.")
            options = unpack_options(row[0])
            allow_multiple = bool(row[1])
            is_closed = bool(row[2]) or (row[3] and row[3]<=time.time())

            if is_closed:
                raise RoomError("🔒 This poll has already ended.")
            if option_idx < 0 or option_idx >= len(options):
                raise RoomError("❌ Invalid option.")

            c.execute(
                "SELECT 1 FROM poll_votes WHERE message_id = ? AND user_id = ? AND option_index = ?",
                (msg_id, user_id, option_idx),
            )
            already_voted_this = c.fetchone() is not None

            if allow_multiple:
                if already_voted_this:
                    c.execute(
                        "DELETE FROM poll_votes WHERE message_id = ? AND user_id = ? AND option_index = ?",
                        (msg_id, user_id, option_idx),
                    )
                    feedback = f"➖ Removed vote for **{options[option_idx]}**."
                else:
                    c.execute(
                        "INSERT INTO poll_votes (message_id, user_id, option_index) VALUES (?, ?, ?)",
                        (msg_id, user_id, option_idx),
                    )
                    feedback = f"✅ Voted for **{options[option_idx]}**!"
            else:
                c.execute("DELETE FROM poll_votes WHERE message_id = ? AND user_id = ?", (msg_id, user_id))
                if already_voted_this:
                    feedback = f"➖ Removed your vote from **{options[option_idx]}**."
                else:
                    c.execute(
                        "INSERT INTO poll_votes (message_id, user_id, option_index) VALUES (?, ?, ?)",
                        (msg_id, user_id, option_idx),
                    )
                    feedback = f"✅ Vote recorded: **{options[option_idx]}**!"
            conn.commit()
        return feedback
    feedback = await asyncio.to_thread(cast_vote_db)


    await interaction.followup.send(feedback, ephemeral=True)
    schedule_debounced_poll_refresh(interaction.guild, interaction.message)


async def handle_poll_close(interaction: discord.Interaction):
    if not interaction.message or not interaction.guild:
        return
    msg_id = interaction.message.id
    state = await asyncio.to_thread(get_poll_state,msg_id)
    if not state:
        return await interaction.response.send_message("❌ Poll not found.", ephemeral=True)

    member = interaction.user if isinstance(interaction.user, discord.Member) else None
    is_admin = bool(member and member.guild_permissions.manage_messages)
    if not is_admin and interaction.user.id != state["creator_id"]:
        return await interaction.response.send_message(
            "❌ Only the poll creator or moderators can close this poll.",
            ephemeral=True,
        )

    await interaction.response.defer(ephemeral=True,thinking=True)
    await asyncio.to_thread(sql,"UPDATE polls SET is_closed=1 WHERE message_id=?",(msg_id,))
    state = await asyncio.to_thread(get_poll_state,msg_id)


    await refresh_poll_message(interaction.guild, interaction.message, state)
    await interaction.followup.send("🔒 Poll closed and final results locked!", ephemeral=True)


class PollCreatorModal(SafeModal, title="Create Community Poll"):
    def __init__(
        self,
        target_channel: discord.TextChannel,
        duration_minutes: int,
        allow_multiple: bool,
        image_url: str = "",
    ):
        super().__init__()
        self.target_channel = target_channel
        self.duration_minutes = duration_minutes
        self.allow_multiple = allow_multiple
        self.image_url = image_url

        self.question_input = discord.ui.TextInput(
            label="Poll Question",
            style=discord.TextStyle.short,
            required=True,
            max_length=200,
            placeholder="e.g. Which unit should get buffed next?",
        )
        self.options_input = discord.ui.TextInput(
            label="Options (1 per line, 2-5 total)",
            style=discord.TextStyle.paragraph,
            required=True,
            max_length=400,
            placeholder="Option 1\nOption 2\nOption 3",
        )
        self.desc_input = discord.ui.TextInput(
            label="Extra Details (Optional)",
            style=discord.TextStyle.paragraph,
            required=False,
            max_length=600,
            placeholder="Optional context shown above the choices...",
        )
        self.add_item(self.question_input)
        self.add_item(self.options_input)
        self.add_item(self.desc_input)

    async def on_submit(self, interaction: discord.Interaction):
        options = unpack_options(self.options_input.value)[:5]
        if len(options) < 2:
            return await interaction.response.send_message(
                "❌ Please enter at least **2 options** (each on a new line).",
                ephemeral=True,
            )

        ends_at = int(time.time()) + (self.duration_minutes * 60) if self.duration_minutes > 0 else 0
        counts = [0] * len(options)

        embed = build_poll_embed(
            guild=interaction.guild,
            question=self.question_input.value,
            description=self.desc_input.value,
            options=options,
            vote_counts=counts,
            allow_multiple=self.allow_multiple,
            ends_at=ends_at,
            is_closed=False,
            image_url=self.image_url,
        )
        view = PollView(option_count=len(options), closed=False)
        await interaction.response.defer(ephemeral=True,thinking=True)
        sent = await self.target_channel.send(embed=embed, view=view)

        def insert_poll_db():
            with get_db() as conn:
                conn.execute(
                    """
                    INSERT INTO polls (
                        message_id, channel_id, guild_id, creator_id, question,
                        description, options_packed, image_url, allow_multiple, ends_at, is_closed
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                    """,
                    (
                        sent.id,
                        self.target_channel.id,
                        interaction.guild.id,
                        interaction.user.id,
                        self.question_input.value.strip(),
                        self.desc_input.value.strip(),
                        pack_options(options),
                        self.image_url,
                        1 if self.allow_multiple else 0,
                        ends_at,
                    ),
                )
                conn.commit()
        await asyncio.to_thread(insert_poll_db)


        await interaction.followup.send(
            f"✅ Poll launched in {self.target_channel.mention}! [Jump to Poll]({sent.jump_url})",
            ephemeral=True,
        )


# -------------------------------------------------------------
# 12. Event Scheduling System (/event, /event_image, Follow)
# -------------------------------------------------------------
def parse_msk_datetime(raw: str) -> Optional[int]:
    raw = raw.strip()
    now_msk = datetime.now(MSK_TZ)
    for fmt in ("%d.%m.%Y %H:%M", "%d/%m.%Y %H:%M", "%Y-%m-%d %H:%M"):
        try:
            dt = datetime.strptime(raw, fmt).replace(tzinfo=MSK_TZ)
            return int(dt.timestamp())
        except ValueError:
            pass
    for fmt in ("%d.%m %H:%M", "%d/%m %H:%M"):
        try:
            parsed = datetime.strptime(raw, fmt)
            dt = parsed.replace(year=now_msk.year, tzinfo=MSK_TZ)
            return int(dt.timestamp())
        except ValueError:
            pass
    try:
        parsed = datetime.strptime(raw, "%H:%M")
        dt = now_msk.replace(hour=parsed.hour, minute=parsed.minute, second=0, microsecond=0)
        if dt <= now_msk:
            dt += timedelta(days=1)
        return int(dt.timestamp())
    except ValueError:
        return None


def build_event_embed(
    guild: Optional[discord.Guild],
    title: str,
    subtitle: str,
    description: str,
    start_ts: int,
    followers_count: int,
    image_url: str = "",
    started: bool = False,
) -> discord.Embed:
    header_parts = []
    if subtitle and subtitle.strip():
        header_parts.append(f"-# {subtitle.strip()}")
    if description and description.strip():
        header_parts.append(description.strip())

    status_line = (
        f"🔴 **EVENT IS LIVE NOW!** • Started <t:{start_ts}:R>"
        if started
        else f"🗓️ **Starts:** <t:{start_ts}:F> (<t:{start_ts}:R>)"
    )
    header_parts.append(f"\n{status_line}")

    embed = SizedEmbed(
        title=f"📅 {title.strip()}",
        description="\n".join(header_parts),
        color=0x2ECC71 if started else 0xEB459E,
    )
    if image_url and image_url.startswith(("http://", "https://")):
        embed.set_image(url=image_url)
    embed.set_footer(
        text=f"🔔 {followers_count} Following • Local time shown automatically",
        icon_url=guild.icon.url if (guild and guild.icon) else None,
    )
    return embed


class EventFollowView(SafeView):
    def __init__(self, count: int = 0, disabled: bool = False):
        super().__init__(timeout=None)
        btn = discord.ui.Button(
            style=discord.ButtonStyle.primary,
            label=f"Follow ({count})",
            emoji="🔔",
            custom_id="event_follow",
            disabled=disabled,
        )
        btn.callback = self.on_follow_click
        self.add_item(btn)

    async def on_follow_click(self, interaction: discord.Interaction):
        if not interaction.message or not interaction.guild or not isinstance(interaction.user, discord.Member):
            return
        msg_id = interaction.message.id
        await interaction.response.defer(ephemeral=True,thinking=True)
        def toggle_follow_db():
            with get_db() as conn:
                conn.execute("BEGIN IMMEDIATE")
                c = conn.cursor()
                c.execute(
                    """
                    SELECT role_id, title, subtitle, description, image_url, start_ts, remind_minutes, started
                    FROM scheduled_events WHERE message_id = ?
                    """,
                    (msg_id,),
                )
                ev = c.fetchone()
                if not ev:
                    raise RoomError("❌ Event data not found.")

                role_id, title, subtitle, desc, img_url, start_ts, remind_min, started = ev
                c.execute(
                    "SELECT 1 FROM event_followers WHERE message_id = ? AND user_id = ?",
                    (msg_id, interaction.user.id),
                )
                is_following = c.fetchone() is not None

                role = interaction.guild.get_role(role_id) if role_id else None
                require(not started and start_ts>time.time(),"This event has started.")
                require(safe_role(role),"Event role unavailable.")
                if is_following:
                    c.execute(
                        "DELETE FROM event_followers WHERE message_id = ? AND user_id = ?",
                        (msg_id, interaction.user.id),
                    )



                    reply_text = f"🔕 You unfollowed **{title}**."
                else:
                    c.execute(
                        "INSERT INTO event_followers (message_id, user_id) VALUES (?, ?)",
                        (msg_id, interaction.user.id),
                    )



                    reply_text = (
                        f"🔔 You are now following **{title}**! "
                        f"You will be pinged **{remind_min} min** before start."
                    )

                c.execute("SELECT COUNT(*) FROM event_followers WHERE message_id = ?", (msg_id,))
                new_count = c.fetchone()[0]
                conn.commit()
            return role,is_following,title,subtitle,desc,start_ts,new_count,img_url,started,reply_text
        role,is_following,title,subtitle,desc,start_ts,new_count,img_url,started,reply_text = await asyncio.to_thread(toggle_follow_db)
        if is_following:
            await interaction.user.remove_roles(role,reason="Event unfollowed")
        else:
            await interaction.user.add_roles(role,reason="Event followed")


        embed = build_event_embed(
            guild=interaction.guild,
            title=title,
            subtitle=subtitle or "",
            description=desc or "",
            start_ts=start_ts,
            followers_count=new_count,
            image_url=img_url or "",
            started=bool(started),
        )
        view = EventFollowView(count=new_count, disabled=bool(started))
        await interaction.followup.send(reply_text, ephemeral=True)
        try:
            await interaction.message.edit(embed=embed, view=view)
        except Exception:
            pass


class EventComposerModal(SafeModal):
    def __init__(
        self,
        target_channel: discord.TextChannel,
        role: discord.Role,
        remind_before: int,
        image_url: str = "",
        edit_message: Optional[discord.Message] = None,
        defaults: Optional[Dict[str, str]] = None,
    ):
        super().__init__(title="Edit Event" if edit_message else "Schedule Event")
        self.target_channel = target_channel
        self.role = role
        self.remind_before = remind_before
        self.image_url = image_url
        self.edit_message = edit_message
        d = defaults or {}

        default_dt = d.get(
            "start_str",
            (datetime.now(MSK_TZ) + timedelta(hours=1)).strftime("%d.%m.%Y %H:%M"),
        )
        self.title_input = discord.ui.TextInput(
            label="Event Title",
            style=discord.TextStyle.short,
            required=True,
            max_length=120,
            default=d.get("title", ""),
        )
        self.subtitle_input = discord.ui.TextInput(
            label="Subtitle (Optional)",
            style=discord.TextStyle.short,
            required=False,
            max_length=150,
            default=d.get("subtitle", ""),
        )
        self.time_input = discord.ui.TextInput(
            label="Start Time MSK (DD.MM.YYYY HH:MM)",
            style=discord.TextStyle.short,
            required=True,
            max_length=25,
            default=default_dt,
        )
        self.desc_input = discord.ui.TextInput(
            label="Event Description",
            style=discord.TextStyle.paragraph,
            required=True,
            max_length=2500,
            default=d.get("description", ""),
        )
        self.add_item(self.title_input)
        self.add_item(self.subtitle_input)
        self.add_item(self.time_input)
        self.add_item(self.desc_input)

    async def on_submit(self, interaction: discord.Interaction):
        start_ts = parse_msk_datetime(self.time_input.value)
        if not start_ts:
            return await interaction.response.send_message(
                "❌ Invalid date format. Use `DD.MM.YYYY HH:MM` (Moscow Time, e.g. `15.11.2026 19:30`).",
                ephemeral=True,
            )

        await interaction.response.defer(ephemeral=True,thinking=True)
        if self.edit_message:
            def edit_event_db():
                with get_db() as conn:
                    c = conn.cursor()
                    c.execute("SELECT COUNT(*) FROM event_followers WHERE message_id = ?", (self.edit_message.id,))
                    f_count = c.fetchone()[0]
                    c.execute(
                        """
                        UPDATE scheduled_events
                        SET title = ?, subtitle = ?, description = ?, start_ts = ?, reminded = 0, started = 0
                        WHERE message_id = ?
                        """,
                        (
                            self.title_input.value.strip(),
                            self.subtitle_input.value.strip(),
                            self.desc_input.value.strip(),
                            start_ts,
                            self.edit_message.id,
                        ),
                    )
                    conn.commit()
                return f_count
            f_count = await asyncio.to_thread(edit_event_db)


            embed = build_event_embed(
                guild=interaction.guild,
                title=self.title_input.value,
                subtitle=self.subtitle_input.value,
                description=self.desc_input.value,
                start_ts=start_ts,
                followers_count=f_count,
                image_url=self.image_url,
                started=False,
            )
            await self.edit_message.edit(embed=embed, view=EventFollowView(count=f_count, disabled=False))
            return await interaction.followup.send("✅ Event updated!", ephemeral=True)

        embed = build_event_embed(
            guild=interaction.guild,
            title=self.title_input.value,
            subtitle=self.subtitle_input.value,
            description=self.desc_input.value,
            start_ts=start_ts,
            followers_count=0,
            image_url=self.image_url,
            started=False,
        )
        sent = await self.target_channel.send(embed=embed, view=EventFollowView(count=0, disabled=False))
        def insert_event_db():
            with get_db() as conn:
                conn.execute(
                    """
                    INSERT INTO scheduled_events (
                        message_id, channel_id, guild_id, role_id, title,
                        subtitle, description, image_url, start_ts, remind_minutes, reminded, started
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0)
                    """,
                    (
                        sent.id,
                        self.target_channel.id,
                        interaction.guild.id,
                        self.role.id,
                        self.title_input.value.strip(),
                        self.subtitle_input.value.strip(),
                        self.desc_input.value.strip(),
                        self.image_url,
                        start_ts,
                        self.remind_before,
                    ),
                )
                conn.commit()
        await asyncio.to_thread(insert_event_db)


        await interaction.followup.send(
            f"✅ Event scheduled for <t:{start_ts}:F>! [Jump to Event]({sent.jump_url})",
            ephemeral=True,
        )


# -------------------------------------------------------------
# 13. Starboard / Ideas Showcase System (O(1) Deduplication)
# -------------------------------------------------------------
def build_showcase_embed(message: discord.Message, stars: int) -> discord.Embed:
    if stars >= 50:
        color, badge = 0x9B59B6, "🟣 LEGENDARY IDEA"
    elif stars >= 25:
        color, badge = 0xE67E22, "🔥 TRENDING HIT"
    else:
        color, badge = 0xF1C40F, "🌟 COMMUNITY CHOICE"

    content = message.content.strip()
    formatted = f">>> {content}" if content else "*[Media Submission]*"

    embed = SizedEmbed(
        description=f"**{badge}**\n{formatted}",
        color=color,
        timestamp=message.created_at,
    )
    embed.set_author(
        name=message.author.display_name,
        url=message.jump_url,
        icon_url=message.author.display_avatar.url,
    )
    for att in message.attachments:
        if att.content_type and att.content_type.startswith("image/"):
            embed.set_image(url=att.url)
            break

    embed.set_footer(text=f"⭐ {stars} • #{message.channel.name}")
    return embed


def build_showcase_view(jump_url: str, stars: int) -> discord.ui.View:
    view = discord.ui.View()
    view.add_item(
        discord.ui.Button(
            style=discord.ButtonStyle.secondary,
            label=f"⭐ {stars}",
            disabled=True,
        )
    )
    view.add_item(
        discord.ui.Button(
            style=discord.ButtonStyle.link,
            label="Original Post",
            emoji="🔗",
            url=jump_url,
        )
    )
    return view


async def process_starboard_reaction(payload: discord.RawReactionActionEvent, is_add: bool):
    if not payload.guild_id or str(payload.emoji) != "⭐":
        return
    if bot.user and payload.user_id == bot.user.id:
        return

    guild = bot.get_guild(payload.guild_id)
    if not guild:
        return
    settings = get_guild_settings(guild.id)
    ideas_ch_id = settings["ideas_channel_id"]
    showcase_ch_id = settings["showcase_channel_id"]
    threshold = settings["star_threshold"]

    if not ideas_ch_id or not showcase_ch_id:
        return
    if payload.channel_id not in (ideas_ch_id, showcase_ch_id):
        return

    lock = STARBOARD_LOCKS.setdefault(payload.guild_id, asyncio.Lock())
    async with lock:
        if payload.channel_id!=ideas_ch_id:
            return
        orig_id = payload.message_id
        ch = guild.get_channel(ideas_ch_id)
        showcase = guild.get_channel(showcase_ch_id)
        if not isinstance(ch,discord.TextChannel) or not isinstance(showcase,discord.TextChannel):
            return
        row = await asyncio.to_thread(sql,"SELECT showcase_message_id FROM starboard_entries WHERE orig_message_id=?",(orig_id,),True)
        if not row and not is_add:
            return
        try:
            msg = await ch.fetch_message(orig_id)
            reaction = discord.utils.get(msg.reactions,emoji="⭐")
            stars = max(0,reaction.count-int(reaction.me)) if reaction else 0
            card = dict(embed=build_showcase_embed(msg,stars),view=build_showcase_view(msg.jump_url,stars))
            if row:
                try:
                    await showcase.get_partial_message(row[0]).edit(**card)
                    await asyncio.to_thread(sql,"UPDATE starboard_entries SET stars_count=? WHERE orig_message_id=?",(stars,orig_id))
                    return
                except discord.NotFound:
                    await asyncio.to_thread(sql,"DELETE FROM starboard_entries WHERE orig_message_id=?",(orig_id,))
            if stars>=threshold:
                sent = await showcase.send(**card)
                await asyncio.to_thread(sql,"""INSERT OR REPLACE INTO starboard_entries
                    (orig_message_id,showcase_message_id,guild_id,channel_id,stars_count) VALUES(?,?,?,?,?)""",
                    (orig_id,sent.id,guild.id,ideas_ch_id,stars))
        except discord.HTTPException as exc:
            report("showcase",exc)


# -------------------------------------------------------------
# 13B. Exclusive Reaction Roles System (Polished Card UI)
# -------------------------------------------------------------
REACTION_ROLE_LOCKS = weakref.WeakValueDictionary()


def resolve_emoji_from_raw(guild: discord.Guild, raw: str) -> Optional[Any]:
    raw = raw.strip()
    if not raw:
        return None
    m = re.match(r"^<a?:([a-zA-Z0-9_]+):(\d+)>$", raw)
    if m:
        em = guild.get_emoji(int(m.group(2))) or bot.get_emoji(int(m.group(2)))
        return em or discord.PartialEmoji(name=m.group(1), id=int(m.group(2)), animated=raw.startswith("<a:"))
    name_clean = raw.strip(":")
    for em in guild.emojis:
        if em.name.lower() == name_clean.lower():
            return em
    return raw


def normalize_reaction_emoji_key(emoji: Any) -> str:
    em_id = getattr(emoji, "id", None)
    if em_id:
        return f"id:{em_id}"
    return f"str:{str(emoji)}"


def build_reaction_role_embed(
    guild: discord.Guild,
    title: str,
    description: str,
    items: List[Tuple[str, str, int, str]],
    image_url: str = "",
    required_role_ids: Optional[List[int]] = None,
    color: int = 0x5865F2,
) -> discord.Embed:
    """Renders a clean, structured reaction-role card with aligned badges, descriptions, and access rules."""
    clean_title = (title or "Choose Your Role").strip()
    if not clean_title[0:2].isascii():
        display_title = clean_title
    else:
        display_title = f"🎭 {clean_title}"

    desc_blocks: List[str] = []
    if description and description.strip():
        desc_blocks.append(description.strip())

    desc_blocks.append(
        "-# Click a reaction below to claim your role • Selecting another automatically switches it"
    )

    embed = SizedEmbed(
        title=display_title,
        description="\n\n".join(desc_blocks),
        color=color,
    )

    if guild.icon:
        embed.set_author(name=f"{guild.name} • Self-Assign Roles", icon_url=guild.icon.url)
    else:
        embed.set_author(name=f"{guild.name} • Self-Assign Roles")

    if items:
        role_rows: List[str] = []
        for _, e_raw, rid, label in items:
            if label and label.strip():
                role_rows.append(f"> {e_raw} **┊** <@&{rid}> — *{label.strip()}*")
            else:
                role_rows.append(f"> {e_raw} **┊** <@&{rid}>")

        # Split cleanly into columns if > 10 roles so the card never feels tall or cramped
        if len(role_rows) > 10:
            mid = (len(role_rows) + 1) // 2
            embed.add_field(
                name=f"✨ Available Roles ({len(role_rows)})",
                value="\n".join(role_rows[:mid]),
                inline=True,
            )
            embed.add_field(
                name="\u200b",
                value="\n".join(role_rows[mid:]),
                inline=True,
            )
        else:
            embed.add_field(
                name=f"✨ Available Roles ({len(role_rows)})",
                value="\n".join(role_rows),
                inline=False,
            )

    if required_role_ids:
        req_str = " or ".join(f"<@&{rid}>" for rid in required_role_ids)
        embed.add_field(
            name="🔒 Access Requirement",
            value=f"> Must hold {req_str} to claim a role",
            inline=False,
        )

    if image_url and image_url.startswith(("http://", "https://")):
        embed.set_image(url=image_url)

    embed.set_footer(
        text="Single-Selection Mode • Remove reaction to unequip",
        icon_url=guild.icon.url if guild.icon else None,
    )
    return embed


class ReactionRoleAddOptionModal(SafeModal, title="Bind Emoji to Selected Role"):
    emoji_input = discord.ui.TextInput(
        label="Emoji (Custom :name: or Standard Emoji)",
        style=discord.TextStyle.short,
        required=True,
        max_length=80,
        placeholder="e.g. :w1_win: or 🔥 or <:emoji:123456>",
    )
    note_input = discord.ui.TextInput(
        label="Short Note / Label (Optional)",
        style=discord.TextStyle.short,
        required=False,
        max_length=80,
        placeholder="e.g. Updates & Patch Notes Ping",
    )

    def __init__(self, builder: "ReactionRoleBuilderView", role: discord.Role):
        super().__init__()
        self.builder = builder
        self.role = role

    async def on_submit(self, interaction: discord.Interaction):
        if not interaction.guild:
            return
        guild = interaction.guild
        emoji_obj = resolve_emoji_from_raw(guild, self.emoji_input.value)
        if not emoji_obj:
            return await interaction.response.send_message(
                f"❌ Could not recognize emoji `{self.emoji_input.value}`.",
                ephemeral=True,
            )

        e_key = normalize_reaction_emoji_key(emoji_obj)
        e_raw = str(emoji_obj)
        note = self.note_input.value.strip()

        self.builder.items = [
            it for it in self.builder.items
            if it[0] != e_key and it[2] != self.role.id
        ]
        if len(self.builder.items) >= 20:
            return await interaction.response.send_message(
                "❌ Discord allows up to **20** reactions per message.",
                ephemeral=True,
            )

        self.builder.items.append((e_key, e_raw, self.role.id, note, emoji_obj))
        await interaction.response.edit_message(
            content=self.builder.build_status_text(),
            embed=self.builder.build_preview_embed(),
            view=self.builder,
        )


class ReactionRoleEditTextModal(SafeModal, title="Edit Post Title & Description"):
    title_input = discord.ui.TextInput(
        label="Post Title",
        style=discord.TextStyle.short,
        required=True,
        max_length=150,
    )
    desc_input = discord.ui.TextInput(
        label="Description (Optional)",
        style=discord.TextStyle.paragraph,
        required=False,
        max_length=1500,
    )
    color_input = discord.ui.TextInput(
        label="Accent Color Hex (Optional, e.g. #5865F2)",
        style=discord.TextStyle.short,
        required=False,
        max_length=10,
        placeholder="#5865F2",
    )

    def __init__(self, builder: "ReactionRoleBuilderView"):
        super().__init__()
        self.builder = builder
        self.title_input.default = builder.title
        self.desc_input.default = builder.description
        self.color_input.default = f"#{builder.color:06X}"

    async def on_submit(self, interaction: discord.Interaction):
        self.builder.title = self.title_input.value.strip() or "Choose Your Role"
        self.builder.description = self.desc_input.value.strip()
        raw_hex = self.color_input.value.strip().lstrip("#")
        if re.fullmatch(r"[0-9a-fA-F]{6}", raw_hex):
            self.builder.color = int(raw_hex, 16)
        await interaction.response.edit_message(
            content=self.builder.build_status_text(),
            embed=self.builder.build_preview_embed(),
            view=self.builder,
        )


class ReactionRoleQuickEmojiSelectView(SafeView):
    def __init__(self, builder: "ReactionRoleBuilderView", role: discord.Role, guild_emojis: List[discord.Emoji]):
        super().__init__(timeout=90)
        self.builder = builder
        self.role = role
        self.emoji_lookup = {str(e.id): e for e in guild_emojis}

        options = [
            discord.SelectOption(
                label=f":{e.name}:"[:80],
                value=str(e.id),
                emoji=e,
                description=f"Bind to @{role.name[:60]}",
            )
            for e in guild_emojis[:25]
        ]
        sel = discord.ui.Select(
            placeholder=f"🎨 Pick a custom server emoji for @{role.name[:40]}...",
            options=options,
            row=0,
        )
        sel.callback = self.on_pick_emoji
        self.add_item(sel)

    @discord.ui.button(label="Type Emoji & Note Instead", style=discord.ButtonStyle.secondary, emoji="⌨️", row=1)
    async def type_instead_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.send_modal(ReactionRoleAddOptionModal(self.builder, self.role))

    async def on_pick_emoji(self, interaction: discord.Interaction):
        eid = interaction.data["values"][0]
        em_obj = self.emoji_lookup.get(eid)
        if not em_obj:
            return await interaction.response.send_message("❌ Emoji not found.", ephemeral=True)

        e_key = normalize_reaction_emoji_key(em_obj)
        e_raw = str(em_obj)
        self.builder.items = [
            it for it in self.builder.items
            if it[0] != e_key and it[2] != self.role.id
        ]
        if len(self.builder.items) >= 20:
            return await interaction.response.send_message("❌ Maximum 20 reactions reached.", ephemeral=True)

        self.builder.items.append((e_key, e_raw, self.role.id, "", em_obj))
        await interaction.response.edit_message(
            content=f"✅ Bound {e_raw} ➔ {self.role.mention}! (Return to the builder preview above to add more or click **Publish**)",
            view=None,
        )
        if self.builder.panel_message:
            try:
                await self.builder.panel_message.edit(
                    content=self.builder.build_status_text(),
                    embed=self.builder.build_preview_embed(),
                    view=self.builder,
                )
            except Exception:
                pass


class ReactionRoleBuilderView(SafeView):
    def __init__(
        self,
        guild: discord.Guild,
        target_channel: discord.TextChannel,
        title: str = "Choose Your Role",
        description: str = "",
        image_url: str = "",
        required_role_ids: Optional[List[int]] = None,
        color: int = 0x5865F2,
    ):
        super().__init__(timeout=300)
        self.guild = guild
        self.target_channel = target_channel
        self.title = title
        self.description = description
        self.image_url = image_url
        self.color = color
        self.required_role_ids: List[int] = list(required_role_ids or [])
        self.items: List[Tuple[str, str, int, str, Any]] = []
        self.panel_message: Optional[discord.Message] = None

    def build_status_text(self) -> str:
        req_txt = (
            ", ".join(f"<@&{rid}>" for rid in self.required_role_ids)
            if self.required_role_ids
            else "`None (Everyone can react)`"
        )
        return (
            f"🛠️ **Visual Reaction-Role Builder** ➔ Target: {self.target_channel.mention}\n"
            f"• **Options added:** `{len(self.items)}/20` (Live card preview below)\n"
            f"• **Required Roles (any 1 needed):** {req_txt}\n"
            "Pick a role from the **1st dropdown** to bind an emoji & note to it:"
        )

    def build_preview_embed(self) -> discord.Embed:
        db_items = [(ek, er, rid, lbl) for ek, er, rid, lbl, _ in self.items]
        if not db_items:
            preview = build_reaction_role_embed(
                guild=self.guild,
                title=self.title,
                description=self.description,
                items=[],
                image_url=self.image_url,
                required_role_ids=self.required_role_ids,
                color=self.color,
            )
            preview.insert_field_at(
                0,
                name="✨ Available Roles (0)",
                value="> *No roles added yet — pick a role in the dropdown below!*",
                inline=False,
            )
            return preview
        return build_reaction_role_embed(
            guild=self.guild,
            title=self.title,
            description=self.description,
            items=db_items,
            image_url=self.image_url,
            required_role_ids=self.required_role_ids,
            color=self.color,
        )

    @discord.ui.select(
        cls=discord.ui.RoleSelect,
        placeholder="➕ Step 1: Pick a Role to add to the post...",
        min_values=1,
        max_values=1,
        row=0,
    )
    async def pick_role_to_add(self, interaction: discord.Interaction, select: discord.ui.RoleSelect):
        role = select.values[0]
        require(safe_role(role,interaction.user),"Choose a non-privileged role below your role and the bot.")
        if role.is_default():
            return await interaction.response.send_message("❌ Cannot assign `@everyone`.", ephemeral=True)
        if self.guild.me and self.guild.me.top_role <= role:
            return await interaction.response.send_message(
                f"❌ Bot's highest role must be above **{role.name}** in Server Settings ➔ Roles.",
                ephemeral=True,
            )

        guild_emojis = list(self.guild.emojis)
        if guild_emojis:
            await interaction.response.send_message(
                f"🎨 Choose an emoji for {role.mention} from your server list, or type an emoji + custom label:",
                view=ReactionRoleQuickEmojiSelectView(self, role, guild_emojis),
                ephemeral=True,
            )
        else:
            await interaction.response.send_modal(ReactionRoleAddOptionModal(self, role))

    @discord.ui.select(
        cls=discord.ui.RoleSelect,
        placeholder="🔒 Step 2 (Optional): Pick Required Roles (any 1 needed)...",
        min_values=1,
        max_values=10,
        row=1,
    )
    async def pick_required_roles(self, interaction: discord.Interaction, select: discord.ui.RoleSelect):
        self.required_role_ids = [r.id for r in select.values if not r.is_default()]
        await interaction.response.edit_message(
            content=self.build_status_text(),
            embed=self.build_preview_embed(),
            view=self,
        )

    @discord.ui.button(label="Edit Title / Style", style=discord.ButtonStyle.secondary, emoji="✏️", row=2)
    async def edit_text_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.send_modal(ReactionRoleEditTextModal(self))

    @discord.ui.button(label="Remove Last", style=discord.ButtonStyle.secondary, emoji="↩️", row=2)
    async def undo_last_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self.items:
            return await interaction.response.send_message("⚠️ Nothing to remove.", ephemeral=True)
        self.items.pop()
        await interaction.response.edit_message(
            content=self.build_status_text(),
            embed=self.build_preview_embed(),
            view=self,
        )

    @discord.ui.button(label="Clear Required", style=discord.ButtonStyle.secondary, emoji="🔓", row=2)
    async def clear_req_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.required_role_ids = []
        await interaction.response.edit_message(
            content=self.build_status_text(),
            embed=self.build_preview_embed(),
            view=self,
        )

    @discord.ui.button(label="Publish Post", style=discord.ButtonStyle.success, emoji="🚀", row=3)
    async def publish_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self.items:
            return await interaction.response.send_message(
                "❌ Add at least **1 role** using the dropdown above before publishing!",
                ephemeral=True,
            )

        await interaction.response.defer(ephemeral=True)
        db_items = [(ek, er, rid, lbl) for ek, er, rid, lbl, _ in self.items]
        embed = build_reaction_role_embed(
            guild=self.guild,
            title=self.title,
            description=self.description,
            items=db_items,
            image_url=self.image_url,
            required_role_ids=self.required_role_ids,
            color=self.color,
        )

        try:
            sent = await self.target_channel.send(embed=embed)
        except Exception as e:
            return await interaction.followup.send(f"❌ Failed to send message: `{type(e).__name__}`", ephemeral=True)

        req_packed = ",".join(str(rid) for rid in self.required_role_ids)
        def insert_panel_db():
            with get_db() as conn:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO reaction_role_panels (
                        message_id, channel_id, guild_id, title, description, image_url, color, required_role_ids
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        sent.id,
                        self.target_channel.id,
                        self.guild.id,
                        self.title,
                        self.description,
                        self.image_url,
                        self.color,
                        req_packed,
                    ),
                )
                conn.executemany(
                    """
                    INSERT OR REPLACE INTO reaction_role_items (
                        message_id, emoji_key, emoji_raw, role_id, label
                    )
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    [(sent.id, ek, er, rid, lbl) for ek, er, rid, lbl in db_items],
                )
                conn.commit()
        await asyncio.to_thread(insert_panel_db)


        failed_reacts: List[str] = []
        for _, disp_em, _, _, em_obj in self.items:
            try:
                await sent.add_reaction(em_obj)
                await asyncio.sleep(0.35)
            except Exception:
                failed_reacts.append(disp_em)

        warn_note = (
            f"\n⚠️ Could not pre-react with {', '.join(failed_reacts)}."
            if failed_reacts
            else ""
        )
        await interaction.followup.send(
            f"✅ **Exclusive Reaction Role post published** in {self.target_channel.mention} with **{len(self.items)}** role(s)! "
            f"[Jump to Post]({sent.jump_url}){warn_note}",
            ephemeral=True,
        )
        self.stop()


async def process_reaction_role_event(payload: discord.RawReactionActionEvent, is_add: bool):
    if not payload.guild_id:
        return
    if bot.user and payload.user_id == bot.user.id:
        return

    def lookup_panel_db():
        with get_db() as conn:
            c = conn.cursor()
            c.execute(
                "SELECT required_role_ids FROM reaction_role_panels WHERE message_id = ?",
                (payload.message_id,),
            )
            panel_row = c.fetchone()
            if not panel_row:
                return None, []
            c.execute(
                "SELECT emoji_key, emoji_raw, role_id FROM reaction_role_items WHERE message_id = ?",
                (payload.message_id,),
            )
            rows = c.fetchall()
        return panel_row,rows
    panel_row,rows = await asyncio.to_thread(lookup_panel_db)


    if not rows:
        return

    guild = bot.get_guild(payload.guild_id)
    if not guild:
        return
    member = guild.get_member(payload.user_id)
    if not member:
        try:
            member = await guild.fetch_member(payload.user_id)
        except Exception:
            return
    if member.bot:
        return

    clicked_key = normalize_reaction_emoji_key(payload.emoji)
    panel_map: Dict[str, Tuple[str, int]] = {ek: (er, rid) for ek, er, rid in rows}
    if clicked_key not in panel_map:
        return

    raw_req_ids = panel_row[0] or ""
    required_ids = [int(x) for x in raw_req_ids.split(",") if x.strip().isdigit()]

    lock_key = (payload.message_id, member.id)
    user_lock = REACTION_ROLE_LOCKS.setdefault(lock_key, asyncio.Lock())
    async with user_lock:
        try:
            _, target_role_id = panel_map[clicked_key]
            target_role = guild.get_role(target_role_id)
            if not safe_role(target_role):
                return

            if not is_add:
                if safe_role(target_role) and target_role in member.roles:
                    try:
                        await member.remove_roles(target_role, reason="Reaction role unselected")
                    except Exception:
                        pass
                return

            if required_ids:
                member_role_ids = {r.id for r in member.roles}
                if not any(rid in member_role_ids for rid in required_ids):
                    ch = guild.get_channel(payload.channel_id)
                    if isinstance(ch, discord.TextChannel):
                        try:
                            msg = await ch.fetch_message(payload.message_id)
                            em_obj = resolve_emoji_from_raw(guild, panel_map[clicked_key][0])
                            if em_obj:
                                await msg.remove_reaction(em_obj, member)
                        except Exception:
                            pass
                    return

            all_panel_role_ids = {rid for _, rid in panel_map.values()}
            roles_to_remove = [
                r for r in member.roles
                if safe_role(r) and r.id in all_panel_role_ids and r.id != target_role_id
            ]
            if roles_to_remove:
                try:
                    await member.remove_roles(*roles_to_remove, reason="Exclusive reaction role switched")
                except Exception:
                    pass

            if safe_role(target_role) and target_role not in member.roles:
                try:
                    await member.add_roles(target_role, reason="Exclusive reaction role selected")
                except Exception:
                    pass

            ch = guild.get_channel(payload.channel_id)
            if isinstance(ch, discord.TextChannel):
                try:
                    msg = await ch.fetch_message(payload.message_id)
                    for other_key, (other_raw, _) in panel_map.items():
                        if other_key == clicked_key:
                            continue
                        em_obj = resolve_emoji_from_raw(guild, other_raw)
                        if em_obj:
                            try:
                                await msg.remove_reaction(em_obj, member)
                                await asyncio.sleep(0.25)
                            except Exception:
                                pass
                except Exception:
                    pass
        finally:
            pass


# -------------------------------------------------------------
# 14. Admin Control Panel (/panel) & Setup Views
# -------------------------------------------------------------
class ValueUrlModal(SafeModal, title="Set Official Value List URL"):
    url_input = discord.ui.TextInput(
        label="Value List Website URL",
        style=discord.TextStyle.short,
        required=True,
        max_length=300,
        placeholder="https://cameraman-td.vaultedvaluesx.com/value-list",
    )

    def __init__(self, guild_id: int, current_url: str):
        super().__init__()
        self.guild_id = guild_id
        self.url_input.default = current_url

    async def on_submit(self, interaction: discord.Interaction):
        raw_url = self.url_input.value.strip()
        if not valid_site(raw_url):
            return await interaction.response.send_message(
                "❌ Use an approved HTTPS host.",
                ephemeral=True,
            )
        await asyncio.to_thread(update_guild_settings,self.guild_id, value_list_url=raw_url)
        await interaction.response.defer(ephemeral=True)
        checked, changed = await sync_value_list_from_website(raw_url)
        await interaction.followup.send(
            f"✅ Value List URL updated to `{raw_url}` and synced (**{checked}** units checked, **{changed}** updated)!",
            ephemeral=True,
        )


class ValueSetupView(SafeView):
    def __init__(self, guild_id: int):
        super().__init__(timeout=180)
        self.guild_id = guild_id

    @discord.ui.select(
        cls=discord.ui.ChannelSelect,
        channel_types=[discord.ChannelType.text, discord.ChannelType.news],
        placeholder="📊 Value Changes • Text or Announcement",
        row=0,
    )
    async def select_val_channel(self, interaction: discord.Interaction, select: discord.ui.ChannelSelect):
        await asyncio.to_thread(update_guild_settings,self.guild_id, value_channel_id=select.values[0].id)
        await interaction.response.edit_message(
            content=f"✅ Value Changes channel set to <#{select.values[0].id}>.",
            view=self,
        )
        await sync_value_channel(interaction.guild.get_channel(select.values[0].id))

    @discord.ui.select(
        cls=discord.ui.ChannelSelect,
        channel_types=[discord.ChannelType.text, discord.ChannelType.news],
        placeholder="✍️ Signs Value • Text or Announcement (Auto-Scan)",
        row=1,
    )
    async def select_signs_channel(self, interaction: discord.Interaction, select: discord.ui.ChannelSelect):
        ch_id = select.values[0].id
        await asyncio.to_thread(update_guild_settings,self.guild_id, signs_channel_id=ch_id)
        await interaction.response.defer(ephemeral=True)
        ch_obj = interaction.guild.get_channel(ch_id) if interaction.guild else None
        scanned_msgs, synced_partners = (0, 0)
        if isinstance(ch_obj, discord.TextChannel):
            scanned_msgs, synced_partners = await scan_signs_channel_history(ch_obj)
        await interaction.followup.send(
            f"✅ Signs Value channel set to <#{ch_id}>!\n"
            f"• Scanned **{scanned_msgs}** messages from history and updated **{synced_partners}** partner(s) (`{len(SIGN_PARTNERS_CACHE)}` total in DB).\n"
            f"• New and edited posts in <#{ch_id}> will now auto-update sign percentages automatically!",
            ephemeral=True,
        )

    @discord.ui.select(
        cls=discord.ui.RoleSelect,
        placeholder="🏷️ Select Value Changes Ping Role...",
        row=2,
    )
    async def select_val_ping(self, interaction: discord.Interaction, select: discord.ui.RoleSelect):
        await asyncio.to_thread(update_guild_settings,self.guild_id, value_ping_role_id=select.values[0].id)
        await interaction.response.edit_message(
            content=f"✅ Value Changes ping role set to <@&{select.values[0].id}>.",
            view=self,
        )

    @discord.ui.select(
        cls=discord.ui.RoleSelect,
        placeholder="🛡️ Select Roles Allowed to Edit Values & Signs (Multi)...",
        min_values=1,
        max_values=10,
        row=3,
    )
    async def select_val_managers(self, interaction: discord.Interaction, select: discord.ui.RoleSelect):
        role_ids = [str(r.id) for r in select.values if not r.is_default()]
        await asyncio.to_thread(update_guild_settings,self.guild_id, value_manager_role_ids=",".join(role_ids))
        mentions = ", ".join(f"<@&{rid}>" for rid in role_ids) if role_ids else "`Default (Manage Messages)`"
        await interaction.response.edit_message(
            content=f"✅ Allowed Value & Sign Team roles updated: {mentions}",
            view=self,
        )

    @discord.ui.button(label="Post Value & Sign Hub", style=discord.ButtonStyle.success, emoji="📌", row=4)
    async def post_hub_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not interaction.guild or not isinstance(interaction.channel, discord.TextChannel):
            return
        s = get_guild_settings(self.guild_id)
        site_url = s["value_list_url"]
        embed = SizedEmbed(
            title="💎 Official CMTD Value List, Signs & Trade Hub",
            description=(
                "Check live unit values, partner sign multipliers, and calculate trades without leaving Discord!\n\n"
                "• **🔍 Check Unit Value** — Look up any unit or signed variant (e.g. `Whatenix Baker`, `UTTV`).\n"
                "• **⚖️ Trade Calculator** — Compare **You Give** vs. **You Get** with live partner sign multipliers.\n"
                "• **✍️ Sign Partners** — View all tracked partner sign percentages (`Whatenix`, `Meddyson`, `vivlos`, etc.).\n"
                "• **🏆 Top Values / 📈 Recent Changes** — View top units & latest price/sign updates."
            ),
            color=0x3498DB,
        )
        embed.set_footer(
            text=f"{interaction.guild.name} • {len(VALUE_ITEMS_CACHE)} Units • {len(SIGN_PARTNERS_CACHE)} Sign Partners",
            icon_url=interaction.guild.icon.url if interaction.guild.icon else None,
        )
        sent = await interaction.channel.send(embed=embed, view=ValueHubView(site_url))
        await interaction.response.send_message(
            f"✅ Value & Sign Hub posted in {interaction.channel.mention}! [Jump to Hub]({sent.jump_url})",
            ephemeral=True,
        )

    @discord.ui.button(label="Sync Web + Signs", style=discord.ButtonStyle.primary, emoji="🔄", row=4)
    async def sync_now_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        s = get_guild_settings(self.guild_id)
        await interaction.response.defer(ephemeral=True)
        checked, changed = await sync_value_list_from_website(s["value_list_url"])
        signs_note = ""
        if s.get("signs_channel_id") and interaction.guild:
            sch = interaction.guild.get_channel(s["signs_channel_id"])
            if isinstance(sch, discord.TextChannel):
                sc_msgs, sc_partners = await scan_signs_channel_history(sch)
                signs_note = f"\n• **Signs Channel:** scanned `{sc_msgs}` messages, synced `{sc_partners}` partner(s)."
        await interaction.followup.send(
            f"🔄 **Sync Complete!**\n"
            f"• **Website:** checked `{checked}` items, updated `{changed}` (`{len(VALUE_ITEMS_CACHE)}` total cached).{signs_note}",
            ephemeral=True,
        )

    @discord.ui.button(label="Set Website URL", style=discord.ButtonStyle.secondary, emoji="🌐", row=4)
    async def set_url_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        s = get_guild_settings(self.guild_id)
        await interaction.response.send_modal(ValueUrlModal(self.guild_id, s["value_list_url"]))


def check_voice_admin(i, gid):
    require(i.guild and i.guild.id == gid and i.user.guild_permissions.administrator,
            "Administrator access required on this server.")


def voice_admin_text(g, notice=""):
    roles = [f"<@&{rid}>" for rid in sorted(voice_staff_roles(g.id)) if rid != g.id and g.get_role(rid)]
    channel_id = voice_alert_channel(g.id)
    channel = g.get_channel(channel_id) if channel_id else None
    destination = channel.mention if channel else "Not configured"
    return (
        "**Voice • Staff & Filters**\n"
        "Selected roles can enter hidden rooms, inspect and close rooms, ban creators and pause creation.\n"
        "Only select moderators you trust. Server administrators always retain access.\n\n"
        f"**Staff roles**  {', '.join(roles)[:800] or 'None'}\n"
        f"**Call mod**  {destination}\n"
        f"**Extra blocked words**  {len(voice_words(g.id))}\n\n"
        "Selections save immediately. Selecting roles replaces the previous list.\n"
        + notice
    )


async def update_voice_admin(i, gid, field, value, notice):
    check_voice_admin(i, gid)
    await i.response.defer()
    await save_voice_option(gid, field, value)
    await i.edit_original_response(content=voice_admin_text(i.guild, notice), view=VoiceAdminView(i.guild))


class VoiceWordsModal(SafeModal, title="Voice • Extra blocked words"):
    def __init__(self, gid):
        super().__init__()
        self.gid = gid
        self.words = discord.ui.TextInput(
            label="Comma or new line • blank clears the list",
            style=discord.TextStyle.paragraph, required=False, max_length=4000,
            default="\n".join(voice_words(gid))[:4000],
        )
        self.add_item(self.words)

    async def on_submit(self, interaction):
        check_voice_admin(interaction, self.gid)
        words = parse_voice_words(self.words.value)
        require(len("\n".join(words)) <= 4000, "Shorten the word list.")
        await update_voice_admin(interaction, self.gid, "words", words, "Saved. The built-in filter stays active.")


class VoiceAdminView(SafeView):
    def __init__(self, guild):
        super().__init__(timeout=300)
        self.gid = guild.id
        self.roles.default_values = [
            role for rid in sorted(voice_staff_roles(guild.id))
            if rid != guild.id and (role := guild.get_role(rid))
        ][:25]
        channel_id = voice_alert_channel(guild.id)
        channel = guild.get_channel(channel_id) if channel_id else None
        if isinstance(channel, discord.TextChannel):
            self.channel.default_values = [channel]

    async def interaction_check(self, interaction):
        check_voice_admin(interaction, self.gid)
        return True

    @discord.ui.select(cls=discord.ui.RoleSelect, placeholder="Select staff roles", max_values=25, row=0)
    async def roles(self, interaction, select):
        roles = [interaction.guild.get_role(x.id) for x in select.values]
        require(all(r and not r.is_default() and not r.managed for r in roles),
                "Choose existing staff roles, excluding @everyone and managed roles.")
        await update_voice_admin(interaction, self.gid, "roles", [r.id for r in roles],
                                 "Saved. Active room permissions will refresh automatically.")

    @discord.ui.select(cls=discord.ui.ChannelSelect, channel_types=[discord.ChannelType.text],
                       placeholder="Choose a private moderator channel", row=1)
    async def channel(self, interaction, select):
        g = interaction.guild
        channel = g.get_channel(select.values[0].id)
        require(isinstance(channel, discord.TextChannel), "Choose an existing text channel.")
        require(not channel.permissions_for(g.default_role).view_channel,
                "Choose a private channel hidden from @everyone.")
        perms = channel.permissions_for(g.me)
        require(perms.view_channel and perms.send_messages and perms.embed_links,
                "The bot needs View Channel, Send Messages and Embed Links here.")
        await update_voice_admin(interaction, self.gid, "channel", channel.id, "Moderator channel saved.")

    @discord.ui.button(label="Blocked words", style=discord.ButtonStyle.primary, row=2)
    async def edit_words(self, interaction, button):
        await interaction.response.send_modal(VoiceWordsModal(self.gid))

    @discord.ui.button(label="Clear roles", row=2)
    async def clear_roles(self, interaction, button):
        await update_voice_admin(interaction, self.gid, "roles", [], "Additional staff roles cleared.")

    @discord.ui.button(label="Disable alerts", row=2)
    async def disable_alerts(self, interaction, button):
        await update_voice_admin(interaction, self.gid, "channel", None, "Moderator alerts disabled.")

    @discord.ui.button(label="Back", row=3)
    async def back(self, interaction, button):
        await interaction.response.edit_message(content="**Voice + LFG**", view=TempVoiceSetupView(self.gid))


class TempVoiceSetupView(SafeView):
    @discord.ui.button(label="Staff & Filters", style=discord.ButtonStyle.primary, row=4)
    async def staff_settings(self, interaction, button):
        check_voice_admin(interaction, self.guild_id)
        await interaction.response.edit_message(
            content=voice_admin_text(interaction.guild), view=VoiceAdminView(interaction.guild)
        )

    def __init__(self, guild_id: int):
        super().__init__(timeout=180)
        self.guild_id = guild_id

    @discord.ui.select(
        cls=discord.ui.ChannelSelect,
        channel_types=[discord.ChannelType.voice],
        placeholder="🔊 Select Join-to-Create Voice Channel...",
        row=0,
    )
    async def select_jtc(self, interaction: discord.Interaction, select: discord.ui.ChannelSelect):
        vc_id = select.values[0].id
        require(vc_id not in TEMP_VOICE_CACHE,"Select a permanent voice lobby.")
        await asyncio.to_thread(update_guild_settings,self.guild_id, jtc_channel_id=vc_id)
        await interaction.response.edit_message(
            content=f"Lobby set to <#{vc_id}>. Open Tools → Activity for the guide.",
            view=self,
        )
        await refresh_guide(interaction.guild)

    @discord.ui.select(
        cls=discord.ui.ChannelSelect,
        channel_types=[discord.ChannelType.text],
        placeholder="📣 Select LFG Channel #1 (for Find Squad)...",
        row=1,
    )
    async def select_lfg_1(self, interaction: discord.Interaction, select: discord.ui.ChannelSelect):
        ch_id = select.values[0].id
        await asyncio.to_thread(update_guild_settings,self.guild_id, lfg_channel_1_id=ch_id)
        await interaction.response.edit_message(
            content=f"✅ LFG Channel #1 set to <#{ch_id}>.",
            view=self,
        )

    @discord.ui.select(
        cls=discord.ui.ChannelSelect,
        channel_types=[discord.ChannelType.text],
        placeholder="📣 Select LFG Channel #2 (Optional second LFG)...",
        row=2,
    )
    async def select_lfg_2(self, interaction: discord.Interaction, select: discord.ui.ChannelSelect):
        ch_id = select.values[0].id
        await asyncio.to_thread(update_guild_settings,self.guild_id, lfg_channel_2_id=ch_id)
        await interaction.response.edit_message(
            content=f"✅ LFG Channel #2 set to <#{ch_id}>.",
            view=self,
        )

    @discord.ui.button(label="Clear LFG #2", style=discord.ButtonStyle.secondary, emoji="🧹", row=3)
    async def clear_lfg_2(self, interaction: discord.Interaction, button: discord.ui.Button):
        await asyncio.to_thread(update_guild_settings,self.guild_id, lfg_channel_2_id=None)
        await interaction.response.edit_message(
            content="🧹 LFG Channel #2 cleared.",
            view=self,
        )

    @discord.ui.button(label="Disable Temp Voice", style=discord.ButtonStyle.danger, emoji="🗑️", row=3)
    async def disable_jtc(self, interaction: discord.Interaction, button: discord.ui.Button):
        await asyncio.to_thread(update_guild_settings,self.guild_id, jtc_channel_id=None)
        await interaction.response.edit_message(
            content="Temporary rooms disabled.",
            view=self,
        )
        if VOICE_OPTIONS.get(self.guild_id,{}).get("guide"):
            await manage_guide(interaction.guild)


class AntiScamSetupView(SafeView):
    def __init__(self, guild_id: int):
        super().__init__(timeout=180)
        self.guild_id = guild_id

    @discord.ui.select(
        cls=discord.ui.ChannelSelect,
        channel_types=[discord.ChannelType.text],
        placeholder="📜 Select Security Log Channel...",
        row=0,
    )
    async def select_log_ch(self, interaction: discord.Interaction, select: discord.ui.ChannelSelect):
        await asyncio.to_thread(update_guild_settings,self.guild_id, antiscam_log_channel_id=select.values[0].id)
        await interaction.response.edit_message(
            content=f"✅ Anti-Scam log channel set to <#{select.values[0].id}>.",
            view=self,
        )

    @discord.ui.select(
        placeholder="⏱️ Select Scammer Auto-Timeout Duration...",
        options=[
            discord.SelectOption(label="Delete Message Only (No Timeout)", value="0"),
            discord.SelectOption(label="10 Minutes Timeout", value="10"),
            discord.SelectOption(label="1 Hour Timeout (Recommended)", value="60"),
            discord.SelectOption(label="24 Hours Timeout", value="1440"),
        ],
        row=1,
    )
    async def select_timeout_dur(self, interaction: discord.Interaction, select: discord.ui.Select):
        mins = int(select.values[0])
        await asyncio.to_thread(update_guild_settings,self.guild_id, antiscam_timeout_mins=mins)
        desc = "Delete only" if mins == 0 else f"{mins} minutes"
        await interaction.response.edit_message(
            content=f"✅ Auto-timeout duration set to **{desc}**.",
            view=self,
        )

    @discord.ui.select(
        cls=discord.ui.RoleSelect,
        placeholder="🏷️ Select Clan Tag Reward Role (Opt-In)...",
        row=2,
    )
    async def select_clan_tag_role(self, interaction: discord.Interaction, select: discord.ui.RoleSelect):
        await asyncio.to_thread(update_guild_settings,self.guild_id, clan_tag_role_id=select.values[0].id)
        await interaction.response.edit_message(
            content=f"✅ Server Clan Tag reward role set to <@&{select.values[0].id}>.",
            view=self,
        )

    @discord.ui.button(label="Toggle Anti-Scam", style=discord.ButtonStyle.primary, emoji="🛡️", row=3)
    async def toggle_shield_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        s = get_guild_settings(self.guild_id)
        new_state = not s["antiscam_enabled"]
        await asyncio.to_thread(update_guild_settings,self.guild_id, antiscam_enabled=new_state)
        state_word = "ENABLED 🟢" if new_state else "DISABLED ⚪"
        await interaction.response.edit_message(
            content=f"🛡️ Anti-Scam Phishing Shield is now **{state_word}**.",
            view=self,
        )

    @discord.ui.button(label="Toggle Clan Tag Role", style=discord.ButtonStyle.secondary, emoji="🏷️", row=3)
    async def toggle_clan_tag_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        s = get_guild_settings(self.guild_id)
        new_state = not s.get("clan_tag_enabled", False)
        if new_state and not s.get("clan_tag_role_id"):
            return await interaction.response.send_message(
                "❌ Select a **Clan Tag Reward Role** in the dropdown above first!",
                ephemeral=True,
            )
        await asyncio.to_thread(update_guild_settings,self.guild_id, clan_tag_enabled=new_state)
        state_word = "ENABLED 🟢" if new_state else "DISABLED ⚪"
        await interaction.response.edit_message(
            content=f"🏷️ Server Clan Tag Auto-Role is now **{state_word}**.",
            view=self,
        )


class LockdownSetupView(SafeView):
    def __init__(self, guild_id: int):
        super().__init__(timeout=180)
        self.guild_id = guild_id

    @discord.ui.select(
        cls=discord.ui.ChannelSelect,
        channel_types=[
            discord.ChannelType.text,
            discord.ChannelType.voice,
            discord.ChannelType.category,
            discord.ChannelType.forum,
            discord.ChannelType.stage_voice,
        ],
        placeholder="📋 Toggle Channel or Category in Lockdown Whitelist...",
        row=0,
    )
    async def toggle_ignore_select(self, interaction: discord.Interaction, select: discord.ui.ChannelSelect):
        chosen = select.values[0]
        is_cat = chosen.type == discord.ChannelType.category
        added = await asyncio.to_thread(toggle_lockdown_whitelist,self.guild_id, chosen.id, "category" if is_cat else "channel")
        status = "Added to" if added else "Removed from"
        await interaction.response.edit_message(
            content=f"📋 **{status}** lockdown whitelist: <#{chosen.id}> (`{'Category' if is_cat else 'Channel'}`).",
            view=self,
        )


async def build_panel_embed(guild: discord.Guild) -> discord.Embed:
    s = get_guild_settings(guild.id)
    ideas = f"<#{s['ideas_channel_id']}>" if s["ideas_channel_id"] else "`Not Set`"
    showcase = f"<#{s['showcase_channel_id']}>" if s["showcase_channel_id"] else "`Not Set`"
    wfl = f"<#{s['wfl_channel_id']}>" if s["wfl_channel_id"] else "`Not Set`"
    jtc = f"<#{s['jtc_channel_id']}>" if s["jtc_channel_id"] else "`Not Set`"
    val_ch = f"<#{s['value_channel_id']}>" if s["value_channel_id"] else "`Not Set`"
    signs_ch = f"<#{s['signs_channel_id']}>" if s.get("signs_channel_id") else "`Not Set`"
    val_role = f"<@&{s['value_ping_role_id']}>" if s["value_ping_role_id"] else "`Not Set`"
    booster = f"<@&{s['booster_role_id']}>" if s["booster_role_id"] else "`Not Set`"
    autorole = f"<@&{s['autorole_id']}>" if s["autorole_id"] else "`Not Set`"

    lfg_list = []
    if s.get("lfg_channel_1_id"):
        lfg_list.append(f"<#{s['lfg_channel_1_id']}>")
    if s.get("lfg_channel_2_id"):
        lfg_list.append(f"<#{s['lfg_channel_2_id']}>")
    lfg_display = ", ".join(lfg_list) if lfg_list else "`Not Set`"

    mgr_ids = get_value_manager_role_ids(guild.id)
    val_mgr_txt = ", ".join(f"<@&{rid}>" for rid in mgr_ids[:4]) if mgr_ids else "`Default (Manage Messages)`"
    if len(mgr_ids) > 4:
        val_mgr_txt += f" (+{len(mgr_ids) - 4})"

    detected_wfl = WFL_EMOJI_CACHE.get(guild.id) or [e for e in guild.emojis if e.name.lower() in WFL_EMOJI_NAMES]
    wfl_mode_tag = "Smart Filter" if s.get("wfl_smart_filter", True) else "All Posts"
    if len(detected_wfl) == 3:
        wfl_status = f"{' '.join(str(e) for e in detected_wfl)} (`{wfl_mode_tag}`)"
    else:
        found_names = {e.name.lower() for e in detected_wfl}
        missing = [n for n in WFL_EMOJI_NAMES if n not in found_names]
        wfl_status = f"`Missing: {', '.join(missing)}`"

    shield_status = "🟢 **On**" if s["antiscam_enabled"] else "⚪ `Off`"
    lock_status = "🔴 **LOCKED**" if await asyncio.to_thread(is_lockdown_active,guild.id) else "🟢 Normal"
    clan_tag_txt = (
        f"🟢 <@&{s['clan_tag_role_id']}>"
        if (s.get("clan_tag_enabled") and s.get("clan_tag_role_id"))
        else "⚪ `Off (Opt-In)`"
    )

    embed = SizedEmbed(
        title="⚙️ Server Control Panel",
        description="Tools opens the member hub, feature switches and defaults. Set voice channels in Voice + LFG.",
        color=0x5865F2,
    )
    embed.add_field(name="💡 Ideas / 🌟 Showcase", value=f"{ideas} / {showcase} (`⭐ {s['star_threshold']}`)", inline=True)
    embed.add_field(name="⚖️ W/F/L Channel", value=f"{wfl}\n{wfl_status}", inline=True)
    embed.add_field(name="🔊 Voice 2.0 / 📣 LFG", value=f"Trigger: {jtc}\nLFG: {lfg_display}", inline=True)
    embed.add_field(name="💎 Value / ✍️ Signs Ch", value=f"Val: {val_ch}\nSigns: {signs_ch}", inline=True)
    embed.add_field(name="🏷️ Ping / 🛡️ Team Roles", value=f"Ping: {val_role}\nTeam: {val_mgr_txt}", inline=True)
    embed.add_field(name="🛡️ Shield & Lockdown", value=f"Anti-Scam: {shield_status}\nLockdown: {lock_status}", inline=True)
    embed.add_field(name="🚀 Booster / 👋 Auto-Role / 🏷️ Clan Tag", value=f"{booster} / {autorole} / {clan_tag_txt}", inline=False)
    embed.set_footer(text=f"{guild.name} • {guild.member_count or 0:,} members • {len(VALUE_ITEMS_CACHE)} units • {len(SIGN_PARTNERS_CACHE)} sign partners")
    return embed


class ControlPanelView(SafeView):
    def __init__(self):
        super().__init__(timeout=300)

    @discord.ui.select(
        cls=discord.ui.ChannelSelect,
        channel_types=[discord.ChannelType.text],
        placeholder="💡 Select Ideas Channel...",
        row=0,
    )
    async def select_ideas(self, interaction: discord.Interaction, select: discord.ui.ChannelSelect):
        await asyncio.to_thread(update_guild_settings,interaction.guild.id, ideas_channel_id=select.values[0].id)
        await interaction.response.edit_message(embed=await build_panel_embed(interaction.guild), view=self)

    @discord.ui.select(
        cls=discord.ui.ChannelSelect,
        channel_types=[discord.ChannelType.text],
        placeholder="🌟 Select Showcase Channel...",
        row=1,
    )
    async def select_showcase(self, interaction: discord.Interaction, select: discord.ui.ChannelSelect):
        await asyncio.to_thread(update_guild_settings,interaction.guild.id, showcase_channel_id=select.values[0].id)
        await interaction.response.edit_message(embed=await build_panel_embed(interaction.guild), view=self)

    @discord.ui.select(
        cls=discord.ui.ChannelSelect,
        channel_types=[discord.ChannelType.text],
        placeholder="⚖️ Select W/F/L Auto-Reaction Channel...",
        row=2,
    )
    async def select_wfl(self, interaction: discord.Interaction, select: discord.ui.ChannelSelect):
        WFL_EMOJI_CACHE.pop(interaction.guild.id, None)
        await asyncio.to_thread(update_guild_settings,interaction.guild.id, wfl_channel_id=select.values[0].id)
        await interaction.response.edit_message(embed=await build_panel_embed(interaction.guild), view=self)

    @discord.ui.select(
        cls=discord.ui.RoleSelect,
        placeholder="👋 Select Join Auto-Role (Optional)...",
        row=3,
    )
    async def select_autorole(self, interaction: discord.Interaction, select: discord.ui.RoleSelect):
        await asyncio.to_thread(update_guild_settings,interaction.guild.id, autorole_id=select.values[0].id)
        await interaction.response.edit_message(embed=await build_panel_embed(interaction.guild), view=self)

    @discord.ui.button(label="Value & Signs", style=discord.ButtonStyle.primary, emoji="💎", row=4)
    async def setup_value_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not interaction.guild:
            return
        s = get_guild_settings(interaction.guild.id)
        mgr_ids = get_value_manager_role_ids(interaction.guild.id)
        mgr_display = ", ".join(f"<@&{rid}>" for rid in mgr_ids) if mgr_ids else "`Default (Manage Messages / Admin)`"
        value_ch_txt = f"<#{s['value_channel_id']}>" if s.get("value_channel_id") else "`Not Set`"
        signs_ch_txt = f"<#{s['signs_channel_id']}>" if s.get("signs_channel_id") else "`Not Set`"
        await interaction.response.send_message(
            f"💎 **Value List & Partner Signs System**\n"
            f"• **Website:** {s['value_list_url']} (`{len(VALUE_ITEMS_CACHE)}` units)\n"
            f"• **Value Changes Channel:** {value_ch_txt}\n"
            f"• **Signs Channel (Full-History Auto-Scanner):** {signs_ch_txt} (`{len(SIGN_PARTNERS_CACHE)}` partners)\n"
            f"• **Allowed Team Roles:** {mgr_display}\n\n"
            "Select channels, roles, or post the pinned Value & Sign Hub below:",
            view=ValueSetupView(interaction.guild.id),
            ephemeral=True,
        )

    @discord.ui.button(label="Voice + LFG", style=discord.ButtonStyle.secondary, emoji="🔊", row=4)
    async def setup_voice_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not interaction.guild:
            return
        await interaction.response.send_message(
            "🔊 **Private Voice Rooms 2.0 & Squad LFG Setup**\n"
            "Use **Staff & Filters** for roles, alerts and blocked words. Select the trigger and up to **2 LFG channels** where `📣 Find Squad` cards will be posted:",
            view=TempVoiceSetupView(interaction.guild.id),
            ephemeral=True,
        )

    @discord.ui.button(label="Security & Tag", style=discord.ButtonStyle.secondary, emoji="🛡️", row=4)
    async def setup_antiscam_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not interaction.guild:
            return
        s = get_guild_settings(interaction.guild.id)
        state_txt = "ENABLED" if s["antiscam_enabled"] else "DISABLED"
        tag_txt = "ENABLED" if s.get("clan_tag_enabled") else "DISABLED (Opt-In)"
        await interaction.response.send_message(
            f"🛡️ **Anti-Scam Shield:** **{state_txt}** | 🏷️ **Clan Tag Auto-Role:** **{tag_txt}**\n"
            "Configure Anti-Scam logs/timeouts or enable automatic role rewards for members wearing your server's Clan Tag:",
            view=AntiScamSetupView(interaction.guild.id),
            ephemeral=True,
        )

    @discord.ui.button(label="Lockdown", style=discord.ButtonStyle.secondary, emoji="🔒", row=4)
    async def setup_lockdown_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not interaction.guild:
            return
        await interaction.response.send_message(
            "🔒 **Lockdown Whitelist Configuration**\n"
            "Use `/closeall` to lock **all** open text & voice channels (read-only channels like `#announcements` are preserved) and `/openall` to restore them:",
            view=LockdownSetupView(interaction.guild.id),
            ephemeral=True,
        )

    @discord.ui.button(label="Tools", style=discord.ButtonStyle.primary, row=4)
    async def tools(self, interaction: discord.Interaction, button: discord.ui.Button):
        gid = interaction.guild.id
        await interaction.response.send_message(admin_summary(gid),view=ToolsAdmin(gid),ephemeral=True)


# -------------------------------------------------------------
# 15. Slash Commands & Right-Click Context Menus
# -------------------------------------------------------------
@bot.tree.command(name="panel", description="Open the Server Control Panel")
@app_commands.default_permissions(administrator=True)
@app_commands.checks.has_permissions(administrator=True)
async def panel_cmd(interaction: discord.Interaction):
    if not interaction.guild:
        return
    await interaction.response.defer(ephemeral=True,thinking=True)
    await interaction.followup.send(
        embed=await build_panel_embed(interaction.guild),
        view=ControlPanelView(),
        ephemeral=True,
    )


@bot.tree.command(name="post", description="Create a custom styled post or announcement")
@app_commands.describe(
    channel="Target channel to publish the post in",
    style="Visual style preset",
    ping_role="Optional role to ping when publishing",
    image="Optional banner image from your gallery",
)
@app_commands.choices(
    style=[
        app_commands.Choice(name=info["name"], value=key)
        for key, info in POST_STYLES.items()
    ]
)
@app_commands.default_permissions(manage_messages=True)
@app_commands.checks.has_permissions(manage_messages=True)
async def post_cmd(
    interaction: discord.Interaction,
    channel: discord.TextChannel,
    style: str = "announcement",
    ping_role: Optional[discord.Role] = None,
    image: Optional[discord.Attachment] = None,
):
    defaults = {"image_url": image.url} if image else {}
    await interaction.response.send_modal(
        PostComposerModal(
            style_key=style,
            target_channel=channel,
            ping_role=ping_role,
            defaults=defaults,
        )
    )


@bot.tree.command(name="edit", description="Edit an existing bot post by Message ID or Link")
@app_commands.describe(message="Message ID or full Discord message link")
@app_commands.default_permissions(manage_messages=True)
@app_commands.checks.has_permissions(manage_messages=True)
async def edit_cmd(interaction: discord.Interaction, message: str):
    if not interaction.guild or not interaction.channel:
        return
    ch_id, msg_id = parse_message_reference(message, interaction.channel.id)
    if not ch_id or not msg_id:
        return await interaction.response.send_message("❌ Invalid Message ID or Link.", ephemeral=True)

    target_ch = interaction.guild.get_channel(ch_id)
    if not isinstance(target_ch, discord.TextChannel):
        return await interaction.response.send_message("❌ Channel not found.", ephemeral=True)

    try:
        target_msg = await asyncio.wait_for(target_ch.fetch_message(msg_id),1.7)
    except Exception:
        return await interaction.response.send_message("❌ Message not found.", ephemeral=True)

    if not bot.user or target_msg.author.id != bot.user.id:
        return await interaction.response.send_message("❌ I can only edit my own messages.", ephemeral=True)

    data = await asyncio.to_thread(load_post_data_from_message,target_msg)
    await interaction.response.send_modal(
        PostComposerModal(
            style_key=data["style"],
            target_channel=target_ch,
            edit_message=target_msg,
            defaults=data,
        )
    )


@bot.tree.command(name="booster_role", description="Set the role automatically removed when a member stops boosting")
@app_commands.describe(role="Exclusive Server Booster role")
@app_commands.default_permissions(administrator=True)
@app_commands.checks.has_permissions(administrator=True)
async def booster_role_cmd(interaction: discord.Interaction, role: discord.Role):
    if not interaction.guild:
        return
    await asyncio.to_thread(update_guild_settings,interaction.guild.id, booster_role_id=role.id)
    await interaction.response.send_message(
        f"✅ Booster role set to {role.mention}. It will be removed automatically if a member's boost expires.",
        ephemeral=True,
    )


async def unit_name_autocomplete(interaction: discord.Interaction, current: str) -> List[app_commands.Choice[str]]:
    q = normalize_unit_key(current)
    matches: List[Dict[str, Any]] = []
    seen_keys: Set[str] = set()

    for item in VALUE_ITEMS_CACHE.values():
        if not q or q in item["item_key"] or q in item["aliases"]:
            if item["item_key"] not in seen_keys:
                seen_keys.add(item["item_key"])
                matches.append(item)
        if len(matches) >= 25:
            break

    return [
        app_commands.Choice(
            name=f"{m['name']} — {m['value_text']} ({m['category']})"[:100],
            value=m["name"][:100],
        )
        for m in matches
    ]


async def sign_partner_autocomplete(interaction: discord.Interaction, current: str) -> List[app_commands.Choice[str]]:
    q = normalize_unit_key(current)
    matches: List[Dict[str, Any]] = []
    seen_keys: Set[str] = set()

    for p in SIGN_PARTNERS_CACHE.values():
        if not q or q in p["partner_key"] or q in p["aliases"]:
            if p["partner_key"] not in seen_keys:
                seen_keys.add(p["partner_key"])
                matches.append(p)
        if len(matches) >= 25:
            break

    return [
        app_commands.Choice(
            name=f"{p['display_name']} ({p['roblox_username'] or 'Partner'}) — {p['sign_text']}"[:100],
            value=p["display_name"][:100],
        )
        for p in matches
    ]



# Guild preferences share the existing SQLite-backed administrative settings.
FEATURES = {
    "values": "Hub · Value search",
    "calc": "Hub · Calculator",
    "wfl": "Hub · W/F/L",
    "room": "Hub · Create room",
    "quick": "Quick setup",
    "themes_enabled": "Room themes",
    "ghost": "Ghost mode",
    "presets": "Saved presets",
    "friends": "Trusted friends",
    "knock": "Join requests",
    "handoff": "Auto-transfer to co-hosts",
    "fallback_host": "If no co-host, transfer to a guest",
    "squads": "Squad finder",
    "history": "Price history",
    "watch": "Price alerts",
    "compare": "Compare units",
    "inventory": "Inventory",
    "metrics": "Usage statistics",
    "games": "Watch Together",
}
DEFAULTS = dict(
    fallback_host=False,
    grace=GRACE,
    size=4,
    themes=["Hangout", "Grinding", "Trading"],
    modes=[m[0] for m in LFG_GAME_MODES],
    watch_limit=20,
)
LFG_INTEREST = {}
REQUEST_REPLIES = {}


def pref(gid, key):
    opts = VOICE_OPTIONS.get(gid, {}).get("tools", {})
    # Older menus stored the toggle and the list under the same key.
    if isinstance(opts.get("themes"), bool):
        if key == "themes":
            return DEFAULTS["themes"]
        if key == "themes_enabled":
            return opts.get(key, opts["themes"])
    return opts.get(key, DEFAULTS.get(key, True))


def enabled(gid, key):
    require(pref(gid, key), "This option is turned off on this server.")


def room_grace(room):
    return pref(room.get("guild_id"), "grace")


def admin_summary(gid):
    hub = VOICE_OPTIONS.get(gid, {}).get("hub")
    off = ", ".join(label for key, label in FEATURES.items() if not pref(gid, key))
    return (
        f"**Server tools**\nHub · {f'<#{hub[0]}>' if hub else 'Not published'}\n"
        f"Squad · {pref(gid, 'size')} seats   /   Host grace · {pref(gid, 'grace')}s   /   "
        f"Alerts · {pref(gid, 'watch_limit')} per member\n"
        f"W/F/L filter · {'Smart' if get_guild_settings(gid).get('wfl_smart_filter', True) else 'All messages'}\n"
        f"Off · {off or 'None'}\nChoose a channel to publish or move the hub. "
        "Use Voice + LFG in /panel to set the lobby and squad channels."
    )


async def update_tools(gid, **updates):
    async with vc_lock(("tools", gid)):
        opts = dict(VOICE_OPTIONS.get(gid, {}).get("tools", {}), **updates)
        await save_voice_option(gid, "tools", opts)
        for cid, room in list(TEMP_VOICE_CACHE.items()):
            if room["guild_id"] == gid:
                if "friends" in updates:
                    RESTORED.discard(cid)
                queue_refresh(cid)
        await sync_hub(bot.get_guild(gid))


def list_setting(raw):
    parts = list(dict.fromkeys(x.strip() for x in raw.split(",") if x.strip()))
    require(
        1 <= len(parts) <= 15 and all(len(x) <= 32 and not re.search(r"[@<>\n]", x) for x in parts),
        "Use 1–15 comma-separated names of up to 32 characters.",
    )
    return parts


class DefaultsModal(SafeModal, title="Server defaults"):
    def __init__(self, gid):
        super().__init__()
        self.gid = gid
        self.fields = {}
        for key, label in [
            ("grace", "Host grace and empty cleanup (30–600s)"),
            ("size", "Squad size (2–99)"),
            ("watch_limit", "Alerts per member (1–25)"),
            ("themes", "Room themes, comma-separated"),
            ("modes", "Squad modes, comma-separated"),
        ]:
            val = pref(gid, key)
            field = discord.ui.TextInput(
                label=label,
                default=", ".join(val) if isinstance(val, list) else str(val),
                max_length=550 if isinstance(val, list) else 3,
            )
            self.fields[key] = field
            self.add_item(field)

    async def on_submit(self, i):
        check_voice_admin(i, self.gid)
        values = {k: v.value.strip() for k, v in self.fields.items()}
        for k, lo, hi in [("grace", 30, 600), ("size", 2, 99), ("watch_limit", 1, 25)]:
            require(values[k].isdecimal() and lo <= int(values[k]) <= hi, f"Enter {lo}–{hi} for {k}.")
            values[k] = int(values[k])
        for k in ("themes", "modes"):
            values[k] = list_setting(values[k])
        await i.response.defer()
        await update_tools(self.gid, **values)
        await i.edit_original_response(content=admin_summary(self.gid), view=ToolsAdmin(self.gid))


def hub_card():
    return discord.Embed(
        title="CMTD",
        description="Check a trade or get a squad together.\nOnly you see your results.",
        color=0x5084CB,
    )


async def sync_hub(guild, destination=None, remove=False):
    if not guild:
        return
    async with vc_lock(("hub", guild.id)):
        old = VOICE_OPTIONS.get(guild.id, {}).get("hub")
        ch = guild.get_channel(old[0]) if old else None
        message = ch.get_partial_message(old[1]) if isinstance(ch, discord.TextChannel) else None
        if message and not remove and (not destination or destination.id == ch.id):
            try:
                await message.edit(embed=hub_card(), view=AssistantHub(guild.id))
                return
            except discord.NotFound:
                destination = destination or ch
        if remove:
            if message:
                try:
                    await message.delete()
                except discord.NotFound:
                    pass
            await save_voice_option(guild.id, "hub", None)
        elif destination:
            sent = await destination.send(embed=hub_card(), view=AssistantHub(guild.id))
            await save_voice_option(guild.id, "hub", [destination.id, sent.id])
            if message and destination.id != ch.id:
                try:
                    await message.delete()
                except discord.NotFound:
                    pass



# Server activity settings. Publishing and channel edits require a separate admin action.
ACTIVITY_OPTIONS = {
    "links": "Copy room link",
    "invite_dm": "Invite by DM",
    "open_room": "Open to everyone",
    "levels": "Voice levels",
    "styles": "Level colours",
    "role_rewards": "Cosmetic roles",
    "post_buttons": "Tools on bot value posts",
    "post_reply": "Reply to team value updates",
    "hourly": "Hourly activity and comparison",
    "wait_stats": "Time to first guest",
}
ACTIVITY_DEFAULTS = dict(
    levels=True,
    role_rewards=False,
    post_reply=False,
    level_minutes=30,
    daily_cap=120,
    tiers=[1, 3, 5],
    role_ids=[0, 0, 0],
    lobby_name="➕ Create Your Voice",
    guide_text="Join the lobby to create a room. Invite a friend or choose Find squad. Use /vc for controls.",
)
ROOM_COLOURS = {"Default": 0, "Lagoon": 0x189FAD, "Iris": 0x8166D7, "Sunset": 0xDD7543}
VOICE_SAMPLES = {}


def activity(gid, key):
    return VOICE_OPTIONS.get(gid, {}).get("activity", {}).get(key, ACTIVITY_DEFAULTS.get(key, True))


async def set_activity(gid, **changes):
    async with vc_lock(("activity", gid)):
        old = VOICE_OPTIONS.get(gid, {}).get("activity", {})
        await save_voice_option(gid, "activity", dict(old, **changes))
        if "levels" in changes and changes["levels"] != old.get("levels", True):
            for k in list(VOICE_SAMPLES):
                if k[0] == gid:
                    VOICE_SAMPLES.pop(k, None)
        if any(k in changes and changes[k] != old.get(k, True) for k in ("styles", "levels")):
            for cid, r in list(TEMP_VOICE_CACHE.items()):
                if r["guild_id"] == gid:
                    queue_refresh(cid)


def lobby_channel(g):
    cid = get_guild_settings(g.id).get("jtc_channel_id")
    lobby = g.get_channel(cid) if cid else None
    require(
        isinstance(lobby, discord.VoiceChannel) and cid not in TEMP_VOICE_CACHE,
        "Set a voice lobby in /panel → Voice + LFG first.",
    )
    return lobby


def activity_summary(gid):
    lobby = get_guild_settings(gid).get("jtc_channel_id")
    guide = VOICE_OPTIONS.get(gid, {}).get("guide")
    location = f"<#{lobby}>" if lobby else "Not set"
    posted = f"<#{guide[0]}>" if guide else "Not published"
    off = ", ".join(v for k, v in ACTIVITY_OPTIONS.items() if not activity(gid, k)) or "None"
    return (
        f"**Activity**\nLobby · {location}    Guide · {posted}\n"
        f"Name · {activity(gid, 'lobby_name')}\n{activity(gid, 'guide_text')}\n\n"
        f"Level every {activity(gid, 'level_minutes')} min · {activity(gid, 'daily_cap')} min/day\n"
        f"Off · {off}\n\nSelect a text channel to publish the guide. Rename lobby edits the voice channel."
    )


async def manage_guide(g, dest=None):
    async with vc_lock(("guide", g.id)):
        previous = VOICE_OPTIONS.get(g.id, {}).get("guide")
        old_channel = g.get_channel(previous[0]) if previous else None
        old = old_channel.get_partial_message(previous[1]) if old_channel else None
        if dest:
            lobby = lobby_channel(g)
            card = discord.Embed(
                title="Create a voice room",
                description=f"{lobby.mention}\n{activity(g.id, 'guide_text')}",
                color=0x5084CB,
            )
            view = build_link_view("Open lobby", f"https://discord.com/channels/{g.id}/{lobby.id}")
            if old and old_channel.id == dest.id:
                try:
                    await old.edit(embed=card, view=view)
                    return
                except discord.NotFound:
                    old = None
            sent = await dest.send(embed=card, view=view)
            await save_voice_option(g.id, "guide", [dest.id, sent.id])
        if old:
            try:
                await old.delete()
            except discord.NotFound:
                pass
        if not dest:
            await save_voice_option(g.id, "guide", None)


async def refresh_guide(g):
    guide = VOICE_OPTIONS.get(g.id, {}).get("guide")
    if guide and get_guild_settings(g.id).get("jtc_channel_id"):
        dest = g.get_channel(guide[0])
        if dest:
            await manage_guide(g, dest)


class ActivityDefaults(SafeModal, title="Activity settings"):
    def __init__(self, gid):
        super().__init__()
        self.gid = gid
        self.fields = {}
        for key, label, limit in [
            ("lobby_name", "Lobby name", 90),
            ("guide_text", "Guide text", 450),
            ("level_minutes", "Minutes per level (5–600)", 3),
            ("daily_cap", "Daily minutes (5–720)", 3),
            ("tiers", "Role and colour levels (e.g. 1,3,5)", 14),
        ]:
            v = activity(gid, key)
            field = discord.ui.TextInput(
                label=label,
                max_length=limit,
                style=discord.TextStyle.paragraph if key == "guide_text" else discord.TextStyle.short,
                default=",".join(map(str, v)) if isinstance(v, list) else str(v),
            )
            self.fields[key] = field
            self.add_item(field)

    async def on_submit(self, i):
        check_voice_admin(i, self.gid)
        opts = {k: v.value.strip() for k, v in self.fields.items()}
        for k, hi in (("level_minutes", 600), ("daily_cap", 720)):
            require(opts[k].isdecimal() and 5 <= int(opts[k]) <= hi, f"Choose 5–{hi} minutes.")
            opts[k] = int(opts[k])
        tiers = [x.strip() for x in opts["tiers"].split(",")]
        require(
            len(tiers) == 3 and all(x.isdecimal() and 1 <= int(x) <= 999 for x in tiers),
            "Enter three levels from 1 to 999.",
        )
        opts["tiers"] = list(map(int, tiers))
        require(opts["tiers"] == sorted(set(opts["tiers"])), "Role levels must increase.")
        opts["lobby_name"] = clean_voice(opts["lobby_name"], 90, gid=i.guild.id)
        require(opts["guide_text"], "Enter a short guide.")
        await i.response.defer()
        await set_activity(self.gid, **opts)
        await refresh_guide(i.guild)
        await i.edit_original_response(content=activity_summary(self.gid), view=ActivityAdmin(self.gid))


def cosmetic_role(g, role, actor=None):
    if not role or role.is_default() or not safe_role(role, actor) or role.permissions.value:
        return False
    s = get_guild_settings(g.id)
    if role.id in get_value_manager_role_ids(g.id) or role.id in (
        s.get("clan_tag_role_id"),
        s.get("autorole_id"),
        s.get("value_ping_role_id"),
        s.get("booster_role_id"),
    ):
        return False
    return not any(ch.overwrites_for(role).pair()[0].value for ch in g.channels)


class RewardRoles(SafeView):
    def __init__(self, gid):
        super().__init__(timeout=240)
        self.gid = gid
        for n, level in enumerate(activity(gid, "tiers")):
            rid = activity(gid, "role_ids")[n]
            select = discord.ui.RoleSelect(
                placeholder=f"Level {level} · select a cosmetic role",
                row=n,
                min_values=0,
                max_values=1,
                default_values=[discord.Object(rid, type=discord.Role)] if rid else [],
            )
            select.callback = partial(self.choose, n)
            self.add_item(select)

    async def choose(self, n, i):
        check_voice_admin(i, self.gid)
        values = i.data.get("values", [])
        rid = int(values[0]) if values else 0
        if rid:
            require(
                cosmetic_role(i.guild, i.guild.get_role(rid), i.user),
                "Choose a lower, assignable role with no permissions or channel grants.",
            )
        await i.response.defer()
        async with vc_lock(("reward_roles", self.gid)):
            ids = activity(self.gid, "role_ids").copy()
            ids[n] = rid
            require(not rid or ids.count(rid) == 1, "Choose a different role for each tier.")
            await set_activity(self.gid, role_ids=ids)
        await i.edit_original_response(content=reward_summary(self.gid), view=RewardRoles(self.gid))


def reward_summary(gid):
    rows = [
        f"Level {lvl} · " + (f"<@&{rid}>" if rid else "None")
        for lvl, rid in zip(activity(gid, "tiers"), activity(gid, "role_ids"), strict=True)
    ]
    return (
        "**Cosmetic roles**\n"
        + "\n".join(rows)
        + "\nEnable Cosmetic roles in Activity. Clear a selection to stop new grants. Existing roles stay."
    )


class ActivityAdmin(SafeView):
    def __init__(self, gid):
        super().__init__(timeout=300)
        self.gid = gid
        switches = discord.ui.Select(
            placeholder="Enabled activity features",
            min_values=0,
            max_values=len(ACTIVITY_OPTIONS),
            options=[
                discord.SelectOption(label=v, value=k, default=activity(gid, k))
                for k, v in ACTIVITY_OPTIONS.items()
            ],
            row=0,
        )
        switches.callback = self.switches
        self.add_item(switches)
        target = discord.ui.ChannelSelect(
            placeholder="Publish guide in…", channel_types=[discord.ChannelType.text], row=1
        )
        target.callback = self.publish
        self.add_item(target)
        room_button(self, 2, "Edit defaults", None, self.defaults, PRIMARY)
        room_button(self, 2, "Reward roles", None, self.roles)
        room_button(self, 3, "Rename lobby", None, self.rename)
        room_button(self, 3, "Remove guide", None, self.remove)

    async def interaction_check(self, i):
        check_voice_admin(i, self.gid)
        return True

    async def redraw(self, i):
        await i.edit_original_response(content=activity_summary(self.gid), view=ActivityAdmin(self.gid))

    async def switches(self, i):
        await i.response.defer()
        await set_activity(self.gid, **{k: k in i.data.get("values", []) for k in ACTIVITY_OPTIONS})
        await self.redraw(i)

    async def defaults(self, i):
        await i.response.send_modal(ActivityDefaults(self.gid))

    async def roles(self, i):
        await i.response.send_message(reward_summary(self.gid), view=RewardRoles(self.gid), ephemeral=True)

    async def publish(self, i):
        ch = i.guild.get_channel(int(i.data["values"][0]))
        require(
            isinstance(ch, discord.TextChannel) and ch.permissions_for(i.user).send_messages,
            "Choose a text channel where you can post.",
        )
        await i.response.defer()
        await manage_guide(i.guild, ch)
        await self.redraw(i)

    async def remove(self, i):
        await i.response.defer()
        await manage_guide(i.guild)
        await self.redraw(i)

    async def rename(self, i):
        lobby = lobby_channel(i.guild)
        await i.response.defer(ephemeral=True, thinking=True)
        name = clean_voice(activity(self.gid, "lobby_name"), 90, gid=self.gid)
        if lobby.name != name:
            cooldown(("rename_lobby", lobby.id), 300)
            await lobby.edit(name=name, reason=f"Lobby setup by {i.user.id}")
        await i.followup.send(f"Lobby · {lobby.mention}", ephemeral=True)


VOICE_STYLES = {}


def level_progress(gid, uid):
    row = sql("SELECT seconds,day,today,style FROM voice_levels WHERE guild=? AND member=?", (gid, uid), True)
    return row or (0, 0, 0, "Default")


def eligible_voice(vc):
    if vc.guild.afk_channel == vc:
        return set()
    ids = set()
    for member in vc.members:
        state = member.voice
        if (
            not member.bot
            and state
            and state.channel == vc
            and not (state.self_deaf or state.deaf or state.suppress)
        ):
            ids.add(member.id)
    return ids if len(ids) >= 2 else set()


def sample_voice(gid, cid, ids, now):
    increments = []
    for uid in ids:
        key = (gid, uid)
        previous = VOICE_SAMPLES.get(key)
        VOICE_SAMPLES[key] = (cid, now)
        if previous and previous[0] == cid:
            elapsed = now - previous[1]
            if 0 < elapsed <= 45:
                increments.append((uid, elapsed))
    return increments


def credit_voice(gid, increments, day, cap):
    totals = {}
    with get_db() as db:
        db.execute("BEGIN IMMEDIATE")
        for uid, elapsed in increments:
            row = db.execute(
                "SELECT seconds,day,today FROM voice_levels WHERE guild=? AND member=?", (gid, uid)
            ).fetchone()
            seconds, old_day, today = row or (0, day, 0)
            if day != old_day:
                today = 0
            gain = max(0, min(cap * 60 - today, elapsed))
            totals[uid] = seconds + gain
            if gain:
                db.execute(
                    """INSERT INTO voice_levels(guild,member,seconds,day,today) VALUES(?,?,?,?,?)
                    ON CONFLICT(guild,member) DO UPDATE SET seconds=excluded.seconds,day=excluded.day,today=excluded.today""",
                    (gid, uid, seconds + gain, day, today + gain),
                )
    return totals


async def award_roles(g, totals):
    gid = g.id
    if (
        not activity(gid, "role_rewards")
        or gid in LOCKDOWN_IN_PROGRESS
        or not g.me
        or not g.me.guild_permissions.manage_roles
    ):
        return
    if await asyncio.to_thread(is_lockdown_active, gid):
        return
    for level, rid in zip(activity(gid, "tiers"), activity(gid, "role_ids"), strict=True):
        role = g.get_role(rid) if rid else None
        if not role or not cosmetic_role(g, role):
            continue
        for uid, total in totals.items():
            member = g.get_member(uid)
            if (
                not member
                or member.bot
                or role in member.roles
                or total < level * 60 * activity(gid, "level_minutes")
                or ("reward", gid, uid, rid) in COOLDOWN
            ):
                continue
            if (
                not activity(gid, "levels")
                or not activity(gid, "role_rewards")
                or (level, rid) not in zip(activity(gid, "tiers"), activity(gid, "role_ids"), strict=True)
                or gid in LOCKDOWN_IN_PROGRESS
                or not cosmetic_role(g, g.get_role(rid))
            ):
                break
            try:
                await member.add_roles(role, reason=f"Voice level {level}")
            except discord.HTTPException as exc:
                COOLDOWN[("reward", gid, uid, rid)] = time.time() + 1800
                report("cosmetic reward", exc)


@tasks.loop(seconds=30)
async def voice_rewards():
    if not bot.is_ready() or bot.is_closed():
        VOICE_SAMPLES.clear()
        return
    now = int(time.monotonic())
    day = int(time.time() // 86400)
    active = set()
    groups = {}
    for cid, room in list(TEMP_VOICE_CACHE.items()):
        gid = room["guild_id"]
        vc = bot.get_channel(cid)
        if not activity(gid, "levels") or not isinstance(vc, discord.VoiceChannel) or vc.guild.unavailable:
            continue
        ids = eligible_voice(vc)
        active.update((gid, uid) for uid in ids)
        groups.setdefault(gid, []).extend(sample_voice(gid, cid, ids, now))
    for k in set(VOICE_SAMPLES) - active:
        VOICE_SAMPLES.pop(k, None)
    for gid, increments in groups.items():
        guild = bot.get_guild(gid)
        if increments and guild and activity(gid, "levels"):
            try:
                totals = await asyncio.to_thread(
                    credit_voice, gid, increments, day, activity(gid, "daily_cap")
                )
                await award_roles(guild, totals)
            except Exception as exc:
                report("voice levels", exc)


def reset_voice_interval(member, before, after):
    if before.channel == after.channel and all(
        getattr(before, k, None) == getattr(after, k, None) for k in ("self_deaf", "deaf", "suppress")
    ):
        return
    gid = member.guild.id
    VOICE_SAMPLES.pop((gid, member.id), None)
    for vc in (before.channel, after.channel):
        if vc and vc.id in TEMP_VOICE_CACHE and not eligible_voice(vc):
            for m in vc.members:
                VOICE_SAMPLES.pop((gid, m.id), None)


async def show_level(i):
    gid, uid = i.guild.id, i.user.id
    require(activity(gid, "levels"), "Voice levels are disabled here.")
    seconds, day, today, style = await asyncio.to_thread(level_progress, gid, uid)
    step = activity(gid, "level_minutes")
    level = seconds // (step * 60)
    if day != int(time.time() // 86400):
        today = 0
    text = (
        f"**Voice level {level}** · {seconds // 60} min total\n"
        f"{step - (seconds // 60) % step} min to next level · {today // 60}/{activity(gid, 'daily_cap')} min today\n"
        "Time counts with another listener in a custom room. The daily cap resets at 00:00 UTC."
    )
    if activity(gid, "role_rewards"):
        for lv, rid in zip(activity(gid, "tiers"), activity(gid, "role_ids"), strict=True):
            if rid:
                text += f"\nLevel {lv} · <@&{rid}>"
    if not activity(gid, "styles"):
        return await i.response.send_message(text, ephemeral=True)
    view = SafeView(timeout=150)
    menu = discord.ui.Select(
        placeholder="Room colour",
        options=[
            discord.SelectOption(label=name, value=name, default=name == style)
            for name, lv in zip(ROOM_COLOURS, [0, *activity(gid, "tiers")], strict=True)
            if lv <= level
        ],
    )

    async def choose(j):
        require(
            j.user.id == uid and j.guild.id == gid and activity(gid, "levels") and activity(gid, "styles"),
            "Reopen your level card.",
        )
        selected = menu.values[0]
        total, *_ = await asyncio.to_thread(level_progress, gid, uid)
        require(
            selected in ROOM_COLOURS
            and total
            >= [0, *activity(gid, "tiers")][list(ROOM_COLOURS).index(selected)]
            * 60
            * activity(gid, "level_minutes"),
            "This colour is locked.",
        )
        await asyncio.to_thread(
            sql,
            """INSERT INTO voice_levels(guild,member,style) VALUES(?,?,?)
                ON CONFLICT(guild,member) DO UPDATE SET style=excluded.style""",
            (gid, uid, selected),
        )
        VOICE_STYLES[(gid, uid)] = selected
        for cid, r in list(TEMP_VOICE_CACHE.items()):
            if r["guild_id"] == gid and r["owner_id"] == uid:
                queue_refresh(cid)
        await j.response.edit_message(content=f"Room colour · {selected}", view=None)

    menu.callback = choose
    view.add_item(menu)
    unlocks = " · ".join(
        f"{name} Lv. {tier}"
        for name, tier in zip(list(ROOM_COLOURS)[1:], activity(gid, "tiers"), strict=True)
    )
    await i.response.send_message(text + "\n" + unlocks, view=view, ephemeral=True)


@bot.tree.command(name="voice_level", description="View your voice level, rewards and room colours")
async def voice_level_cmd(interaction: discord.Interaction):
    await show_level(interaction)


async def invite_member(i, cid, target, dm):
    gid = i.guild.id
    if dm:
        require(activity(gid, "invite_dm"), "Invitation DMs are disabled.")
    await i.response.defer(ephemeral=True, thinking=True)
    async with vc_lock(cid):
        vc, r = room_for(i, cid)
        authorize(i, vc, r, "Permit")
        member = i.guild.get_member(target.id) or await i.guild.fetch_member(target.id)
        require(not member.bot and member.id != i.user.id, "Choose another member.")
        if dm:
            cooldown(("invite", gid, i.user.id), 15)
            cooldown(("invite_target", cid, member.id), 300)
        await change(i, vc, r, "Permit", member)
        queue_refresh(cid)
    feedback = f"Access granted to {member.mention}."
    if dm:
        try:
            view = build_link_view("Join voice", f"https://discord.com/channels/{gid}/{cid}")
            await member.send(
                f"{discord.utils.escape_markdown(i.user.display_name)} invited you to {vc.mention} in {i.guild.name}.",
                view=view,
                allowed_mentions=discord.AllowedMentions.none(),
            )
            feedback += " Invite sent."
        except discord.HTTPException:
            feedback += " Discord could not deliver the DM."
    await i.followup.send(feedback, ephemeral=True)


class RoomInvite(SafeView):
    def __init__(self, vc, r, actor):
        super().__init__(timeout=120)
        self.cid = vc.id
        self.gid = vc.guild.id
        self.picker = discord.ui.UserSelect(placeholder="Choose a friend", row=0)
        self.picker.callback = self.pick
        self.add_item(self.picker)
        if activity(self.gid, "links"):
            room_button(self, 1, "Copy link", None, self.link)
        if (
            actor.id == r["owner_id"]
            and activity(self.gid, "open_room")
            and (r["cfg"]["locked"] or r["cfg"]["hidden"])
        ):
            room_button(self, 1, "Open to everyone", None, self.open_room, GREEN)

    async def pick(self, i):
        vc, r = room_for(i, self.cid)
        authorize(i, vc, r, "Permit")
        target = self.picker.values[0]
        require(not target.bot and target.id != i.user.id, "Choose another member.")
        view = SafeView(timeout=90)

        async def send(j, dm):
            await invite_member(j, self.cid, target, dm)

        room_button(view, 0, "Grant access", None, partial(send, dm=False))
        if activity(self.gid, "invite_dm"):
            room_button(view, 0, "Grant & send DM", None, partial(send, dm=True), PRIMARY)
        await i.response.edit_message(content=f"Invite <@{target.id}> to {vc.mention}?", view=view)

    async def link(self, i):
        vc, r = room_for(i, self.cid)
        authorize(i, vc, r, "Permit")
        require(activity(self.gid, "links"), "Room links are disabled.")
        url = f"https://discord.com/channels/{self.gid}/{self.cid}"
        await i.response.send_message(
            f"Copy this server link. Room permissions still apply.\n{chr(96)}{url}{chr(96)}", ephemeral=True
        )

    async def open_room(self, i):
        await run_action(i, self.cid, "Open room", replace=True)


def add_post_actions(view):
    for key, label in (("price", "Check value"), ("trade", "Calculator")):
        btn = discord.ui.Button(
            label=label, custom_id="price_action:" + key, row=1, style=PRIMARY if key == "price" else GRAY
        )
        btn.callback = partial(post_action, key)
        view.add_item(btn)


async def post_action(key, i):
    require(activity(i.guild.id, "post_buttons"), "Value shortcuts are disabled.")
    if key == "price":
        return await i.response.send_modal(QuickValueLookupModal())
    await calculator(i)


class PostActions(SafeView):
    def __init__(self):
        super().__init__(timeout=None)
        add_post_actions(self)


def hourly_activity(db, gid, now):
    day = int(now // 86400)
    hour = int(now // 3600) % 24
    series = [[0] * 24 for _ in range(2)]
    for d, h, n in db.execute(
        "SELECT day,hour,hits FROM usage_hours WHERE guild=? AND day BETWEEN ? AND ?", (gid, day - 1, day)
    ):
        series[day - d][h] = n
    peak = max(max(row) for row in series) or 1

    def line(values):
        return "".join("▁▂▃▄▅▆▇█"[max(1, round(n * 7 / peak))] if n else "·" for n in values)

    current, previous = series
    chart = f"Today  {line(current[: hour + 1])}\nPrior  {line(previous)}\n       00    06    12    18 UTC"
    if hour:
        a, b = sum(current[:hour]), sum(previous[:hour])
        comparison = f"Before {hour:02d}:00 · {a} today / {b} yesterday ({a - b:+d})"
        since = int(get_bot_meta("hours_start") or 0)
        if since and since > (day - 1) * 86400:
            comparison += " · partial history"
    else:
        comparison = "No completed hours yet."
    fence = chr(96) * 3
    return f"{fence}\n{chart}\n{fence}\n{comparison}\nCommands, tracked controls and room entries."


def record_hour(db, gid, metric, now, hits):
    if not activity(gid, "hourly"):
        return
    if not metric.startswith(("cmd/", "button/")) and metric not in ("created", "guest", "return"):
        return
    day = int(now // 86400)
    db.execute(
        """INSERT INTO usage_hours(day,hour,guild,hits) VALUES(?,?,?,?)
        ON CONFLICT(day,hour,guild) DO UPDATE SET hits=hits+excluded.hits""",
        (day, int(now // 3600) % 24, gid, hits),
    )
    db.execute("DELETE FROM usage_hours WHERE day<?", (day - 29,))


class ToolsAdmin(SafeView):
    def __init__(self, gid):
        super().__init__(timeout=300)
        self.gid = gid
        items = [discord.SelectOption(label=v, value=k, default=pref(gid, k)) for k, v in FEATURES.items()]
        features = discord.ui.Select(
            placeholder="Enabled features", options=items, min_values=0, max_values=len(items), row=0
        )
        features.callback = self.features
        self.add_item(features)
        channels = discord.ui.ChannelSelect(
            placeholder="Publish hub in…", channel_types=[discord.ChannelType.text], row=1
        )
        channels.callback = self.publish
        self.add_item(channels)
        room_button(self, 2, "Defaults", None, self.defaults, PRIMARY)
        room_button(self, 2, "Remove hub", None, self.remove)
        room_button(self, 2, "W/F/L filter", None, self.wfl)
        room_button(self, 2, "Activity", None, self.activity_settings, PRIMARY)

    async def activity_settings(self,i):
        check_voice_admin(i,self.gid)
        await i.response.send_message(activity_summary(self.gid),view=ActivityAdmin(self.gid),ephemeral=True)

    async def interaction_check(self, i):
        check_voice_admin(i, self.gid)
        return True

    async def redraw(self, i):
        await i.edit_original_response(content=admin_summary(self.gid), view=ToolsAdmin(self.gid))

    async def features(self, i):
        await i.response.defer()
        await update_tools(self.gid, **{k: k in i.data.get("values", []) for k in FEATURES})
        await self.redraw(i)

    async def defaults(self, i):
        await i.response.send_modal(DefaultsModal(self.gid))

    async def publish(self, i):
        ch = i.guild.get_channel(int(i.data["values"][0]))
        require(
            isinstance(ch, discord.TextChannel) and ch.permissions_for(i.user).send_messages,
            "Choose a text channel you can post in.",
        )
        await i.response.defer()
        await sync_hub(i.guild, ch)
        await self.redraw(i)

    async def remove(self, i):
        await i.response.defer()
        await sync_hub(i.guild, remove=True)
        await self.redraw(i)

    async def wfl(self, i):
        await i.response.defer()
        state = not get_guild_settings(self.gid).get("wfl_smart_filter", True)
        await asyncio.to_thread(update_guild_settings, self.gid, wfl_smart_filter=state)
        await self.redraw(i)


class QuickRoom(SafeView):
    def __init__(self, vc, room, actor):
        super().__init__(timeout=120)
        gid = vc.guild.id
        handle = VoiceControlView(vc.id, room, True)
        if actor.id == room["owner_id"]:
            if pref(gid, "quick"):
                for label, seats in [("Duo", 2), ("Trio", 3), ("Squad", pref(gid, "size"))]:
                    room_button(self, 0, f"{label} · {seats}", None, partial(self.resize, vc.id, seats))
            room_button(self, 0, "Custom limit", None, partial(handle.click, "Limit"))
            if pref(gid, "ghost"):
                room_button(
                    self,
                    1,
                    "Show room" if room["cfg"]["hidden"] else "Ghost mode",
                    None,
                    partial(self.hide, vc.id),
                )
            room_button(self, 1, "Settings", None, partial(handle.click, "Settings"))
            if pref(gid, "themes_enabled"):
                menu = discord.ui.Select(
                    placeholder="Rename with a theme",
                    row=3,
                    options=[discord.SelectOption(label=x) for x in pref(gid, "themes")],
                )
                menu.callback = partial(self.theme, vc.id)
                self.add_item(menu)
        elif actor.id in room["co"]:
            room_button(self, 1, "Status", None, partial(handle.click, "Settings"))
        if pref(gid, "games"):
            room_button(self, 2, "Watch Together", None, partial(handle.click, "Watch Together"))
        room_button(self, 2, "Report", None, partial(handle.click, "Call mod"))
        if activity(gid,"levels"):
            room_button(self,2,"My level",None,show_level)

    async def resize(self, cid, n, i):
        enabled(i.guild.id, "quick")
        await run_action(i, cid, "Limit", str(n), replace=True)

    async def hide(self, cid, i):
        await run_action(i, cid, "Hide / Show", replace=True)

    async def theme(self, cid, i):
        gid = i.guild.id
        enabled(gid, "themes_enabled")
        theme = i.data["values"][0]
        require(theme in pref(gid, "themes"), "Reopen the menu.")
        await run_action(i, cid, "Rename", f"{theme} · {i.user.display_name}", replace=True)


def valid_squad(guild, member, cid):
    room = TEMP_VOICE_CACHE.get(cid)
    vc = guild.get_channel(cid)
    return bool(
        room
        and room.get("cfg")
        and room["guild_id"] == guild.id
        and vc
        and not room["cfg"]["hidden"]
        and vc.permissions_for(member).view_channel
        and (not vc.user_limit or len(vc.voice_states) < vc.user_limit)
    )


async def join_squad(i, cid):
    gid = i.guild.id
    enabled(gid, "squads")
    require(valid_squad(i.guild, i.user, cid), "This room is full or unavailable.")
    vc, room = room_for(i, cid)
    require(not here(i.user, cid), "You are already here.")
    if not vc.permissions_for(i.user).connect:
        require(room["cfg"]["locked"] and pref(gid, "knock"), "You cannot join this room.")
        await run_action(i, cid, "Knock")
    else:
        await i.response.send_message(
            "Open the voice channel to join.",
            view=build_link_view("Join voice", f"https://discord.com/channels/{gid}/{cid}"),
            ephemeral=True,
        )
    if pref(gid, "metrics"):
        LFG_INTEREST[(cid, i.user.id)] = time.time() + 300


class SquadLink(SafeView):
    def __init__(self, locked=False, full=False):
        super().__init__(timeout=None)
        btn = discord.ui.Button(
            label="Full" if full else "Request to join" if locked else "Join squad",
            custom_id="squad:join",
            style=PRIMARY,
            disabled=full,
        )
        btn.callback = self.join
        self.add_item(btn)

    async def join(self, i):
        row = await asyncio.to_thread(
            sql,
            "SELECT voice_channel_id FROM lfg_posts WHERE guild_id=? AND message_id=?",
            (i.guild.id, i.message.id),
            True,
        )
        require(row, "This listing has expired.")
        await join_squad(i, row[0])


async def squad_browser(i):
    enabled(i.guild.id, "squads")
    rows = await asyncio.to_thread(
        sql,
        """SELECT voice_channel_id,game_mode,channel_id FROM lfg_posts
        WHERE guild_id=? ORDER BY created_at DESC""",
        (i.guild.id,),
    )
    options = {}
    for cid, mode, chid in rows:
        channel = i.guild.get_channel(chid)
        if (
            not channel
            or not channel.permissions_for(i.user).view_channel
            or not valid_squad(i.guild, i.user, cid)
        ):
            continue
        vc = i.guild.get_channel(cid)
        access_label = "Request" if not vc.permissions_for(i.user).connect else "Join"
        if access_label == "Request" and not pref(i.guild.id, "knock"):
            continue
        options[cid] = discord.SelectOption(
            label=f"{mode} · {vc.name}"[:100],
            value=str(cid),
            description=f"{access_label} · {len(vc.voice_states)}/{vc.user_limit or '∞'}",
        )
        if len(options) == 25:
            break
    if not options:
        return await i.response.send_message(
            "No open squads yet. Create a room and choose Find squad.", ephemeral=True
        )
    view = SafeView(timeout=120)
    menu = discord.ui.Select(placeholder="Choose a squad", options=list(options.values()))

    async def select(j):
        cid = int(menu.values[0])
        require(cid in options, "Reopen Find squad.")
        row = await asyncio.to_thread(
            sql, "SELECT channel_id FROM lfg_posts WHERE guild_id=? AND voice_channel_id=?", (j.guild.id, cid)
        )
        require(
            any((ch := j.guild.get_channel(x)) and ch.permissions_for(j.user).view_channel for (x,) in row),
            "This listing has expired.",
        )
        await join_squad(j, cid)

    menu.callback = select
    view.add_item(menu)
    await i.response.send_message("Available squads", view=view, ephemeral=True)


class AssistantHub(SafeView):
    def __init__(self, gid=None):
        super().__init__(timeout=None)
        for row, key, label in [
            (0, "values", "Values"),
            (0, "calc", "Calculator"),
            (0, "wfl", "W/F/L"),
            (1, "room", "Create room"),
            (1, "squads", "Find squad"),
            (2, "inventory", "Inventory"),
            (2, "watch", "Watchlist"),
            (2, "help", "Help"),
        ]:
            if gid and not pref(gid, key):
                continue
            btn = discord.ui.Button(
                label=label,
                custom_id="hub:" + key,
                row=row,
                style=PRIMARY if key in ("values", "room") else GRAY,
            )
            btn.callback = partial(self.open, key)
            self.add_item(btn)

    async def open(self, key, i):
        gid = i.guild.id
        require(
            VOICE_OPTIONS.get(gid, {}).get("hub") == [i.channel_id, i.message.id], "This hub is inactive."
        )
        enabled(gid, key)
        if key == "values":
            return await i.response.send_modal(QuickValueLookupModal())
        if key in ("calc", "wfl"):
            return await calculator(i)
        if key == "room":
            cid = get_guild_settings(gid).get("jtc_channel_id")
            lobby = i.guild.get_channel(cid) if cid else None
            require(
                lobby
                and lobby.permissions_for(i.user).view_channel
                and lobby.permissions_for(i.user).connect,
                "No voice lobby available. Ask an admin to check Voice + LFG in /panel.",
            )
            return await i.response.send_message(
                "Join the lobby to open your room. Use /vc for controls.",
                view=build_link_view("Open lobby", f"https://discord.com/channels/{gid}/{cid}"),
                ephemeral=True,
            )
        if key == "squads":
            return await squad_browser(i)
        if key in ("watch", "inventory"):
            return await collection(i, key)
        tips = [
            "**Values** · Search by name or shortcut.",
            "**Calculator** · Enter both sides to check a trade.",
            "**Rooms** · Join the lobby, then use /vc. More opens quick setup and settings.",
        ]
        if activity(gid,"levels"):
            tips.append("/voice_level · See voice rewards and choose your room colour.")
        for flag, tip in [
            ("compare", "/compare · Check two units side by side."),
            ("watch", "/watchlist · Manage price alerts."),
            ("inventory", "/inventory · Track your units."),
            ("squads", "**Find squad** · Browse groups here or recruit from your room."),
        ]:
            if pref(gid, flag):
                tips.append(tip)
        await i.response.send_message("\n".join(tips), ephemeral=True)


def edit_collection(gid, uid, kind, key=None, qty=None):
    with get_db() as db:
        db.execute("BEGIN IMMEDIATE")
        args = (gid, uid, kind)
        rows = dict(
            db.execute("SELECT unit,amount FROM collections WHERE guild=? AND member=? AND kind=?", args)
        )
        if key is not None:
            if kind == "watch":
                qty = None if key in rows else VALUE_ITEMS_CACHE[key]["value_text"]
            if not qty:
                db.execute(
                    "DELETE FROM collections WHERE guild=? AND member=? AND kind=? AND unit=?",
                    (gid, uid, kind, key),
                )
                rows.pop(key, None)
            else:
                limit = pref(gid, "watch_limit") if kind == "watch" else 25
                require(key in rows or len(rows) < limit, f"Limit reached ({limit}). Remove a unit first.")
                db.execute(
                    "INSERT OR REPLACE INTO collections VALUES(?,?,?,?,?)", (gid, uid, kind, key, str(qty))
                )
                rows[key] = str(qty)
        return rows


def holdings(rows):
    low = high = 0
    unknown = 0
    lines = []
    for key, n in rows.items():
        item = VALUE_ITEMS_CACHE.get(key)
        price = item["value_text"] if item else "Unavailable"
        a, b, _ = parse_value_range(price)
        if a is None:
            unknown += int(n)
        else:
            low += a * int(n)
            high += b * int(n)
        lines.append(f"{n} × **{(item or {}).get('name', key)[:70]}** · {price[:30]}")
    value = f"{low:,.0f}" if low == high else f"{low:,.0f} – {high:,.0f}"
    if unknown:
        value += f"  ·  {unknown} unpriced"
    return discord.Embed(
        title=f"Inventory · {value}", description="\n".join(lines) or "No units saved.", color=0x5084CB
    )


async def collection(i, kind, key=None, qty=None):
    gid = i.guild.id
    if kind != "watch" or key is not None:
        enabled(gid, kind)
    await i.response.defer(ephemeral=True, thinking=True)
    rows = await asyncio.to_thread(edit_collection, gid, i.user.id, kind, key, qty)
    view = SafeView(timeout=300)
    if kind == "inventory":
        card = holdings(rows)

        async def edit(j):
            await j.response.send_modal(InventoryModal())

        room_button(view, 0, "Set quantity", None, edit, PRIMARY)
    else:
        text = []
        for k in rows:
            unit = VALUE_ITEMS_CACHE.get(k)
            text.append(
                f"**{unit['name'][:70]}** · {unit['value_text'][:30]}" if unit else k[:70] + " · unavailable"
            )
        card = discord.Embed(
            title="Price alerts", description="\n".join(text) or "No alerts set.", color=0x5084CB
        )
        card.set_footer(text="DMs for base price changes only. Select a unit to unsubscribe.")
    if rows:
        keys = list(rows)
        menu = discord.ui.Select(
            placeholder="Remove a unit",
            row=1,
            options=[
                discord.SelectOption(label=VALUE_ITEMS_CACHE.get(k, {}).get("name", k)[:100], value=str(n))
                for n, k in enumerate(keys)
            ],
        )

        async def remove(j):
            selected = keys[int(menu.values[0])]
            await j.response.defer()
            await asyncio.to_thread(
                sql,
                "DELETE FROM collections WHERE guild=? AND member=? AND kind=? AND unit=?",
                (gid, j.user.id, kind, selected),
            )
            await j.edit_original_response(
                content="Removed. Reopen the list for current totals.", embed=None, view=None
            )

        menu.callback = remove
        view.add_item(menu)
    await i.followup.send(embed=card, view=view, ephemeral=True)


class InventoryModal(SafeModal, title="Update inventory"):
    unit = discord.ui.TextInput(label="Unit", max_length=80)
    qty = discord.ui.TextInput(label="Quantity (0 removes)", default="1", max_length=4)

    async def on_submit(self, i):
        item = find_value_item(self.unit.value)
        require(item and self.qty.value.isdecimal(), "Enter a valid unit and quantity.")
        await collection(i, "inventory", item["item_key"], int(self.qty.value))


@bot.tree.command(
    name="inventory", description="View your private collection or set a unit quantity (0 removes)"
)
@app_commands.autocomplete(unit=unit_name_autocomplete)
async def inventory_cmd(
    interaction: discord.Interaction,
    unit: Optional[str] = None,
    quantity: Optional[app_commands.Range[int, 0, 9999]] = None,
):
    enabled(interaction.guild.id, "inventory")
    if unit is None:
        require(quantity is None, "Choose a unit first.")
        return await collection(interaction, "inventory")
    item = find_value_item(unit)
    require(item, "Unit not found.")
    if quantity is None:
        modal = InventoryModal()
        modal.unit.default = item["name"]
        return await interaction.response.send_modal(modal)
    await collection(interaction, "inventory", item["item_key"], quantity)


@bot.tree.command(name="compare", description="Compare two units side by side")
@app_commands.autocomplete(first=unit_name_autocomplete, second=unit_name_autocomplete)
async def compare_cmd(interaction: discord.Interaction, first: str, second: str):
    enabled(interaction.guild.id, "compare")
    card = discord.Embed(title="Unit comparison", color=0x5084CB)
    prices = []
    for name in (first, second):
        item = find_value_item(name)
        require(item, "Unit not found. Try the suggested names.")
        prices.append(parse_numeric_value(item["value_text"]))
        card.add_field(
            name=item["name"],
            value=f"**{item['value_text']}**\nDemand · {item['demand_text']}\n{item['stability_text']}",
        )
    if None not in prices:
        card.set_footer(text=f"First minus second · {prices[0] - prices[1]:+,.0f} (range midpoints)")
    await interaction.response.send_message(embed=card, ephemeral=True)


def history_chart(item):
    rows = sql(
        """SELECT old_val,new_val,changed_at FROM value_history
                  WHERE item_name=? AND field_changed='Value' ORDER BY id DESC LIMIT 20""",
        (item["name"],),
    )
    values = (
        ([rows[-1][0]] + [x[1] for x in reversed(rows)])
        if rows
        else [item.get("prev_value_text"), item["value_text"]]
    )
    nums = [n for price in values if (n := parse_numeric_value(price)) is not None]
    chart = "Waiting for more prices."
    if len(nums) > 1:
        lo, hi = min(nums), max(nums)
        chart = "".join("▁▂▃▄▅▆▇█"[round(7 * (n - lo) / (hi - lo)) if hi != lo else 3] for n in nums)
        chart += f"\n{nums[0]:,.0f} → {nums[-1]:,.0f}"
    details = "\n".join(f"<t:{ts}:d>   {a[:40]} → {b[:40]}" for a, b, ts in rows[:6])
    return discord.Embed(
        title=item["name"] + " · Price history", description=chart + "\n\n" + details, color=0x5084CB
    )


async def calculator(i, unit=""):
    require(not check_calc_cooldown(i.user.id), "Wait a moment before calculating again.")
    modal = TradeCalcModal(author_id=i.user.id, default_give=unit)
    modal.private = True
    await i.response.send_modal(modal)


class UnitTools(SafeView):
    def __init__(self, gid, item, url, partner=None):
        super().__init__(timeout=600)
        self.key = item["item_key"]
        self.phrase = (partner["display_name"] + " " if partner else "") + item["name"]
        for k, label in [("history", "History"), ("calc", "Calculate"), ("watch", "Toggle DM alerts")]:
            if k == "calc" or pref(gid, k):
                btn = discord.ui.Button(
                    label=label, style=PRIMARY if k == "calc" else GRAY, custom_id="unit:" + k, row=0
                )
                btn.callback = partial(self.click, k)
                self.add_item(btn)
        if url and valid_site(url):
            self.add_item(discord.ui.Button(label="Full list", url=url, row=1))

    async def click(self, k, i):
        if k != "calc":
            enabled(i.guild.id, k)
        item = VALUE_ITEMS_CACHE.get(self.key)
        require(item, "Unit no longer listed.")
        if k == "calc":
            return await calculator(i, self.phrase)
        if k == "history":
            card = await asyncio.to_thread(history_chart, item)
            return await i.response.send_message(embed=card, ephemeral=True)
        await collection(i, "watch", self.key)


@tasks.loop(minutes=2)
async def price_alerts():
    if not bot.is_ready():
        return
    try:
        await deliver_alerts()
    except Exception as exc:
        report("price alerts", exc)


async def deliver_alerts():
    rows = await asyncio.to_thread(sql, "SELECT guild,member,unit,amount FROM collections WHERE kind='watch'")
    changes = {}
    for gid, uid, key, old in rows:
        item = VALUE_ITEMS_CACHE.get(key)
        if item and pref(gid, "watch") and old != item["value_text"]:
            changes.setdefault((gid, uid), []).append((key, old, item["value_text"], item["name"]))
    for (gid, uid), updates in changes.items():
        guild = bot.get_guild(gid)
        member = guild and guild.get_member(uid)
        if not member or not pref(gid, "watch"):
            continue
        current = await asyncio.to_thread(edit_collection, gid, uid, "watch")
        updates = [x for x in updates if current.get(x[0]) == x[1]][:12]
        if not updates:
            continue
        lines = [f"{name[:60]} · {old[:24]} → {new[:24]}" for _, old, new, name in updates]
        try:
            if ("dm-alert", gid, uid) in COOLDOWN:
                continue
            await member.send(
                f"**{guild.name} · Price update**\n"
                + "\n".join(lines)[:1650]
                + "\nManage alerts in /watchlist."
            )
        except discord.HTTPException:
            COOLDOWN[("dm-alert", gid, uid)] = time.time() + 3600
            continue
        for key, old, new, _ in updates:
            await asyncio.to_thread(
                sql,
                "UPDATE collections SET amount=? WHERE guild=? AND member=? AND kind='watch' AND unit=? AND amount=?",
                (new, gid, uid, key, old),
            )


@bot.tree.command(name="watchlist", description="Manage your private price alerts")
async def watch_cmd(interaction: discord.Interaction):
    await collection(interaction, "watch")


@bot.tree.command(name="value", description="Check the current value, partner sign value, demand & stability of any unit")
@app_commands.describe(
    unit="Unit name or shortcut (e.g. Baker, UTTV, UTC, Pharaoh Cameraman)",
    sign="Optional partner sign (e.g. Whatenix, Meddyson, TTD_OnlyMy)",
    public="Show the card publicly in chat (default: False / only visible to you)",
)
@app_commands.autocomplete(unit=unit_name_autocomplete, sign=sign_partner_autocomplete)
async def value_cmd(
    interaction: discord.Interaction,
    unit: str,
    sign: Optional[str] = None,
    public: bool = False,
):
    item, auto_partner = extract_unit_and_sign_from_phrase(unit)
    if not item:
        return await interaction.response.send_message(
            f"❌ Unit `{unit}` not found in the value list.",
            ephemeral=True,
        )
    partner = find_sign_partner(sign) if sign else auto_partner
    if sign and not partner:
        return await interaction.response.send_message(
            f"❌ Sign partner `{sign}` not found. Use `/signs` to see all tracked sign partners.",
            ephemeral=True,
        )
    site_url = get_guild_settings(interaction.guild.id)["value_list_url"] if interaction.guild else DEFAULT_VALUE_LIST_URL
    embed = build_unit_value_embed(interaction.guild, item, site_url, partner=partner)
    view = UnitTools(interaction.guild.id,item,site_url,partner)
    await interaction.response.send_message(embed=embed, view=view, ephemeral=not public)
    await track_usage(interaction.guild.id,interaction.user.id,"unit/"+item["name"])


@bot.tree.command(name="signs", description="View all tracked Partner Sign percentages")
async def signs_cmd(interaction: discord.Interaction):
    embed = build_sign_partners_embed(interaction.guild)
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="calc", description="Compare a trade publicly using live CMTD unit & partner sign values")
async def calc_cmd(interaction: discord.Interaction):
    remaining = check_calc_cooldown(interaction.user.id)
    if remaining > 0:
        return await interaction.response.send_message(
            f"⏳ Anti-spam cooldown: please wait **{remaining:.1f}s** before using `/calc` again.",
            ephemeral=True,
        )
    await interaction.response.send_modal(TradeCalcModal(author_id=interaction.user.id))


@bot.tree.command(name="value_changes", description="View recent unit value & partner sign changes")
async def value_changes_cmd(interaction: discord.Interaction):
    site_url = get_guild_settings(interaction.guild.id)["value_list_url"] if interaction.guild else DEFAULT_VALUE_LIST_URL
    embed = await asyncio.to_thread(build_recent_value_changes_embed,interaction.guild)
    view = build_link_view("Open Full Value List", site_url)
    await interaction.response.send_message(embed=embed, view=view, ephemeral=True)


@bot.tree.command(name="alias_add", description="Add a short shortcut/alias to any unit for /value and /calc")
@app_commands.describe(
    unit="Select the unit to attach a shortcut to",
    shortcut="Short alias (e.g. baker, baker tts, uttv)",
)
@app_commands.autocomplete(unit=unit_name_autocomplete)
async def alias_add_cmd(interaction: discord.Interaction, unit: str, shortcut: str):
    if not interaction.guild:
        return
    if not has_value_manager_access(interaction.user):
        return await interaction.response.send_message(
            "❌ You need Administrator or one of the Value Team roles configured in `/panel` ➔ `💎 Value & Signs`.",
            ephemeral=True,
        )
    updated = await asyncio.to_thread(add_custom_unit_alias,unit, shortcut)
    if not updated:
        return await interaction.response.send_message(
            f"❌ Unit `{unit}` not found or invalid shortcut.",
            ephemeral=True,
        )
    await interaction.response.send_message(
        f"✅ Shortcut **`{normalize_unit_key(shortcut)}`** added to **{updated['name']}** (`{updated['value_text']}`)!",
        ephemeral=True,
    )


class ValueChangelogModal(SafeModal, title="Publish Value List Changes"):
    changes_input = discord.ui.TextInput(
        label="Value Changes (Standard Format)",
        style=discord.TextStyle.paragraph,
        required=True,
        max_length=3500,
        placeholder="UTTV\nValue: 4650 -> 4000\nStatus: Underpaid\n\nBaker Titan Speakerman\nValue: 3750",
    )
    ping_input = discord.ui.TextInput(
        label="Ping Value Changes Role? (yes / no)",
        style=discord.TextStyle.short,
        required=True,
        max_length=5,
        default="no",
        placeholder="yes or no",
    )
    note_input = discord.ui.TextInput(
        label="Optional Header Note",
        style=discord.TextStyle.short,
        required=False,
        max_length=200,
        placeholder="e.g. Weekly balance adjustments",
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True,thinking=True)
        if not interaction.guild:
            return
        settings = get_guild_settings(interaction.guild.id)
        parsed = await asyncio.to_thread(parse_and_apply_value_changelog,self.changes_input.value)
        if not parsed:
            return await interaction.followup.send(
                "❌ Could not parse any unit changes. Make sure each unit block starts with the unit name on its own line.",
                ephemeral=True,
            )

        target_ch = (
            interaction.guild.get_channel(settings["value_channel_id"])
            if settings.get("value_channel_id")
            else interaction.channel
        )
        if not isinstance(target_ch, discord.TextChannel):
            return await interaction.followup.send(
                "❌ Target Value Changes channel not found. Configure it in `/panel` ➔ `💎 Value & Signs`.",
                ephemeral=True,
            )

        sections: List[str] = []
        if self.note_input.value.strip():
            sections.append(f"*{self.note_input.value.strip()}*\n")

        for entry in parsed:
            icon = "📈" if entry["trend"] == "up" else ("📉" if entry["trend"] == "down" else "⚖️")
            details = "\n".join(f"> {ln}" for ln in entry["lines"])
            sections.append(f"{icon} **{entry['name']}**\n{details}")

        embed = SizedEmbed(
            title="📊 Official Value List Changes",
            description="\n\n".join(sections)[:4000],
            color=0xF1C40F,
            timestamp=datetime.now(timezone.utc),
        )
        embed.set_author(
            name=f"Updated by {interaction.user.display_name}",
            icon_url=interaction.user.display_avatar.url,
        )
        embed.set_footer(
            text=f"{interaction.guild.name} • Live Value Database Updated",
            icon_url=interaction.guild.icon.url if interaction.guild.icon else None,
        )

        should_ping = self.ping_input.value.strip().lower() in ("yes", "y", "да", "1", "true")
        ping_role_id = settings.get("value_ping_role_id")
        content = f"<@&{ping_role_id}>" if (should_ping and ping_role_id) else None
        allowed = discord.AllowedMentions(roles=True) if content else discord.AllowedMentions.none()

        sent = await target_ch.send(
            content=content,
            embed=embed,
            view=ValueChangelogVoteView(0, 0,interaction.guild.id),
            allowed_mentions=allowed,
        )
        updated_names = ", ".join(e["name"] for e in parsed)
        await interaction.followup.send(
            f"✅ Published value changes in {target_ch.mention} and updated **{len(parsed)}** unit(s) (`{updated_names[:1200]}`)! [Jump to Post]({sent.jump_url})",
            ephemeral=True,
        )


@bot.tree.command(name="value_post", description="Format & publish value changes (auto-updates /value & /calc)")
async def value_post_cmd(interaction: discord.Interaction):
    if not interaction.guild:
        return
    if not has_value_manager_access(interaction.user):
        return await interaction.response.send_message(
            "❌ You need Administrator or one of the Value Team roles configured in `/panel` ➔ `💎 Value & Signs`.",
            ephemeral=True,
        )
    await interaction.response.send_modal(ValueChangelogModal())


class SignChangelogModal(SafeModal, title="Publish Sign Value Changes"):
    signs_input = discord.ui.TextInput(
        label="Sign Changes (Standard Format)",
        style=discord.TextStyle.paragraph,
        required=True,
        max_length=3500,
        placeholder="@Whatenix (WhatenixTT)\nUsername: Whatenix\nSign Value: +10% -> 25%",
    )
    ping_input = discord.ui.TextInput(
        label="Ping Value Changes Role? (yes / no)",
        style=discord.TextStyle.short,
        required=True,
        max_length=5,
        default="no",
        placeholder="yes or no",
    )

    async def on_submit(self, interaction: discord.Interaction):
        if not interaction.guild:
            return
        settings = get_guild_settings(interaction.guild.id)
        await interaction.response.defer(ephemeral=True,thinking=True)
        parsed = await asyncio.to_thread(parse_and_apply_sign_changelog,
            self.signs_input.value,
            guild=interaction.guild,
            source="sign-changelog",
        )
        if not parsed:
            return await interaction.followup.send(
                "❌ Could not parse any sign changes. Format example:\n`@Whatenix\nUsername: Whatenix\nSign Value: +10% -> 25%`",
                ephemeral=True,
            )

        target_ch = (
            interaction.guild.get_channel(settings["signs_channel_id"])
            if settings.get("signs_channel_id")
            else interaction.channel
        )
        if not isinstance(target_ch, discord.TextChannel):
            return await interaction.followup.send(
                "❌ Target Signs channel not found. Configure it in `/panel` ➔ `💎 Value & Signs`.",
                ephemeral=True,
            )

        sections: List[str] = []
        for entry in parsed:
            icon = "📈" if entry["trend"] == "up" else ("📉" if entry["trend"] == "down" else "✍️")
            r_line = f"\n> **Username:** `{entry['roblox']}`" if entry.get("roblox") else ""
            sections.append(f"{icon} **{entry['name']}**{r_line}\n> {entry['line']}")

        embed = SizedEmbed(
            title="✍️ Official Partner Sign Value Update",
            description="\n\n".join(sections)[:4000],
            color=0x9B59B6,
            timestamp=datetime.now(timezone.utc),
        )
        embed.set_author(
            name=f"Updated by {interaction.user.display_name}",
            icon_url=interaction.user.display_avatar.url,
        )
        embed.set_footer(
            text=f"{interaction.guild.name} • Live Sign Database Updated",
            icon_url=interaction.guild.icon.url if interaction.guild.icon else None,
        )

        should_ping = self.ping_input.value.strip().lower() in ("yes", "y", "да", "1", "true")
        ping_role_id = settings.get("value_ping_role_id")
        content = f"<@&{ping_role_id}>" if (should_ping and ping_role_id) else None
        allowed = discord.AllowedMentions(roles=True) if content else discord.AllowedMentions.none()

        sent = await target_ch.send(
            content=content,
            embed=embed,
            view=SignChangelogVoteView(0, 0),
            allowed_mentions=allowed,
        )
        names_str = ", ".join(e["name"] for e in parsed)
        await interaction.followup.send(
            f"✅ Published sign changes in {target_ch.mention} and updated **{len(parsed)}** partner(s) (`{names_str[:1200]}`)! [Jump to Post]({sent.jump_url})",
            ephemeral=True,
        )


@bot.tree.command(name="sign_post", description="Publish & auto-update partner sign percentages without accidental pings")
async def sign_post_cmd(interaction: discord.Interaction):
    if not interaction.guild:
        return
    if not has_value_manager_access(interaction.user):
        return await interaction.response.send_message(
            "❌ You need Administrator or one of the Value Team roles configured in `/panel` ➔ `💎 Value & Signs`.",
            ephemeral=True,
        )
    await interaction.response.send_modal(SignChangelogModal())


@bot.tree.command(name="value_unit_delete", description="Remove a unit from the bot's value list cache and database")
@app_commands.describe(unit="Select or type the unit name to delete")
@app_commands.autocomplete(unit=unit_name_autocomplete)
async def value_unit_delete_cmd(interaction: discord.Interaction, unit: str):
    if not interaction.guild:
        return
    if not has_value_manager_access(interaction.user):
        return await interaction.response.send_message(
            "❌ You need Administrator or one of the Value Team roles configured in `/panel` ➔ `💎 Value & Signs`.",
            ephemeral=True,
        )
    removed = await asyncio.to_thread(delete_value_item,unit)
    if not removed:
        return await interaction.response.send_message(
            f"❌ Unit `{unit}` was not found in the value database.",
            ephemeral=True,
        )
    await interaction.response.send_message(
        f"🗑️ Removed **{removed['name']}** (`{removed['value_text']}`) from the value list.",
        ephemeral=True,
    )


@bot.tree.command(name="sign_delete", description="Remove a partner sign entry from the bot's database")
@app_commands.describe(partner="Select or type the sign partner name to delete")
@app_commands.autocomplete(partner=sign_partner_autocomplete)
async def sign_delete_cmd(interaction: discord.Interaction, partner: str):
    if not interaction.guild:
        return
    if not has_value_manager_access(interaction.user):
        return await interaction.response.send_message(
            "❌ You need Administrator or one of the Value Team roles configured in `/panel` ➔ `💎 Value & Signs`.",
            ephemeral=True,
        )
    removed = await asyncio.to_thread(delete_sign_partner,partner)
    if not removed:
        return await interaction.response.send_message(
            f"❌ Sign partner `{partner}` was not found.",
            ephemeral=True,
        )
    await interaction.response.send_message(
        f"🗑️ Removed sign partner **{removed['display_name']}** (`{removed['sign_text']}`).",
        ephemeral=True,
    )


@bot.tree.command(name="post_image", description="Replace the banner image on a bot post using an uploaded file")
@app_commands.describe(message="Message ID or full Discord message link", image="New image from your gallery")
@app_commands.default_permissions(manage_messages=True)
@app_commands.checks.has_permissions(manage_messages=True)
async def post_image_cmd(interaction: discord.Interaction, message: str, image: discord.Attachment):
    if not interaction.guild or not interaction.channel:
        return
    ch_id, msg_id = parse_message_reference(message, interaction.channel.id)
    if not ch_id or not msg_id:
        return await interaction.response.send_message("❌ Invalid Message ID or Link.", ephemeral=True)

    target_ch = interaction.guild.get_channel(ch_id)
    if not isinstance(target_ch, discord.TextChannel):
        return await interaction.response.send_message("❌ Channel not found.", ephemeral=True)

    await interaction.response.defer(ephemeral=True,thinking=True)
    try:
        target_msg = await asyncio.wait_for(target_ch.fetch_message(msg_id),1.7)
    except Exception:
        return await interaction.followup.send("❌ Message not found.", ephemeral=True)

    if not bot.user or target_msg.author.id != bot.user.id:
        return await interaction.followup.send("❌ I can only edit my own messages.", ephemeral=True)

    data = await asyncio.to_thread(load_post_data_from_message,target_msg)
    data["image_url"] = image.url
    embed = build_post_embed(
        guild=interaction.guild,
        style_key=data["style"],
        title=data["title"],
        description=data["description"],
        image_url=image.url,
        footer_text=data["footer_text"],
    )
    view = build_link_view(data["button_label"], data["button_url"])
    await target_msg.edit(embed=embed, view=view)
    await asyncio.to_thread(save_custom_post,
        target_msg.id,
        target_ch.id,
        interaction.guild.id,
        data["style"],
        data["title"],
        data["description"],
        image.url,
        data["footer_text"],
        data["button_label"],
        data["button_url"],
    )
    await interaction.followup.send(f"✅ Post image updated! [Jump to Post]({target_msg.jump_url})", ephemeral=True)


@bot.tree.command(name="poll", description="Create an interactive community poll with live progress bars")
@app_commands.describe(
    channel="Channel to post the poll in (defaults to current)",
    duration_minutes="Auto-close after N minutes (0 = manual close only)",
    allow_multiple="Allow members to vote for multiple options",
    image="Optional banner image for the poll",
)
@app_commands.default_permissions(manage_messages=True)
@app_commands.checks.has_permissions(manage_messages=True)
async def poll_cmd(
    interaction: discord.Interaction,
    channel: Optional[discord.TextChannel] = None,
    duration_minutes: app_commands.Range[int, 0, 43200] = 0,
    allow_multiple: bool = False,
    image: Optional[discord.Attachment] = None,
):
    target = channel or interaction.channel
    if not isinstance(target, discord.TextChannel):
        return await interaction.response.send_message("❌ Please select a valid text channel.", ephemeral=True)
    await interaction.response.send_modal(
        PollCreatorModal(
            target_channel=target,
            duration_minutes=duration_minutes,
            allow_multiple=allow_multiple,
            image_url=image.url if image else "",
        )
    )


@bot.tree.command(name="event", description="Schedule an event with Moscow time input & local time display")
@app_commands.describe(
    channel="Channel where the event card will be published",
    role="Role assigned on Follow & pinged before start",
    image="Optional event banner image from gallery",
    remind_before="Minutes before start to ping the role (default: 10)",
)
@app_commands.default_permissions(manage_events=True)
@app_commands.checks.has_permissions(manage_events=True)
async def event_cmd(
    interaction: discord.Interaction,
    channel: discord.TextChannel,
    role: discord.Role,
    image: Optional[discord.Attachment] = None,
    remind_before: app_commands.Range[int, 1, 120] = 10,
):
    require(safe_role(role,interaction.user),"Choose a non-privileged role below your role and the bot.")
    await interaction.response.send_modal(
        EventComposerModal(
            target_channel=channel,
            role=role,
            remind_before=remind_before,
            image_url=image.url if image else "",
        )
    )


@bot.tree.command(name="event_image", description="Update the banner image of an existing event")
@app_commands.describe(message="Event Message ID or Link", image="New event image from gallery")
@app_commands.default_permissions(manage_events=True)
@app_commands.checks.has_permissions(manage_events=True)
async def event_image_cmd(interaction: discord.Interaction, message: str, image: discord.Attachment):
    if not interaction.guild or not interaction.channel:
        return
    ch_id, msg_id = parse_message_reference(message, interaction.channel.id)
    if not ch_id or not msg_id:
        return await interaction.response.send_message("❌ Invalid Message ID or Link.", ephemeral=True)

    await interaction.response.defer(ephemeral=True,thinking=True)
    def change_image_db():
        with get_db() as conn:
            c = conn.cursor()
            c.execute(
                "SELECT title, subtitle, description, start_ts, started FROM scheduled_events WHERE message_id = ? AND guild_id = ? AND channel_id = ?",
                (msg_id,interaction.guild.id,ch_id),
            )
            ev = c.fetchone()
            if not ev:
                raise RoomError("❌ Event not found in database.")
            c.execute("SELECT COUNT(*) FROM event_followers WHERE message_id = ?", (msg_id,))
            f_count = c.fetchone()[0]
            c.execute("UPDATE scheduled_events SET image_url = ? WHERE message_id = ?", (image.url, msg_id))
            conn.commit()
        return ev,f_count
    ev,f_count = await asyncio.to_thread(change_image_db)


    ch = interaction.guild.get_channel(ch_id)
    if isinstance(ch, discord.TextChannel):
        msg_obj = await ch.fetch_message(msg_id)
        embed = build_event_embed(
            guild=interaction.guild,
            title=ev[0],
            subtitle=ev[1] or "",
            description=ev[2] or "",
            start_ts=ev[3],
            followers_count=f_count,
            image_url=image.url,
            started=bool(ev[4]),
        )
        await msg_obj.edit(embed=embed)

    await interaction.followup.send("✅ Event banner image updated!", ephemeral=True)


@bot.tree.command(name="reaction_roles", description="Open the visual builder to create an exclusive reaction-role post (no IDs needed!)")
@app_commands.describe(
    channel="Channel where the reaction-role post will be sent",
    title="Optional post title",
    description="Optional post description",
    image="Optional banner image for the post",
)
@app_commands.default_permissions(manage_roles=True)
@app_commands.checks.has_permissions(manage_roles=True)
async def reaction_roles_cmd(
    interaction: discord.Interaction,
    channel: discord.TextChannel,
    title: str = "Choose Your Role",
    description: str = "",
    image: Optional[discord.Attachment] = None,
):
    if not interaction.guild:
        return
    builder = ReactionRoleBuilderView(
        guild=interaction.guild,
        target_channel=channel,
        title=title,
        description=description,
        image_url=image.url if image else "",
    )
    await interaction.response.send_message(
        content=builder.build_status_text(),
        embed=builder.build_preview_embed(),
        view=builder,
        ephemeral=True,
    )
    try:
        builder.panel_message = await interaction.original_response()
    except Exception:
        pass


@bot.tree.command(name="reaction_role_add", description="Add or update an emoji -> role option on an existing reaction-role post")
@app_commands.describe(
    message="Message ID or link of the reaction-role post",
    emoji="Server custom emoji (e.g. :w1_win: or paste emoji) or standard emoji",
    role="Role to assign when clicked",
    note="Optional short description next to the role",
)
@app_commands.default_permissions(manage_roles=True)
@app_commands.checks.has_permissions(manage_roles=True)
async def reaction_role_add_cmd(
    interaction: discord.Interaction,
    message: str,
    emoji: str,
    role: discord.Role,
    note: str = "",
):
    if not interaction.guild or not interaction.channel:
        return
    ch_id, msg_id = parse_message_reference(message, interaction.channel.id)
    if not ch_id or not msg_id:
        return await interaction.response.send_message("❌ Invalid Message ID or Link.", ephemeral=True)

    emoji_obj = resolve_emoji_from_raw(interaction.guild, emoji)
    require(emoji_obj,"Invalid emoji.")
    require(safe_role(role,interaction.user),"Choose an assignable non-privileged role.")
    await interaction.response.defer(ephemeral=True,thinking=True)
    def panel_data():
        with get_db() as conn:
            conn.execute("BEGIN IMMEDIATE")
            c = conn.cursor()
            c.execute(
                "SELECT title, description, image_url, color, required_role_ids FROM reaction_role_panels WHERE message_id = ? AND guild_id = ? AND channel_id = ?",
                (msg_id,interaction.guild.id,ch_id),
            )
            panel = c.fetchone()
            require(panel,"Panel not found in this channel.")
            e_key = normalize_reaction_emoji_key(emoji_obj)
            e_raw = str(emoji_obj)
            require(len(note)<=100 and len(e_raw)<=100,"Shorten the reaction label.")
            require(c.execute("SELECT COUNT(*) FROM reaction_role_items WHERE message_id=? AND emoji_key<>?",
                              (msg_id,e_key)).fetchone()[0]<20,"Maximum 20 reactions.")
            c.execute(
                """
                INSERT OR REPLACE INTO reaction_role_items (message_id, emoji_key, emoji_raw, role_id, label)
                VALUES (?, ?, ?, ?, ?)
                """,
                (msg_id, e_key, e_raw, role.id, note.strip()),
            )
            c.execute(
                "SELECT emoji_key, emoji_raw, role_id, label FROM reaction_role_items WHERE message_id = ?",
                (msg_id,),
            )
            all_items = c.fetchall()
            conn.commit()
        return panel,all_items
    panel,all_items = await asyncio.to_thread(panel_data)


    req_ids = [int(x) for x in (panel[4] or "").split(",") if x.strip().isdigit()]

    target_ch = interaction.guild.get_channel(ch_id)
    if isinstance(target_ch, discord.TextChannel):
        try:
            msg_obj = await target_ch.fetch_message(msg_id)
            embed = build_reaction_role_embed(
                guild=interaction.guild,
                title=panel[0],
                description=panel[1] or "",
                items=all_items,
                image_url=panel[2] or "",
                required_role_ids=req_ids,
                color=panel[3] or 0x5865F2,
            )
            await msg_obj.edit(embed=embed)
            await msg_obj.add_reaction(emoji_obj)
        except Exception as e:
            return await interaction.followup.send(f"⚠️ Saved in DB, but failed to update message/reaction: `{type(e).__name__}`", ephemeral=True)

    await interaction.followup.send(
        f"✅ Bound {emoji_obj} ➔ {role.mention} on the reaction-role post!",
        ephemeral=True,
    )


class ReactionRoleRequiredView(SafeView):
    def __init__(self, message_id: int, channel_id: int, guild: discord.Guild, panel_tuple: tuple, all_items: list):
        super().__init__(timeout=120)
        self.message_id = message_id
        self.channel_id = channel_id
        self.guild = guild
        self.panel_tuple = panel_tuple
        self.all_items = all_items

    @discord.ui.select(
        cls=discord.ui.RoleSelect,
        placeholder="🔒 Select required roles (user needs AT LEAST ONE)...",
        min_values=1,
        max_values=10,
        row=0,
    )
    async def select_req_roles(self, interaction: discord.Interaction, select: discord.ui.RoleSelect):
        req_ids = [r.id for r in select.values if not r.is_default()]
        packed = ",".join(str(rid) for rid in req_ids)
        await interaction.response.defer()
        def require_roles_db():
            with get_db() as conn:
                conn.execute(
                    "UPDATE reaction_role_panels SET required_role_ids = ? WHERE message_id = ?",
                    (packed, self.message_id),
                )
                conn.commit()
        await asyncio.to_thread(require_roles_db)


        target_ch = self.guild.get_channel(self.channel_id)
        if isinstance(target_ch, discord.TextChannel):
            try:
                msg_obj = await target_ch.fetch_message(self.message_id)
                embed = build_reaction_role_embed(
                    guild=self.guild,
                    title=self.panel_tuple[0],
                    description=self.panel_tuple[1] or "",
                    items=self.all_items,
                    image_url=self.panel_tuple[2] or "",
                    required_role_ids=req_ids,
                    color=self.panel_tuple[3] or 0x5865F2,
                )
                await msg_obj.edit(embed=embed)
            except Exception:
                pass

        mentions = ", ".join(f"<@&{rid}>" for rid in req_ids) if req_ids else "`None`"
        await interaction.edit_original_response(
            content=f"✅ Updated required roles (any 1 needed): {mentions}",
            view=None,
        )

    @discord.ui.button(label="Clear Requirement (Allow Everyone)", style=discord.ButtonStyle.secondary, emoji="🔓", row=1)
    async def clear_req_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()
        def clear_roles_db():
            with get_db() as conn:
                conn.execute(
                    "UPDATE reaction_role_panels SET required_role_ids = '' WHERE message_id = ?",
                    (self.message_id,),
                )
                conn.commit()
        await asyncio.to_thread(clear_roles_db)


        target_ch = self.guild.get_channel(self.channel_id)
        if isinstance(target_ch, discord.TextChannel):
            try:
                msg_obj = await target_ch.fetch_message(self.message_id)
                embed = build_reaction_role_embed(
                    guild=self.guild,
                    title=self.panel_tuple[0],
                    description=self.panel_tuple[1] or "",
                    items=self.all_items,
                    image_url=self.panel_tuple[2] or "",
                    required_role_ids=[],
                    color=self.panel_tuple[3] or 0x5865F2,
                )
                await msg_obj.edit(embed=embed)
            except Exception:
                pass

        await interaction.edit_original_response(
            content="🔓 Required role restriction cleared — anyone can now claim roles from this post.",
            view=None,
        )


@bot.tree.command(name="reaction_role_require", description="Set or clear required roles (at least 1 needed) for a reaction-role post")
@app_commands.describe(message="Message ID or link of the reaction-role post")
@app_commands.default_permissions(manage_roles=True)
@app_commands.checks.has_permissions(manage_roles=True)
async def reaction_role_require_cmd(interaction: discord.Interaction, message: str):
    if not interaction.guild or not interaction.channel:
        return
    ch_id, msg_id = parse_message_reference(message, interaction.channel.id)
    if not ch_id or not msg_id:
        return await interaction.response.send_message("❌ Invalid Message ID or Link.", ephemeral=True)

    await interaction.response.defer(ephemeral=True,thinking=True)
    def panel_data():
        with get_db() as conn:
            conn.execute("BEGIN IMMEDIATE")
            c = conn.cursor()
            c.execute(
                "SELECT title, description, image_url, color, required_role_ids FROM reaction_role_panels WHERE message_id = ? AND guild_id = ? AND channel_id = ?",
                (msg_id,interaction.guild.id,ch_id),
            )
            panel = c.fetchone()
            require(panel,"Panel not found in this channel.")
            c.execute(
                "SELECT emoji_key, emoji_raw, role_id, label FROM reaction_role_items WHERE message_id = ?",
                (msg_id,),
            )
            all_items = c.fetchall()
        return panel,all_items
    panel,all_items = await asyncio.to_thread(panel_data)


    cur_ids = [int(x) for x in (panel[4] or "").split(",") if x.strip().isdigit()]
    cur_txt = ", ".join(f"<@&{rid}>" for rid in cur_ids) if cur_ids else "`None (Everyone allowed)`"
    await interaction.followup.send(
        f"🔒 **Configure Required Roles** (member needs **at least one** of the selected roles to react):\n"
        f"**Current:** {cur_txt}",
        view=ReactionRoleRequiredView(msg_id, ch_id, interaction.guild, panel, all_items),
        ephemeral=True,
    )


def record_usage(gid, uid, metric, hits=1):
    now=time.time()
    day = int(now // 86400)
    with get_db() as db:
        key = db.execute("SELECT meta_value FROM bot_meta WHERE meta_key='usage_key'").fetchone()[0]
        visitor = hashlib.blake2b(f"{gid}/{uid}".encode(), key=bytes.fromhex(key), digest_size=16).hexdigest()
        db.execute(
            """INSERT INTO usage_daily VALUES(?,?,?,?,?)
                      ON CONFLICT(day,guild,metric,visitor) DO UPDATE SET hits=hits+excluded.hits""",
            (day, gid, metric, visitor, hits),
        )
        record_hour(db,gid,metric,now,hits)
        db.execute("DELETE FROM usage_daily WHERE day < ?", (day - 29,))


async def track_usage(gid, uid, metric, hits=1):
    if uid == BOT_OWNER_ID or not pref(gid, "metrics"):
        return
    try:
        await asyncio.to_thread(record_usage, gid, uid, metric, hits)
    except sqlite3.Error as exc:
        print(f"[Usage] Write failed ({type(exc).__name__})")


@bot.listen()
async def on_app_command_completion(interaction, command):
    if interaction.guild_id and not interaction.user.bot:
        await track_usage(interaction.guild_id, interaction.user.id, "cmd/" + command.qualified_name)


@bot.listen()
async def on_interaction(interaction):
    if (
        not interaction.guild_id
        or interaction.type != discord.InteractionType.component
        or interaction.user.bot
    ):
        return
    key = interaction.data.get("custom_id", "")
    if key.startswith(("hub:", "jtc3:", "jtc2:knock:", "val_hub:", "squad:", "unit:", "price_action:")):
        await track_usage(interaction.guild_id, interaction.user.id, "button/" + key)


def usage_report(gid):
    day = int(time.time() // 86400)
    start = int(get_bot_meta("usage_start"))
    embed = discord.Embed(
        title="Private usage • This server",
        color=0x5865F2,
        description=f"Tracking since <t:{start}:f>\nCounts include repeat visits. Owner excluded.",
    )
    with get_db() as db:
        for days, label in ((1, "Today"), (7, "7 days"), (30, "30 days")):
            params = (gid, day - days + 1, day)
            counts = dict(
                db.execute(
                    """SELECT metric, sum(hits) FROM usage_daily
                WHERE guild=? AND day BETWEEN ? AND ? GROUP BY metric ORDER BY sum(hits) DESC, metric""",
                    params,
                )
            )
            users, speakers = db.execute(
                """SELECT count(DISTINCT CASE WHEN metric LIKE 'cmd/%' THEN visitor END),
                count(DISTINCT CASE WHEN metric IN ('created','guest','return') THEN visitor END)
                FROM usage_daily WHERE guild=? AND day BETWEEN ? AND ?""",
                params,
            ).fetchone()
            cmds = [(k[4:], v) for k, v in counts.items() if k.startswith("cmd/")]
            embed.add_field(
                name=label,
                value=(
                    f"**{sum(v for _, v in cmds):,}** commands\n{users:,} command users\n\n"
                    f"**{speakers:,}** voice users\n{counts.get('trigger', 0):,} lobby entries\n"
                    f"{counts.get('created', 0):,} rooms created\n{counts.get('guest', 0):,} guest joins\n"
                    f"{counts.get('return', 0):,} host returns"
                ),
            )
            if days == 30:
                top = "\n".join(f"{name}  ·  **{n:,}**" for name, n in cmds[:5])
                embed.add_field(
                    name="Top commands • 30 days", value=top or "No commands recorded yet.", inline=False
                )
        closed = counts.get("closed", 0)
        details = "No completed rooms yet."
        if closed:
            details = (
                f"{closed:,} closed · {counts.get('duration', 0) / closed / 60:.1f} min average · "
                f"{counts.get('social', 0) / closed:.0%} with guests"
            )
        matched = db.execute(
            """SELECT count(DISTINCT visitor) FROM usage_daily WHERE guild=?
                             AND day BETWEEN ? AND ? AND metric='matched'""",
            params,
        ).fetchone()[0]
        embed.add_field(
            name="Rooms · 30 days",
            value=f"{details}\nLFG joins within 5 min · {matched} unique",
            inline=False,
        )
        new, returned = db.execute(
            """WITH first_seen AS (
            SELECT visitor,min(day) AS first_day FROM usage_daily WHERE guild=? AND day BETWEEN ? AND ?
            GROUP BY visitor)
            SELECT count(*),sum(EXISTS(SELECT 1 FROM usage_daily u WHERE u.guild=? AND u.visitor=f.visitor
            AND u.day=f.first_day+1)) FROM first_seen f WHERE first_day=?""",
            (*params, gid, day - 1),
        ).fetchone()
        embed.add_field(
            name="First seen yesterday · 30-day window",
            value=f"{new} new · {returned or 0} came back today",
            inline=False,
        )
        for prefix, label in [("unit/", "Unit searches"), ("button/", "Control clicks")]:
            lines = [
                f"{k[len(prefix) :].split(':')[-1]} · {v}" for k, v in counts.items() if k.startswith(prefix)
            ]
            embed.add_field(name=label + " · 30 days", value="\n".join(lines[:5]) or "No activity yet.")
        if activity(gid,"wait_stats"):
            samples=counts.get("guest_samples",0)
            wait="No measured guest arrivals yet."
            if samples:
                mins,secs=divmod(round(counts.get("guest_seconds",0)/samples),60)
                wait=f"{mins}m {secs:02d}s average · Rooms with guests · {samples}"
            embed.add_field(name="Time to first guest · 30 days",value=wait,inline=False)
        if activity(gid,"hourly"):
            embed.add_field(name="Hourly activity · UTC",value=hourly_activity(db,gid,time.time()),inline=False)
    embed.set_footer(text="UTC calendar days • Unique users per period • No message content")
    return embed


@bot.tree.command(name="stats", description="View bot performance, cache health, and server metrics")
async def stats_cmd(interaction: discord.Interaction):
    uptime_sec = int(time.time() - START_TIME)
    hours, rem = divmod(uptime_sec, 3600)
    minutes, seconds = divmod(rem, 60)

    def counts_db():
        with get_db() as conn:
            c = conn.cursor()
            c.execute("SELECT COUNT(*) FROM starboard_entries")
            total_ideas = c.fetchone()[0]
            c.execute("SELECT COUNT(*) FROM polls WHERE is_closed = 0")
            active_polls = c.fetchone()[0]
            c.execute("SELECT COUNT(*) FROM lfg_posts")
            active_lfgs = c.fetchone()[0]
        return active_lfgs,active_polls,total_ideas
    active_lfgs,active_polls,total_ideas = await asyncio.to_thread(counts_db)


    embed = SizedEmbed(title="📈 Bot Performance & Metrics", color=0x2ECC71)
    embed.add_field(name="🏓 Latency", value=f"`{round(bot.latency * 1000) if math.isfinite(bot.latency) else 0} ms`", inline=True)
    embed.add_field(name="⏱️ Uptime", value=f"`{hours}h {minutes}m {seconds}s`", inline=True)
    embed.add_field(name="💎 Units / ✍️ Signs", value=f"`{len(VALUE_ITEMS_CACHE)}` / `{len(SIGN_PARTNERS_CACHE)}`", inline=True)
    embed.add_field(name="🔊 Temp Voices / 📣 LFG", value=f"`{len(TEMP_VOICE_CACHE)}` / `{active_lfgs}`", inline=True)
    embed.add_field(name="🌟 Showcased Ideas", value=f"`{total_ideas}`", inline=True)
    embed.add_field(name="📊 Active Polls", value=f"`{active_polls}`", inline=True)
    if interaction.user.id == BOT_OWNER_ID and interaction.guild_id and pref(interaction.guild_id,"metrics"):
        await interaction.response.defer(ephemeral=True, thinking=True)
        report = await asyncio.to_thread(usage_report, interaction.guild_id)
        return await interaction.followup.send(embeds=[embed, report], ephemeral=True)
    await interaction.response.send_message(embed=embed, ephemeral=True)


# --- Right-Click / Long-Press Context Menus ---
@bot.tree.context_menu(name="⚖️ Check Trade Value")
async def ctx_check_trade_value(interaction: discord.Interaction, message: discord.Message):
    if not message.content or not message.content.strip():
        return await interaction.response.send_message(
            "❌ That message has no text to calculate. Use `/calc` to enter items manually.",
            ephemeral=True,
        )

    give_txt, get_txt = parse_freeform_trade_message(message.content)
    give_side = parse_trade_side(give_txt) if give_txt else {"matched": [], "unknown": [], "total_min": 0.0, "total_max": 0.0, "avg_val": 0.0, "oc_count": 0}
    get_side = parse_trade_side(get_txt) if get_txt else {"matched": [], "unknown": [], "total_min": 0.0, "total_max": 0.0, "avg_val": 0.0, "oc_count": 0}

    if not give_side["matched"] and not get_side["matched"]:
        return await interaction.response.send_message(
            "❌ Could not find any known unit names or partner signs in that message.",
            ephemeral=True,
        )

    if get_side["matched"]:
        embed = build_trade_comparison_embed(interaction.guild, interaction.user, give_side, get_side)
        await interaction.response.send_message(embed=embed, ephemeral=True)
    else:
        lines = []
        for unit, qty, partner in give_side["matched"]:
            base_min, base_max, base_oc = parse_value_range(unit["value_text"])
            eff_min, eff_max, eff_oc = apply_partner_sign_to_range(base_min, base_max, base_oc, partner)
            sign_badge = f" `[✍️ {partner['display_name']} {partner['sign_text']}]`" if partner else ""
            qty_prefix = f"{qty}x " if qty > 1 else ""
            if eff_oc:
                val_part = "`o/c`"
            elif eff_min is not None and eff_max is not None:
                tot_str = f"{eff_min * qty:,.0f}" if eff_min == eff_max else f"{eff_min * qty:,.0f} – {eff_max * qty:,.0f}"
                val_part = f"**`{tot_str}`**"
            else:
                val_part = f"`{unit['value_text']}`"
            lines.append(f"• **{qty_prefix}{unit['name']}**{sign_badge} — {val_part}")
        lines.append(f"\n**Combined Value:** `{format_trade_side_total(give_side)}`")

        embed = SizedEmbed(
            title="💎 Message Items Value Breakdown",
            description="\n".join(lines)[:4096],
            color=0x3498DB,
            timestamp=datetime.now(timezone.utc),
        )
        embed.set_footer(text="Tip: Use /calc to compare both sides of a trade.")
        await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.context_menu(name="🔊 Invite to Voice")
async def ctx_invite_to_voice(interaction: discord.Interaction, member: discord.Member):
    if not interaction.guild or not isinstance(interaction.user, discord.Member):
        return
    if member.bot or member.id == interaction.user.id:
        return await interaction.response.send_message("❌ You cannot invite bots or yourself.", ephemeral=True)

    target_vc: Optional[discord.VoiceChannel] = None
    if interaction.user.voice and isinstance(interaction.user.voice.channel, discord.VoiceChannel):
        if interaction.user.voice.channel.id in TEMP_VOICE_CACHE:
            target_vc = interaction.user.voice.channel

    if not target_vc:
        for ch_id, room in list(TEMP_VOICE_CACHE.items()):
            if room["guild_id"] == interaction.guild.id and room["owner_id"] == interaction.user.id:
                vc_obj = interaction.guild.get_channel(ch_id)
                if isinstance(vc_obj, discord.VoiceChannel):
                    target_vc = vc_obj
                    break

    if not target_vc:
        return await interaction.response.send_message(
            "❌ You don't have an active private voice room right now! Join the Join-to-Create channel first.",
            ephemeral=True,
        )

    await invite_member(interaction,target_vc.id,member,activity(interaction.guild.id,"invite_dm"))


@bot.tree.context_menu(name="✏️ Edit Bot Post")
@app_commands.default_permissions(manage_messages=True)
@app_commands.checks.has_permissions(manage_messages=True)
async def ctx_edit_post(interaction: discord.Interaction, message: discord.Message):
    if not bot.user or message.author.id != bot.user.id:
        return await interaction.response.send_message("❌ Select a message sent by this bot.", ephemeral=True)
    if not isinstance(message.channel, discord.TextChannel):
        return
    data = await asyncio.to_thread(load_post_data_from_message,message)
    await interaction.response.send_modal(
        PostComposerModal(
            style_key=data["style"],
            target_channel=message.channel,
            edit_message=message,
            defaults=data,
        )
    )


@bot.tree.context_menu(name="🎨 Change Post Style")
@app_commands.default_permissions(manage_messages=True)
@app_commands.checks.has_permissions(manage_messages=True)
async def ctx_style_post(interaction: discord.Interaction, message: discord.Message):
    if not bot.user or message.author.id != bot.user.id:
        return await interaction.response.send_message("❌ Select a message sent by this bot.", ephemeral=True)
    data = await asyncio.to_thread(load_post_data_from_message,message)
    await interaction.response.send_message(
        "🎨 Choose a new style, pin, or delete this post:",
        view=StyleSwitcherView(message, data),
        ephemeral=True,
    )


@bot.tree.context_menu(name="📅 Edit Event")
@app_commands.default_permissions(manage_events=True)
@app_commands.checks.has_permissions(manage_events=True)
async def ctx_edit_event(interaction: discord.Interaction, message: discord.Message):
    if not interaction.guild or not isinstance(message.channel, discord.TextChannel):
        return
    def read_event_db():
        with get_db() as conn:
            c = conn.cursor()
            c.execute(
                "SELECT role_id, title, subtitle, description, image_url, start_ts, remind_minutes FROM scheduled_events WHERE message_id = ?",
                (message.id,),
            )
            ev = c.fetchone()
        return ev
    ev = await asyncio.to_thread(read_event_db)


    if not ev:
        return await interaction.response.send_message("❌ This message is not a scheduled event.", ephemeral=True)

    role = interaction.guild.get_role(ev[0]) or interaction.guild.default_role
    start_str = datetime.fromtimestamp(ev[5], tz=MSK_TZ).strftime("%d.%m.%Y %H:%M")
    defaults = {
        "title": ev[1] or "",
        "subtitle": ev[2] or "",
        "description": ev[3] or "",
        "start_str": start_str,
    }
    await interaction.response.send_modal(
        EventComposerModal(
            target_channel=message.channel,
            role=role,
            remind_before=ev[6] or 10,
            image_url=ev[4] or "",
            edit_message=message,
            defaults=defaults,
        )
    )


# -------------------------------------------------------------
# 16. Owner-Only Server Inspector (!servers — ID 1145605899239563304)
# -------------------------------------------------------------
async def get_guild_invite_url(guild: discord.Guild) -> str:
    if guild.vanity_url:
        return guild.vanity_url

    if guild.me and guild.me.guild_permissions.manage_guild:
        try:
            invites = await guild.invites()
            permanent = [inv for inv in invites if inv.max_age == 0 and inv.max_uses == 0]
            if permanent:
                return permanent[0].url
            if invites:
                return invites[0].url
        except Exception:
            pass

    candidate_channels: List[discord.TextChannel] = []
    if isinstance(guild.system_channel, discord.TextChannel):
        candidate_channels.append(guild.system_channel)
    if isinstance(guild.rules_channel, discord.TextChannel) and guild.rules_channel not in candidate_channels:
        candidate_channels.append(guild.rules_channel)
    for ch in guild.text_channels:
        if ch not in candidate_channels:
            candidate_channels.append(ch)

    for ch in candidate_channels:
        if guild.me and ch.permissions_for(guild.me).create_instant_invite:
            try:
                inv = await ch.create_invite(
                    max_age=86400,
                    max_uses=0,
                    unique=False,
                    reason="Owner server inspection (!servers)",
                )
                return inv.url
            except Exception:
                continue

    return "`No invite permission`"


def summarize_guild_active_modules(guild: discord.Guild) -> List[str]:
    s = get_guild_settings(guild.id)
    active: List[str] = []
    if s.get("ideas_channel_id") or s.get("showcase_channel_id"):
        active.append(f"🌟 Starboard (`⭐{s['star_threshold']}`)")
    if s.get("wfl_channel_id"):
        active.append("⚖️ W/F/L")
    if s.get("jtc_channel_id"):
        lfg_cnt = sum(1 for k in ("lfg_channel_1_id", "lfg_channel_2_id") if s.get(k))
        active.append(f"🔊 Voice 2.0 (LFG: {lfg_cnt})")
    if s.get("value_channel_id") or s.get("signs_channel_id"):
        active.append("💎 Value/Signs")
    if s.get("antiscam_enabled"):
        active.append("🛡️ Anti-Scam")
    if s.get("clan_tag_enabled"):
        active.append("🏷️ Clan Tag")
    if is_lockdown_active(guild.id):
        active.append("🔒 LOCKED")
    if s.get("booster_role_id") or s.get("autorole_id"):
        active.append("🎭 Roles")
    return active


def build_guild_detailed_settings_embed(guild: discord.Guild, invite_url: str) -> discord.Embed:
    s = get_guild_settings(guild.id)

    def _ch_str(cid: Optional[int]) -> str:
        if not cid:
            return "`Not Set`"
        ch = guild.get_channel(cid)
        return f"#{ch.name} (`{cid}`)" if ch else f"`Deleted ({cid})`"

    def _role_str(rid: Optional[int]) -> str:
        if not rid:
            return "`Not Set`"
        r = guild.get_role(rid)
        return f"@{r.name} (`{rid}`)" if r else f"`Deleted ({rid})`"

    mgr_ids = get_value_manager_role_ids(guild.id)
    mgr_str = ", ".join(_role_str(rid) for rid in mgr_ids) if mgr_ids else "`Default (Manage Messages)`"

    with get_db() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*) FROM starboard_entries WHERE guild_id = ?", (guild.id,))
        sb_count = c.fetchone()[0]
        c.execute("SELECT COUNT(*) FROM polls WHERE guild_id = ? AND is_closed = 0", (guild.id,))
        poll_count = c.fetchone()[0]
        c.execute("SELECT COUNT(*) FROM scheduled_events WHERE guild_id = ? AND started = 0", (guild.id,))
        ev_count = c.fetchone()[0]

    owner_txt = f"{guild.owner} (`{guild.owner_id}`)" if guild.owner else f"`{guild.owner_id}`"
    created_ts = int(guild.created_at.timestamp())

    embed = SizedEmbed(
        title=f"🖥️ Server Details: {guild.name}",
        description=(
            f"**Server ID:** `{guild.id}`\n"
            f"**Members:** `{guild.member_count or 0:,}`\n"
            f"**Owner:** {owner_txt}\n"
            f"**Created:** <t:{created_ts}:D>\n"
            f"**Invite Link:** {invite_url}"
        ),
        color=0x5865F2,
        timestamp=datetime.now(timezone.utc),
    )
    if guild.icon:
        embed.set_thumbnail(url=guild.icon.url)

    embed.add_field(
        name="💡 Starboard & ⚖️ W/F/L",
        value=(
            f"• Ideas: {_ch_str(s.get('ideas_channel_id'))}\n"
            f"• Showcase: {_ch_str(s.get('showcase_channel_id'))} (`⭐ {s['star_threshold']}`)\n"
            f"• W/F/L: {_ch_str(s.get('wfl_channel_id'))} (`{'Smart' if s.get('wfl_smart_filter', True) else 'All'}`)"
        ),
        inline=False,
    )
    embed.add_field(
        name="🔊 Voice 2.0 & 📣 LFG",
        value=(
            f"• JTC Trigger: {_ch_str(s.get('jtc_channel_id'))}\n"
            f"• LFG #1: {_ch_str(s.get('lfg_channel_1_id'))}\n"
            f"• LFG #2: {_ch_str(s.get('lfg_channel_2_id'))}"
        ),
        inline=False,
    )
    embed.add_field(
        name="💎 Value & ✍️ Signs",
        value=(
            f"• Value Changes: {_ch_str(s.get('value_channel_id'))}\n"
            f"• Signs Channel: {_ch_str(s.get('signs_channel_id'))}\n"
            f"• Ping Role: {_role_str(s.get('value_ping_role_id'))}\n"
            f"• Team Roles: {mgr_str}\n"
            f"• URL: `{s.get('value_list_url')}`"
        ),
        inline=False,
    )
    embed.add_field(
        name="🛡️ Security & 🏷️ Roles",
        value=(
            f"• Anti-Scam: `{'ON' if s.get('antiscam_enabled') else 'OFF'}` (Timeout: `{s.get('antiscam_timeout_mins')}m`)\n"
            f"• Security Log: {_ch_str(s.get('antiscam_log_channel_id'))}\n"
            f"• Clan Tag Reward: `{'ON' if s.get('clan_tag_enabled') else 'OFF'}` ({_role_str(s.get('clan_tag_role_id'))})\n"
            f"• Lockdown Active: `{'YES' if is_lockdown_active(guild.id) else 'NO'}`\n"
            f"• Booster Role: {_role_str(s.get('booster_role_id'))}\n"
            f"• Auto-Role: {_role_str(s.get('autorole_id'))}"
        ),
        inline=False,
    )
    embed.add_field(
        name="📊 Server DB Activity",
        value=f"Showcased: `{sb_count}` • Active Polls: `{poll_count}` • Upcoming Events: `{ev_count}`",
        inline=False,
    )
    return embed


class ServerLeaveConfirmView(SafeView):
    async def interaction_check(self,i):
        return i.user.id==BOT_OWNER_ID

    def __init__(self, target_guild: discord.Guild):
        super().__init__(timeout=60)
        self.target_guild = target_guild

    @discord.ui.button(label="Confirm Leave Server", style=discord.ButtonStyle.danger, emoji="🚪")
    async def confirm_leave(self, interaction: discord.Interaction, button: discord.ui.Button):
        if interaction.user.id != BOT_OWNER_ID:
            return
        await interaction.response.defer()
        g_name = self.target_guild.name
        g_id = self.target_guild.id
        try:
            await self.target_guild.leave()
            await interaction.edit_original_response(
                content=f"🚪 Bot successfully left **{g_name}** (`{g_id}`).",
                embed=None,
                view=None,
            )
        except Exception as e:
            await interaction.edit_original_response(
                content=f"❌ Failed to leave **{g_name}**: `{type(e).__name__}`",
                view=None,
            )

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel_leave(self, interaction: discord.Interaction, button: discord.ui.Button):
        if interaction.user.id != BOT_OWNER_ID:
            return
        await interaction.response.edit_message(content="✅ Cancelled.", embed=None, view=None)


class ServerInspectorView(SafeView):
    def __init__(self, guilds_sorted: List[discord.Guild], summary_embeds: List[discord.Embed]):
        super().__init__(timeout=300)
        self.summary_embeds = summary_embeds
        self.selected_guild_id: Optional[int] = guilds_sorted[0].id if guilds_sorted else None

        if guilds_sorted:
            options = [
                discord.SelectOption(
                    label=f"{g.name[:70]} ({g.member_count or 0:,} уч.)",
                    value=str(g.id),
                    description=f"ID: {g.id}",
                )
                for g in guilds_sorted[:25]
            ]
            select = discord.ui.Select(
                placeholder="🔍 Inspect Server Settings & Invite...",
                options=options,
                row=0,
            )
            select.callback = self.on_select_guild
            self.add_item(select)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return interaction.user.id == BOT_OWNER_ID

    async def on_select_guild(self, interaction: discord.Interaction):
        gid = int(interaction.data["values"][0])
        self.selected_guild_id = gid
        target_guild = bot.get_guild(gid)
        if not target_guild:
            return await interaction.response.send_message("❌ Bot is no longer in that server.", ephemeral=True)

        await interaction.response.defer(ephemeral=True)
        inv_url = await get_guild_invite_url(target_guild)
        detail_embed = await asyncio.to_thread(build_guild_detailed_settings_embed,target_guild, inv_url)
        await interaction.followup.send(
            embed=detail_embed,
            view=ServerLeaveConfirmView(target_guild),
            ephemeral=True,
        )

    @discord.ui.button(label="Send Report to DMs", style=discord.ButtonStyle.primary, emoji="📩", row=1)
    async def send_dm_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            await interaction.response.defer(ephemeral=True,thinking=True)
            for emb in self.summary_embeds:
                await interaction.user.send(embed=emb)
            await interaction.followup.send("📩 Full server report sent to your DMs!", ephemeral=True)
        except Exception as e:
            await interaction.followup.send(f"❌ Could not send DM (enable DMs from server members): `{type(e).__name__}`", ephemeral=True)


@bot.command(name="servers")
async def owner_servers_cmd(ctx: commands.Context):
    if ctx.author.id != BOT_OWNER_ID:
        return

    guilds_sorted = sorted(bot.guilds, key=lambda g: g.member_count or 0, reverse=True)
    if not guilds_sorted:
        return await ctx.send("Bot is not in any servers.")

    total_members = sum(g.member_count or 0 for g in guilds_sorted)
    entries: List[str] = []

    for idx, g in enumerate(guilds_sorted, start=1):
        inv_url = await get_guild_invite_url(g)
        modules = await asyncio.to_thread(summarize_guild_active_modules,g)
        mod_str = ", ".join(modules) if modules else "`No modules configured`"
        entries.append(
            f"**{idx}. {g.name}** (`{g.id}`)\n"
            f"> 👥 **Members:** `{g.member_count or 0:,}` | 👑 **Owner:** `{g.owner_id}`\n"
            f"> 🔗 **Invite:** {inv_url}\n"
            f"> ⚙️ **Settings:** {mod_str}"
        )

    embeds: List[discord.Embed] = []
    chunk: List[str] = []
    cur_len = 0

    for entry in entries:
        if cur_len + len(entry) + 2 > 3800 and chunk:
            emb = SizedEmbed(
                title=f"🌐 Connected Servers ({len(guilds_sorted)} total • {total_members:,} members)",
                description="\n\n".join(chunk),
                color=0x2ECC71,
                timestamp=datetime.now(timezone.utc),
            )
            embeds.append(emb)
            chunk = []
            cur_len = 0
        chunk.append(entry)
        cur_len += len(entry) + 2

    if chunk:
        emb = SizedEmbed(
            title=f"🌐 Connected Servers ({len(guilds_sorted)} total • {total_members:,} members)",
            description="\n\n".join(chunk),
            color=0x2ECC71,
            timestamp=datetime.now(timezone.utc),
        )
        embeds.append(emb)

    view = ServerInspectorView(guilds_sorted, embeds)
    await ctx.author.send(embed=embeds[0], view=view)
    for extra_emb in embeds[1:]:
        await ctx.author.send(embed=extra_emb)


# -------------------------------------------------------------
# 17. Event Listeners & Background Scheduler
# -------------------------------------------------------------
def compute_command_tree_signature() -> str:
    entries: List[str] = []
    for cmd in bot.tree.get_commands():
        if isinstance(cmd, app_commands.Command):
            params = ",".join(f"{p.name}:{p.type.name}" for p in cmd.parameters)
            entries.append(f"slash:{cmd.name}:{cmd.description}:{params}")
        elif isinstance(cmd, app_commands.ContextMenu):
            entries.append(f"ctx:{cmd.name}:{cmd.type.name}")
    entries.sort()
    return "|".join(entries)


async def sync_commands_instant_to_guilds(target_guild: Optional[discord.Guild] = None) -> int:


    guilds = [target_guild] if target_guild else list(bot.guilds)
    synced_total = 0
    failed = False
    for g in guilds:
        try:
            bot.tree.copy_global_to(guild=g)
            synced = await bot.tree.sync(guild=g)
            synced_total = max(synced_total, len(synced))
            await asyncio.sleep(0.25)
        except Exception as e:
            failed = True
            print(f"[CommandSync] Failed for guild {g.id}: {type(e).__name__}")
    return 0 if failed else synced_total


@bot.event
async def on_ready():
    if getattr(bot,"initial_sync_started",False):
        return
    bot.initial_sync_started = True
    print(f"[Online] Logged in as {bot.user} (ID: {bot.user.id}) | Guilds: {len(bot.guilds)}")
    for g in sorted(bot.guilds, key=lambda x: x.member_count or 0, reverse=True):
        print(f"  -> [Guild] {g.name} (ID: {g.id}) | Members: {g.member_count or 0:,}")

    if bot.get_guild(1553056911023153202):
        await asyncio.to_thread(apply_dec29_report)
        print("[Usage] Private stats ready")
    print("[Tools] Activity, rewards and hourly reports ready")
    current_sig = compute_command_tree_signature()
    saved_sig = await asyncio.to_thread(get_bot_meta,"command_tree_sig")
    if current_sig != saved_sig and bot.guilds:
        count = await sync_commands_instant_to_guilds()
        if count:
            await asyncio.to_thread(set_bot_meta,"command_tree_sig", current_sig)
        print(f"[CommandSync] Auto-synced {count} instant guild commands!")

    for guild in bot.guilds:
        s = await asyncio.to_thread(get_guild_settings,guild.id)
        if s.get("value_channel_id"):
            await sync_value_channel(guild.get_channel(s["value_channel_id"]))
        if s.get("wfl_channel_id"):
            await resolve_wfl_emojis(guild)
        if s.get("signs_channel_id"):
            signs_ch = guild.get_channel(s["signs_channel_id"])
            if isinstance(signs_ch, discord.TextChannel):
                scanned_msgs, synced_signs = await scan_signs_channel_history(signs_ch)
                print(
                    f"[SignsSync] Scanned new history of #{signs_ch.name}: "
                    f"{scanned_msgs} messages, {synced_signs} partner(s) synced ({len(SIGN_PARTNERS_CACHE)} total)"
                )

    checked_units, changed_units = await sync_value_list_from_website(DEFAULT_VALUE_LIST_URL)
    if checked_units:
        print(f"[ValueList] Checked {checked_units} items ({changed_units} updated, {len(VALUE_ITEMS_CACHE)} total cached)")


@bot.event
async def on_guild_join(guild: discord.Guild):
    print(f"[GuildJoin] Added to {guild.name} (ID: {guild.id}) | Members: {guild.member_count or 0:,}")
    await asyncio.to_thread(get_guild_settings,guild.id)
    await sync_commands_instant_to_guilds(guild)


@bot.event
async def on_guild_remove(guild: discord.Guild):
    print(f"[GuildRemove] Removed from {guild.name} (ID: {guild.id})")
    for cache in (VOICE_OPTIONS,SETTINGS_CACHE,WFL_EMOJI_CACHE,STARBOARD_LOCKS,WFL_BACKOFF_UNTIL,WFL_QUEUES):
        cache.pop(guild.id,None)
    worker = WFL_WORKERS.pop(guild.id,None)
    if worker:
        worker.cancel()


@bot.event
async def on_guild_emojis_update(guild: discord.Guild, before, after):
    WFL_EMOJI_CACHE.pop(guild.id, None)


@bot.event
async def on_voice_state_update(member: discord.Member, before: discord.VoiceState, after: discord.VoiceState):
    if member.bot:
        return
    if activity(member.guild.id,"levels"):
        reset_voice_interval(member,before,after)
    if before.channel==after.channel:
        return
    g = member.guild
    if after.channel:
        room = TEMP_VOICE_CACHE.get(after.channel.id)
        if room and room["owner_id"] != member.id:
            await track_usage(g.id, member.id, "guest")
            if LFG_INTEREST.pop((after.channel.id,member.id),0)>time.time():
                await track_usage(g.id,member.id,"matched")
        elif room and (not before.channel or before.channel.id != get_guild_settings(g.id).get("jtc_channel_id")):
            await track_usage(g.id, member.id, "return")
    for ch,action in ((before.channel,"Left"),(after.channel,"Joined")):
        if ch and ch.id in TEMP_VOICE_CACHE:
            guest = action=="Joined" and member.id not in (TEMP_VOICE_CACHE[ch.id]["owner_id"],BOT_OWNER_ID)
            await reconcile(g,ch.id,f"{action} <@{member.id}>",guest=guest)
    if after.channel and after.channel.id==get_guild_settings(g.id).get("jtc_channel_id"):
        await asyncio.gather(handle_join_to_create(member,after.channel), track_usage(g.id, member.id, "trigger"))


@bot.event
async def on_message(message: discord.Message):
    if message.author.bot:
        return

    if message.guild:
        settings = get_guild_settings(message.guild.id)

        if await handle_antiscam_check(message, settings):
            return

        if isinstance(message.author, discord.Member) and settings.get("clan_tag_enabled"):
            asyncio.create_task(check_and_sync_member_clan_tag(message.author, settings))


        if message.channel.id == settings.get("value_channel_id"):
            await sync_value_channel(message.channel, message)
        if settings.get("signs_channel_id") and message.channel.id == settings["signs_channel_id"]:
            full_text = _collect_message_full_text(message)
            if full_text.strip():
                await asyncio.to_thread(parse_and_apply_sign_changelog,
                    full_text,
                    guild=message.guild,
                    mentions=list(message.mentions),
                    source="signs-channel-live",
                )

        if settings["ideas_channel_id"] and message.channel.id == settings["ideas_channel_id"]:
            try:
                await message.add_reaction("⭐")
            except Exception:
                pass

        if settings["wfl_channel_id"] and message.channel.id == settings["wfl_channel_id"]:
            enqueue_wfl_reactions(message, smart_filter=settings.get("wfl_smart_filter", True))

    await bot.process_commands(message)


@bot.event
async def on_message_edit(before: discord.Message, after: discord.Message):
    if after.author.bot or not after.guild:
        return
    if await handle_antiscam_check(after,get_guild_settings(after.guild.id)):
        return
    settings = get_guild_settings(after.guild.id)
    if after.channel.id == settings.get("value_channel_id"):
        await sync_value_channel(after.channel, after)
    if settings.get("signs_channel_id") and after.channel.id == settings["signs_channel_id"]:
        full_text = _collect_message_full_text(after)
        if full_text.strip():
            await asyncio.to_thread(parse_and_apply_sign_changelog,
                full_text,
                guild=after.guild,
                mentions=list(after.mentions),
                source="signs-channel-edit",
            )


@bot.event
async def on_raw_reaction_add(payload: discord.RawReactionActionEvent):
    await process_starboard_reaction(payload, is_add=True)
    await process_reaction_role_event(payload, is_add=True)


@bot.event
async def on_raw_reaction_remove(payload: discord.RawReactionActionEvent):
    await process_starboard_reaction(payload, is_add=False)
    await process_reaction_role_event(payload, is_add=False)


@bot.event
async def on_member_join(member: discord.Member):
    if member.bot:
        return
    settings = get_guild_settings(member.guild.id)
    autorole_id = settings["autorole_id"]
    if autorole_id:
        role = member.guild.get_role(autorole_id)
        if safe_role(role):
            try:
                await member.add_roles(role, reason="Join Auto-Role")
            except Exception:
                pass
    if settings.get("clan_tag_enabled"):
        await check_and_sync_member_clan_tag(member, settings)


@bot.event
async def on_member_update(before: discord.Member, after: discord.Member):
    settings = get_guild_settings(after.guild.id)
    if before.roles!=after.roles and staff(before)!=staff(after):
        for cid,room in list(TEMP_VOICE_CACHE.items()):
            if room["guild_id"]==after.guild.id:
                RESTORED.discard(cid)
    if before.premium_since is not None and after.premium_since is None:
        booster_role_id = settings["booster_role_id"]
        if booster_role_id:
            role = after.guild.get_role(booster_role_id)
            if safe_role(role) and role in after.roles:
                try:
                    await after.remove_roles(role, reason="Server Boost expired")
                except Exception:
                    pass
    if settings.get("clan_tag_enabled"):
        await check_and_sync_member_clan_tag(after, settings)


@tasks.loop(seconds=20)
async def background_scheduler():
    try:
        await scheduler_tick()
    except Exception as exc:
        report("scheduler",exc)


def sql(query,args=(),one=False):
    with get_db() as conn:
        cur = conn.execute(query,args)
        return cur.fetchone() if one else cur.fetchall()


async def scheduler_tick():
    now_ts = int(time.time())
    now_f = time.time()

    # 1. Periodic 2-minute website check for Value List price/demand updates
    if now_f - LAST_VALUE_WEB_SYNC >= VALUE_SYNC_INTERVAL_SECONDS:
        target_url = DEFAULT_VALUE_LIST_URL
        for g_settings in SETTINGS_CACHE.values():
            if g_settings.get("value_list_url"):
                target_url = g_settings["value_list_url"]
                break
        asyncio.create_task(sync_value_list_from_website(target_url))

    for uid,stamp in list(CALC_COOLDOWNS.items()):
        if now_f-stamp>60:
            CALC_COOLDOWNS.pop(uid,None)
    # 1.5 Periodic RAM cooldown cleanup

    if LFG_POST_COOLDOWNS:
        cutoff_lfg = now_f - 60.0
        for uid in [u for u, t in LFG_POST_COOLDOWNS.items() if t < cutoff_lfg]:
            LFG_POST_COOLDOWNS.pop(uid, None)
    if CLAN_TAG_CHECK_COOLDOWNS:
        cutoff_tag = now_f - 90.0
        for uid in [u for u, t in CLAN_TAG_CHECK_COOLDOWNS.items() if t < cutoff_tag]:
            CLAN_TAG_CHECK_COOLDOWNS.pop(uid, None)
    if len(STARBOARD_LOCKS) > 50:
        active_gids = {g.id for g in bot.guilds}
        for gid in [g for g in STARBOARD_LOCKS if g not in active_gids]:
            STARBOARD_LOCKS.pop(gid, None)
    for gid in [g for g, until in WFL_BACKOFF_UNTIL.items() if until < now_f]:
        WFL_BACKOFF_UNTIL.pop(gid, None)


    # 3. Check expired polls
    def expire_polls_db():
        with get_db() as conn:
            c = conn.cursor()
            c.execute(
                "SELECT message_id, channel_id, guild_id FROM polls WHERE is_closed = 0 AND ends_at > 0 AND ends_at <= ?",
                (now_ts,),
            )
            expired_polls = c.fetchall()
            for msg_id, _ch_id, _guild_id in expired_polls:
                c.execute("UPDATE polls SET is_closed = 1 WHERE message_id = ?", (msg_id,))
            conn.commit()
        return expired_polls
    expired_polls = await asyncio.to_thread(expire_polls_db)


    for msg_id, ch_id, guild_id in expired_polls:
        guild = bot.get_guild(guild_id)
        ch = guild.get_channel(ch_id) if guild else None
        if isinstance(ch, discord.TextChannel):
            try:
                msg = await ch.fetch_message(msg_id)
                state = await asyncio.to_thread(get_poll_state,msg_id)
                if state:
                    await refresh_poll_message(guild, msg, state)
            except Exception:
                pass

    # 4. Check scheduled events reminders & start
    events = await asyncio.to_thread(sql,"""SELECT message_id,channel_id,guild_id,role_id,title,subtitle,
        description,image_url,start_ts,remind_minutes,reminded,started FROM scheduled_events WHERE started=0""")
    for ev in events:
        msg_id, ch_id, guild_id, role_id, title, subtitle, desc, img_url, start_ts, rem_min, reminded, started = ev
        start_ts = start_ts or 0
        rem_min = rem_min or 10
        if start_ts <= 0:
            continue
        guild = bot.get_guild(guild_id)
        ch = guild.get_channel(ch_id) if guild else None

        if not reminded and now_ts >= (start_ts - rem_min * 60) and now_ts < start_ts:
            await asyncio.to_thread(sql,"UPDATE scheduled_events SET reminded = 1 WHERE message_id = ?", (msg_id,))

            if isinstance(ch, discord.TextChannel):
                role_mention = f"<@&{role_id}>" if role_id else ""
                try:
                    await ch.send(
                        f"⏰ {role_mention} **{title[:200]}** starts <t:{start_ts}:R>!",
                        allowed_mentions=discord.AllowedMentions(roles=[discord.Object(role_id)] if role_id else False,users=False,everyone=False),
                    )
                except Exception:
                    pass

        if now_ts >= start_ts:
            await asyncio.to_thread(sql,"UPDATE scheduled_events SET started = 1, reminded = 1 WHERE message_id = ?", (msg_id,))
            count = await asyncio.to_thread(sql,"SELECT COUNT(*) FROM event_followers WHERE message_id = ?", (msg_id,))
            f_count = count[0][0]

            if isinstance(ch, discord.TextChannel):
                try:
                    msg_obj = await ch.fetch_message(msg_id)
                    embed = build_event_embed(
                        guild=guild,
                        title=title,
                        subtitle=subtitle or "",
                        description=desc or "",
                        start_ts=start_ts,
                        followers_count=f_count,
                        image_url=img_url or "",
                        started=True,
                    )
                    await msg_obj.edit(embed=embed, view=EventFollowView(count=f_count, disabled=True))
                except Exception:
                    pass


@background_scheduler.before_loop
async def before_scheduler():
    await bot.wait_until_ready()


@bot.command(name="sync")
@commands.guild_only()
@commands.has_guild_permissions(administrator=True)
async def sync_commands(ctx: commands.Context):
    msg = await ctx.send("Syncing commands to this server…")
    count = await sync_commands_instant_to_guilds(ctx.guild)

    await msg.edit(content=f"Synced **{count}** commands.")


@bot.event
async def on_command_error(ctx: commands.Context, error: commands.CommandError):
    if isinstance(error, commands.CommandNotFound):
        return
    report("command",error)
    await ctx.send("Command failed. Check your permissions.")


@bot.event
async def on_error(event,*args,**kwargs):
    report(event,sys.exc_info()[1])


@bot.tree.error
async def on_app_command_error(interaction,error):
    await failure(interaction,error)


# -------------------------------------------------------------
# 18. Entrypoint
# -------------------------------------------------------------
if __name__ == "__main__":
    token = os.getenv("DISCORD_TOKEN") or os.getenv("BOT_TOKEN")
    if not token:
        raise RuntimeError("Missing DISCORD_TOKEN environment variable!")
    bot.run(token)
