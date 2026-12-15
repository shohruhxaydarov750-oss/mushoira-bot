import asyncio
import csv
import html
import io
import logging
import os
from pathlib import Path
import socket
import sys
import time
from datetime import datetime
from typing import Any, Optional

from aiohttp import web
from supabase import Client, create_client

from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.enums import ChatMemberStatus, ParseMode
from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
)
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    ChatMemberUpdated,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from dotenv import load_dotenv

load_dotenv()

# ==================== KONFIGURATSIYA ====================
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()

ADMIN_IDS = {
    int(x.strip())
    for x in os.getenv("ADMIN_IDS", "6638000039").split(",")
    if x.strip().lstrip("-").isdigit()
}

DEFAULT_CHANNELS = [
    ch.strip()
    for ch in os.getenv("REQUIRED_CHANNELS", "@Mushoira_clubi").split(",")
    if ch.strip()
]
SUPER_ADMIN_IDS = set(ADMIN_IDS)
BOT_USERNAME = os.getenv("BOT_USERNAME", "Mushoira_club_bot").lstrip("@")
EXEMPT_USERNAMES = {"dilyorbekhamraliyev", "dilyorbek_hamraliyev"}
SUPABASE_URL = os.getenv("SUPABASE_URL", "https://acdneqxkmgdppavpxfxu.supabase.co").strip()
SUPABASE_KEY = os.getenv("SUPABASE_KEY", "").strip()
PORT = int(os.getenv("PORT", "8080"))

supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# ==================== TEZKOR KESH (CACHE) ====================
_CACHE_TTL = 60.0
_cache: dict[str, tuple[float, Any]] = {}
_known_users: set[int] = set()


def _cache_get(key: str) -> Any:
    item = _cache.get(key)
    if item and (time.monotonic() - item[0]) < _CACHE_TTL:
        return item[1]
    return None


def _cache_set(key: str, val: Any) -> Any:
    _cache[key] = (time.monotonic(), val)
    return val


def _cache_del(*keys: str) -> None:
    for k in keys:
        _cache.pop(k, None)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("Mushoira_club_bot")

router = Router()


# ==================== MA'LUMOTLAR BAZASI (SUPABASE) ====================
def init_db() -> None:
    now = datetime.now().isoformat(timespec="seconds")
    for aid in SUPER_ADMIN_IDS:
        supabase.table("admins").upsert(
            {"user_id": aid, "added_by": aid, "added_at": now},
            on_conflict="user_id",
            ignore_duplicates=True,
        ).execute()

    for k, v in [("voting_open", "1"), ("allow_vote_change", "1"), ("results_public", "1")]:
        supabase.table("settings").upsert(
            {"key": k, "value": v},
            on_conflict="key",
            ignore_duplicates=True,
        ).execute()

    existing_channels = supabase.table("channels").select("id", count="exact").execute()
    if (existing_channels.count or 0) == 0 and DEFAULT_CHANNELS:
        for ch in DEFAULT_CHANNELS:
            title = "Mushoira clubi" if ch.lower() == "@mushoira_clubi" else ch
            link = (
                f"https://t.me/{ch.lstrip('@')}"
                if ch.startswith("@")
                else "https://t.me/"
            )
            supabase.table("channels").upsert(
                {"chat_ref": ch, "title": title, "invite_link": link},
                on_conflict="chat_ref",
                ignore_duplicates=True,
            ).execute()


def is_sub_exempt(user_id: int, username: Optional[str] = None) -> bool:
    if username and username.lstrip("@").lower() in EXEMPT_USERNAMES:
        return True
    res = supabase.table("users").select("username").eq("user_id", user_id).execute()
    if res.data:
        u = res.data[0].get("username")
        if u and u.lstrip("@").lower() in EXEMPT_USERNAMES:
            return True
    return False


def upsert_user(user_id: int, full_name: str, username: Optional[str]) -> None:
    if user_id in _known_users:
        return
    supabase.table("users").upsert(
        {
            "user_id": user_id,
            "full_name": full_name,
            "username": username,
            "joined_at": datetime.now().isoformat(timespec="seconds"),
        },
        on_conflict="user_id",
    ).execute()
    _known_users.add(user_id)


def get_all_user_ids() -> list[int]:
    user_ids: list[int] = []
    offset = 0
    batch_size = 1000
    while True:
        res = (
            supabase.table("users")
            .select("user_id")
            .range(offset, offset + batch_size - 1)
            .execute()
        )
        data = res.data or []
        user_ids.extend(r["user_id"] for r in data)
        if len(data) < batch_size:
            break
        offset += batch_size
    return user_ids


def get_setting(key: str, default: str = "") -> str:
    settings_map = _cache_get("settings")
    if settings_map is None:
        res = supabase.table("settings").select("key, value").execute()
        settings_map = {r["key"]: r["value"] for r in res.data}
        _cache_set("settings", settings_map)
    return settings_map.get(key, default)


def set_setting(key: str, value: str) -> None:
    supabase.table("settings").upsert(
        {"key": key, "value": value},
        on_conflict="key",
    ).execute()
    _cache_del("settings")


def get_channels() -> list[dict[str, Any]]:
    cached = _cache_get("channels")
    if cached is not None:
        return cached
    res = supabase.table("channels").select("*").order("id").execute()
    return _cache_set("channels", res.data)


def add_channel(chat_ref: str, title: str, invite_link: str) -> None:
    supabase.table("channels").upsert(
        {"chat_ref": chat_ref, "title": title, "invite_link": invite_link},
        on_conflict="chat_ref",
    ).execute()
    _cache_del("channels")


def remove_channel(channel_id: int) -> None:
    supabase.table("channels").delete().eq("id", channel_id).execute()
    _cache_del("channels")


def get_coordinators(active_only: bool = True) -> list[dict[str, Any]]:
    cache_key = "coords_active" if active_only else "coords_all"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached
    q = supabase.table("coordinators").select("*")
    if active_only:
        q = q.eq("is_active", 1)
    return _cache_set(cache_key, q.order("id").execute().data)


def get_coordinator(coord_id: int) -> Optional[dict[str, Any]]:
    for c in get_coordinators(active_only=False):
        if c["id"] == coord_id:
            return c
    return None


def get_coordinator_votes(coord_id: int) -> int:
    real_res = (
        supabase.table("votes")
        .select("user_id", count="exact")
        .eq("coordinator_id", coord_id)
        .execute()
    )
    real = real_res.count or 0
    coord = get_coordinator(coord_id)
    bonus = coord.get("bonus_votes", 0) if coord else 0
    return real + bonus


def add_bonus_votes(coord_id: int, delta: int) -> int:
    coord = get_coordinator(coord_id)
    current = coord.get("bonus_votes", 0) if coord else 0
    new_val = max(0, current + delta)
    supabase.table("coordinators").update({"bonus_votes": new_val}).eq("id", coord_id).execute()
    _cache_del("coords_active", "coords_all")
    return new_val


def add_coordinator(name: str, bio: str, photo_file_id: str = "") -> None:
    supabase.table("coordinators").insert(
        {
            "name": name,
            "bio": bio,
            "photo_file_id": photo_file_id,
            "is_active": 1,
            "created_at": datetime.now().isoformat(timespec="seconds"),
        }
    ).execute()
    _cache_del("coords_active", "coords_all")


def update_coordinator_field(coord_id: int, field: str, value: str | int) -> None:
    if field not in {"name", "bio", "photo_file_id", "is_active"}:
        raise ValueError("Ruxsat etilmagan ustun")
    supabase.table("coordinators").update({field: value}).eq("id", coord_id).execute()
    _cache_del("coords_active", "coords_all")


def delete_coordinator(coord_id: int) -> None:
    supabase.table("coordinators").delete().eq("id", coord_id).execute()
    _cache_del("coords_active", "coords_all")


def get_user_vote(user_id: int) -> Optional[dict[str, Any]]:
    res = (
        supabase.table("votes")
        .select("coordinator_id, voted_at, coordinators(name)")
        .eq("user_id", user_id)
        .execute()
    )
    if not res.data:
        return None
    row = res.data[0]
    coord_info = row.get("coordinators") or {}
    return {
        "coordinator_id": row["coordinator_id"],
        "voted_at": row["voted_at"],
        "name": coord_info.get("name", ""),
    }


def set_pending_vote(user_id: int, coordinator_id: int) -> None:
    supabase.table("pending_votes").upsert(
        {
            "user_id": user_id,
            "coordinator_id": coordinator_id,
            "created_at": datetime.now().isoformat(timespec="seconds"),
        },
        on_conflict="user_id",
    ).execute()


def pop_pending_vote(user_id: int) -> Optional[int]:
    res = supabase.table("pending_votes").select("coordinator_id").eq("user_id", user_id).execute()
    if res.data:
        supabase.table("pending_votes").delete().eq("user_id", user_id).execute()
        return int(res.data[0]["coordinator_id"])
    return None


def remove_user_vote(user_id: int) -> int:
    res = supabase.table("votes").delete().eq("user_id", user_id).execute()
    return len(res.data)


def reset_all_votes() -> int:
    res = supabase.table("votes").delete().neq("user_id", -1).execute()
    supabase.table("coordinators").update({"bonus_votes": 0}).neq("id", -1).execute()
    _cache_del("coords_active", "coords_all")
    return len(res.data)


def get_all_voter_ids() -> list[int]:
    res = supabase.table("votes").select("user_id").execute()
    return [r["user_id"] for r in res.data]


def cast_vote(user_id: int, coordinator_id: int) -> tuple[bool, str]:
    allow_change = get_setting("allow_vote_change", "0") == "1"
    existing = supabase.table("votes").select("coordinator_id").eq("user_id", user_id).execute()
    if existing.data and not allow_change:
        return False, "Siz allaqachon ovoz bergansiz!"
    supabase.table("votes").upsert(
        {
            "user_id": user_id,
            "coordinator_id": coordinator_id,
            "voted_at": datetime.now().isoformat(timespec="seconds"),
        },
        on_conflict="user_id",
    ).execute()
    return True, "Ovozingiz muvaffaqiyatli qabul qilindi!"


def get_leaderboard() -> tuple[list[dict[str, Any]], int]:
    coords = get_coordinators(active_only=True)
    counts: dict[int, int] = {}
    offset = 0
    batch_size = 1000
    while True:
        votes_res = (
            supabase.table("votes")
            .select("coordinator_id")
            .range(offset, offset + batch_size - 1)
            .execute()
        )
        data = votes_res.data or []
        for v in data:
            cid = v["coordinator_id"]
            counts[cid] = counts.get(cid, 0) + 1
        if len(data) < batch_size:
            break
        offset += batch_size

    rows = []
    for c in coords:
        cid = c["id"]
        vote_count = counts.get(cid, 0) + c.get("bonus_votes", 0)
        rows.append(
            {
                "id": cid,
                "name": c["name"],
                "bio": c.get("bio", ""),
                "vote_count": vote_count,
            }
        )
    rows.sort(key=lambda r: (-r["vote_count"], r["id"]))
    total = sum(r["vote_count"] for r in rows)
    return rows, total


def get_stats() -> tuple[int, int, int]:
    users_count = supabase.table("users").select("user_id", count="exact").execute().count or 0
    real_votes = supabase.table("votes").select("user_id", count="exact").execute().count or 0
    coords = get_coordinators(active_only=True)
    bonus_total = sum(c.get("bonus_votes", 0) for c in coords)
    return users_count, real_votes + bonus_total, len(coords)


def export_votes_csv() -> bytes:
    votes_res = (
        supabase.table("votes")
        .select("user_id, voted_at, users(full_name, username), coordinators(name)")
        .order("voted_at", desc=True)
        .execute()
    )
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["user_id", "full_name", "username", "coordinator", "voted_at"])
    for r in votes_res.data:
        u = r.get("users") or {}
        c = r.get("coordinators") or {}
        writer.writerow([
            r["user_id"],
            u.get("full_name", ""),
            u.get("username", ""),
            c.get("name", ""),
            r["voted_at"],
        ])
    return output.getvalue().encode("utf-8-sig")


# ==================== MAJBURIY OBUNA TEKSHIRUVI ====================
ALLOWED_STATUSES = {
    ChatMemberStatus.MEMBER,
    ChatMemberStatus.ADMINISTRATOR,
    ChatMemberStatus.CREATOR,
}


async def get_unsubscribed_channels(
    bot: Bot, user_id: int
) -> tuple[list[sqlite3.Row], list[str]]:
    channels = get_channels()
    missing = []
    perm_errors = []
    for ch in channels:
        chat_ref: str = ch["chat_ref"]
        chat_id: str | int = int(chat_ref) if chat_ref.lstrip("-").isdigit() else chat_ref
        try:
            member = await bot.get_chat_member(chat_id=chat_id, user_id=user_id)
            if member.status not in ALLOWED_STATUSES:
                missing.append(ch)
        except (TelegramBadRequest, TelegramForbiddenError) as exc:
            logger.warning("Kanal tekshiruvida xatolik (%s): %s", chat_ref, exc)
            perm_errors.append(chat_ref)
            missing.append(ch)
    return missing, perm_errors


def subscription_keyboard(missing_channels: list[sqlite3.Row]) -> InlineKeyboardMarkup:
    if len(missing_channels) == 1:
        buttons = [
            [InlineKeyboardButton(text="📢 Kanalga obuna bo'lish", url=missing_channels[0]["invite_link"])]
        ]
    else:
        buttons = [
            [InlineKeyboardButton(text=f"📢 {ch['title']}", url=ch["invite_link"])]
            for ch in missing_channels
        ]
    buttons.append(
        [InlineKeyboardButton(text="✅ Obunani tekshirish", callback_data="check_sub")]
    )
    return InlineKeyboardMarkup(inline_keyboard=buttons)


async def ensure_subscribed(
    bot: Bot, user_id: int, target: Message | CallbackQuery
) -> bool:
    uname = target.from_user.username if target.from_user else None
    if is_sub_exempt(user_id, uname):
        return True
    missing, perm_errors = await get_unsubscribed_channels(bot, user_id)
    if not missing:
        return True

    admin_warn = ""
    if perm_errors and is_admin(user_id):
        bad = ", ".join(html.escape(c) for c in perm_errors)
        admin_warn = (
            f"\n\n⚠️ <b>Admin eslatmasi:</b> Bot {bad} kanalida admin emas "
            "yoki a'zolikni tekshirish huquqiga ega emas!"
        )

    text = (
        "🏆 <b>Mushoira Awards — Rasmiy ovoz berish boti</b>\n\n"
        "Ovoz berishda ishtirok etish uchun avval kanalimizga obuna bo'ling, "
        "so'ng <b>«✅ Obunani tekshirish»</b> tugmasini bosing."
        f"{admin_warn}"
    )
    kb = subscription_keyboard(missing)
    if isinstance(target, CallbackQuery):
        await target.answer("Avval kanalga a'zo bo'ling!", show_alert=True)
        if target.message:
            await target.message.answer(text, reply_markup=kb)
    else:
        await target.answer(text, reply_markup=kb)
    return False


# Kanaldan chiqib ketgan foydalanuvchining ovozini avtomatik bekor qilish
@router.chat_member()
async def on_chat_member_update(event: ChatMemberUpdated, bot: Bot) -> None:
    if event.new_chat_member.status in {ChatMemberStatus.LEFT, ChatMemberStatus.KICKED}:
        channels = get_channels()
        chat_username = f"@{event.chat.username}" if event.chat.username else ""
        chat_id_str = str(event.chat.id)
        is_required = any(
            ch["chat_ref"].lower() in {chat_username.lower(), chat_id_str}
            for ch in channels
        )
        if is_required:
            u = event.new_chat_member.user
            if is_sub_exempt(u.id, u.username):
                return
            removed = remove_user_vote(u.id)
            if removed:
                logger.info(
                    "Foydalanuvchi %s kanaldan chiqqani uchun ovozi o'chirildi.",
                    event.new_chat_member.user.id,
                )
                try:
                    await bot.send_message(
                        event.new_chat_member.user.id,
                        "⚠️ Siz majburiy kanaldan chiqqaningiz sababli bergan ovozingiz bekor qilindi. "
                        "Qayta ovoz berish uchun kanalga a'zo bo'lib /start bosing.",
                    )
                except Exception:
                    pass


# ==================== KLAVIATURALAR ====================
def main_menu_kb(user_id: int) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="🗳 Kordinatorlarga ovoz berish", callback_data="menu_vote")],
        [InlineKeyboardButton(text="📊 Natijalar (Reyting)", callback_data="menu_results")],
    ]
    if is_admin(user_id):
        rows.append([InlineKeyboardButton(text="⚙️ Admin panel", callback_data="admin_home")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def coordinators_kb(coords: list[sqlite3.Row], voted_id: Optional[int]) -> InlineKeyboardMarkup:
    rows = []
    for c in coords:
        prefix = "✅ " if voted_id == c["id"] else "👤 "
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{prefix}{c['name']}",
                    callback_data=f"vote_cast:{c['id']}",
                )
            ]
        )
    rows.append([InlineKeyboardButton(text="⬅️ Bosh menyu", callback_data="menu_home")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def admin_kb(user_id: int = 0) -> InlineKeyboardMarkup:
    voting_open = get_setting("voting_open", "1") == "1"
    allow_change = get_setting("allow_vote_change", "1") == "1"
    results_public = get_setting("results_public", "1") == "1"
    owner = is_super_admin(user_id)

    rows = [
        [InlineKeyboardButton(text="➕ Kordinator qo'shish", callback_data="admin_add_coord")],
        [InlineKeyboardButton(text="✏️ Kordinatorlarni boshqarish", callback_data="admin_manage_coords")],
        [InlineKeyboardButton(text="🔗 Kordinator havolalari", callback_data="admin_coord_links")],
    ]
    if owner:
        rows.append([InlineKeyboardButton(text="📢 Majburiy kanallar", callback_data="admin_channels")])
        rows.append([InlineKeyboardButton(text="👑 Adminlarni boshqarish", callback_data="admin_manage_admins")])

    rows.extend(
        [
            [
                InlineKeyboardButton(
                    text=f"🗳 Ovoz berish: {'OCHIQ ✅' if voting_open else 'YOPIQ ⏸'}",
                    callback_data="admin_toggle_voting",
                )
            ],
            [
                InlineKeyboardButton(
                    text=f"👁 Natijalar: {'OCHIQ ✅' if results_public else 'YASHIRIN 🔒'}",
                    callback_data="admin_toggle_results",
                )
            ],
            [
                InlineKeyboardButton(
                    text=f"🔄 Ovozni o'zgartirish: {'RUXSAT ✅' if allow_change else 'TAQIQ 🔒'}",
                    callback_data="admin_toggle_change",
                )
            ],
            [InlineKeyboardButton(text="🧹 Chiqib ketganlar ovozini tozalash", callback_data="admin_clean_votes")],
            [InlineKeyboardButton(text="📣 Barchaga xabar yuborish", callback_data="admin_broadcast")],
        ]
    )

    if owner:
        rows.append(
            [
                InlineKeyboardButton(text="📥 CSV eksport", callback_data="admin_export_csv"),
                InlineKeyboardButton(text="💾 Bazani zaxiralash", callback_data="admin_backup_db"),
            ]
        )
        rows.append(
            [InlineKeyboardButton(text="♻️ Barcha ovozlarni nolga tushirish", callback_data="admin_reset_votes_confirm")]
        )


    rows.append([InlineKeyboardButton(text="⬅️ Bosh menyu", callback_data="menu_home")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


# ==================== FSM HOLATLARI ====================
class AdminStates(StatesGroup):
    waiting_coord_name = State()
    waiting_coord_bio = State()
    waiting_coord_photo = State()
    editing_coord_name = State()
    editing_coord_bio = State()
    editing_coord_photo = State()
    editing_coord_bonus = State()
    waiting_new_admin = State()
    waiting_channel_ref = State()
    waiting_channel_link = State()
    waiting_broadcast = State()


# ==================== YORDAMCHI XABAR FUNKSIYASI ====================
async def safe_delete(msg: Message) -> None:
    try:
        await msg.delete()
    except TelegramBadRequest:
        pass


async def safe_show_text(
    target: Message | CallbackQuery, text: str, kb: InlineKeyboardMarkup
) -> None:
    if isinstance(target, CallbackQuery) and target.message:
        try:
            if target.message.photo:
                await safe_delete(target.message)
                await target.message.answer(text, reply_markup=kb)
            else:
                await target.message.edit_text(text, reply_markup=kb)
        except TelegramBadRequest:
            await target.message.answer(text, reply_markup=kb)
    elif isinstance(target, Message):
        await target.answer(text, reply_markup=kb)


# ==================== FOYDALANUVCHI HANDLERLARI ====================
async def try_finish_referral_vote(
    target: Message | CallbackQuery, user_id: int, coord_id: int
) -> bool:
    if get_setting("voting_open", "1") != "1":
        msg = "⏸ Ovoz berish hozircha to'xtatilgan."
        if isinstance(target, CallbackQuery) and target.message:
            await target.message.answer(msg)
        elif isinstance(target, Message):
            await target.answer(msg)
        return False

    coord = get_coordinator(coord_id)
    if not coord or not coord["is_active"]:
        return False

    existing = get_user_vote(user_id)
    if existing and existing["coordinator_id"] == coord_id:
        note = f"✅ Siz allaqachon <b>{html.escape(coord['name'])}</b> ga ovoz bergansiz."
        if isinstance(target, CallbackQuery) and target.message:
            await target.message.answer(note)
        elif isinstance(target, Message):
            await target.answer(note)
        return True

    ok, msg = cast_vote(user_id, coord_id)
    if not ok:
        if isinstance(target, CallbackQuery) and target.message:
            await target.message.answer(f"ℹ️ {msg}")
        elif isinstance(target, Message):
            await target.answer(f"ℹ️ {msg}")
        return False

    success_text = f"🎉 Ovozingiz <b>{html.escape(coord['name'])}</b> ga muvaffaqiyatli qabul qilindi!"
    if isinstance(target, CallbackQuery):
        await target.answer("Ovozingiz qabul qilindi! 🎉", show_alert=True)
        if get_setting("results_public", "1") == "1" or is_admin(user_id):
            await show_leaderboard(target)
        else:
            await send_home_message(target, user_id)
    elif isinstance(target, Message):
        await target.answer(success_text, reply_markup=main_menu_kb(user_id))
    return True


@router.message(CommandStart())
async def cmd_start(message: Message, bot: Bot, state: FSMContext) -> None:
    await state.clear()
    user = message.from_user
    if not user:
        return
    upsert_user(user.id, user.full_name, user.username)

    parts = (message.text or "").split(maxsplit=1)
    arg = parts[1].strip() if len(parts) > 1 else ""
    ref_coord_id: Optional[int] = None
    if arg.startswith("vote_") and arg[5:].isdigit():
        ref_coord_id = int(arg[5:])
        set_pending_vote(user.id, ref_coord_id)

    if not await ensure_subscribed(bot, user.id, message):
        return

    pending_id = pop_pending_vote(user.id)
    if pending_id is not None:
        if await try_finish_referral_vote(message, user.id, pending_id):
            return

    await send_home_message(message, user.id)


@router.message(Command("myid"))
async def cmd_myid(message: Message) -> None:
    if not message.from_user:
        return
    await message.answer(
        f"🆔 Sizning Telegram ID raqamingiz: <code>{message.from_user.id}</code>"
    )


async def send_home_message(target: Message | CallbackQuery, user_id: int) -> None:
    vote = get_user_vote(user_id)
    vote_info = (
        f"\n\n✅ Sizning ovozingiz: <b>{html.escape(vote['name'])}</b>"
        if vote
        else "\n\nℹ️ Siz hali ovoz bermagansiz."
    )
    text = (
        "🏆 <b>Mushoira Awards — Eng faol kordinatorni aniqlaymiz!</b>\n\n"
        "O'zingiz munosib deb bilgan nomzodga ovoz bering."
        f"{vote_info}"
    )
    await safe_show_text(target, text, main_menu_kb(user_id))


@router.callback_query(F.data == "check_sub")
async def cb_check_sub(callback: CallbackQuery, bot: Bot) -> None:
    user = callback.from_user
    upsert_user(user.id, user.full_name, user.username)
    missing, _ = await get_unsubscribed_channels(bot, user.id)
    if missing:
        await callback.answer("Hali barcha kanallarga a'zo bo'lmadingiz!", show_alert=True)
        return
    pending_id = pop_pending_vote(user.id)
    if pending_id is not None:
        if await try_finish_referral_vote(callback, user.id, pending_id):
            return
    await callback.answer("A'zolik tasdiqlandi! ✅")
    await send_home_message(callback, user.id)


@router.callback_query(F.data == "menu_home")
async def cb_menu_home(callback: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await callback.answer()
    await send_home_message(callback, callback.from_user.id)


@router.callback_query(F.data == "menu_vote")
async def cb_menu_vote(callback: CallbackQuery, bot: Bot) -> None:
    user_id = callback.from_user.id
    if not await ensure_subscribed(bot, user_id, callback):
        return

    if get_setting("voting_open", "1") != "1":
        await callback.answer("Ovoz berish hozircha to'xtatilgan.", show_alert=True)
        return

    coords = get_coordinators(active_only=True)
    if not coords:
        await callback.answer("Hozircha kordinatorlar qo'shilmagan.", show_alert=True)
        return

    vote = get_user_vote(user_id)
    voted_id = vote["coordinator_id"] if vote else None
    text = (
        "🗳 <b>Kordinatorni tanlang:</b>\n\n"
        "Ovoz berish uchun kordinator ismini bosing — ovozingiz darhol qabul qilinadi."
    )
    await callback.answer()
    await safe_show_text(callback, text, coordinators_kb(coords, voted_id))


@router.callback_query(F.data.startswith("coord_view:"))
async def cb_coord_view(callback: CallbackQuery, bot: Bot) -> None:
    user_id = callback.from_user.id
    if not await ensure_subscribed(bot, user_id, callback):
        return

    coord_id = int(callback.data.split(":")[1])
    coord = get_coordinator(coord_id)
    if not coord or not coord["is_active"]:
        await callback.answer("Nomzod topilmadi.", show_alert=True)
        return

    vote = get_user_vote(user_id)
    allow_change = get_setting("allow_vote_change", "0") == "1"
    results_public = get_setting("results_public", "1") == "1"
    already_voted_this = vote and vote["coordinator_id"] == coord_id
    current_votes = get_coordinator_votes(coord_id)

    bio_text = html.escape(coord["bio"]) if coord["bio"] else "Ma'lumot kiritilmagan."
    votes_line = (
        f"🗳 Joriy ovozlar: <b>{current_votes}</b>\n"
        if (results_public or is_admin(user_id))
        else ""
    )
    text = f"👤 <b>{html.escape(coord['name'])}</b>\n{votes_line}\n📝 {bio_text}"

    buttons = []
    if already_voted_this:
        buttons.append(
            [InlineKeyboardButton(text="✅ Siz shu nomzodga ovoz bergansiz", callback_data="noop")]
        )
    elif not vote or allow_change:
        btn_label = "🔄 Ovozni shu nomzodga o'zgartirish" if vote else "🗳 Ovoz berish"
        buttons.append(
            [InlineKeyboardButton(text=btn_label, callback_data=f"vote_cast:{coord_id}")]
        )
    else:
        text += f"\n\nℹ️ Siz allaqachon <b>{html.escape(vote['name'])}</b> ga ovoz bergansiz."

    buttons.append([InlineKeyboardButton(text="⬅️ Nomzodlar ro'yxati", callback_data="menu_vote")])
    kb = InlineKeyboardMarkup(inline_keyboard=buttons)
    await callback.answer()

    if not callback.message:
        return

    photo_id = coord["photo_file_id"]
    if photo_id:
        await safe_delete(callback.message)
        if len(text) <= 1000:
            await callback.message.answer_photo(photo=photo_id, caption=text, reply_markup=kb)
        else:
            await callback.message.answer_photo(
                photo=photo_id, caption=f"👤 <b>{html.escape(coord['name'])}</b>"
            )
            await callback.message.answer(text, reply_markup=kb)
    else:
        await safe_show_text(callback, text, kb)


@router.callback_query(F.data.startswith("vote_confirm:"))
async def cb_vote_confirm(callback: CallbackQuery, bot: Bot) -> None:
    user_id = callback.from_user.id
    if not await ensure_subscribed(bot, user_id, callback):
        return

    coord_id = int(callback.data.split(":")[1])
    coord = get_coordinator(coord_id)
    if not coord or not coord["is_active"]:
        await callback.answer("Nomzod topilmadi.", show_alert=True)
        return

    text = (
        f"❓ <b>Ovozni tasdiqlaysizmi?</b>\n\n"
        f"Siz <b>{html.escape(coord['name'])}</b> ga ovoz bermoqdasiz."
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✅ Ha, ovoz beraman", callback_data=f"vote_cast:{coord_id}"
                )
            ],
            [
                InlineKeyboardButton(
                    text="❌ Bekor qilish", callback_data=f"coord_view:{coord_id}"
                )
            ],
        ]
    )
    await callback.answer()
    await safe_show_text(callback, text, kb)


@router.callback_query(F.data.startswith("vote_cast:"))
async def cb_vote_cast(callback: CallbackQuery, bot: Bot) -> None:
    user = callback.from_user
    if not await ensure_subscribed(bot, user.id, callback):
        return

    if get_setting("voting_open", "1") != "1":
        await callback.answer("Ovoz berish yopilgan!", show_alert=True)
        return

    coord_id = int(callback.data.split(":")[1])
    coord = get_coordinator(coord_id)
    if not coord or not coord["is_active"]:
        await callback.answer("Nomzod topilmadi.", show_alert=True)
        return

    existing_vote = get_user_vote(user.id)
    if existing_vote and existing_vote["coordinator_id"] == coord_id:
        await callback.answer(
            f"Siz allaqachon {coord['name']} ga ovoz bergansiz ✅", show_alert=True
        )
        return

    upsert_user(user.id, user.full_name, user.username)
    ok, msg = cast_vote(user.id, coord_id)
    if not ok:
        await callback.answer(msg, show_alert=True)
        return

    await callback.answer("Ovozingiz qabul qilindi! 🎉", show_alert=True)
    if get_setting("results_public", "1") == "1" or is_admin(user.id):
        await show_leaderboard(callback)
    else:
        await send_home_message(callback, user.id)


@router.callback_query(F.data == "menu_results")
async def cb_menu_results(callback: CallbackQuery, bot: Bot) -> None:
    user_id = callback.from_user.id
    if not await ensure_subscribed(bot, user_id, callback):
        return

    if get_setting("results_public", "1") != "1" and not is_admin(user_id):
        await callback.answer(
            "🔒 Natijalar tanlov yakunigacha admin tomonidan yashirilgan.",
            show_alert=True,
        )
        return

    await callback.answer()
    await show_leaderboard(callback)


async def show_leaderboard(callback: CallbackQuery) -> None:
    rows, total = get_leaderboard()
    user_vote = get_user_vote(callback.from_user.id)
    voted_id = user_vote["coordinator_id"] if user_vote else None

    if not rows:
        text = "📊 Hozircha kordinatorlar ro'yxati bo'sh."
    else:
        medals = ["🥇", "🥈", "🥉"]
        lines = [
            f"🏆 <b>Mushoira Awards — Kordinatorlar reytingi</b>\n"
            f"Jami ovozlar: <b>{total}</b>\n"
        ]
        for idx, r in enumerate(rows):
            rank = medals[idx] if idx < 3 else f"{idx + 1}."
            count = r["vote_count"]
            pct = (count / total * 100) if total > 0 else 0.0
            filled = round(pct / 10)
            bar = "█" * filled + "░" * (10 - filled)
            mine = " ✅" if voted_id == r["id"] else ""
            lines.append(
                f"{rank} <b>{html.escape(r['name'])}</b>{mine} — <b>{count}</b> ovoz ({pct:.1f}%)\n<code>{bar}</code>"
            )
        text = "\n".join(lines)
        if len(text) > 3900:
            text = text[:3880].rsplit("\n", 1)[0] + "\n\n<i>... (ro'yxat qisqartirildi)</i>"

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🔄 Yangilash", callback_data="menu_results")],
            [InlineKeyboardButton(text="🗳 Ovoz berish", callback_data="menu_vote")],
            [InlineKeyboardButton(text="⬅️ Bosh menyu", callback_data="menu_home")],
        ]
    )
    await safe_show_text(callback, text, kb)


@router.callback_query(F.data == "noop")
async def cb_noop(callback: CallbackQuery) -> None:
    await callback.answer()


# ==================== ADMIN HANDLERLARI ====================
def get_admin_ids() -> set[int]:
    cached = _cache_get("admins")
    if cached is not None:
        return cached
    res = supabase.table("admins").select("user_id").execute()
    return _cache_set("admins", {r["user_id"] for r in res.data} | SUPER_ADMIN_IDS)


def add_admin_db(user_id: int, added_by: int) -> None:
    supabase.table("admins").upsert(
        {
            "user_id": user_id,
            "added_by": added_by,
            "added_at": datetime.now().isoformat(timespec="seconds"),
        },
        on_conflict="user_id",
        ignore_duplicates=True,
    ).execute()
    _cache_del("admins")


def remove_admin_db(user_id: int) -> bool:
    if user_id in SUPER_ADMIN_IDS:
        return False
    res = supabase.table("admins").delete().eq("user_id", user_id).execute()
    _cache_del("admins")
    return len(res.data) > 0


def is_super_admin(user_id: int) -> bool:
    return user_id in SUPER_ADMIN_IDS


def is_admin(user_id: int) -> bool:
    return user_id in get_admin_ids()


def admin_stats_text() -> str:
    users_count, votes_count, coords_count = get_stats()
    return (
        "⚙️ <b>Admin panel — @Mushoira_club_bot</b>\n\n"
        f"👥 Foydalanuvchilar: <b>{users_count}</b>\n"
        f"🗳 Jami ovozlar: <b>{votes_count}</b>\n"
        f"👤 Faol kordinatorlar: <b>{coords_count}</b>"
    )


@router.message(Command("admin"))
async def cmd_admin(message: Message, state: FSMContext) -> None:
    await state.clear()
    if not message.from_user or not is_admin(message.from_user.id):
        await message.answer(
            "⛔ Sizda admin huquqi yo'q.\n"
            "Agar admin bo'lsangiz, <code>/myid</code> buyrug'i orqali ID raqamingizni olib, "
            "<code>ADMIN_IDS</code> ga qo'shing."
        )
        return
    await message.answer(admin_stats_text(), reply_markup=admin_kb(message.from_user.id))


@router.callback_query(F.data == "admin_home")
async def cb_admin_home(callback: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    if not is_admin(callback.from_user.id):
        await callback.answer("Ruxsat yo'q", show_alert=True)
        return
    await callback.answer()
    await safe_show_text(callback, admin_stats_text(), admin_kb(callback.from_user.id))


@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext) -> None:
    await state.clear()
    kb = admin_kb(message.from_user.id) if (message.from_user and is_admin(message.from_user.id)) else None
    await message.answer("❌ Amal bekor qilindi.", reply_markup=kb)


# --- Kordinator qo'shish ---
@router.callback_query(F.data == "admin_add_coord")
async def cb_admin_add_coord(callback: CallbackQuery, state: FSMContext) -> None:
    if not is_admin(callback.from_user.id):
        return
    await state.set_state(AdminStates.waiting_coord_name)
    await callback.answer()
    if callback.message:
        await callback.message.answer(
            "👤 Yangi kordinatorning <b>ism-familiyasini</b> yuboring (bekor qilish: /cancel):"
        )


@router.message(AdminStates.waiting_coord_name)
async def fsm_coord_name(message: Message, state: FSMContext) -> None:
    if not message.text:
        await message.answer("Iltimos, matn ko'rinishida ism yuboring.")
        return
    await state.update_data(coord_name=message.text.strip())
    await state.set_state(AdminStates.waiting_coord_bio)
    await message.answer(
        "📝 Kordinator haqida qisqacha ma'lumot yuboring (bo'sh qoldirish uchun <code>-</code> yozing):"
    )


@router.message(AdminStates.waiting_coord_bio)
async def fsm_coord_bio(message: Message, state: FSMContext) -> None:
    raw_bio = (message.text or "").strip()
    bio = "" if raw_bio == "-" else raw_bio
    await state.update_data(coord_bio=bio)
    await state.set_state(AdminStates.waiting_coord_photo)
    await message.answer(
        "🖼 Endi kordinatorning <b>rasmini</b> yuboring (rasmsiz saqlash uchun <code>-</code> yozing):"
    )


@router.message(AdminStates.waiting_coord_photo)
async def fsm_coord_photo(message: Message, state: FSMContext) -> None:
    data = await state.get_data()
    if message.photo:
        photo_file_id = message.photo[-1].file_id
    elif message.text and message.text.strip() == "-":
        photo_file_id = ""
    else:
        await message.answer("Iltimos, rasm yuboring yoki <code>-</code> deb yozing.")
        return

    add_coordinator(data["coord_name"], data["coord_bio"], photo_file_id)
    await state.clear()
    await message.answer(
        f"✅ Kordinator qo'shildi: <b>{html.escape(data['coord_name'])}</b>",
        reply_markup=admin_kb(message.from_user.id if message.from_user else 0),
    )


# --- Kordinatorlarni boshqarish / tahrirlash ---
@router.callback_query(F.data == "admin_coord_links")
async def cb_admin_coord_links(callback: CallbackQuery) -> None:
    if not is_admin(callback.from_user.id):
        return
    coords = get_coordinators(active_only=True)
    if not coords:
        await callback.answer("Faol kordinatorlar yo'q.", show_alert=True)
        return
    lines = ["🔗 <b>Kordinatorlarning shaxsiy ovoz havolalari:</b>\n"]
    for c in coords:
        link = f"https://t.me/{BOT_USERNAME}?start=vote_{c['id']}"
        lines.append(f"👤 <b>{html.escape(c['name'])}</b>\n<code>{link}</code>")
    kb = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Ortga", callback_data="admin_home")]]
    )
    await callback.answer()
    await safe_show_text(callback, "\n\n".join(lines), kb)


@router.callback_query(F.data == "admin_manage_coords")
async def cb_admin_manage_coords(callback: CallbackQuery) -> None:
    if not is_admin(callback.from_user.id):
        return
    coords = get_coordinators(active_only=False)
    buttons = []
    for c in coords:
        status = "🟢" if c["is_active"] else "🔴"
        votes = get_coordinator_votes(c["id"])
        buttons.append(
            [
                InlineKeyboardButton(
                    text=f"{status} {c['name']} ({votes} ovoz)",
                    callback_data=f"admin_coord_detail:{c['id']}",
                )
            ]
        )
    buttons.append([InlineKeyboardButton(text="⬅️ Ortga", callback_data="admin_home")])
    await callback.answer()
    text = (
        "✏️ <b>Kordinatorlarni boshqarish</b>\n\n"
        "Tahrirlash, yashirish yoki o'chirish uchun nomzodni tanlang:"
        if coords
        else "Hozircha kordinatorlar qo'shilmagan."
    )
    await safe_show_text(
        callback, text, InlineKeyboardMarkup(inline_keyboard=buttons)
    )


@router.callback_query(F.data.startswith("admin_coord_detail:"))
async def cb_admin_coord_detail(callback: CallbackQuery) -> None:
    if not is_admin(callback.from_user.id):
        return
    coord_id = int(callback.data.split(":")[1])
    coord = get_coordinator(coord_id)
    if not coord:
        await callback.answer("Kordinator topilmadi.", show_alert=True)
        return
    votes = get_coordinator_votes(coord_id)
    status_text = "Faol 🟢" if coord["is_active"] else "Yashirilgan 🔴"
    bio = html.escape(coord["bio"]) if coord["bio"] else "Kiritilmagan"
    has_photo = "Bor ✅" if coord["photo_file_id"] else "Yo'q ❌"
    ref_link = f"https://t.me/{BOT_USERNAME}?start=vote_{coord_id}"
    text = (
        f"👤 <b>{html.escape(coord['name'])}</b>\n"
        f"Holati: <b>{status_text}</b>\n"
        f"Ovozlar: <b>{votes}</b>\n"
        f"Rasm: <b>{has_photo}</b>\n"
        f"Bio: {bio}\n\n"
        f"🔗 Shaxsiy ovoz havolasi:\n<code>{ref_link}</code>"
    )
    owner = is_super_admin(callback.from_user.id)
    detail_rows = [
        [
            InlineKeyboardButton(
                text="✏️ Ismni tahrirlash", callback_data=f"admin_edit_name:{coord_id}"
            ),
            InlineKeyboardButton(
                text="📝 Bioni tahrirlash", callback_data=f"admin_edit_bio:{coord_id}"
            ),
        ],
    ]
    if owner:
        toggle_label = "🔴 Yashirish" if coord["is_active"] else "🟢 Faollashtirish"
        detail_rows.append(
            [
                InlineKeyboardButton(
                    text="🖼 Rasmni yangilash", callback_data=f"admin_edit_photo:{coord_id}"
                ),
                InlineKeyboardButton(
                    text=toggle_label, callback_data=f"admin_toggle_coord:{coord_id}"
                ),
            ]
        )
        detail_rows.append(
            [
                InlineKeyboardButton(
                    text="🗑 O'chirish", callback_data=f"admin_del_coord_confirm:{coord_id}"
                ),
            ]
        )
    else:
        detail_rows.append(
            [
                InlineKeyboardButton(
                    text="🖼 Rasmni yangilash", callback_data=f"admin_edit_photo:{coord_id}"
                ),
                InlineKeyboardButton(
                    text="🗑 O'chirish", callback_data=f"admin_del_coord_confirm:{coord_id}"
                ),
            ]
        )
    detail_rows.append([InlineKeyboardButton(text="⬅️ Ortga", callback_data="admin_manage_coords")])
    kb = InlineKeyboardMarkup(inline_keyboard=detail_rows)
    await callback.answer()
    await safe_show_text(callback, text, kb)


@router.callback_query(F.data.startswith("admin_edit_name:"))
async def cb_admin_edit_name(callback: CallbackQuery, state: FSMContext) -> None:
    if not is_admin(callback.from_user.id):
        return
    coord_id = int(callback.data.split(":")[1])
    await state.update_data(edit_coord_id=coord_id)
    await state.set_state(AdminStates.editing_coord_name)
    await callback.answer()
    if callback.message:
        await callback.message.answer("✏️ Yangi <b>ism-familiyani</b> yuboring (/cancel):")


@router.message(AdminStates.editing_coord_name)
async def fsm_edit_name(message: Message, state: FSMContext) -> None:
    if not message.text:
        await message.answer("Matn ko'rinishida yuboring.")
        return
    data = await state.get_data()
    update_coordinator_field(data["edit_coord_id"], "name", message.text.strip())
    await state.clear()
    await message.answer("✅ Ism yangilandi.", reply_markup=admin_kb(message.from_user.id if message.from_user else 0))


@router.callback_query(F.data.startswith("admin_edit_bio:"))
async def cb_admin_edit_bio(callback: CallbackQuery, state: FSMContext) -> None:
    if not is_admin(callback.from_user.id):
        return
    coord_id = int(callback.data.split(":")[1])
    await state.update_data(edit_coord_id=coord_id)
    await state.set_state(AdminStates.editing_coord_bio)
    await callback.answer()
    if callback.message:
        await callback.message.answer(
            "📝 Yangi <b>bio</b> ni yuboring (tozalash uchun <code>-</code> yozing, bekor qilish: /cancel):"
        )


@router.message(AdminStates.editing_coord_bio)
async def fsm_edit_bio(message: Message, state: FSMContext) -> None:
    raw = (message.text or "").strip()
    bio = "" if raw == "-" else raw
    data = await state.get_data()
    update_coordinator_field(data["edit_coord_id"], "bio", bio)
    await state.clear()
    await message.answer("✅ Ma'lumot yangilandi.", reply_markup=admin_kb(message.from_user.id if message.from_user else 0))


@router.callback_query(F.data.startswith("admin_edit_photo:"))
async def cb_admin_edit_photo(callback: CallbackQuery, state: FSMContext) -> None:
    if not is_admin(callback.from_user.id):
        return
    coord_id = int(callback.data.split(":")[1])
    await state.update_data(edit_coord_id=coord_id)
    await state.set_state(AdminStates.editing_coord_photo)
    await callback.answer()
    if callback.message:
        await callback.message.answer(
            "🖼 Yangi <b>rasm</b> yuboring (rasmni o'chirish uchun <code>-</code> yozing, bekor qilish: /cancel):"
        )


@router.message(AdminStates.editing_coord_photo)
async def fsm_edit_photo(message: Message, state: FSMContext) -> None:
    if message.photo:
        photo_id = message.photo[-1].file_id
    elif message.text and message.text.strip() == "-":
        photo_id = ""
    else:
        await message.answer("Iltimos, rasm yuboring yoki <code>-</code> yozing.")
        return
    data = await state.get_data()
    update_coordinator_field(data["edit_coord_id"], "photo_file_id", photo_id)
    await state.clear()
    await message.answer("✅ Rasm yangilandi.", reply_markup=admin_kb(message.from_user.id if message.from_user else 0))


@router.callback_query(F.data.startswith("admin_toggle_coord:"))
async def cb_admin_toggle_coord(callback: CallbackQuery) -> None:
    if not is_super_admin(callback.from_user.id):
        return
    coord_id = int(callback.data.split(":")[1])
    coord = get_coordinator(coord_id)
    if not coord:
        return
    new_val = 0 if coord["is_active"] else 1
    update_coordinator_field(coord_id, "is_active", new_val)
    await callback.answer("Holati yangilandi ✅")
    await cb_admin_coord_detail(callback)


@router.callback_query(F.data.startswith("admin_del_coord_confirm:"))
async def cb_admin_del_coord_confirm(callback: CallbackQuery) -> None:
    if not is_admin(callback.from_user.id):
        return
    coord_id = int(callback.data.split(":")[1])
    coord = get_coordinator(coord_id)
    if not coord:
        await callback.answer("Topilmadi.", show_alert=True)
        return
    votes = get_coordinator_votes(coord_id)
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=f"🗑 Ha, o'chirish ({votes} ta ovoz ham o'chadi)",
                    callback_data=f"admin_del_coord:{coord_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="⬅️ Bekor qilish",
                    callback_data=f"admin_coord_detail:{coord_id}",
                )
            ],
        ]
    )
    await callback.answer()
    await safe_show_text(
        callback,
        f"⚠️ <b>{html.escape(coord['name'])}</b> ni o'chirmoqchimisiz?\n"
        f"Agar ovozlarini saqlab qolmoqchi bo'lsangiz, o'chirish o'rniga <b>Yashirish</b> tugmasidan foydalaning.",
        kb,
    )


@router.callback_query(F.data.startswith("admin_del_coord:"))
async def cb_admin_del_coord(callback: CallbackQuery) -> None:
    if not is_admin(callback.from_user.id):
        return
    coord_id = int(callback.data.split(":")[1])
    delete_coordinator(coord_id)
    await callback.answer("Kordinator o'chirildi ✅", show_alert=True)
    await cb_admin_manage_coords(callback)


@router.message(Command("gift"))
async def cmd_gift(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_super_admin(message.from_user.id):
        return
    await state.clear()
    await safe_delete(message)
    coords = get_coordinators(active_only=False)
    if not coords:
        msg = await message.answer("Kordinatorlar yo'q.")
        await asyncio.sleep(3)
        await safe_delete(msg)
        return
    buttons = [
        [
            InlineKeyboardButton(
                text=f"👤 {c['name']} ({get_coordinator_votes(c['id'])})",
                callback_data=f"gift_pick:{c['id']}",
            )
        ]
        for c in coords
    ]
    buttons.append([InlineKeyboardButton(text="❌ Yopish", callback_data="gift_close")])
    await message.answer(
        "🎁 Kordinatorni tanlang:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons),
    )


@router.callback_query(F.data == "gift_close")
async def cb_gift_close(callback: CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await callback.answer()
    if callback.message:
        await safe_delete(callback.message)


@router.callback_query(F.data.startswith("gift_pick:"))
async def cb_gift_pick(callback: CallbackQuery, state: FSMContext) -> None:
    if not is_super_admin(callback.from_user.id):
        return
    coord_id = int(callback.data.split(":")[1])
    coord = get_coordinator(coord_id)
    if not coord:
        await callback.answer("Topilmadi.", show_alert=True)
        return
    await state.set_state(AdminStates.editing_coord_bonus)
    await callback.answer()
    if callback.message:
        edited = await callback.message.edit_text(
            f"🎁 <b>{html.escape(coord['name'])}</b> uchun son kiriting (masalan <code>50</code> yoki <code>-10</code>):",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text="❌ Yopish", callback_data="gift_close")]]
            ),
        )
        await state.update_data(
            bonus_coord_id=coord_id,
            gift_prompt_msg_id=edited.message_id if edited else callback.message.message_id,
            gift_chat_id=callback.message.chat.id,
        )


@router.message(AdminStates.editing_coord_bonus)
async def fsm_edit_bonus(message: Message, state: FSMContext, bot: Bot) -> None:
    if not message.from_user or not is_super_admin(message.from_user.id):
        await state.clear()
        return
    raw = (message.text or "").strip()
    try:
        delta = int(raw)
    except ValueError:
        await safe_delete(message)
        warn = await message.answer("Butun son yuboring (masalan: <code>50</code> yoki <code>-10</code>).")
        await asyncio.sleep(3)
        await safe_delete(warn)
        return
    data = await state.get_data()
    coord_id = data["bonus_coord_id"]
    prompt_id = data.get("gift_prompt_msg_id")
    chat_id = data.get("gift_chat_id")
    add_bonus_votes(coord_id, delta)
    coord = get_coordinator(coord_id)
    total = get_coordinator_votes(coord_id)
    await state.clear()

    await safe_delete(message)
    if prompt_id and chat_id:
        try:
            await bot.delete_message(chat_id=chat_id, message_id=prompt_id)
        except TelegramBadRequest:
            pass

    name = html.escape(coord["name"]) if coord else "Nomzod"
    done_msg = await message.answer(f"✅ {name}: <b>{total}</b>")
    await asyncio.sleep(4)
    await safe_delete(done_msg)


# --- Adminlarni boshqarish ---
@router.callback_query(F.data == "admin_manage_admins")
async def cb_admin_manage_admins(callback: CallbackQuery) -> None:
    if not is_super_admin(callback.from_user.id):
        return
    admin_ids = sorted(get_admin_ids())
    lines = ["👑 <b>Adminlar ro'yxati:</b>\n"]
    buttons = []
    for aid in admin_ids:
        tag = " (Asosiy)" if aid in SUPER_ADMIN_IDS else ""
        lines.append(f"• <code>{aid}</code>{tag}")
        if aid not in SUPER_ADMIN_IDS:
            buttons.append(
                [
                    InlineKeyboardButton(
                        text=f"❌ Adminlikdan olish: {aid}",
                        callback_data=f"admin_del_admin:{aid}",
                    )
                ]
            )
    buttons.append([InlineKeyboardButton(text="➕ Admin qo'shish", callback_data="admin_add_admin")])
    buttons.append([InlineKeyboardButton(text="⬅️ Ortga", callback_data="admin_home")])
    await callback.answer()
    await safe_show_text(
        callback, "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=buttons)
    )


@router.callback_query(F.data == "admin_add_admin")
async def cb_admin_add_admin(callback: CallbackQuery, state: FSMContext) -> None:
    if not is_super_admin(callback.from_user.id):
        return
    await state.set_state(AdminStates.waiting_new_admin)
    await callback.answer()
    if callback.message:
        await callback.message.answer(
            "👑 Yangi adminning <b>Telegram ID</b> raqamini yuboring "
            "(yoki uning xabarini shu yerga forward qiling).\n"
            "ID ni bilish uchun u kishi botga /myid yuborishi mumkin. Bekor qilish: /cancel"
        )


@router.message(AdminStates.waiting_new_admin)
async def fsm_add_admin(message: Message, state: FSMContext) -> None:
    new_id: Optional[int] = None
    if message.forward_from:
        new_id = message.forward_from.id
    elif message.text and message.text.strip().lstrip("-").isdigit():
        new_id = int(message.text.strip())

    if not new_id:
        await message.answer(
            "❌ ID aniqlanmadi. Iltimos, raqamli Telegram ID yuboring (masalan: <code>123456789</code>)."
        )
        return

    add_admin_db(new_id, message.from_user.id if message.from_user else 0)
    await state.clear()
    await message.answer(
        f"✅ Yangi admin qo'shildi: <code>{new_id}</code>",
        reply_markup=admin_kb(message.from_user.id if message.from_user else 0),
    )


@router.callback_query(F.data.startswith("admin_del_admin:"))
async def cb_admin_del_admin(callback: CallbackQuery) -> None:
    if not is_super_admin(callback.from_user.id):
        return
    target_id = int(callback.data.split(":")[1])
    if remove_admin_db(target_id):
        await callback.answer("Admin o'chirildi ✅", show_alert=True)
    else:
        await callback.answer("Asosiy adminni o'chirib bo'lmaydi!", show_alert=True)
    await cb_admin_manage_admins(callback)


# --- Kanallar ---
@router.callback_query(F.data == "admin_channels")
async def cb_admin_channels(callback: CallbackQuery) -> None:
    if not is_super_admin(callback.from_user.id):
        return
    channels = get_channels()
    lines = ["📢 <b>Majburiy kanallar ro'yxati:</b>\n"]
    buttons = []
    if not channels:
        lines.append("Hozircha majburiy kanal qo'shilmagan.")
    else:
        for ch in channels:
            lines.append(
                f"• {html.escape(ch['title'])} (<code>{html.escape(ch['chat_ref'])}</code>)"
            )
            buttons.append(
                [
                    InlineKeyboardButton(
                        text=f"❌ O'chirish: {ch['title']}",
                        callback_data=f"admin_del_ch:{ch['id']}",
                    )
                ]
            )
    buttons.append([InlineKeyboardButton(text="➕ Kanal qo'shish", callback_data="admin_add_ch")])
    buttons.append([InlineKeyboardButton(text="⬅️ Ortga", callback_data="admin_home")])
    await callback.answer()
    await safe_show_text(
        callback, "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=buttons)
    )


@router.callback_query(F.data == "admin_add_ch")
async def cb_admin_add_ch(callback: CallbackQuery, state: FSMContext) -> None:
    if not is_super_admin(callback.from_user.id):
        return
    await state.set_state(AdminStates.waiting_channel_ref)
    await callback.answer()
    if callback.message:
        await callback.message.answer(
            "📢 Kanal <b>@username</b> yoki <b>ID</b> sini yuboring (masalan: <code>@Mushoira_clubi</code>).\n"
            "⚠️ Bot ushbu kanalda <b>admin</b> bo'lishi shart!"
        )


@router.message(AdminStates.waiting_channel_ref)
async def fsm_channel_ref(message: Message, state: FSMContext, bot: Bot) -> None:
    ref = (message.text or "").strip()
    if not ref:
        await message.answer("Iltimos, kanal @username yoki ID sini yuboring.")
        return

    chat_id: str | int = int(ref) if ref.lstrip("-").isdigit() else ref
    try:
        chat = await bot.get_chat(chat_id)
        title = chat.title or ref
    except Exception as exc:
        await message.answer(
            f"❌ Kanal topilmadi yoki bot kanalga qo'shilmagan.\nXatolik: <code>{html.escape(str(exc))}</code>"
        )
        return

    if ref.startswith("@"):
        add_channel(ref, title, f"https://t.me/{ref.lstrip('@')}")
        await state.clear()
        await message.answer(
            f"✅ Majburiy kanal qo'shildi: <b>{html.escape(title)}</b>",
            reply_markup=admin_kb(message.from_user.id if message.from_user else 0),
        )
    else:
        await state.update_data(ch_ref=ref, ch_title=title)
        await state.set_state(AdminStates.waiting_channel_link)
        await message.answer("🔗 Yopiq kanal uchun taklif havolasini (invite link) yuboring:")


@router.message(AdminStates.waiting_channel_link)
async def fsm_channel_link(message: Message, state: FSMContext) -> None:
    link = (message.text or "").strip()
    if not link.startswith("http"):
        await message.answer("Iltimos, to'g'ri havola (https://t.me/...) yuboring.")
        return
    data = await state.get_data()
    add_channel(data["ch_ref"], data["ch_title"], link)
    await state.clear()
    await message.answer(
        f"✅ Majburiy kanal qo'shildi: <b>{html.escape(data['ch_title'])}</b>",
        reply_markup=admin_kb(message.from_user.id if message.from_user else 0),
    )


@router.callback_query(F.data.startswith("admin_del_ch:"))
async def cb_admin_del_ch(callback: CallbackQuery) -> None:
    if not is_super_admin(callback.from_user.id):
        return
    ch_id = int(callback.data.split(":")[1])
    remove_channel(ch_id)
    await callback.answer("Kanal o'chirildi ✅", show_alert=True)
    await cb_admin_channels(callback)


# --- Sozlamalar ---
@router.callback_query(F.data == "admin_toggle_voting")
async def cb_admin_toggle_voting(callback: CallbackQuery) -> None:
    if not is_admin(callback.from_user.id):
        return
    new_val = "0" if get_setting("voting_open", "1") == "1" else "1"
    set_setting("voting_open", new_val)
    await callback.answer(
        "Ovoz berish ochildi ✅" if new_val == "1" else "Ovoz berish yopildi ⏸"
    )
    if callback.message:
        await callback.message.edit_reply_markup(reply_markup=admin_kb(callback.from_user.id))


@router.callback_query(F.data == "admin_toggle_results")
async def cb_admin_toggle_results(callback: CallbackQuery) -> None:
    if not is_admin(callback.from_user.id):
        return
    new_val = "0" if get_setting("results_public", "1") == "1" else "1"
    set_setting("results_public", new_val)
    await callback.answer(
        "Natijalar hammaga ochildi ✅" if new_val == "1" else "Natijalar yashirildi 🔒"
    )
    if callback.message:
        await callback.message.edit_reply_markup(reply_markup=admin_kb(callback.from_user.id))


@router.callback_query(F.data == "admin_toggle_change")
async def cb_admin_toggle_change(callback: CallbackQuery) -> None:
    if not is_admin(callback.from_user.id):
        return
    new_val = "0" if get_setting("allow_vote_change", "0") == "1" else "1"
    set_setting("allow_vote_change", new_val)
    await callback.answer(
        "Ovozni o'zgartirishga ruxsat berildi ✅"
        if new_val == "1"
        else "Ovozni o'zgartirish taqiqlandi 🔒"
    )
    if callback.message:
        await callback.message.edit_reply_markup(reply_markup=admin_kb(callback.from_user.id))


# --- Chiqib ketganlarni tozalash ---
@router.callback_query(F.data == "admin_clean_votes")
async def cb_admin_clean_votes(callback: CallbackQuery, bot: Bot) -> None:
    if not is_admin(callback.from_user.id):
        return
    await callback.answer("Tekshirilmoqda, biroz kuting...")
    voter_ids = get_all_voter_ids()
    removed = 0
    for uid in voter_ids:
        if is_sub_exempt(uid):
            continue
        missing, _ = await get_unsubscribed_channels(bot, uid)
        if missing:
            removed += remove_user_vote(uid)
        await asyncio.sleep(0.03)
    if callback.message:
        await callback.message.answer(
            f"🧹 Tekshiruv yakunlandi.\n"
            f"Jami tekshirilgan ovozlar: <b>{len(voter_ids)}</b>\n"
            f"Kanaldan chiqib ketgani uchun o'chirildi: <b>{removed}</b>",
            reply_markup=admin_kb(callback.from_user.id),
        )


# --- Barcha ovozlarni nolga tushirish ---
@router.callback_query(F.data == "admin_reset_votes_confirm")
async def cb_admin_reset_confirm(callback: CallbackQuery) -> None:
    if not is_super_admin(callback.from_user.id):
        return
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="⚠️ Ha, barcha ovozlarni o'chirish",
                    callback_data="admin_reset_votes_do",
                )
            ],
            [InlineKeyboardButton(text="⬅️ Bekor qilish", callback_data="admin_home")],
        ]
    )
    await callback.answer()
    await safe_show_text(
        callback,
        "⚠️ <b>Diqqat!</b> Barcha kordinatorlarning ovozlari nolga tushiriladi. Davom etasizmi?",
        kb,
    )


@router.callback_query(F.data == "admin_reset_votes_do")
async def cb_admin_reset_do(callback: CallbackQuery) -> None:
    if not is_super_admin(callback.from_user.id):
        return
    count = reset_all_votes()
    await callback.answer(f"{count} ta ovoz tozalandi ♻️", show_alert=True)
    await safe_show_text(callback, admin_stats_text(), admin_kb(callback.from_user.id))


# --- Broadcast ---
@router.callback_query(F.data == "admin_broadcast")
async def cb_admin_broadcast(callback: CallbackQuery, state: FSMContext) -> None:
    if not is_admin(callback.from_user.id):
        return
    await state.set_state(AdminStates.waiting_broadcast)
    await callback.answer()
    if callback.message:
        await callback.message.answer(
            "📣 Barcha bot foydalanuvchilariga yuboriladigan xabarni yozing (matn, rasm yoki video; bekor qilish: /cancel):"
        )


async def _run_broadcast(message: Message, user_ids: list[int]) -> None:
    sent, failed = 0, 0
    for uid in user_ids:
        try:
            await message.copy_to(chat_id=uid)
            sent += 1
        except TelegramRetryAfter as exc:
            await asyncio.sleep(exc.retry_after + 0.5)
            try:
                await message.copy_to(chat_id=uid)
                sent += 1
            except Exception:
                failed += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)

    await message.answer(
        f"✅ Xabar yuborish yakunlandi:\n• Yuborildi: <b>{sent}</b> ta\n• Yuborilmadi: <b>{failed}</b> ta",
        reply_markup=admin_kb(message.from_user.id if message.from_user else 0),
    )


@router.message(AdminStates.waiting_broadcast)
async def fsm_broadcast(message: Message, state: FSMContext) -> None:
    await state.clear()
    exclude_ids = {867396934, 8367837793}
    user_ids = [uid for uid in get_all_user_ids() if uid not in exclude_ids]
    await message.answer(
        f"📣 Xabar yuborish fonda boshlandi (<b>{len(user_ids)}</b> ta foydalanuvchi)...",
        reply_markup=admin_kb(message.from_user.id if message.from_user else 0),
    )
    asyncio.create_task(_run_broadcast(message, user_ids))


@router.callback_query(F.data == "admin_export_csv")
async def cb_admin_export_csv(callback: CallbackQuery) -> None:
    if not is_super_admin(callback.from_user.id):
        await callback.answer("Ruxsat yo'q", show_alert=True)
        return
    csv_bytes = export_votes_csv()
    doc = BufferedInputFile(csv_bytes, filename="mushoira_ovozlar.csv")
    await callback.answer()
    if callback.message:
        await callback.message.answer_document(doc, caption="📊 Barcha ovozlar ro'yxati (CSV)")


def create_db_backup_bytes() -> bytes:
    backup_path = f"{DB_PATH}.backup"
    src = sqlite3.connect(DB_PATH, timeout=15.0)
    dst = sqlite3.connect(backup_path)
    try:
        src.backup(dst)
    finally:
        dst.close()
        src.close()
    data = Path(backup_path).read_bytes()
    try:
        os.remove(backup_path)
    except OSError:
        pass
    return data


@router.callback_query(F.data == "admin_backup_db")
async def cb_admin_backup_db(callback: CallbackQuery) -> None:
    if not is_super_admin(callback.from_user.id):
        return
    await callback.answer("Zaxira nusxa tayyorlanmoqda...")
    db_bytes = create_db_backup_bytes()
    stamp = datetime.now().strftime("%Y%m%d_%H%M")
    doc = BufferedInputFile(db_bytes, filename=f"mushoira_backup_{stamp}.db")
    if callback.message:
        await callback.message.answer_document(
            doc,
            caption="💾 Ma'lumotlar bazasining to'liq zaxira nusxasi (ovozlar va kordinatorlar).\nTiklash uchun faylni /restore izohi bilan botga yuboring.",
        )


@router.message(F.document, F.caption == "/restore")
async def cmd_restore_db(message: Message, bot: Bot) -> None:
    if not message.from_user or message.from_user.id not in SUPER_ADMIN_IDS:
        return
    doc = message.document
    if not doc or not doc.file_name or not doc.file_name.endswith(".db"):
        await message.answer("❌ Faqat .db formatidagi zaxira faylini yuboring.")
        return
    tmp_path = f"{DB_PATH}.restore_tmp"
    await bot.download(doc, destination=tmp_path)
    try:
        test_conn = sqlite3.connect(tmp_path)
        test_conn.execute("SELECT COUNT(*) FROM votes").fetchone()
        test_conn.close()
    except Exception as exc:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        await message.answer(f"❌ Fayl yaroqsiz: <code>{html.escape(str(exc))}</code>")
        return

    import shutil
    shutil.move(tmp_path, DB_PATH)
    await message.answer("✅ Baza muvaffaqiyatli tiklandi!", reply_markup=admin_kb(message.from_user.id if message.from_user else 0))


async def auto_backup_loop(bot: Bot) -> None:
    last_votes = -1
    while True:
        await asyncio.sleep(6 * 3600)
        try:
            _, votes_count, _ = get_stats()
            if votes_count > 0 and votes_count != last_votes:
                db_bytes = create_db_backup_bytes()
                stamp = datetime.now().strftime("%Y%m%d_%H%M")
                doc = BufferedInputFile(db_bytes, filename=f"mushoira_auto_{stamp}.db")
                for owner_id in SUPER_ADMIN_IDS:
                    try:
                        await bot.send_document(
                            owner_id,
                            doc,
                            caption=f"💾 Avtomatik zaxira ({votes_count} ta ovoz)",
                        )
                    except Exception:
                        pass
                last_votes = votes_count
        except Exception as exc:
            logger.warning("Avto-backup xatoligi: %s", exc)


# ==================== HEALTH-CHECK SERVER (24/7) ====================
async def health_handler(_request: web.Request) -> web.Response:
    return web.Response(text="OK", status=200)


async def start_health_server() -> web.AppRunner:
    app = web.Application()
    app.router.add_get("/", health_handler)
    app.router.add_get("/health", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    logger.info("Health-check server 0.0.0.0:%s da ishga tushdi", PORT)
    return runner


# ==================== ISHGA TUSHIRISH ====================
async def main() -> None:
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN ko'rsatilmagan!")

    init_db()
    runner = await start_health_server()
    session = AiohttpSession()
    session._connector_init["family"] = socket.AF_INET
    bot = Bot(
        token=BOT_TOKEN,
        session=session,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher()
    dp.include_router(router)
    logger.info("@Mushoira_club_bot ishga tushdi...")
    try:
        await dp.start_polling(
            bot,
            allowed_updates=["message", "callback_query", "chat_member"],
        )
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)
    else:
        asyncio.run(main())
