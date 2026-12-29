# Description: Final Bot - MongoDB + delall/delfrom + Auto-Delete + Schedule Remove
# By: MrTamilKiD

import asyncio
import time
import os
import threading
from datetime import datetime, timedelta
from os import environ

from pymongo import MongoClient
from flask import Flask
from pyrogram import Client, filters, enums
from pyrogram.types import InlineKeyboardButton as Button, InlineKeyboardMarkup as Markup, CallbackQuery
from pyrogram.errors import FloodWait

import multipost          # post once -> all channels, reply /delete -> removed everywhere

# =========================
# 🖼️ CONFIGURATION
# =========================
START_IMG_URL = "https://files.catbox.moe/5wxw6n.jpg"

API_ID       = int(environ.get("API_ID", 0))
API_HASH     = environ.get("API_HASH", "")
BOT_TOKEN    = environ.get("BOT_TOKEN", "")
OWNER_ID     = int(environ.get("OWNER_ID", "6139759254"))
UNBAN_USERS  = environ.get("UNBAN_USERS", "True").strip().lower() in ("1", "true", "yes", "on")
MONGODB_URL  = environ.get("MONGODB_URL", "")   # e.g. mongodb+srv://user:pass@cluster.mongodb.net/
LOG_CHANNEL_ID = int(environ.get("LOG_CHANNEL_ID", "0") or 0)  # bot har action yahan bhejega (optional)

# =========================
# 🗄️ MONGODB SETUP
# =========================
_mongo_client = None

def get_db():
    global _mongo_client
    if _mongo_client is None:
        if not MONGODB_URL:
            raise RuntimeError("MONGODB_URL environment variable not set!")
        _mongo_client = MongoClient(MONGODB_URL)
    return _mongo_client["cleanerbot"]   # database name

# Collections
def col_schedules():
    return get_db()["scheduled_tasks"]

def col_autodelete():
    return get_db()["autodelete_settings"]

# ── Premium users (replaces the old chat whitelist) ───────
def col_premium():
    return get_db()["premium_users"]

def col_pending():
    return get_db()["pending_unban"]

def add_premium_db(user_id, days=None):
    expires = (datetime.utcnow() + timedelta(days=days)) if days else None
    col_premium().update_one({"user_id": user_id},
                             {"$set": {"expires": expires, "added": datetime.utcnow()}}, upsert=True)
    return expires

def del_premium_db(user_id):
    return col_premium().delete_one({"user_id": user_id}).deleted_count > 0

def get_premium_doc(user_id):
    return col_premium().find_one({"user_id": user_id})

def is_premium_user(user_id):
    """The owner is always premium. Others: a saved premium that has not expired."""
    if user_id == OWNER_ID:
        return True
    doc = get_premium_doc(user_id)
    if not doc:
        return False
    exp = doc.get("expires")
    return exp is None or exp > datetime.utcnow()

def list_premium_db():
    return list(col_premium().find({}, {"_id": 0}))

# users removed by the bot but not unbanned yet (kept in the database so nobody stays banned after a crash)
def pending_add(chat_id, user_ids):
    if user_ids:
        col_pending().update_one({"chat_id": chat_id}, {"$addToSet": {"ids": {"$each": list(user_ids)}}}, upsert=True)

def pending_remove(chat_id, user_ids):
    if user_ids:
        col_pending().update_one({"chat_id": chat_id}, {"$pullAll": {"ids": list(user_ids)}})

def pending_get(chat_id):
    doc = col_pending().find_one({"chat_id": chat_id})
    return list(doc.get("ids", [])) if doc else []

# ── Scheduled tasks ────────────────────────────────────────
def add_schedule(chat_id, run_at: datetime, requested_by: int):
    col_schedules().update_one(
        {"chat_id": chat_id},
        {"$set": {"run_at": run_at.isoformat(), "requested_by": requested_by}},
        upsert=True
    )

def del_schedule(chat_id):
    result = col_schedules().delete_one({"chat_id": chat_id})
    return result.deleted_count > 0

def get_all_schedules():
    docs = col_schedules().find()
    return [(d["chat_id"], d["run_at"], d["requested_by"]) for d in docs]

def get_schedule(chat_id):
    doc = col_schedules().find_one({"chat_id": chat_id})
    if not doc:
        return None
    return (doc["run_at"], doc["requested_by"])

# ── Auto-delete settings ───────────────────────────────────
def set_autodelete(chat_id, delay_seconds, enabled=True):
    col_autodelete().update_one(
        {"chat_id": chat_id},
        {"$set": {"delay_seconds": delay_seconds, "enabled": enabled}},
        upsert=True
    )

def toggle_autodelete(chat_id, enabled: bool):
    col_autodelete().update_one(
        {"chat_id": chat_id},
        {"$set": {"enabled": enabled}, "$setOnInsert": {"delay_seconds": 60}},
        upsert=True
    )

def get_autodelete(chat_id):
    doc = col_autodelete().find_one({"chat_id": chat_id})
    if not doc:
        return None
    return (doc["delay_seconds"], doc["enabled"])

# =========================
# ⏱️ IN-MEMORY TASK TRACKER
# =========================
active_tasks: dict[int, asyncio.Task] = {}

# =========================
# 🌐 FLASK KEEP-ALIVE
# =========================
flask_app = Flask(__name__)

@flask_app.route("/")
def home():
    return "Bot is Running!", 200

def run_flask():
    port = int(os.environ.get("PORT", 8080))
    flask_app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)

threading.Thread(target=run_flask, daemon=True).start()

# =========================
# 🤖 BOT CLIENT
# =========================
app = Client("bot", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN)

# =========================
# 💎 WHO MAY USE THE BOT
# =========================
CONTACT_URL = "https://t.me/mimam_officialx"
NO_PREMIUM = (
    "❌ **Premium chahiye!**\n"
    "Ye bot sirf **premium users** ke liye hai, aur aapko is chat ka **admin** bhi hona chahiye.\n"
    f"💎 Premium lene ke liye contact karo: {CONTACT_URL}"
)
_admin_cache = {}          # chat_id -> (time, [admin user ids])
ADMIN_CACHE_TTL = 60

async def get_admin_ids(client, chat_id):
    hit = _admin_cache.get(chat_id)
    if hit and time.time() - hit[0] < ADMIN_CACHE_TTL:
        return hit[1]
    ids = []
    async for m in client.get_chat_members(chat_id, filter=enums.ChatMembersFilter.ADMINISTRATORS):
        if m.user and not m.user.is_bot:
            ids.append(m.user.id)
    _admin_cache[chat_id] = (time.time(), ids)
    return ids

async def is_authorized(client, chat_id, user_id=None):
    """user_id given  -> the owner, or a premium user who is an admin of this chat.
       user_id None   -> a post made by the channel itself / an anonymous admin: allowed when one of the
                         chat's admins is premium (or the owner)."""
    if user_id and user_id == OWNER_ID:
        return True
    try:
        admins = await get_admin_ids(client, chat_id)
    except Exception:
        return False
    if user_id:
        return user_id in admins and await asyncio.to_thread(is_premium_user, user_id)
    for a in admins:
        if await asyncio.to_thread(is_premium_user, a):
            return True
    return False

async def deny(message):
    await message.reply(NO_PREMIUM, disable_web_page_preview=True)

def sender_id(message):
    return message.from_user.id if message.from_user else None

def _who(user):
    if not user:
        return "unknown"
    name = user.first_name or ""
    uname = f"@{user.username}" if user.username else ""
    return f"{name} {uname} (`{user.id}`)".strip()

async def log_event(client, text):
    """Bot jo bhi karta hai wo LOG_CHANNEL_ID par bhej deta hai (agar set ho). Fail chup-chaap ignore hota hai."""
    if not LOG_CHANNEL_ID:
        return
    try:
        await client.send_message(LOG_CHANNEL_ID, text, disable_web_page_preview=True)
    except Exception:
        pass

multipost.setup(app, OWNER_ID, get_db, is_premium_user, log_event, API_ID, API_HASH)

# =========================
# 🔥 CORE REMOVE ALL MEMBERS
# =========================
async def _try(call, *args):
    """One Telegram call with patience: waits out FloodWait and retries real errors twice."""
    errors = 0
    for _ in range(15):
        try:
            return True, await call(*args)
        except FloodWait as e:
            await asyncio.sleep(e.value + 1)
        except Exception:
            errors += 1
            if errors >= 3:
                return False, None
            await asyncio.sleep(1)
    return False, None

async def _edit(notify_msg, text):
    if notify_msg:
        try:
            await notify_msg.edit(text)
        except Exception:
            pass

async def scan_members(client, chat_id):
    """Ids of every member who is not an admin / owner (the member list may come in parts)."""
    ids = []
    async for m in client.get_chat_members(chat_id):
        if m.status in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER):
            continue
        if m.user:
            ids.append(m.user.id)
    return ids

async def do_remove_all(client: Client, chat_id: int, notify_msg=None):
    """Remove every non-admin member until nobody is left, and (UNBAN_USERS) unban every one of them.
    Returns {"removed", "unbanned", "left", "unban_failed"}."""
    removed_ids, banned_ours = set(), set()

    # people a previous run could not unban
    pend = set(await asyncio.to_thread(pending_get, chat_id)) if UNBAN_USERS else set()
    banned_ours |= pend

    for rnd in range(12):                     # scan again and again: Telegram shows the list in parts
        try:
            ids = [u for u in await scan_members(client, chat_id) if u not in removed_ids]
        except Exception:
            if rnd == 0:
                raise
            break
        if not ids:
            break
        progress = 0
        for uid in ids:
            ok, _r = await _try(client.ban_chat_member, chat_id, uid)
            if ok:
                removed_ids.add(uid)
                progress += 1
                if UNBAN_USERS:
                    banned_ours.add(uid)
                    ok2, _r = await _try(client.unban_chat_member, chat_id, uid)
                    if ok2:
                        banned_ours.discard(uid)
                if progress % 25 == 0:
                    await _edit(notify_msg, f"🔥 Removing... {len(removed_ids)}")
            await asyncio.sleep(0.08)          # gentle pace, fewer flood limits
        if progress == 0:
            break

    unban_failed = 0
    if UNBAN_USERS:
        await _edit(notify_msg, f"✅ Removed {len(removed_ids)}. Unban check chal raha hai...")
        for _ in range(4):                     # sweep: whoever is still banned gets unbanned again
            still = set(banned_ours)
            try:
                async for m in client.get_chat_members(chat_id, filter=enums.ChatMembersFilter.BANNED):
                    if m.user and (m.user.id in removed_ids or m.user.id in pend):
                        still.add(m.user.id)
            except Exception:
                pass
            if not still:
                break
            for uid in still:
                ok, _r = await _try(client.unban_chat_member, chat_id, uid)
                if ok:
                    banned_ours.discard(uid)
                else:
                    banned_ours.add(uid)
            if not banned_ours:
                break
            await asyncio.sleep(2)
        unban_failed = len(banned_ours)
        done = list((removed_ids | pend) - banned_ours)
        await asyncio.to_thread(pending_remove, chat_id, done)
        await asyncio.to_thread(pending_add, chat_id, list(banned_ours))
    try:
        left = len(await scan_members(client, chat_id))
    except Exception:
        left = 0
    return {"removed": len(removed_ids), "unbanned": (len(removed_ids) - unban_failed) if UNBAN_USERS else 0,
            "left": left, "unban_failed": unban_failed}

async def do_unban_all(client: Client, chat_id: int, notify_msg=None):
    """Unban EVERY banned user of the chat (also old leftovers). Returns (unbanned, failed)."""
    ids = set(await asyncio.to_thread(pending_get, chat_id))
    try:
        async for m in client.get_chat_members(chat_id, filter=enums.ChatMembersFilter.BANNED):
            if m.user:
                ids.add(m.user.id)
    except Exception:
        pass
    ok_count, failed = 0, []
    for i, uid in enumerate(ids, 1):
        ok, _r = await _try(client.unban_chat_member, chat_id, uid)
        if ok:
            ok_count += 1
        else:
            failed.append(uid)
        if i % 25 == 0:
            await _edit(notify_msg, f"🔓 Unbanning... {ok_count}/{len(ids)}")
        await asyncio.sleep(0.08)
    await asyncio.to_thread(pending_remove, chat_id, [u for u in ids if u not in failed])
    return ok_count, failed

def remove_report(title, res):
    text = f"{title}\n🗑 Removed: **{res['removed']}**"
    if UNBAN_USERS:
        text += f"\n🔓 Unbanned: **{res['unbanned']}**"
    if res["left"]:
        text += f"\n⚠️ Abhi bhi channel mein: **{res['left']}** (dobara `/remove_all` chala sakte ho)"
    if res["unban_failed"]:
        text += f"\n⚠️ Unban nahi hue: **{res['unban_failed']}** (`/unban_all` se dobara try karo)"
    return text

async def delete_batch(client, chat_id, batch):
    """delete_messages that waits out FloodWait instead of dropping the batch."""
    for _ in range(6):
        try:
            return await client.delete_messages(chat_id, batch)
        except FloodWait as e:
            await asyncio.sleep(e.value + 1)
        except Exception:
            return 0
    return 0

# =========================
# ⏰ SCHEDULED REMOVE RUNNER
# =========================
async def scheduled_remove_task(client: Client, chat_id: int, delay_seconds: float, requested_by: int):
    await asyncio.sleep(delay_seconds)
    del_schedule(chat_id)
    active_tasks.pop(chat_id, None)
    # premium is checked again when the timer ends (requested_by 0 = made by the channel itself)
    if not await is_authorized(client, chat_id, requested_by or None):
        try:
            await client.send_message(chat_id, "❌ Scheduled remove cancel: premium abhi active nahi hai.")
        except Exception:
            pass
        return
    try:
        msg = await client.send_message(chat_id, "⏰ **Scheduled Remove Started!**\n🛡️ Admins safe hain.")
        res = await do_remove_all(client, chat_id, notify_msg=msg)
        await msg.edit(remove_report("✅ **Scheduled Clean Complete!**", res))
        await log_event(client,
            f"⏰ **Scheduled remove ran** (requested by `{requested_by}`)\n"
            f"📍 Chat: `{chat_id}`\n"
            f"🗑 Removed: **{res['removed']}** | Left: **{res['left']}**")
    except Exception as e:
        try:
            await client.send_message(chat_id, f"❌ Scheduled remove failed: {e}")
        except Exception:
            pass

def restore_schedules(client: Client, loop: asyncio.AbstractEventLoop):
    now = datetime.utcnow()
    for chat_id, run_at_str, requested_by in get_all_schedules():
        run_at = datetime.fromisoformat(run_at_str)
        delay  = max((run_at - now).total_seconds(), 0)
        task   = loop.create_task(scheduled_remove_task(client, chat_id, delay, requested_by))
        active_tasks[chat_id] = task

# =========================
# 📌 START COMMAND
# =========================
COMMANDS_TEXT = (
    "**📋 Saari Commands**\n\n"
    "**👑 Owner Commands (PM):**\n"
    "🔹 `/addpremium <user_id> [days]` — User ko premium do\n"
    "🔹 `/delpremium <user_id>` — Premium hatao\n"
    "🔹 `/premiumlist` — Premium users dekho\n\n"
    "💎 Bot sirf **premium + chat admin** chala sakta hai.\n\n"
    "**📢 Channel Commands:**\n"
    "🔹 `/remove_all` — Sabhi members remove karo\n"
    "🔹 `/unban_all` — Sabhi banned users unban karo\n"
    "🔹 `/schedule_remove <minutes>` — X mins baad auto remove\n"
    "🔹 `/cancel_remove` — Scheduled remove cancel karo\n"
    "🔹 `/check_schedule` — Timer status dekho\n\n"
    "**🗑️ Message Delete Commands:**\n"
    "🔹 `/delall` — Channel ke SAARE messages delete karo\n"
    "🔹 `/delfrom` — Reply karke bhejo, us se aage sab delete\n\n"
    "**📨 Multi-Post (Owner/Premium):**\n"
    "🔹 `/mhelp` — Ek post saare channels mein + /delete\n\n"
    "**⏱️ Auto-Delete:**\n"
    "🔹 `/settime 10 s` → 10 sec baad delete\n"
    "🔹 `/settime 5 m` → 5 min baad delete\n"
    "🔹 `/settime 1 h` → 1 hour baad delete\n"
    "🔹 `/enable` — Auto-delete on\n"
    "🔹 `/disable` — Auto-delete off\n"
    "🔹 `/gettime` — Current delay dekho\n"
    "🔹 `/id` — Chat ID dekho"
)


@app.on_message(filters.command("start") & filters.private)
async def start(client, message):
    await message.reply_photo(
        photo=START_IMG_URL,
        caption=(
            "👋 **Hi! I'm the Ultimate Channel Cleaner Bot.**\n\n"
            "Main channels ke members clean karta hoon, auto-delete karta hoon, aur ek post "
            "se tumhare saare channels mein multipost kar deta hoon.\n\n"
            "Niche button dabake saari commands dekho, ya seedha `/commands` bhejo."
        ),
        reply_markup=Markup([
            [Button("📋 Saari Commands", callback_data="show_commands")],
            [Button("👨‍💻 Developer", url="https://t.me/mimam_officialx"),
             Button("📢 Updates",   url="https://t.me/Mrn_Officialx")]
        ])
    )


@app.on_message(filters.command(["commands", "help"]) & filters.private)
async def commands_cmd(client, message):
    await message.reply(COMMANDS_TEXT)


@app.on_callback_query(filters.regex(r"^show_commands$"))
async def show_commands_cb(client, callback):
    await callback.answer()
    await callback.message.reply(COMMANDS_TEXT)

# =========================
# 🎮 OWNER COMMANDS
# =========================
def _fmt_expiry(exp):
    return "hamesha ke liye" if not exp else exp.strftime("%d %b %Y %H:%M UTC")

@app.on_message(filters.command("addpremium") & filters.user(OWNER_ID))
async def add_premium_cmd(client, message):
    """/addpremium <user_id> [days]  (or reply to the user's message)"""
    args = message.command[1:]
    target = None
    if message.reply_to_message and message.reply_to_message.from_user:
        target = message.reply_to_message.from_user.id
    elif args and args[0].lstrip("-").isdigit():
        target, args = int(args[0]), args[1:]
    if not target:
        return await message.reply("⚠️ Use: `/addpremium <user_id> [days]`\nJaise: `/addpremium 123456789 30`")
    days = None
    if args:
        if not args[0].isdigit() or int(args[0]) <= 0:
            return await message.reply("❌ Din ek number hona chahiye. Jaise `30`.")
        days = int(args[0])
    exp = await asyncio.to_thread(add_premium_db, target, days)
    await message.reply(f"💎 **Premium add ho gaya!**\n👤 User: `{target}`\n⏳ Kab tak: **{_fmt_expiry(exp)}**")
    await log_event(client, f"💎 **/addpremium** `{target}` by {_who(message.from_user)}\n⏳ Kab tak: **{_fmt_expiry(exp)}**")

@app.on_message(filters.command("delpremium") & filters.user(OWNER_ID))
async def del_premium_cmd(client, message):
    args = message.command[1:]
    target = int(args[0]) if args and args[0].lstrip("-").isdigit() else (
        message.reply_to_message.from_user.id if message.reply_to_message and message.reply_to_message.from_user else None)
    if not target:
        return await message.reply("⚠️ Use: `/delpremium <user_id>`")
    ok = await asyncio.to_thread(del_premium_db, target)
    await message.reply(f"❌ **Premium hata diya.**\nUser `{target}`" if ok else "⚠️ Ye user premium list mein nahi hai.")
    if ok:
        await log_event(client, f"❌ **/delpremium** `{target}` by {_who(message.from_user)}")

@app.on_message(filters.command("premiumlist") & filters.user(OWNER_ID))
async def premium_list_cmd(client, message):
    docs = await asyncio.to_thread(list_premium_db)
    if not docs:
        return await message.reply("📂 Abhi koi premium user nahi hai.")
    now = datetime.utcnow()
    lines = []
    for d in docs[:60]:
        exp = d.get("expires")
        state = "🔴 expired" if exp and exp <= now else "🟢"
        lines.append(f"{state} `{d['user_id']}` — {_fmt_expiry(exp)}")
    await message.reply(f"💎 **Premium Users ({len(docs)}):**\n\n" + "\n".join(lines))

@app.on_message(filters.command(["mypremium", "premium"]) & filters.private)
async def my_premium_cmd(client, message):
    uid = message.from_user.id
    if uid == OWNER_ID:
        return await message.reply("👑 Aap owner ho, aapko premium ki zaroorat nahi.")
    doc = await asyncio.to_thread(get_premium_doc, uid)
    if doc and (not doc.get("expires") or doc["expires"] > datetime.utcnow()):
        return await message.reply(f"💎 **Aap premium ho.**\n⏳ Kab tak: **{_fmt_expiry(doc.get('expires'))}**")
    await message.reply(NO_PREMIUM, disable_web_page_preview=True)

# =========================
# 🗑️ DELETE ALL MESSAGES — /delall
# =========================
@app.on_message(filters.command("delall") & (filters.group | filters.channel))
async def delall_cmd(client, message):
    chat_id = message.chat.id

    if not await is_authorized(client, chat_id, sender_id(message)):
        return await deny(message)

    user_id = message.from_user.id if message.from_user else 0
    await message.reply(
        "⚠️ **CONFIRMATION** ⚠️\n\n"
        "Channel ke **SAARE messages** delete karne hain?\n"
        "Yeh action **UNDO nahi ho sakta!**",
        reply_markup=Markup([
            [Button("✅ Haan, Delete Karo", callback_data=f"delall_yes_{user_id}"),
             Button("❌ Cancel",            callback_data=f"delall_no_{user_id}")]
        ])
    )

@app.on_callback_query(filters.regex(r"^delall_(yes|no)_"))
async def delall_callback(client, callback: CallbackQuery):
    if not await is_authorized(client, callback.message.chat.id, callback.from_user.id):
        return await callback.answer("❌ Sirf premium admin hi ye kar sakta hai!", show_alert=True)
    parts     = callback.data.split("_")
    action    = parts[1]
    auth_user = int(parts[2])

    if auth_user != 0 and callback.from_user.id != auth_user:
        return await callback.answer("Yeh tumhare liye nahi hai!", show_alert=True)

    if action == "no":
        return await callback.message.edit("❌ Cancelled.")

    chat_id     = callback.message.chat.id
    msg         = await callback.message.edit("🗑️ **Deleting all messages...**")
    count       = 0
    current_id  = callback.message.id
    batch       = []

    for msg_id in range(1, current_id + 1):
        batch.append(msg_id)
        if len(batch) == 100:
            count += await delete_batch(client, chat_id, batch)
            batch = []
            if count % 500 == 0 and count > 0:
                try:
                    await msg.edit(f"🗑️ Deleted {count} messages...")
                except Exception:
                    pass

    if batch:
        count += await delete_batch(client, chat_id, batch)

    try:
        await msg.edit(f"✅ **Delete Complete!**\n🗑 Messages Deleted: **{count}**")
    except Exception:
        pass
    await log_event(client,
        f"🗑 **/delall** by {_who(callback.from_user)}\n"
        f"📍 Chat: {callback.message.chat.title or chat_id} (`{chat_id}`)\n"
        f"🗑 Deleted: **{count}** messages (sabhi members ke)")

# =========================
# 🗑️ DELETE FROM MESSAGE — /delfrom
# =========================
@app.on_message(filters.command("delfrom") & (filters.group | filters.channel))
async def delfrom_cmd(client, message):
    chat_id = message.chat.id

    if not await is_authorized(client, chat_id, sender_id(message)):
        return await deny(message)

    if not message.reply_to_message:
        return await message.reply(
            "ℹ️ **Usage:** Kisi message ko reply karke `/delfrom` bhejo.\n"
            "Us message se lekar aage ke sab delete ho jayenge."
        )

    from_msg_id = message.reply_to_message.id
    current_id  = message.id
    user_id     = message.from_user.id if message.from_user else 0

    await message.reply(
        f"⚠️ **CONFIRMATION** ⚠️\n\n"
        f"Message ID `{from_msg_id}` se lekar aage ke **saare messages** delete karne hain?",
        reply_markup=Markup([
            [Button("✅ Haan, Delete Karo", callback_data=f"delfrom_yes_{user_id}_{from_msg_id}_{current_id}"),
             Button("❌ Cancel",            callback_data=f"delfrom_no_{user_id}")]
        ])
    )

@app.on_callback_query(filters.regex(r"^delfrom_(yes|no)_"))
async def delfrom_callback(client, callback: CallbackQuery):
    if not await is_authorized(client, callback.message.chat.id, callback.from_user.id):
        return await callback.answer("❌ Sirf premium admin hi ye kar sakta hai!", show_alert=True)
    parts  = callback.data.split("_")
    action = parts[1]

    if action == "no":
        auth_user = int(parts[2])
        if auth_user != 0 and callback.from_user.id != auth_user:
            return await callback.answer("Yeh tumhare liye nahi hai!", show_alert=True)
        return await callback.message.edit("❌ Cancelled.")

    auth_user   = int(parts[2])
    from_msg_id = int(parts[3])
    current_id  = int(parts[4])

    if auth_user != 0 and callback.from_user.id != auth_user:
        return await callback.answer("Yeh tumhare liye nahi hai!", show_alert=True)

    chat_id = callback.message.chat.id
    msg     = await callback.message.edit(f"🗑️ **Deleting from message {from_msg_id}...**")
    count   = 0
    batch   = []

    for msg_id in range(from_msg_id, current_id + 1):
        batch.append(msg_id)
        if len(batch) == 100:
            count += await delete_batch(client, chat_id, batch)
            batch = []
            if count % 300 == 0 and count > 0:
                try:
                    await msg.edit(f"🗑️ Deleted {count} messages...")
                except Exception:
                    pass

    if batch:
        count += await delete_batch(client, chat_id, batch)

    try:
        await msg.edit(
            f"✅ **Delete Complete!**\n"
            f"🗑 Messages Deleted: **{count}**\n"
            f"📍 From Message ID: `{from_msg_id}`"
        )
    except Exception:
        pass
    await log_event(client,
        f"🗑 **/delfrom** by {_who(callback.from_user)}\n"
        f"📍 Chat: {callback.message.chat.title or chat_id} (`{chat_id}`)\n"
        f"🗑 Deleted: **{count}** messages (sabhi members ke) from ID `{from_msg_id}`")

# =========================
# 🗑️ AUTO-DELETE COMMANDS
# =========================
@app.on_message(filters.command("settime") & (filters.group | filters.channel))
async def settime_cmd(client, message):
    if not await is_authorized(client, message.chat.id, sender_id(message)):
        return await deny(message)
    if len(message.command) < 2:
        return await message.reply(
            "⚠️ **Usage:** `/settime <value> [s/m/h]`\n\n"
            "• `/settime 10 s` → 10 seconds\n"
            "• `/settime 5 m` → 5 minutes\n"
            "• `/settime 1 h` → 1 hour (max 24h)"
        )
    try:
        value = int(message.command[1])
        unit  = message.command[2].lower() if len(message.command) >= 3 else "s"
    except (ValueError, IndexError):
        return await message.reply("❌ Invalid format. Example: `/settime 10 s`")

    if unit == "s":
        delay, label = value, f"{value} second{'s' if value!=1 else ''}"
    elif unit == "m":
        delay, label = value * 60, f"{value} minute{'s' if value!=1 else ''}"
    elif unit == "h":
        delay, label = value * 3600, f"{value} hour{'s' if value!=1 else ''}"
    else:
        return await message.reply("❌ Unit must be `s`, `m`, or `h`.")

    if delay > 86400:
        return await message.reply("❌ Maximum delay is **24 hours**.")
    if delay <= 0:
        return await message.reply("❌ Delay must be > 0.")

    row     = get_autodelete(message.chat.id)
    enabled = row[1] if row else True
    set_autodelete(message.chat.id, delay, enabled)
    await message.reply(
        f"✅ **Auto-Delete delay set to {label}**\n"
        f"{'🟢 Auto-delete is **enabled**.' if enabled else '🔴 Auto-delete is **disabled**. Use /enable.'}"
    )

@app.on_message(filters.command(["gettime", "delayinfo"]) & (filters.group | filters.channel))
async def gettime_cmd(client, message):
    row = get_autodelete(message.chat.id)
    if not row:
        return await message.reply("ℹ️ No auto-delete settings.\nUse `/settime <value> [s/m/h]`.")
    delay, enabled = row
    ts = f"{delay}s" if delay < 60 else (f"{delay//60}m" if delay < 3600 else f"{delay//3600}h")
    await message.reply(
        f"⏱️ **Auto-Delete Settings**\n\n"
        f"🕐 Delay: **{ts}**\n"
        f"Status: {'🟢 **Enabled**' if enabled else '🔴 **Disabled**'}"
    )

@app.on_message(filters.command("enable") & (filters.group | filters.channel))
async def enable_cmd(client, message):
    if not await is_authorized(client, message.chat.id, sender_id(message)):
        return await deny(message)
    toggle_autodelete(message.chat.id, True)
    row = get_autodelete(message.chat.id)
    d   = row[0] if row else 60
    ts  = f"{d}s" if d < 60 else (f"{d//60}m" if d < 3600 else f"{d//3600}h")
    await message.reply(f"🟢 **Auto-Delete Enabled!**\nMessages delete after **{ts}**.")

@app.on_message(filters.command("disable") & (filters.group | filters.channel))
async def disable_cmd(client, message):
    if not await is_authorized(client, message.chat.id, sender_id(message)):
        return await deny(message)
    toggle_autodelete(message.chat.id, False)
    await message.reply("🔴 **Auto-Delete Disabled!**")

@app.on_message(filters.command("id"))
async def show_id_cmd(client, message):
    uid = message.from_user.id if message.from_user else "N/A"
    await message.reply(f"🆔 **Chat ID:** `{message.chat.id}`\n👤 **Your User ID:** `{uid}`")

# =========================
# ⏰ SCHEDULE REMOVE
# =========================
@app.on_message(filters.command("schedule_remove") & (filters.group | filters.channel))
async def schedule_remove_cmd(client, message):
    chat_id = message.chat.id
    if not await is_authorized(client, chat_id, sender_id(message)):
        return await deny(message)

    if len(message.command) < 2:
        return await message.reply(
            "⚠️ **Usage:** `/schedule_remove <minutes>`\n\n"
            "• `/schedule_remove 30` → 30 minutes baad\n"
            "• `/schedule_remove 60` → 1 hour baad\n"
            "• `/schedule_remove 1440` → 24 hours baad"
        )
    try:
        minutes = int(message.command[1])
        if minutes <= 0:
            raise ValueError
    except ValueError:
        return await message.reply("❌ Valid number do. Example: `/schedule_remove 30`")

    if chat_id in active_tasks:
        active_tasks[chat_id].cancel()
        active_tasks.pop(chat_id, None)
        del_schedule(chat_id)

    run_at = datetime.utcnow() + timedelta(minutes=minutes)
    req_by = message.from_user.id if message.from_user else 0
    add_schedule(chat_id, run_at, req_by)

    loop = asyncio.get_event_loop()
    task = loop.create_task(scheduled_remove_task(client, chat_id, minutes * 60, req_by))
    active_tasks[chat_id] = task

    if minutes < 60:
        ts = f"{minutes} minute{'s' if minutes!=1 else ''}"
    elif minutes < 1440:
        h, m = divmod(minutes, 60)
        ts = f"{h}h" + (f" {m}m" if m else "")
    else:
        ts = f"{minutes//1440} day{'s' if minutes//1440!=1 else ''}"

    await message.reply(
        f"⏰ **Auto Remove Scheduled!**\n\n"
        f"🕐 Execute in: **{ts}**\n"
        f"📅 At (UTC): `{run_at.strftime('%Y-%m-%d %H:%M:%S')}`\n"
        f"🛡️ Admins safe rahenge.\n\nCancel: `/cancel_remove`"
    )
    await log_event(client,
        f"⏰ **/schedule_remove {minutes}m** by {_who(message.from_user)}\n"
        f"📍 Chat: {message.chat.title or chat_id} (`{chat_id}`)\n"
        f"📅 Runs at (UTC): `{run_at.strftime('%Y-%m-%d %H:%M:%S')}`")

@app.on_message(filters.command("cancel_remove") & (filters.group | filters.channel))
async def cancel_remove_cmd(client, message):
    if not await is_authorized(client, message.chat.id, sender_id(message)):
        return await deny(message)
    chat_id = message.chat.id
    if chat_id not in active_tasks and not get_schedule(chat_id):
        return await message.reply("ℹ️ Koi scheduled remove nahi mila.")
    if chat_id in active_tasks:
        active_tasks[chat_id].cancel()
        active_tasks.pop(chat_id, None)
    del_schedule(chat_id)
    await message.reply("✅ **Scheduled remove cancel ho gaya!**")
    await log_event(client,
        f"🚫 **/cancel_remove** by {_who(message.from_user)}\n"
        f"📍 Chat: {message.chat.title or chat_id} (`{chat_id}`)")

@app.on_message(filters.command("check_schedule") & (filters.group | filters.channel))
async def check_schedule_cmd(client, message):
    row = get_schedule(message.chat.id)
    if not row:
        return await message.reply("ℹ️ Koi scheduled remove set nahi hai.")
    run_at    = datetime.fromisoformat(row[0])
    remaining = run_at - datetime.utcnow()
    if remaining.total_seconds() <= 0:
        return await message.reply("⏳ Scheduled remove execute ho raha hai ya complete ho gaya.")
    total = int(remaining.total_seconds())
    h, r  = divmod(total, 3600)
    m, s  = divmod(r, 60)
    tl    = (f"{h}h " if h else "") + (f"{m}m " if m else "") + f"{s}s"
    await message.reply(
        f"⏰ **Scheduled Remove Status**\n\n"
        f"📅 Runs at (UTC): `{run_at.strftime('%Y-%m-%d %H:%M:%S')}`\n"
        f"⏳ Time remaining: **{tl.strip()}**\n\nCancel: `/cancel_remove`"
    )

# =========================
# 🚫 REMOVE ALL MEMBERS
# =========================
@app.on_message(filters.command(["remove_all", "banall"]) & (filters.group | filters.channel))
async def remove_all_handler(client, message):
    chat_id = message.chat.id
    if not await is_authorized(client, chat_id, sender_id(message)):
        return await deny(message)

    try:
        bot = await client.get_chat_member(chat_id, "me")
        if not bot.privileges or not bot.privileges.can_restrict_members:
            return await message.reply("🚨 Mujhe 'Ban Users' permission chahiye!")
    except Exception:
        return await message.reply("🚨 Main admin nahi hoon!")

    user_id = message.from_user.id if message.from_user else 0
    await message.reply(
        "⚠️ **CONFIRMATION** ⚠️\n\nSabhi members remove karne hain? Admins safe rahenge.",
        reply_markup=Markup([
            [Button("✅ Yes, Remove All", callback_data=f"ban_yes_{user_id}"),
             Button("❌ Cancel",          callback_data=f"ban_no_{user_id}")]
        ])
    )

@app.on_message(filters.command("unban_all") & (filters.group | filters.channel))
async def unban_all_handler(client, message):
    chat_id = message.chat.id
    if not await is_authorized(client, chat_id, sender_id(message)):
        return await deny(message)
    msg = await message.reply("🔓 **Unban shuru...**\nIs chat ke SAARE banned users unban honge.")
    ok, failed = await do_unban_all(client, chat_id, notify_msg=msg)
    text = f"✅ **Unban Complete!**\n🔓 Unbanned: **{ok}**"
    if failed:
        text += f"\n⚠️ Unban nahi hue: **{len(failed)}**"
    await _edit(msg, text)
    await log_event(client,
        f"🔓 **/unban_all** by {_who(message.from_user)}\n"
        f"📍 Chat: {message.chat.title or chat_id} (`{chat_id}`)\n"
        f"✅ Unbanned: **{ok}** | Failed: **{len(failed)}**")

@app.on_callback_query(filters.regex(r"^ban_(yes|no)_"))
async def ban_callback(client, callback: CallbackQuery):
    if not await is_authorized(client, callback.message.chat.id, callback.from_user.id):
        return await callback.answer("❌ Sirf premium admin hi ye kar sakta hai!", show_alert=True)
    parts     = callback.data.split("_")
    action    = parts[1]
    auth_user = int(parts[2])
    if auth_user != 0 and callback.from_user.id != auth_user:
        return await callback.answer("Yeh tumhare liye nahi hai!", show_alert=True)
    if action == "no":
        return await callback.message.edit("❌ Cancelled.")
    msg   = await callback.message.edit("🚀 **Processing...**\n🛡️ Admins safe hain.")
    res = await do_remove_all(client, callback.message.chat.id, notify_msg=msg)
    await _edit(msg, remove_report("✅ **Clean Complete!**", res))
    await log_event(client,
        f"🔥 **/remove_all** by {_who(callback.from_user)}\n"
        f"📍 Chat: {callback.message.chat.title or callback.message.chat.id} (`{callback.message.chat.id}`)\n"
        f"🗑 Removed: **{res['removed']}** | Left: **{res['left']}**")

# =========================
# 🗑️ AUTO-DELETE MESSAGE LISTENER
# =========================
@app.on_message(filters.group | filters.channel, group=10)
async def auto_delete_listener(client, message):
    chat_id = message.chat.id
    row = get_autodelete(chat_id)
    if not row:
        return
    delay, enabled = row
    if not enabled:
        return

    async def delete_after(msg, secs):
        await asyncio.sleep(secs)
        try:
            await msg.delete()
        except Exception:
            pass

    asyncio.get_event_loop().create_task(delete_after(message, delay))

# =========================
# 🚀 RUN BOT
# =========================
async def main():
    await app.start()
    print("✅ Bot Started!")
    loop = asyncio.get_event_loop()
    restore_schedules(app, loop)
    await asyncio.Event().wait()

if __name__ == "__main__":
    print("Bot Starting...")
    loop = asyncio.get_event_loop()
    loop.run_until_complete(main())
