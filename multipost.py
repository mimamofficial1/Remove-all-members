"""
multipost.py  -  post once, it goes to ALL of YOUR channels; reply /delete and it disappears from all of them.

Put this file next to main.py (same folder). main.py calls
    multipost.setup(app, OWNER_ID, get_db, is_premium_user)

Har user (owner + har premium user) ka apna ALAG channel list, apna ALAG pause state, aur apni ALAG
posts list hoti hai — ek user ke channels/posts dusre user ko nahi dikhte aur na hi unse clash karte hain.
Use kar sakta hai: OWNER_ID, ya koi bhi user jiske liye is_premium_user(user_id) True ho.
Sirf private chat mein (bot ko DM karke).

How it works
  1. /addchannel <channel id or @username>   apni list mein channel jodo (bot us channel mein admin ho: post + delete rights)
  2. Bot ko posts bhejo: text, photo, video, file, poll ... ya album. Har post sirf TUMHARE channels mein copy hoti hai
     (koi "Forwarded from" nahi). Bot "posted in N channels" bolta hai.
  3. Post hatani ho to us post ko reply karke  /delete  bhejo (sirf tumhare channels se hategi)

Commands (owner ya premium, private chat)
  /addchannel <id|@username>   /delchannel <id>   /channels
  /pause   /resume             apni posting band / chalu
  /delete                      reply karke apni post delete karo
  /mhelp                       ye help
"""
import asyncio
import html
import logging
import re
import time
import uuid

from pyrogram import enums, filters
from pyrogram.errors import FloodWait

log = logging.getLogger("multipost")

_cfg = {}
_queue = None
_worker = None
_albums = {}          # (user_id, media_group_id) -> {"msgs": [...], "task": task}
ALBUM_WAIT = 1.5       # seconds to wait for the rest of an album
GAP = 0.3              # pause between channels (Telegram flood limits)
PLAIN = enums.ParseMode.DISABLED if hasattr(enums.ParseMode, "DISABLED") else None

HELP = (
    "<b>📨 Multi-Post — ek post, saare channels mein</b>\n\n"
    "Ye feature tumhe apne <b>saare channels ek saath manage</b> karne deta hai. Jo bhi tum bot ko "
    "DM mein bhejoge, wo turant <b>tumhare jode hue har channel</b> mein copy ho jayega — alag-alag "
    "jaake post karne ki zaroorat nahi. Ye sirf <b>tumhara apna</b> set up hai: tumhare channels, "
    "tumhari posts, tumhara pause/resume — kisi aur premium user ke channels se koi lena-dena nahi.\n\n"

    "<b>1️⃣ Pehle apne channels jodo</b>\n"
    "• <code>/addchannel &lt;id ya @username&gt;</code>\n"
    "   ↳ Channel ka ID ya public username do. <b>Zaroori:</b> us channel mein bot ko pehle khud "
    "<u>admin</u> banao, aur usko kam se kam ye 2 rights do:\n"
    "      – <i>Post messages</i> (taaki bot post kar sake)\n"
    "      – <i>Delete messages</i> (taaki baad mein /delete chal sake)\n"
    "   ↳ Bot check karega ki wo admin hai ya nahi, aur agar koi right missing hui to warning dega.\n"
    "• <code>/channels</code> — tumhare saare jode hue channels ki list (naam + ID ke saath) dekho\n"
    "• <code>/delchannel &lt;id&gt;</code> — kisi channel ko apni list se hatao (channel se bot ko remove karne ki zaroorat nahi, bas yahan se unlink ho jayega)\n\n"

    "<b>2️⃣ Ab post bhejo</b>\n"
    "Bot ko normal message ki tarah bhejo — <b>text, photo, video, document/file, voice, poll, "
    "ya pura album</b> (multiple photos/videos ek saath) — sab chalega. Bot usey copy karke "
    "<b>tumhare har channel mein ek saath</b> daal dega, bina \"Forwarded from\" tag ke (bilkul original post jaisa lagega). "
    "Kaam poora hone par bot batayega: <i>\"✅ X/Y channels mein post ho gayi\"</i>.\n\n"

    "<b>3️⃣ Post delete karni ho?</b>\n"
    "Jis post ko hatana hai, <b>usi ko reply karke</b> <code>/delete</code> bhejo. Bot wahi copy "
    "<b>sirf tumhare channels</b> se dhoondh kar delete karega — kisi aur ki post ya message ko "
    "haath nahi lagayega. (Is wajah se zaroori hai ki channel mein bot ke paas delete right ho.)\n\n"

    "<b>4️⃣ Posting ko control karo</b>\n"
    "• <code>/pause</code> — agar tum kuch samay ke liye apni posting rokna chahte ho (jo bhejoge "
    "wo kisi channel mein nahi jayega, jab tak tum resume na karo)\n"
    "• <code>/resume</code> — posting wapas chalu karo\n\n"

    "📌 <b>Yaad rakho:</b> Sab kuch sirf <u>private chat (bot ke DM)</u> mein kaam karta hai, group/channel "
    "mein nahi. Aur ye sab commands <b>sirf premium users aur owner</b> ke liye hain."
)


# ------------------------------------------------------------------ database (sync pymongo, run in a thread)
def _db():
    return _cfg["get_db"]()


async def _run(fn, *args):
    return await asyncio.to_thread(fn, *args)


def _who(user):
    if not user:
        return "unknown"
    name = user.first_name or ""
    uname = f"@{user.username}" if user.username else ""
    return f"{name} {uname} (`{user.id}`)".strip()


async def _log(client, user, text):
    """Report a multipost action to the shared log channel, if main.py gave us one."""
    log_event = _cfg.get("log_event")
    if not log_event:
        return
    try:
        await log_event(client, f"{text}\n👤 {_who(user)}")
    except Exception:
        pass


def _list_channels(user_id):
    return list(_db()["mp_channels"].find({"user_id": user_id}, {"_id": 0}).sort("added", 1))


def _add_channel(user_id, chat_id, title):
    _db()["mp_channels"].update_one(
        {"user_id": user_id, "chat_id": chat_id},
        {"$set": {"title": title}, "$setOnInsert": {"added": time.time()}},
        upsert=True,
    )


def _del_channel(user_id, chat_id):
    return _db()["mp_channels"].delete_one({"user_id": user_id, "chat_id": chat_id}).deleted_count > 0


def _get_paused(user_id):
    doc = _db()["mp_settings"].find_one({"_id": user_id}) or {}
    return bool(doc.get("paused"))


def _set_paused(user_id, value):
    _db()["mp_settings"].update_one({"_id": user_id}, {"$set": {"paused": bool(value)}}, upsert=True)


def _save_post(post_id, user_id, chat_id, orig_ids, confirm_id, copies):
    db = _db()
    db["mp_posts"].insert_one({"_id": post_id, "user_id": user_id, "chat": chat_id, "orig": orig_ids,
                               "confirm": confirm_id, "copies": copies, "created": time.time()})
    for mid in list(orig_ids) + [confirm_id]:
        db["mp_index"].update_one({"_id": f"{user_id}:{chat_id}:{mid}"}, {"$set": {"post": post_id}}, upsert=True)


def _find_post(user_id, chat_id, message_id):
    db = _db()
    idx = db["mp_index"].find_one({"_id": f"{user_id}:{chat_id}:{message_id}"})
    return db["mp_posts"].find_one({"_id": idx["post"]}) if idx else None


def _drop_post(post):
    db = _db()
    for mid in list(post["orig"]) + [post["confirm"]]:
        db["mp_index"].delete_one({"_id": f"{post['user_id']}:{post['chat']}:{mid}"})
    db["mp_posts"].delete_one({"_id": post["_id"]})


# ------------------------------------------------------------------ copying
async def _with_flood(call, *args, **kw):
    for _ in range(4):
        try:
            return await call(*args, **kw)
        except FloodWait as e:
            await asyncio.sleep(e.value + 1)
    return await call(*args, **kw)


async def _copy_one(msg, chat_id):
    """Copy one message. Returns the list of new message ids."""
    try:
        sent = await _with_flood(msg.copy, chat_id)
    except UnicodeDecodeError:
        # broken formatting inside the message (entity cuts an emoji): send it again without formatting
        if msg.text:
            sent = await _with_flood(msg._client.send_message, chat_id, str(msg.text), parse_mode=PLAIN)
        else:
            sent = await _with_flood(msg.copy, chat_id, caption=html.escape(str(msg.caption or "")))
    return [sent.id]


async def _copy_album(msgs, chat_id):
    """Copy an album as an album. Falls back to one by one if Telegram/the text refuses."""
    first = msgs[0]
    try:
        sent = await _with_flood(first._client.copy_media_group, chat_id, first.chat.id, first.id)
        return [m.id for m in sent]
    except UnicodeDecodeError:
        ids = []
        for m in msgs:
            ids += await _copy_one(m, chat_id)
        return ids


async def _process(client, item):
    kind, user_id, payload = item
    msgs = payload if kind == "album" else [payload]
    first = msgs[0]
    if await _run(_get_paused, user_id):
        return await first.reply("⏸ Tumhari posting band hai (/pause). /resume bhejo.", quote=True)
    channels = await _run(_list_channels, user_id)
    if not channels:
        return await first.reply("❌ Koi channel nahi hai. Pehle /addchannel <id> se channel jodo.", quote=True)
    note = await first.reply(f"⏳ {len(channels)} channels mein post ho rahi hai...", quote=True)
    copies, failed = {}, []
    for ch in channels:
        try:
            ids = await (_copy_album(msgs, ch["chat_id"]) if kind == "album" else _copy_one(first, ch["chat_id"]))
            copies[str(ch["chat_id"])] = ids
        except Exception as e:
            log.warning(f"post to {ch['chat_id']} failed for user {user_id}: {e}")
            failed.append((ch, e))
        await asyncio.sleep(GAP)
    text = f"✅ {len(copies)}/{len(channels)} channels mein post ho gayi."
    if copies:
        post_id = uuid.uuid4().hex
        await _run(_save_post, post_id, user_id, first.chat.id, [m.id for m in msgs], note.id, copies)
        text += "\n🗑 Delete karne ke liye is post ko reply karke /delete bhejo."
    for ch, e in failed:
        text += f"\n❌ {ch.get('title') or ch['chat_id']}: {type(e).__name__}"
    await note.edit(text, parse_mode=PLAIN)
    await _log(client, first.from_user,
               f"📨 **Multipost post bheja** — {len(copies)}/{len(channels)} channels mein" +
               (f" ({len(failed)} fail)" if failed else ""))


async def _worker_loop(client):
    while True:
        item = await _queue.get()
        try:
            await _process(client, item)
        except Exception:
            log.error("multipost job failed", exc_info=True)
        finally:
            _queue.task_done()


def _ensure_worker(client):
    global _queue, _worker
    if _queue is None:
        _queue = asyncio.Queue()
    if _worker is None or _worker.done():
        _worker = asyncio.get_running_loop().create_task(_worker_loop(client))


async def _album_ready(client, user_id, gid):
    await asyncio.sleep(ALBUM_WAIT)
    entry = _albums.pop((user_id, gid), None)
    if entry:
        msgs = sorted(entry["msgs"], key=lambda m: m.id)
        _ensure_worker(client)
        await _queue.put(("album", user_id, msgs))


# ------------------------------------------------------------------ handlers
async def on_post(client, message):
    """Every non-command message of an authorized user is a post, scoped to that user."""
    user_id = message.from_user.id
    _ensure_worker(client)
    gid = message.media_group_id
    if gid:
        key = (user_id, gid)
        entry = _albums.setdefault(key, {"msgs": [], "task": None})
        entry["msgs"].append(message)
        if entry["task"]:
            entry["task"].cancel()
        entry["task"] = asyncio.get_running_loop().create_task(_album_ready(client, user_id, gid))
        return
    await _queue.put(("single", user_id, message))


async def add_channel(client, message):
    user_id = message.from_user.id
    if len(message.command) < 2:
        return await message.reply("Use: /addchannel <channel id ya @username>")
    ref = message.command[1]
    try:
        chat = await client.get_chat(int(ref) if re.fullmatch(r"-?\d+", ref) else ref)
    except Exception as e:
        return await message.reply(f"❌ Channel nahi mila ({type(e).__name__}). Bot ko pehle channel mein admin banao.")
    warn = ""
    try:
        me = await client.get_chat_member(chat.id, "me")
        if me.status not in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER):
            return await message.reply(f"❌ Bot {chat.title} mein admin nahi hai. Pehle admin banao (post + delete right).")
        priv = getattr(me, "privileges", None)
        if priv is not None:
            if getattr(priv, "can_post_messages", True) is False:
                warn += "\n⚠️ Bot ko 'Post messages' ka right nahi hai."
            if getattr(priv, "can_delete_messages", True) is False:
                warn += "\n⚠️ Bot ko 'Delete messages' ka right nahi hai (/delete nahi chalega)."
    except Exception as e:
        return await message.reply(f"❌ Bot ka status nahi mila ({type(e).__name__}). Bot admin hai?")
    await _run(_add_channel, user_id, chat.id, chat.title)
    total = len(await _run(_list_channels, user_id))
    await message.reply(f"✅ {chat.title} jud gaya (<code>{chat.id}</code>). Tumhare kul channels: {total}{warn}",
                        parse_mode=enums.ParseMode.HTML)
    await _log(client, message.from_user,
               f"➕ **Multipost /addchannel**: {chat.title} (`{chat.id}`)")


async def del_channel(client, message):
    user_id = message.from_user.id
    if len(message.command) < 2 or not re.fullmatch(r"-?\d+", message.command[1]):
        return await message.reply("Use: /delchannel <channel id>   (list: /channels)")
    ok = await _run(_del_channel, user_id, int(message.command[1]))
    await message.reply("✅ Hata diya." if ok else "❌ Ye ID tumhari list mein nahi hai.")
    if ok:
        await _log(client, message.from_user, f"➖ **Multipost /delchannel**: `{message.command[1]}`")


async def list_channels(client, message):
    user_id = message.from_user.id
    channels = await _run(_list_channels, user_id)
    if not channels:
        return await message.reply("Tumhara koi channel nahi hai. /addchannel <id> se jodo.")
    lines = [f"{i}. {html.escape(str(c.get('title') or ''))} — <code>{c['chat_id']}</code>"
             for i, c in enumerate(channels, 1)]
    paused = await _run(_get_paused, user_id)
    await message.reply("<b>📢 Tumhare Channels</b>\n" + "\n".join(lines) + ("\n\n⏸ Tumhari posting abhi PAUSE hai." if paused else ""),
                        parse_mode=enums.ParseMode.HTML)


async def pause(client, message):
    user_id = message.from_user.id
    await _run(_set_paused, user_id, True)
    await message.reply("⏸ Tumhari posting band. Ab jo bhejoge wo tumhare channels mein nahi jayega. /resume se chalu karo.")


async def resume(client, message):
    user_id = message.from_user.id
    await _run(_set_paused, user_id, False)
    await message.reply("▶️ Tumhari posting chalu. Ab jo bhejoge wo tumhare saare channels mein jayega.")


async def delete_post(client, message):
    user_id = message.from_user.id
    target = message.reply_to_message
    if not target:
        return await message.reply("Jis post ko hatana hai use <b>reply karke</b> /delete bhejo.",
                                   parse_mode=enums.ParseMode.HTML)
    post = await _run(_find_post, user_id, message.chat.id, target.id)
    if not post:
        return await message.reply("❌ Ye post tumhari list mein nahi hai (ya pehle hi delete ho chuki).")
    done, failed = 0, []
    for chat_id, ids in post["copies"].items():
        try:
            await _with_flood(client.delete_messages, int(chat_id), ids)
            done += 1
        except Exception as e:
            failed.append((chat_id, type(e).__name__))
        await asyncio.sleep(GAP)
    if not failed:
        await _run(_drop_post, post)           # forget it only when everything is gone
    text = f"🗑 {done}/{len(post['copies'])} channels se delete ho gayi."
    for chat_id, err in failed:
        text += f"\n❌ {chat_id}: {err} (dobara /delete bhej sakte ho)"
    await message.reply(text, quote=True)
    try:
        await client.edit_message_text(post["chat"], post["confirm"], "🗑 " + text)
    except Exception:
        pass
    await _log(client, message.from_user, f"🗑 **Multipost /delete** — {done} channels se hataya")


async def mhelp(client, message):
    await message.reply(HELP, parse_mode=enums.ParseMode.HTML)


# ------------------------------------------------------------------ hook-up
def setup(app, owner_id, get_db, is_premium_user=None, log_event=None):
    """is_premium_user: callable(user_id) -> bool. Owner is always allowed; anyone this returns
    True for (a premium user) gets their own independent channel list too. If omitted, only the
    owner can use multipost (old behaviour).
    log_event: optional async callable(client, text) -> sends text to the shared log channel."""
    _cfg["get_db"] = get_db
    _cfg["log_event"] = log_event

    def _allowed(_, __, m):
        if not m.from_user:
            return False
        uid = m.from_user.id
        if uid == owner_id:
            return True
        return bool(is_premium_user and is_premium_user(uid))

    authorized = filters.create(_allowed) & filters.private
    not_command = filters.create(lambda _, __, m: not ((m.text or m.caption or "").startswith("/")))
    has_content = filters.create(lambda _, __, m: bool(m.text or m.media))

    app.on_message(authorized & filters.command(["addchannel", "addch"]))(add_channel)
    app.on_message(authorized & filters.command(["delchannel", "delch"]))(del_channel)
    app.on_message(authorized & filters.command(["channels", "chlist"]))(list_channels)
    app.on_message(authorized & filters.command("pause"))(pause)
    app.on_message(authorized & filters.command("resume"))(resume)
    app.on_message(authorized & filters.command("delete"))(delete_post)
    app.on_message(authorized & filters.command(["mhelp", "multipost"]))(mhelp)
    app.on_message(authorized & not_command & has_content, group=1)(on_post)
    log.info("multipost ready (multi-user)")
