"""
multipost.py  -  post once, it goes to ALL your channels; reply /delete and it disappears from all of them.

Put this file next to main.py (same folder). main.py calls  multipost.setup(app, OWNER_ID, get_db).

Only the OWNER (OWNER_ID) can use it, only in the private chat with the bot.

How it works
  1. /addchannel <channel id or @username>   add a channel (the bot must be admin there: post + delete rights)
  2. Send posts to the bot: text, photo, video, file, poll ... or an album. Each one is COPIED to every
     channel (no "Forwarded from"). The bot answers "posted in N channels".
  3. To remove a post everywhere: reply to it (your message, or the bot's answer) with  /delete

Commands (owner, private chat)
  /addchannel <id|@username>   /delchannel <id>   /channels
  /pause   /resume             stop / start posting (messages you send while paused are NOT posted)
  /delete                      reply to a post to delete it from every channel
  /mhelp                       this help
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
_albums = {}          # media_group_id -> {"msgs": [...], "task": task}
ALBUM_WAIT = 1.5      # seconds to wait for the rest of an album
GAP = 0.3             # pause between channels (Telegram flood limits)
PLAIN = enums.ParseMode.DISABLED if hasattr(enums.ParseMode, "DISABLED") else None

HELP = (
    "<b>📨 Multi-Post (owner)</b>\n\n"
    "• <code>/addchannel &lt;id ya @username&gt;</code> — channel jodo (bot admin ho: post + delete right)\n"
    "• <code>/delchannel &lt;id&gt;</code> — channel hatao\n"
    "• <code>/channels</code> — channels ki list\n\n"
    "Bot ko post bhejo (text, photo, video, file, album) — wo <b>saare channels</b> mein copy ho jayegi.\n"
    "Delete karne ke liye us post ko <b>reply karke</b> <code>/delete</code> bhejo.\n\n"
    "• <code>/pause</code> — posting band, <code>/resume</code> — wapas chalu"
)


# ------------------------------------------------------------------ database (sync pymongo, run in a thread)
def _db():
    return _cfg["get_db"]()


async def _run(fn, *args):
    return await asyncio.to_thread(fn, *args)


def _list_channels():
    return list(_db()["mp_channels"].find({}, {"_id": 0}).sort("added", 1))


def _add_channel(chat_id, title):
    _db()["mp_channels"].update_one({"chat_id": chat_id}, {"$set": {"title": title}, "$setOnInsert": {"added": time.time()}},
                                    upsert=True)


def _del_channel(chat_id):
    return _db()["mp_channels"].delete_one({"chat_id": chat_id}).deleted_count > 0


def _get_paused():
    doc = _db()["mp_settings"].find_one({"_id": "main"}) or {}
    return bool(doc.get("paused"))


def _set_paused(value):
    _db()["mp_settings"].update_one({"_id": "main"}, {"$set": {"paused": bool(value)}}, upsert=True)


def _save_post(post_id, chat_id, orig_ids, confirm_id, copies):
    db = _db()
    db["mp_posts"].insert_one({"_id": post_id, "chat": chat_id, "orig": orig_ids, "confirm": confirm_id,
                               "copies": copies, "created": time.time()})
    for mid in list(orig_ids) + [confirm_id]:
        db["mp_index"].update_one({"_id": f"{chat_id}:{mid}"}, {"$set": {"post": post_id}}, upsert=True)


def _find_post(chat_id, message_id):
    db = _db()
    idx = db["mp_index"].find_one({"_id": f"{chat_id}:{message_id}"})
    return db["mp_posts"].find_one({"_id": idx["post"]}) if idx else None


def _drop_post(post):
    db = _db()
    for mid in list(post["orig"]) + [post["confirm"]]:
        db["mp_index"].delete_one({"_id": f"{post['chat']}:{mid}"})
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
    kind, payload = item
    msgs = payload if kind == "album" else [payload]
    first = msgs[0]
    if await _run(_get_paused):
        return await first.reply("⏸ Posting band hai (/pause). /resume bhejo.", quote=True)
    channels = await _run(_list_channels)
    if not channels:
        return await first.reply("❌ Koi channel nahi hai. Pehle /addchannel <id> se channel jodo.", quote=True)
    note = await first.reply(f"⏳ {len(channels)} channels mein post ho rahi hai...", quote=True)
    copies, failed = {}, []
    for ch in channels:
        try:
            ids = await (_copy_album(msgs, ch["chat_id"]) if kind == "album" else _copy_one(first, ch["chat_id"]))
            copies[str(ch["chat_id"])] = ids
        except Exception as e:
            log.warning(f"post to {ch['chat_id']} failed: {e}")
            failed.append((ch, e))
        await asyncio.sleep(GAP)
    text = f"✅ {len(copies)}/{len(channels)} channels mein post ho gayi."
    if copies:
        post_id = uuid.uuid4().hex
        await _run(_save_post, post_id, first.chat.id, [m.id for m in msgs], note.id, copies)
        text += "\n🗑 Delete karne ke liye is post ko reply karke /delete bhejo."
    for ch, e in failed:
        text += f"\n❌ {ch.get('title') or ch['chat_id']}: {type(e).__name__}"
    await note.edit(text, parse_mode=PLAIN)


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


async def _album_ready(client, gid):
    await asyncio.sleep(ALBUM_WAIT)
    entry = _albums.pop(gid, None)
    if entry:
        msgs = sorted(entry["msgs"], key=lambda m: m.id)
        _ensure_worker(client)
        await _queue.put(("album", msgs))


# ------------------------------------------------------------------ handlers
async def on_post(client, message):
    """Every non-command message of the owner is a post."""
    _ensure_worker(client)
    gid = message.media_group_id
    if gid:
        entry = _albums.setdefault(gid, {"msgs": [], "task": None})
        entry["msgs"].append(message)
        if entry["task"]:
            entry["task"].cancel()
        entry["task"] = asyncio.get_running_loop().create_task(_album_ready(client, gid))
        return
    await _queue.put(("single", message))


async def add_channel(client, message):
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
    await _run(_add_channel, chat.id, chat.title)
    total = len(await _run(_list_channels))
    await message.reply(f"✅ {chat.title} jud gaya (<code>{chat.id}</code>). Kul channels: {total}{warn}",
                        parse_mode=enums.ParseMode.HTML)


async def del_channel(client, message):
    if len(message.command) < 2 or not re.fullmatch(r"-?\d+", message.command[1]):
        return await message.reply("Use: /delchannel <channel id>   (list: /channels)")
    ok = await _run(_del_channel, int(message.command[1]))
    await message.reply("✅ Hata diya." if ok else "❌ Ye ID list mein nahi hai.")


async def list_channels(client, message):
    channels = await _run(_list_channels)
    if not channels:
        return await message.reply("Koi channel nahi hai. /addchannel <id> se jodo.")
    lines = [f"{i}. {html.escape(str(c.get('title') or ''))} — <code>{c['chat_id']}</code>"
             for i, c in enumerate(channels, 1)]
    paused = await _run(_get_paused)
    await message.reply("<b>📢 Channels</b>\n" + "\n".join(lines) + ("\n\n⏸ Posting abhi PAUSE hai." if paused else ""),
                        parse_mode=enums.ParseMode.HTML)


async def pause(client, message):
    await _run(_set_paused, True)
    await message.reply("⏸ Posting band. Ab jo bhejoge wo channels mein nahi jayega. /resume se chalu karo.")


async def resume(client, message):
    await _run(_set_paused, False)
    await message.reply("▶️ Posting chalu. Ab jo bhejoge wo saare channels mein jayega.")


async def delete_post(client, message):
    target = message.reply_to_message
    if not target:
        return await message.reply("Jis post ko hatana hai use <b>reply karke</b> /delete bhejo.",
                                   parse_mode=enums.ParseMode.HTML)
    post = await _run(_find_post, message.chat.id, target.id)
    if not post:
        return await message.reply("❌ Ye post meri list mein nahi hai (ya pehle hi delete ho chuki).")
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


async def mhelp(client, message):
    await message.reply(HELP, parse_mode=enums.ParseMode.HTML)


# ------------------------------------------------------------------ hook-up
def setup(app, owner_id, get_db):
    _cfg["get_db"] = get_db
    owner = filters.user(owner_id) & filters.private
    not_command = filters.create(lambda _, __, m: not ((m.text or m.caption or "").startswith("/")))
    has_content = filters.create(lambda _, __, m: bool(m.text or m.media))
    app.on_message(owner & filters.command(["addchannel", "addch"]))(add_channel)
    app.on_message(owner & filters.command(["delchannel", "delch"]))(del_channel)
    app.on_message(owner & filters.command(["channels", "chlist"]))(list_channels)
    app.on_message(owner & filters.command("pause"))(pause)
    app.on_message(owner & filters.command("resume"))(resume)
    app.on_message(owner & filters.command("delete"))(delete_post)
    app.on_message(owner & filters.command(["mhelp", "multipost"]))(mhelp)
    app.on_message(owner & not_command & has_content, group=1)(on_post)
    log.info("multipost ready")
