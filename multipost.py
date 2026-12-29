"""
multipost.py  -  post once, it goes to ALL of YOUR channels; reply /delete and it disappears from all of them.

Put this file next to main.py (same folder). main.py calls
    multipost.setup(app, OWNER_ID, get_db, is_premium_user, log_event, API_ID, API_HASH)

Har user (owner + har premium user) ka apna ALAG channel list, apna ALAG pause state, aur apni ALAG
posts list hoti hai — ek user ke channels/posts dusre user ko nahi dikhte aur na hi unse clash karte hain.
Use kar sakta hai: OWNER_ID, ya koi bhi user jiske liye is_premium_user(user_id) True ho.
Sirf private chat mein (bot ko DM karke).

How it works
  1. /addchannel <channel id or @username>   apni list mein channel jodo (bot/apna account us channel mein admin ho)
  2. Bot ko posts bhejo: text, photo, video, file, poll ... ya album. Har post sirf TUMHARE channels mein copy hoti hai
     (koi "Forwarded from" nahi). Bot "posted in N channels" bolta hai.
  3. Post hatani ho to us post ko reply karke  /delete  bhejo (sirf tumhare channels se hategi)

  Optional — /setsession <session string>: isse tumhara apna Telegram (premium) account jud jata hai,
  aur posting bot ki jagah TUMHARE account se hoti hai — isliye premium (custom) emoji channels mein
  bhi sahi dikhte hain (Telegram bots ko channels mein premium emoji bhejne nahi deta, normal
  accounts ko deta hai). ⚠️ Session string tumhare account ka poora access deta hai — bohot sensitive
  cheez hai, kabhi kisi aur ko mat do. Session jodne ke baad us account ko bhi har channel mein admin
  banana padega (post + delete right).

Commands (owner ya premium, private chat)
  /addchannel <id|@username>   /delchannel <id>   /channels
  /setsession <string>   /delsession   apna premium account jodo/hatao
  /pause   /resume             apni posting band / chalu
  /delete                      reply karke apni post delete karo
  /mhelp                       ye help
"""
import asyncio
import html
import logging
import os
import re
import time
import uuid

from pyrogram import Client, enums, filters
from pyrogram.errors import FloodWait
from pyrogram.types import (InputMediaPhoto, InputMediaVideo, InputMediaDocument, InputMediaAudio,
                            InlineKeyboardMarkup, InlineKeyboardButton)

log = logging.getLogger("multipost")

_cfg = {}
_queue = None
_worker = None
_albums = {}          # (user_id, media_group_id) -> {"msgs": [...], "task": task}
_user_clients = {}    # user_id -> started Client (their own account) or None (no session set)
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
    "• <code>/addchannel</code> (bina kuch likhe) — ek button milega, dabao, apna channel chuno — "
    "bot <b>khud admin ban jayega aur list mein add ho jayega</b>, kuch type karne ki zaroorat nahi\n"
    "• ya manually: <code>/addchannel &lt;id ya @username&gt;</code>\n"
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
    "mein nahi. Aur ye sab commands <b>sirf premium users aur owner</b> ke liye hain.\n\n"

    "<b>5️⃣ (Optional) Apne premium account se post karo</b>\n"
    "• <code>/setsession &lt;session string&gt;</code> — tumhara apna Telegram account jod do, taaki "
    "posting <b>bot ki jagah tumhare account se</b> ho. Isse <b>premium (custom) emoji channels mein "
    "bhi sahi dikhte hain</b> — Telegram ye bots ko channels mein nahi deta, normal accounts ko deta hai.\n"
    "• <code>/delsession</code> — wapas bot account se posting shuru karo\n"
    "⚠️ Session string tumhare account ka <b>poora access</b> deta hai (login jaisa) — bohot sensitive "
    "cheez hai, <u>kisi aur ko kabhi mat do</u>. Session jodne ke baad us account ko bhi <b>har channel "
    "mein admin</b> banana hoga (post + delete right)."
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


def _get_session(user_id):
    doc = _db()["mp_sessions"].find_one({"_id": user_id})
    return doc["session"] if doc else None


def _set_session(user_id, session, name):
    _db()["mp_sessions"].update_one({"_id": user_id},
                                    {"$set": {"session": session, "name": name, "added": time.time()}},
                                    upsert=True)


def _del_session(user_id):
    return _db()["mp_sessions"].delete_one({"_id": user_id}).deleted_count > 0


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


# ------------------------------------------------------------------ per-user "post as my own account" client
async def _get_user_client(user_id):
    """Agar is user ne /setsession se apna account jodа hai, uska already-started Client do (cached)
    taaki posting bot ki jagah USI ke apne account se ho. Session na ho to None."""
    if user_id in _user_clients:
        return _user_clients[user_id]
    session = await _run(_get_session, user_id)
    if not session:
        _user_clients[user_id] = None
        return None
    c = Client(f"mp_user_{user_id}", api_id=_cfg["api_id"], api_hash=_cfg["api_hash"],
              session_string=session, in_memory=True)
    try:
        await c.start()
    except Exception:
        log.error(f"userbot session start failed for user {user_id}", exc_info=True)
        _user_clients[user_id] = None
        return None
    _user_clients[user_id] = c
    return c


# ------------------------------------------------------------------ copying
async def _with_flood(call, *args, **kw):
    for _ in range(4):
        try:
            return await call(*args, **kw)
        except FloodWait as e:
            await asyncio.sleep(e.value + 1)
    return await call(*args, **kw)


async def _send_with_effect(msg, chat_id, effect_id, reply_to):
    """msg.copy() can't carry a premium message-effect (the floating animation, e.g. 🎉🔥❤️),
    so when one is present we rebuild the post with the matching send_* call instead, which does
    accept message_effect_id. Falls back to a plain copy for content types with no effect-aware
    send method (there are very few, e.g. video notes)."""
    c, kw = msg._client, dict(message_effect_id=effect_id, reply_to_message_id=reply_to)
    if msg.text:
        return await c.send_message(chat_id, msg.text.html, parse_mode=enums.ParseMode.HTML, **kw)
    if msg.sticker:
        return await c.send_sticker(chat_id, msg.sticker.file_id, **kw)
    if msg.photo:
        return await c.send_photo(chat_id, msg.photo.file_id, caption=msg.caption.html if msg.caption else None,
                                  parse_mode=enums.ParseMode.HTML, has_spoiler=msg.has_media_spoiler, **kw)
    if msg.video:
        return await c.send_video(chat_id, msg.video.file_id, caption=msg.caption.html if msg.caption else None,
                                  parse_mode=enums.ParseMode.HTML, has_spoiler=msg.has_media_spoiler, **kw)
    if msg.animation:
        return await c.send_animation(chat_id, msg.animation.file_id,
                                      caption=msg.caption.html if msg.caption else None,
                                      parse_mode=enums.ParseMode.HTML, **kw)
    if msg.document:
        return await c.send_document(chat_id, msg.document.file_id,
                                     caption=msg.caption.html if msg.caption else None,
                                     parse_mode=enums.ParseMode.HTML, **kw)
    if msg.voice:
        return await c.send_voice(chat_id, msg.voice.file_id, caption=msg.caption.html if msg.caption else None,
                                  parse_mode=enums.ParseMode.HTML, **kw)
    if msg.audio:
        return await c.send_audio(chat_id, msg.audio.file_id, caption=msg.caption.html if msg.caption else None,
                                  parse_mode=enums.ParseMode.HTML, **kw)
    if msg.poll:
        return await c.send_poll(chat_id, msg.poll.question, [o.text for o in msg.poll.options], **kw)
    if msg.dice:
        return await c.send_dice(chat_id, emoji=msg.dice.emoji, **kw)
    # no effect-aware method for this type (e.g. video note) — effect is lost, but reply still works
    return await msg.copy(chat_id, reply_to_message_id=reply_to)


async def _copy_one(msg, chat_id, reply_to=None):
    """Copy one message. Returns the list of new message ids. reply_to, if given, is the id of
    this same user's corresponding post already sitting in chat_id, so the quote/reply is
    rebuilt there too instead of landing as a disconnected standalone post."""
    effect = getattr(msg, "effect_id", None)
    try:
        if effect:
            sent = await _with_flood(_send_with_effect, msg, chat_id, effect, reply_to)
        else:
            sent = await _with_flood(msg.copy, chat_id, reply_to_message_id=reply_to)
    except UnicodeDecodeError:
        # broken formatting inside the message (entity cuts an emoji): send it again without formatting
        if msg.text:
            sent = await _with_flood(msg._client.send_message, chat_id, str(msg.text), parse_mode=PLAIN,
                                     reply_to_message_id=reply_to)
        else:
            sent = await _with_flood(msg.copy, chat_id, caption=html.escape(str(msg.caption or "")),
                                     reply_to_message_id=reply_to)
    return [sent.id]


async def _copy_album(msgs, chat_id, reply_to=None):
    """Copy an album as an album. Falls back to one by one if Telegram/the text refuses."""
    first = msgs[0]
    effect = getattr(first, "effect_id", None)
    try:
        sent = await _with_flood(first._client.copy_media_group, chat_id, first.chat.id, first.id,
                                 reply_to_message_id=reply_to, message_effect_id=effect)
        return [m.id for m in sent]
    except UnicodeDecodeError:
        ids = []
        for i, m in enumerate(msgs):
            ids += await _copy_one(m, chat_id, reply_to=reply_to if i == 0 else None)
        return ids


_MEDIA_KINDS = ("photo", "video", "animation", "document", "voice", "audio")


async def _relay_one(acting, msg, chat_id, reply_to, via_bot, cache):
    """Post msg's content into chat_id using `acting`. Jab tak bot hi post kar raha hai (via_bot=True)
    purana fast .copy()/effect path hi chalta hai. Jab user ke apne account se post ho raha hai, file_id
    dusre account mein chalta nahi — isliye PEHLI baar download+upload karte hain, aur jo naya file_id
    milta hai wahi `cache` mein store karke baaki saare channels ke liye reuse karte hain (fast, bina
    dobara download kiye) — download sirf ek baar hota hai, N channels ke liye N baar nahi."""
    if via_bot:
        return await _copy_one(msg, chat_id, reply_to=reply_to)
    effect = getattr(msg, "effect_id", None)
    kw = dict(reply_to_message_id=reply_to)
    if effect:
        kw["message_effect_id"] = effect
    cap = msg.caption.html if msg.caption else None
    if msg.text:
        sent = await acting.send_message(chat_id, msg.text.html, parse_mode=enums.ParseMode.HTML, **kw)
        return [sent.id]
    if msg.sticker:  # sticker-pack file_ids are shared, not account-bound — safe to reuse directly
        sent = await acting.send_sticker(chat_id, msg.sticker.file_id, **kw)
        return [sent.id]
    if msg.poll:
        sent = await acting.send_poll(chat_id, msg.poll.question, [o.text for o in msg.poll.options], **kw)
        return [sent.id]

    kind = next((k for k in _MEDIA_KINDS if getattr(msg, k, None)), None)
    if kind is None:
        raise ValueError(f"is tarah ka content apne account se post nahi ho sakta: {msg}")
    sender = getattr(acting, f"send_{kind}")
    extra = {"has_spoiler": msg.has_media_spoiler} if kind in ("photo", "video") else {}

    if "file_id" in cache:
        sent = await sender(chat_id, cache["file_id"], caption=cap, parse_mode=enums.ParseMode.HTML, **extra, **kw)
    else:
        path = await msg.download(file_name=f"/tmp/mp_{msg.chat.id}_{msg.id}_{uuid.uuid4().hex}")
        try:
            sent = await sender(chat_id, path, caption=cap, parse_mode=enums.ParseMode.HTML, **extra, **kw)
        finally:
            try:
                os.remove(path)
            except Exception:
                pass
        cache["file_id"] = getattr(sent, kind).file_id   # agle channels ke liye yaad rakho, dobara download na ho
    return [sent.id]


async def _relay_album(acting, msgs, chat_id, reply_to, via_bot, cache):
    if via_bot:
        return await _copy_album(msgs, chat_id, reply_to=reply_to)
    cls = {"photo": InputMediaPhoto, "video": InputMediaVideo,
           "document": InputMediaDocument, "audio": InputMediaAudio}

    if "file_ids" in cache:
        media = [cls[kind](fid, caption=(msgs[i].caption.html if (i == 0 and msgs[i].caption) else None),
                           parse_mode=enums.ParseMode.HTML)
                for i, (kind, fid) in enumerate(cache["file_ids"])]
        sent = await acting.send_media_group(chat_id, media, reply_to_message_id=reply_to)
        return [s.id for s in sent]

    # pehli baar: download + upload, aur har item ka naya file_id yaad rakho taaki agle channels fast hon
    kinds, paths, media = [], [], []
    try:
        for i, m in enumerate(msgs):
            kind = next((k for k in cls if getattr(m, k, None)), None)
            if not kind:
                continue
            path = await m.download(file_name=f"/tmp/mp_{m.chat.id}_{m.id}_{uuid.uuid4().hex}")
            paths.append(path)
            kinds.append(kind)
            cap = m.caption.html if (i == 0 and m.caption) else None
            media.append(cls[kind](path, caption=cap, parse_mode=enums.ParseMode.HTML))
        sent = await acting.send_media_group(chat_id, media, reply_to_message_id=reply_to)
        cache["file_ids"] = [(k, getattr(s, k).file_id) for k, s in zip(kinds, sent)]
        return [s.id for s in sent]
    finally:
        for p in paths:
            try:
                os.remove(p)
            except Exception:
                pass


async def _process(client, item):
    kind, user_id, payload = item
    msgs = payload if kind == "album" else [payload]
    first = msgs[0]
    if await _run(_get_paused, user_id):
        return await first.reply("⏸ Tumhari posting band hai (/pause). /resume bhejo.", quote=True)
    channels = await _run(_list_channels, user_id)
    if not channels:
        return await first.reply("❌ Koi channel nahi hai. Pehle /addchannel <id> se channel jodo.", quote=True)
    acting = await _get_user_client(user_id)
    via_bot = acting is None
    if via_bot:
        acting = client
    # agar ye message kisi pehle multiposted message ka reply hai, to har channel mein bhi
    # usi channel wali copy ko reply karenge (taaki wahan bhi reply/quote structure bana rahe)
    reply_src_id = getattr(first, "reply_to_message_id", None)
    prev_post = await _run(_find_post, user_id, first.chat.id, reply_src_id) if reply_src_id else None
    note = await first.reply(f"⏳ {len(channels)} channels mein post ho rahi hai" +
                             ("" if via_bot else " (tumhare apne account se)") + "...", quote=True)
    copies, failed = {}, []
    cache = {}   # pehle channel ke upload ka file_id yahan yaad rehta hai, baaki channels fast ho jate hain
    for ch in channels:
        dest_reply = None
        if prev_post:
            prev_ids = prev_post["copies"].get(str(ch["chat_id"]))
            dest_reply = prev_ids[0] if prev_ids else None
        try:
            ids = await (_relay_album(acting, msgs, ch["chat_id"], dest_reply, via_bot, cache) if kind == "album"
                        else _relay_one(acting, first, ch["chat_id"], dest_reply, via_bot, cache))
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
        session = await _run(_get_session, user_id)
        if session:
            # apne account se post ho raha hai — deep-link button sirf BOT ko admin banata hai,
            # apne account ke liye aisa koi shortcut Telegram nahi deta, isliye manual hi rahega
            return await message.reply(
                "Tumne apna account jodа hai (/setsession), isliye <b>tumhare apne account</b> ko "
                "channel mein manually admin banao (post + delete right), phir:\n"
                "<code>/addchannel &lt;channel id ya @username&gt;</code>", parse_mode=enums.ParseMode.HTML)
        kb = InlineKeyboardMarkup([[InlineKeyboardButton(
            "➕ Channel Add Karo",
            url=f"https://t.me/{client.me.username}?startchannel&admin=post_messages+delete_messages")]])
        return await message.reply(
            "Niche button dabao, apna channel chuno — bot <b>khud admin ban jayega aur list mein "
            "add ho jayega</b>, kuch type karne ki zaroorat nahi.\n\n"
            "(Manually bhi kar sakte ho: <code>/addchannel &lt;id ya @username&gt;</code>)",
            parse_mode=enums.ParseMode.HTML, reply_markup=kb)
    ref = message.command[1]
    acting = await _get_user_client(user_id)
    via_bot = acting is None
    who = "Bot" if via_bot else "Tumhara account"
    if via_bot:
        acting = client
    try:
        chat = await acting.get_chat(int(ref) if re.fullmatch(r"-?\d+", ref) else ref)
    except Exception as e:
        return await message.reply(f"❌ Channel nahi mila ({type(e).__name__}). {who} ko pehle channel mein admin banao.")
    warn = ""
    try:
        me = await acting.get_chat_member(chat.id, "me")
        if me.status not in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER):
            return await message.reply(f"❌ {who} {chat.title} mein admin nahi hai. Pehle admin banao (post + delete right).")
        priv = getattr(me, "privileges", None)
        if priv is not None:
            if getattr(priv, "can_post_messages", True) is False:
                warn += f"\n⚠️ {who} ko 'Post messages' ka right nahi hai."
            if getattr(priv, "can_delete_messages", True) is False:
                warn += f"\n⚠️ {who} ko 'Delete messages' ka right nahi hai (/delete nahi chalega)."
    except Exception as e:
        return await message.reply(f"❌ {who} ka status nahi mila ({type(e).__name__}). {who} admin hai?")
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


_TG_MSG_LIMIT = 3800   # Telegram ki 4096 ki hard limit se neeche, HTML tags ke liye margin rakhte hue

async def list_channels(client, message):
    user_id = message.from_user.id
    channels = await _run(_list_channels, user_id)
    if not channels:
        return await message.reply("Tumhara koi channel nahi hai. /addchannel <id> se jodo.")
    lines = [f"{i}. {html.escape(str(c.get('title') or ''))} — <code>{c['chat_id']}</code>"
             for i, c in enumerate(channels, 1)]
    paused = await _run(_get_paused, user_id)
    footer = "\n\n⏸ Tumhari posting abhi PAUSE hai." if paused else ""

    # Bahut saare channels hon to ek hi message mein Telegram ki 4096-char limit cross ho jaati thi
    # (MESSAGE_TOO_LONG crash) — isliye zaroorat pade to kayi chhote messages mein baant ke bhejte hain.
    header = "<b>📢 Tumhare Channels</b>\n"
    chunks, cur = [], header
    for line in lines:
        if len(cur) + len(line) + 1 > _TG_MSG_LIMIT:
            chunks.append(cur)
            cur = ""
        cur += (line + "\n")
    chunks.append(cur + footer)
    for chunk in chunks:
        await message.reply(chunk, parse_mode=enums.ParseMode.HTML)
        await asyncio.sleep(0.3)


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
    acting = await _get_user_client(user_id) or client   # jisne post kiya thi, wahi delete kar sakta hai
    done, failed = 0, []
    for chat_id, ids in post["copies"].items():
        try:
            await _with_flood(acting.delete_messages, int(chat_id), ids)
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


async def set_session(client, message):
    user_id = message.from_user.id
    if len(message.command) < 2:
        return await message.reply(
            "Use: <code>/setsession &lt;session string&gt;</code>\n\n"
            "⚠️ <b>Session string tumhare Telegram account ka poora access deta hai</b> — login jaisa. "
            "Isse kabhi kisi aur ko mat do, sirf is bot ko bhejo. Ye isliye chahiye taaki posting "
            "<b>tumhare khud ke premium account se</b> ho (bot account se nahi) — tabhi premium "
            "(custom) emoji channels mein bhi sahi dikhenge.",
            parse_mode=enums.ParseMode.HTML)
    session = message.command[1].strip()
    try:
        await message.delete()  # account ka access-token chat history mein pade rehna risky hai
    except Exception:
        pass
    old = _user_clients.pop(user_id, None)
    if old:
        try:
            await old.stop()
        except Exception:
            pass
    test = Client(f"mp_user_{user_id}", api_id=_cfg["api_id"], api_hash=_cfg["api_hash"],
                 session_string=session, in_memory=True)
    try:
        await test.start()
        me = await test.get_me()
    except Exception as e:
        return await message.reply(f"❌ Ye session string valid nahi hai ({type(e).__name__}). Dobara generate karke bhejo.")
    await _run(_set_session, user_id, session, me.first_name)
    _user_clients[user_id] = test
    await message.reply(
        f"✅ Session jud gaya — ab posting <b>{html.escape(me.first_name)}</b> ke account se hogi.\n"
        f"⚠️ Ab is account ko bhi har channel mein admin banana hoga (post + delete right), warna "
        f"<code>/addchannel</code> fail hoga.",
        parse_mode=enums.ParseMode.HTML)
    await _log(client, message.from_user, f"🔑 **Multipost /setsession** jodi gayi — account: {me.first_name}")


async def del_session(client, message):
    user_id = message.from_user.id
    old = _user_clients.pop(user_id, None)
    if old:
        try:
            await old.stop()
        except Exception:
            pass
    ok = await _run(_del_session, user_id)
    await message.reply("✅ Session hata diya — ab posting wapas bot account se hogi."
                        if ok else "⚠️ Tumhara koi session jod hi hi nahi hai.")
    if ok:
        await _log(client, message.from_user, "🔑 **Multipost /delsession** — apna account hata diya")


# ------------------------------------------------------------------ hook-up
def setup(app, owner_id, get_db, is_premium_user=None, log_event=None, api_id=None, api_hash=None):
    """is_premium_user: callable(user_id) -> bool. Owner is always allowed; anyone this returns
    True for (a premium user) gets their own independent channel list too. If omitted, only the
    owner can use multipost (old behaviour).
    log_event: optional async callable(client, text) -> sends text to the shared log channel.
    api_id/api_hash: same Telegram API credentials as main.py, needed only if users use /setsession."""
    _cfg["get_db"] = get_db
    _cfg["log_event"] = log_event
    _cfg["api_id"] = api_id
    _cfg["api_hash"] = api_hash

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

    async def on_bot_promoted(client, update):
        """Jab koi bot ko kisi channel mein admin banata hai (button se ya manually), channel
        automatically usi insaan ki multipost list mein jud jata hai — koi extra confirm ki zaroorat nahi."""
        new = update.new_chat_member
        if not new or not client.me or new.user.id != client.me.id:
            return
        old = update.old_chat_member
        was_admin = bool(old) and old.status in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER)
        now_admin = new.status in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER)
        if was_admin or not now_admin or update.chat.type != enums.ChatType.CHANNEL:
            return
        actor = update.from_user
        if not actor or not (actor.id == owner_id or (is_premium_user and is_premium_user(actor.id))):
            return   # random channel mein admin bana diya gaya ho to kisi aur ki list mein na judon
        await _run(_add_channel, actor.id, update.chat.id, update.chat.title)
        total = len(await _run(_list_channels, actor.id))
        try:
            await client.send_message(actor.id,
                f"✅ <b>{html.escape(update.chat.title)}</b> admin bana diya gaya aur tumhari multipost "
                f"list mein jud gaya! Tumhare kul channels: {total}", parse_mode=enums.ParseMode.HTML)
        except Exception:
            pass
        await _log(client, actor, f"➕ **Multipost auto-add** (admin button): {update.chat.title} (`{update.chat.id}`)")

    app.on_chat_member_updated()(on_bot_promoted)
    app.on_message(authorized & filters.command(["addchannel", "addch"]))(add_channel)
    app.on_message(authorized & filters.command(["delchannel", "delch"]))(del_channel)
    app.on_message(authorized & filters.command(["channels", "chlist"]))(list_channels)
    app.on_message(authorized & filters.command("pause"))(pause)
    app.on_message(authorized & filters.command("resume"))(resume)
    app.on_message(authorized & filters.command("delete"))(delete_post)
    app.on_message(authorized & filters.command("setsession"))(set_session)
    app.on_message(authorized & filters.command("delsession"))(del_session)
    app.on_message(authorized & filters.command(["mhelp", "multipost"]))(mhelp)
    app.on_message(authorized & not_command & has_content, group=1)(on_post)
    log.info("multipost ready (multi-user)")
