"""
multipost.py  -  post once, it goes to ALL of YOUR channels; reply /delete and it disappears from all of them.

Put this file next to main.py (same folder). main.py calls
    multipost.setup(app, OWNER_ID, get_db, is_premium_user, log_event, API_ID, API_HASH)

Each user (the owner + every premium user) has their own SEPARATE channel list, pause state, and
post list — one user's channels/posts never show up for another user or clash with theirs.
Usable by: OWNER_ID, or anyone for whom is_premium_user(user_id) is True.
Only works in private chat (DM with the bot).

How it works
  1. /addchannel <channel id or @username>   add a channel to your list (the bot/your account must be admin there)
  2. Send the bot posts: text, photo, video, file, poll ... or an album. Each post is copied only into YOUR channels
     (no "Forwarded from" tag). The bot replies "posted in N channels".
  3. To remove a post, reply to it with /delete (removes it only from your channels)

  Optional — /setsession <session string>: links your own Telegram (premium) account, so posting
  happens from YOUR account instead of the bot — that way premium (custom) emoji show up correctly
  in channels too (Telegram doesn't let bots send premium emoji in channels, but normal accounts
  can). ⚠️ A session string gives full access to your account — very sensitive, never give it to
  anyone else. Once linked, that account also needs to be made admin in every channel (post +
  delete right).

Commands (owner or premium, private chat)
  /addchannel <id|@username>   /delchannel <id>   /channels
  /setsession <string>   /delsession   link/unlink your own premium account
  /pause   /resume             pause/resume your posting
  /delete                      reply to delete your post
  /mhelp                       this help
"""
import asyncio
import html
import logging
import os
import re
import time
import uuid

from pyrogram import Client, enums, filters
from pyrogram.errors import (FloodWait, SessionPasswordNeeded, PhoneCodeInvalid, PhoneCodeExpired,
                             PhoneNumberInvalid, PasswordHashInvalid, BadRequest)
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
    "<b>📨 Multi-Post — one post, all your channels</b>\n\n"
    "This feature lets you <b>manage all your channels at once</b>. Whatever you send the bot "
    "in DM gets instantly copied to <b>every channel you've added</b> — no need to post to each "
    "one separately. This is entirely <b>your own</b> setup: your channels, your posts, your "
    "pause/resume — completely separate from any other premium user's channels.\n\n"

    "<b>1️⃣ First, add your channels</b>\n"
    "• <code>/addchannel</code> (with nothing after it) — you'll get a button, tap it, pick your "
    "channel — the bot will <b>become admin and add itself to your list automatically</b>, "
    "nothing to type\n"
    "• or manually: <code>/addchannel &lt;id or @username&gt;</code>\n"
    "   ↳ Give the channel's ID or public username. <b>Required:</b> make the bot an "
    "<u>admin</u> in that channel first, with at least these 2 rights:\n"
    "      – <i>Post messages</i> (so the bot can post)\n"
    "      – <i>Delete messages</i> (so /delete works later)\n"
    "   ↳ The bot will check whether it's admin, and will warn you if any right is missing.\n"
    "• <code>/channels</code> — view the full list of channels you've added (with name + ID)\n"
    "• <code>/delchannel &lt;id&gt;</code> — remove a channel from your list (no need to remove the bot from the channel itself, it just gets unlinked here)\n\n"

    "<b>2️⃣ Now send a post</b>\n"
    "Send the bot a normal message — <b>text, photo, video, document/file, voice, poll, "
    "or a whole album</b> (multiple photos/videos together) — all of it works. The bot copies it "
    "into <b>every one of your channels at once</b>, with no \"Forwarded from\" tag (it looks just "
    "like the original post). When it's done, the bot will tell you: <i>\"✅ Posted in X/Y channels\"</i>.\n\n"

    "<b>3️⃣ Need to delete a post?</b>\n"
    "<b>Reply to that post</b> with <code>/delete</code>. The bot will find that exact copy "
    "<b>in your channels only</b> and delete it — it won't touch anyone else's post or message. "
    "(This is why the bot needs delete rights in the channel.)\n\n"

    "<b>4️⃣ Control your posting</b>\n"
    "• <code>/pause</code> — if you want to pause your posting for a while (whatever you send "
    "won't go to any channel until you resume)\n"
    "• <code>/resume</code> — turn posting back on\n\n"

    "📌 <b>Remember:</b> all of this only works in <u>private chat (the bot's DM)</u>, not in a "
    "group/channel. And all these commands are <b>only for premium users and the owner</b>.\n\n"

    "<b>5️⃣ (Optional) Post from your own premium account</b>\n"
    "• <code>/gensession</code> (or the ⚡ Generate Session Now button on <code>/setsession</code>) — "
    "easiest way: the bot asks for your phone number, then the OTP code, then your 2FA password "
    "if you have one, and builds the session automatically\n"
    "• or <code>/setsession &lt;session string&gt;</code> — if you already have one from elsewhere\n"
    "Either way, posting then happens <b>from your account instead of the bot</b>. This means "
    "<b>premium (custom) emoji show up correctly in channels</b> too — Telegram doesn't allow "
    "this for bots in channels, but it does for normal accounts.\n"
    "• <code>/delsession</code> — switch back to posting from the bot account\n"
    "⚠️ A session string gives <b>full access</b> to your account (like a login) — it's very "
    "sensitive, <u>never give it to anyone else</u>. Once linked, that account will also need to "
    "be made <b>admin in every channel</b> (post + delete right)."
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
        raise ValueError(f"this content type can't be posted from your own account: {msg}")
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
        return await first.reply("⏸ Your posting is paused (/pause). Send /resume.", quote=True)
    channels = await _run(_list_channels, user_id)
    if not channels:
        return await first.reply("❌ You have no channels. Add one first with /addchannel <id>.", quote=True)
    acting = await _get_user_client(user_id)
    via_bot = acting is None
    if via_bot:
        acting = client
    # agar ye message kisi pehle multiposted message ka reply hai, to har channel mein bhi
    # usi channel wali copy ko reply karenge (taaki wahan bhi reply/quote structure bana rahe)
    reply_src_id = getattr(first, "reply_to_message_id", None)
    prev_post = await _run(_find_post, user_id, first.chat.id, reply_src_id) if reply_src_id else None
    note = await first.reply(f"⏳ Posting to {len(channels)} channels" +
                             ("" if via_bot else " (from your own account)") + "...", quote=True)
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
    text = f"✅ Posted in {len(copies)}/{len(channels)} channels."
    if copies:
        post_id = uuid.uuid4().hex
        await _run(_save_post, post_id, user_id, first.chat.id, [m.id for m in msgs], note.id, copies)
        text += "\n🗑 To delete this post, reply to it with /delete."
    for ch, e in failed:
        text += f"\n❌ {ch.get('title') or ch['chat_id']}: {type(e).__name__}"
    await note.edit(text, parse_mode=PLAIN)
    await _log(client, first.from_user,
               f"📨 **Multipost sent** — {len(copies)}/{len(channels)} channels" +
               (f" ({len(failed)} failed)" if failed else ""))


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
            # posting via own account — the deep-link button only makes the BOT admin,
            # Telegram has no such shortcut for a personal account, so this stays manual
            return await message.reply(
                "You've linked your own account (/setsession), so make <b>your own account</b> "
                "an admin of the channel manually (post + delete right), then:\n"
                "<code>/addchannel &lt;channel id or @username&gt;</code>", parse_mode=enums.ParseMode.HTML)
        kb = InlineKeyboardMarkup([[InlineKeyboardButton(
            "➕ Add Channel",
            url=f"https://t.me/{client.me.username}?startchannel&admin=post_messages+delete_messages")]])
        return await message.reply(
            "Tap the button below, pick your channel — the bot will <b>become admin and add "
            "itself to your list automatically</b>, nothing to type.\n\n"
            "(You can also do it manually: <code>/addchannel &lt;id or @username&gt;</code>)",
            parse_mode=enums.ParseMode.HTML, reply_markup=kb)
    ref = message.command[1]
    acting = await _get_user_client(user_id)
    via_bot = acting is None
    who = "The bot" if via_bot else "Your account"
    if via_bot:
        acting = client
    try:
        chat = await acting.get_chat(int(ref) if re.fullmatch(r"-?\d+", ref) else ref)
    except Exception as e:
        return await message.reply(f"❌ Channel not found ({type(e).__name__}). Make {who.lower()} an admin of the channel first.")
    warn = ""
    try:
        me = await acting.get_chat_member(chat.id, "me")
        if me.status not in (enums.ChatMemberStatus.ADMINISTRATOR, enums.ChatMemberStatus.OWNER):
            return await message.reply(f"❌ {who} is not an admin of {chat.title}. Make it admin first (post + delete right).")
        priv = getattr(me, "privileges", None)
        if priv is not None:
            if getattr(priv, "can_post_messages", True) is False:
                warn += f"\n⚠️ {who} doesn't have the 'Post messages' right."
            if getattr(priv, "can_delete_messages", True) is False:
                warn += f"\n⚠️ {who} doesn't have the 'Delete messages' right (/delete won't work)."
    except Exception as e:
        return await message.reply(f"❌ Couldn't get {who.lower()}'s status ({type(e).__name__}). Is {who.lower()} an admin?")
    await _run(_add_channel, user_id, chat.id, chat.title)
    total = len(await _run(_list_channels, user_id))
    await message.reply(f"✅ {chat.title} added (<code>{chat.id}</code>). Your total channels: {total}{warn}",
                        parse_mode=enums.ParseMode.HTML)
    await _log(client, message.from_user,
               f"➕ **Multipost /addchannel**: {chat.title} (`{chat.id}`)")


async def del_channel(client, message):
    user_id = message.from_user.id
    if len(message.command) < 2 or not re.fullmatch(r"-?\d+", message.command[1]):
        return await message.reply("Use: /delchannel <channel id>   (list: /channels)")
    ok = await _run(_del_channel, user_id, int(message.command[1]))
    await message.reply("✅ Removed." if ok else "❌ This ID isn't in your list.")
    if ok:
        await _log(client, message.from_user, f"➖ **Multipost /delchannel**: `{message.command[1]}`")


_TG_MSG_LIMIT = 3800   # below Telegram's 4096 hard limit, leaving margin for HTML tags

async def list_channels(client, message):
    user_id = message.from_user.id
    channels = await _run(_list_channels, user_id)
    if not channels:
        return await message.reply("You have no channels. Add one with /addchannel <id>.")
    lines = [f"{i}. {html.escape(str(c.get('title') or ''))} — <code>{c['chat_id']}</code>"
             for i, c in enumerate(channels, 1)]
    paused = await _run(_get_paused, user_id)
    footer = "\n\n⏸ Your posting is currently PAUSED." if paused else ""

    # With a lot of channels, one single message used to cross Telegram's 4096-char limit
    # (a MESSAGE_TOO_LONG crash) — so we split into several smaller messages when needed.
    header = "<b>📢 Your Channels</b>\n"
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
    await message.reply("⏸ Your posting is paused. Whatever you send won't go to your channels. Use /resume to turn it back on.")


async def resume(client, message):
    user_id = message.from_user.id
    await _run(_set_paused, user_id, False)
    await message.reply("▶️ Your posting is on. Whatever you send will go to all your channels.")


async def delete_post(client, message):
    user_id = message.from_user.id
    target = message.reply_to_message
    if not target:
        return await message.reply("To delete a post, <b>reply to it</b> with /delete.",
                                   parse_mode=enums.ParseMode.HTML)
    post = await _run(_find_post, user_id, message.chat.id, target.id)
    if not post:
        return await message.reply("❌ This post isn't in your list (or was already deleted).")
    acting = await _get_user_client(user_id) or client   # the account that posted it can delete it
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
    text = f"🗑 Deleted from {done}/{len(post['copies'])} channels."
    for chat_id, err in failed:
        text += f"\n❌ {chat_id}: {err} (you can send /delete again)"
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
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("⚡ Generate Session Now", callback_data="mpgensession")]])
        return await message.reply(
            "Already have a session string? Use: <code>/setsession &lt;session string&gt;</code>\n"
            "Don't have one? Tap the button below (or send <code>/gensession</code>) — the bot "
            "will walk you through logging in (phone number → OTP → 2FA if needed) and build it "
            "for you.\n\n"
            "⚠️ <b>A session string gives full access to your Telegram account</b> — like a login. "
            "Never give it to anyone else, only to this bot. This is needed so posting happens "
            "<b>from your own premium account</b> (not the bot account) — that's the only way "
            "premium (custom) emoji show up correctly in channels.",
            parse_mode=enums.ParseMode.HTML, reply_markup=kb)
    session = message.command[1].strip()
    try:
        await message.delete()  # leaving the account's access token in the chat history is risky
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
        return await message.reply(f"❌ That session string isn't valid ({type(e).__name__}). Generate a new one and send it again.")
    await _run(_set_session, user_id, session, me.first_name)
    _user_clients[user_id] = test
    await message.reply(
        f"✅ Session linked — posting will now happen from <b>{html.escape(me.first_name)}</b>'s account.\n"
        f"⚠️ You'll also need to make this account admin in every channel (post + delete right), "
        f"otherwise <code>/addchannel</code> will fail.",
        parse_mode=enums.ParseMode.HTML)
    await _log(client, message.from_user, f"🔑 **Multipost /setsession** linked — account: {me.first_name}")


async def _run_gensession_flow(client, chat_id, user_id):
    """Guided login: asks for phone number, then the OTP code, then the 2FA password if the
    account has one — and automatically builds and saves the session string at the end. Same
    result as /setsession <string>, just without the user needing to generate one elsewhere.
    Works the same whether triggered by the /gensession command or the button."""
    ask_filter = filters.text & filters.user(user_id)

    async def cancellable_ask(prompt):
        reply = await client.ask(chat_id, prompt, filters=ask_filter, timeout=120)
        if reply.text and reply.text.strip().lower() in ("/cancel", "cancel"):
            return None
        return reply

    try:
        phone_msg = await cancellable_ask(
            "📱 **Step 1/3 — Phone Number**\n\n"
            "Send your Telegram phone number with the country code (including `+`).\n"
            "Example: `+919876543210`\n\n"
            "Send /cancel anytime to stop.")
    except asyncio.TimeoutError:
        return await client.send_message(chat_id, "⏱ Timed out. Send /gensession to try again.")
    if phone_msg is None:
        return await client.send_message(chat_id, "❌ Cancelled.")
    phone_number = re.sub(r"[\s\-()]", "", phone_msg.text.strip())

    temp_client = Client(f"mp_gen_{user_id}", api_id=_cfg["api_id"], api_hash=_cfg["api_hash"], in_memory=True)
    await temp_client.connect()
    try:
        try:
            sent_code = await temp_client.send_code(phone_number)
        except PhoneNumberInvalid:
            return await client.send_message(chat_id, "❌ That's not a valid phone number. Send /gensession again and include the country code.")
        except FloodWait as e:
            return await client.send_message(chat_id, f"⏳ Telegram asked us to wait {e.value}s before trying again. Try /gensession later.")
        except Exception as e:
            return await client.send_message(chat_id, f"❌ Couldn't send the code ({type(e).__name__}). Try /gensession again.")

        need_2fa = False
        signed_in = False
        for attempt in range(3):
            try:
                otp_msg = await cancellable_ask(
                    "📩 **Step 2/3 — OTP Code**\n\n"
                    "Telegram just sent a 5-digit login code to your Telegram app.\n"
                    "⚠️ Send it **with spaces between the digits** (e.g. `1 2 3 4 5`) — sending it "
                    "without spaces lets Telegram auto-detect and invalidate it.")
            except asyncio.TimeoutError:
                return await client.send_message(chat_id, "⏱ Timed out. Send /gensession to try again.")
            if otp_msg is None:
                return await client.send_message(chat_id, "❌ Cancelled.")
            otp_code = re.sub(r"[\s\-.]", "", otp_msg.text)
            try:
                await temp_client.sign_in(phone_number=phone_number, phone_code_hash=sent_code.phone_code_hash,
                                          phone_code=otp_code)
                signed_in = True
                break
            except SessionPasswordNeeded:
                need_2fa = True
                break
            except PhoneCodeInvalid:
                left = 2 - attempt
                if left <= 0:
                    return await client.send_message(chat_id, "❌ Wrong code 3 times. Send /gensession to try again.")
                await client.send_message(chat_id, f"❌ Wrong code. {left} attempt(s) left.")
            except PhoneCodeExpired:
                return await client.send_message(chat_id, "❌ That code expired. Send /gensession again and reply faster (with spaces).")
            except Exception as e:
                return await client.send_message(chat_id, f"❌ Sign-in error: {type(e).__name__}. Send /gensession to try again.")

        if need_2fa:
            for attempt in range(3):
                try:
                    pwd_msg = await cancellable_ask(
                        "🔐 **Step 3/3 — Two-Step Verification**\n\n"
                        "Your account has 2FA enabled. Send your cloud password to finish logging in.\n"
                        "(Your message is deleted right away for safety.)")
                except asyncio.TimeoutError:
                    return await client.send_message(chat_id, "⏱ Timed out. Send /gensession to try again.")
                if pwd_msg is None:
                    return await client.send_message(chat_id, "❌ Cancelled.")
                password = pwd_msg.text
                try:
                    await pwd_msg.delete()
                except Exception:
                    pass
                try:
                    await temp_client.check_password(password)
                    signed_in = True
                    break
                except (PasswordHashInvalid, BadRequest) as e:
                    left = 2 - attempt
                    if left <= 0:
                        return await client.send_message(chat_id, f"❌ Wrong password 3 times ({type(e).__name__}). Send /gensession to try again.")
                    await client.send_message(chat_id, f"❌ Wrong password. {left} attempt(s) left.")
                except Exception as e:
                    return await client.send_message(chat_id, f"❌ 2FA error: {type(e).__name__}. Send /gensession to try again.")

        if not signed_in:
            return await client.send_message(chat_id, "❌ Login didn't complete. Send /gensession to try again.")

        session_string = await temp_client.export_session_string()
        me = await temp_client.get_me()
    finally:
        try:
            await temp_client.disconnect()
        except Exception:
            pass

    old = _user_clients.pop(user_id, None)
    if old:
        try:
            await old.stop()
        except Exception:
            pass
    live = Client(f"mp_user_{user_id}", api_id=_cfg["api_id"], api_hash=_cfg["api_hash"],
                 session_string=session_string, in_memory=True)
    await live.start()
    await _run(_set_session, user_id, session_string, me.first_name)
    _user_clients[user_id] = live

    # bhejna: khud ko (Saved Messages mein, backup ke liye) aur isi chat mein (taaki user ke paas
    # copy ho) — dono baar spoiler mein, kyunki ye string account ka poora access deta hai
    saved_status = "Saved to your multipost settings ✅"
    try:
        await live.send_message("me",
            f"🔐 **Your Multipost Session String**\n\n`{session_string}`\n\n"
            f"⚠️ _Do not share this with anyone!_")
        saved_status = "Sent to your Saved Messages, and saved to your multipost settings ✅"
    except Exception:
        pass

    await client.send_message(chat_id,
        f"✅ **User Session Generated & Activated!**\n\n"
        f"📌 **Status:** {saved_status}\n\n"
        f"🔑 **Session String (tap to copy):**\n<tg-spoiler><code>{html.escape(session_string)}</code></tg-spoiler>\n\n"
        f"⚠️ This gives full access to <b>{html.escape(me.first_name)}</b>'s Telegram account — "
        f"never share it with anyone.\n\n"
        f"Posting will now happen from this account. You'll still need to make it admin in every "
        f"channel (post + delete right), otherwise <code>/addchannel</code> will fail.",
        parse_mode=enums.ParseMode.HTML)
    await _log(client, me, f"🔑 **Multipost /gensession** completed — account: {me.first_name}")


async def gen_session(client, message):
    await _run_gensession_flow(client, message.chat.id, message.from_user.id)


async def on_gensession_button(client, callback):
    await callback.answer()
    await _run_gensession_flow(client, callback.message.chat.id, callback.from_user.id)


async def del_session(client, message):
    user_id = message.from_user.id
    old = _user_clients.pop(user_id, None)
    if old:
        try:
            await old.stop()
        except Exception:
            pass
    ok = await _run(_del_session, user_id)
    await message.reply("✅ Session removed — posting will go back to the bot account."
                        if ok else "⚠️ You don't have a session linked.")
    if ok:
        await _log(client, message.from_user, "🔑 **Multipost /delsession** — own account unlinked")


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
                f"✅ <b>{html.escape(update.chat.title)}</b> was made admin and added to your multipost "
                f"list! Your total channels: {total}", parse_mode=enums.ParseMode.HTML)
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
    app.on_message(authorized & filters.command(["gensession", "login"]))(gen_session)
    app.on_callback_query(filters.regex(r"^mpgensession$") & filters.create(_allowed))(on_gensession_button)
    app.on_message(authorized & filters.command("delsession"))(del_session)
    app.on_message(authorized & filters.command(["mhelp", "multipost"]))(mhelp)
    app.on_message(authorized & not_command & has_content, group=1)(on_post)
    log.info("multipost ready (multi-user)")
