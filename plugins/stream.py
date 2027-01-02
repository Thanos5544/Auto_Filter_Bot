# Alag File-to-Stream plugin: /stream (links /s/ se shuru hote hain)
import re
import asyncio
import logging
import mimetypes
from urllib.parse import quote, quote_plus

import jinja2
from aiohttp import web
from pyrogram import Client, filters, raw
from pyrogram.errors import AuthBytesInvalid
from pyrogram.file_id import FileId
from pyrogram.session import Session, Auth
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton

from info import BIN_CHANNEL, URL
from dreamxbotz.Bot import multi_clients, work_loads
from plugins.route import routes as main_routes

CHUNK = 1024 * 1024
routes = web.RouteTableDef()
session_lock = asyncio.Lock()


def get_media(msg):
    for kind in ("video", "document", "audio", "animation", "voice", "video_note"):
        media = getattr(msg, kind, None)
        if media:
            return media


def file_info(media):
    name = getattr(media, "file_name", None)
    mime = getattr(media, "mime_type", None)
    if not mime:
        mime = mimetypes.guess_type(name or "")[0] or "application/octet-stream"
    if not name:
        name = "file" + (mimetypes.guess_extension(mime) or ".mp4")
    return name, mime


def human_size(size):
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024:
            return f"{size:.2f} {unit}"
        size /= 1024
    return f"{size:.2f} TB"


# ---------- /stream command ----------
@Client.on_message(filters.command("stream") & filters.incoming)
async def stream_command(client, message):
    reply = message.reply_to_message
    media = get_media(reply) if reply else None
    if not media:
        return await message.reply_text("Kisi video/file pe reply karke /stream bhejo.")
    try:
        log = await client.send_cached_media(chat_id=BIN_CHANNEL, file_id=media.file_id)
        stored = get_media(log)
        name, _ = file_info(stored)
        tail = f"{log.id}/{quote_plus(name)}?hash={stored.file_unique_id[:6]}"
        await message.reply_text(
            f"<b>Link ban gaya</b>\n\n<code>{name}</code>\n{human_size(stored.file_size)}",
            quote=True,
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("Download", url=f"{URL}s/{tail}"),
                InlineKeyboardButton("Watch Online", url=f"{URL}s/watch/{tail}"),
            ]]),
        )
    except Exception as e:
        logging.exception("/stream fail")
        await message.reply_text(f"Link nahi bana: {e}", parse_mode=None)


# ---------- Telegram se bytes lana ----------
async def media_session(client, dc_id):
    async with session_lock:
        session = client.media_sessions.get(dc_id)
        if session:
            return session
        test_mode = await client.storage.test_mode()
        same_dc = dc_id == await client.storage.dc_id()
        auth_key = (await client.storage.auth_key() if same_dc
                    else await Auth(client, dc_id, test_mode).create())
        session = Session(client, dc_id, auth_key, test_mode, is_media=True)
        await session.start()
        if not same_dc:
            for _ in range(6):
                exported = await client.invoke(raw.functions.auth.ExportAuthorization(dc_id=dc_id))
                try:
                    await session.invoke(raw.functions.auth.ImportAuthorization(
                        id=exported.id, bytes=exported.bytes))
                    break
                except AuthBytesInvalid:
                    continue
            else:
                await session.stop()
                raise AuthBytesInvalid
        client.media_sessions[dc_id] = session
        return session


async def file_bytes(index, file_id, start, end):
    """start se end (dono shamil) tak ke bytes."""
    client = multi_clients[index]
    work_loads[index] += 1
    try:
        session = await media_session(client, file_id.dc_id)
        location = raw.types.InputDocumentFileLocation(
            id=file_id.media_id, access_hash=file_id.access_hash,
            file_reference=file_id.file_reference, thumb_size="")
        offset = start - start % CHUNK
        while offset <= end:
            r = await session.invoke(
                raw.functions.upload.GetFile(location=location, offset=offset, limit=CHUNK),
                sleep_threshold=60)
            if not r.bytes:
                break
            yield r.bytes[max(start - offset, 0):end - offset + 1]
            offset += CHUNK
    except Exception:
        logging.exception("Streaming ruk gayi")
        raise
    finally:
        work_loads[index] -= 1


async def get_file(request):
    """URL se message dhoondo aur hash check karo."""
    path = request.match_info["path"]
    old = re.match(r"^([a-zA-Z0-9_-]{6})(\d+)$", path)
    if old:
        secure_hash, msg_id = old.group(1), int(old.group(2))
    else:
        found = re.match(r"^(\d+)(?:/.*)?$", path)
        if not found:
            raise web.HTTPNotFound()
        secure_hash, msg_id = request.query.get("hash"), int(found.group(1))
    index = min(work_loads, key=work_loads.get)
    msg = await multi_clients[index].get_messages(BIN_CHANNEL, msg_id)
    media = None if msg.empty else get_media(msg)
    if not media:
        raise web.HTTPNotFound(text="File not found")
    if media.file_unique_id[:6] != secure_hash:
        raise web.HTTPForbidden(text="Invalid hash")
    return index, msg_id, secure_hash, media


# ---------- Web routes ----------
PAGE = """<!doctype html><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{{name}}</title>
<body style="margin:0;background:#111;color:#eee;font-family:sans-serif;text-align:center">
<video src="{{src}}" controls playsinline preload="metadata" style="width:100%;max-height:80vh"></video>
<p>{{name}}</p><p><a href="{{src}}" style="color:#8af">Download</a></p>"""


@routes.get(r"/s/watch/{path:.+}", allow_head=True)
async def watch(request):
    _, msg_id, secure_hash, media = await get_file(request)
    name, _ = file_info(media)
    src = f"{URL}s/{msg_id}/{quote_plus(name)}?hash={secure_hash}"
    html = jinja2.Template(PAGE, autoescape=True).render(name=name, src=src)
    return web.Response(text=html, content_type="text/html")


@routes.get(r"/s/{path:.+}", allow_head=True)
async def stream(request):
    index, _, _, media = await get_file(request)
    name, mime = file_info(media)
    size = media.file_size
    start, end, status = 0, size - 1, 200
    wanted = re.match(r"^bytes=(\d*)-(\d*)$", request.headers.get("Range", ""))
    if wanted and any(wanted.groups()):
        first, last = wanted.groups()
        if first:
            start, end = int(first), min(int(last), size - 1) if last else size - 1
        else:  # aakhri N bytes
            start = max(size - int(last), 0)
        status = 206
        if start > end:
            return web.Response(status=416, headers={"Content-Range": f"bytes */{size}"})
    headers = {
        "Content-Type": mime,
        "Content-Length": str(end - start + 1),
        "Content-Disposition": f"inline; filename*=UTF-8''{quote(name)}",
        "Accept-Ranges": "bytes",
        "Access-Control-Allow-Origin": "*",
    }
    if status == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"
    body = None if request.method == "HEAD" else file_bytes(index, FileId.decode(media.file_id), start, end)
    return web.Response(status=status, headers=headers, body=body)


# Purane catch-all route se pehle register karna zaroori hai
main_routes._items[:0] = list(routes)
