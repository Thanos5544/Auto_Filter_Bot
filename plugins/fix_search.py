"""
Is file ko sirf plugins/ folder me daalo aur bot restart karo.
Admin commands (bot ke PM me):
  /refreshdb       -> DB check (kuch change nahi hota)
  /refreshdb fix   -> DB repair
  /checkfile naam  -> DB me us naam ki kitni files hain
  /lasterror       -> search ka aakhri error
"""
import asyncio
import logging
import re
import traceback

from pymongo import UpdateOne
from pyrogram import Client, enums, filters

import plugins.pmfilter as pmfilter
from database.ia_filterdb import (Media, Media2, Media3, get_bad_files,
                                  get_search_results)
from info import ADMINS, DATABASE_URI2, DATABASE_URI3, MULTIPLE_DB

ALLOWED = {"_id", "file_ref", "file_name", "file_size", "file_type",
           "mime_type", "caption", "cover"}
SYMBOLS = r"[_\-\.#+$%^&*()!~`,;:\"'?/<>\[\]{}=|\\]"
last_error = "Abhi tak koi error record nahi hua."
running = asyncio.Lock()


# ---- poster slow/fail ho to search na ruke ----
def safe_poster(func):
    async def wrapper(*args, **kwargs):
        if "file" not in kwargs:
            return await func(*args, **kwargs)
        try:
            return await asyncio.wait_for(func(*args, **kwargs), timeout=5)
        except Exception:
            return None
    return wrapper


pmfilter.get_poster = safe_poster(pmfilter.get_poster)
pmfilter.get_posterx = safe_poster(pmfilter.get_posterx)


# ---- search ka error yaad rakho ----
class Remember(logging.Handler):
    def emit(self, record):
        global last_error
        text = record.getMessage()
        if record.exc_info:
            text += "\n" + "".join(traceback.format_exception(*record.exc_info))
        last_error = text[-3500:]


logging.getLogger("plugins.pmfilter").addHandler(Remember(logging.ERROR))


def databases():
    dbs = [("DB1", Media)]
    if MULTIPLE_DB and DATABASE_URI2:
        dbs.append(("DB2", Media2))
    if MULTIPLE_DB and DATABASE_URI3:
        dbs.append(("DB3", Media3))
    return dbs


def repair(doc):
    changes, remove, broken = {}, {}, False
    for key in set(doc) - ALLOWED:
        remove[key] = ""
    name = doc.get("file_name") or doc.get("caption")
    if name:
        new_name = re.sub(r"\s+", " ", re.sub(SYMBOLS, " ", str(name))).strip()
        if new_name != doc.get("file_name"):
            changes["file_name"] = new_name
    else:
        broken = True
    if not isinstance(doc.get("file_size"), int):
        try:
            changes["file_size"] = int(float(doc.get("file_size")))
        except (TypeError, ValueError, OverflowError):
            broken = True
    for key in ("file_ref", "file_type", "mime_type", "caption", "cover"):
        if doc.get(key) is not None and not isinstance(doc[key], str):
            remove[key] = ""
    update = {}
    if changes:
        update["$set"] = changes
    if remove:
        update["$unset"] = remove
    return update, broken


@Client.on_message(filters.command("refreshdb") & filters.user(ADMINS))
async def refresh_db(client, message):
    if running.locked():
        return await message.reply_text("Refresh pehle se chal raha hai.")
    fix = len(message.command) > 1 and message.command[1].lower() == "fix"
    async with running:
        status = await message.reply_text("DB check ho raha hai...")
        report = []
        try:
            for label, model in databases():
                col = model.collection
                total = bad = broken = 0
                batch = []
                async for doc in col.find({}, batch_size=1000):
                    total += 1
                    update, is_broken = repair(doc)
                    broken += is_broken
                    if update:
                        bad += 1
                        if fix:
                            batch.append(UpdateOne({"_id": doc["_id"]}, update))
                    if len(batch) >= 500:
                        await col.bulk_write(batch, ordered=False)
                        batch = []
                    if total % 5000 == 0:
                        await status.edit_text(f"{label}: {total} files check hui...")
                if batch:
                    await col.bulk_write(batch, ordered=False)
                if fix:
                    await col.create_index("file_name")
                word = "repair hui" if fix else "repair chahiye"
                report.append(f"{label}: total {total}, {word} {bad}, broken {broken}")
            await status.edit_text("Done ✅\n" + "\n".join(report))
        except Exception as e:
            await status.edit_text(f"Error: {type(e).__name__}: {str(e)[:500]}",
                                   parse_mode=enums.ParseMode.DISABLED)


@Client.on_message(filters.command("checkfile") & filters.user(ADMINS))
async def check_file(client, message):
    if len(message.command) < 2:
        return await message.reply_text("Aise likho: /checkfile avengers doomsday")
    query = " ".join(message.command[1:]).lower()
    try:
        _, count = await get_bad_files(query)
        files, _, _ = await get_search_results(message.chat.id, query, max_results=5)
        names = "\n".join(f.file_name[:100] for f in files) or "Koi file nahi mili."
        text = f"Match: {count} (max 300)\n\n{names}"
    except Exception as e:
        text = f"Search error: {type(e).__name__}: {str(e)[:800]}"
    await message.reply_text(text, parse_mode=enums.ParseMode.DISABLED)


@Client.on_message(filters.command("lasterror") & filters.user(ADMINS))
async def show_error(client, message):
    await message.reply_text(last_error, parse_mode=enums.ParseMode.DISABLED)
