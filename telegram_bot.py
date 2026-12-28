"""Telegram commands to list and delete stored videos (runs inside camera_manager)."""
from __future__ import annotations

import hashlib
import json
import logging
import secrets
import shutil
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path

PAGE_SIZE = 8
KINDS = {"highlight": "Highlight", "keep": "Keep", "alarm": "Alarm", "recording": "Aufnahme"}


def _names_file(cfg):
    # On the NAS, so that the nightly analyzer (no MQTT connection) can read it too.
    return Path(cfg["storage"]["network_root_path"]) / ".camera_names.json"


def load_camera_names(cfg):
    try:
        names = json.loads(_names_file(cfg).read_text(encoding="utf-8"))
        return names if isinstance(names, dict) else {}
    except (OSError, ValueError):
        return {}


def save_camera_names(cfg, cameras):
    """Remember the names from the MQTT camera config; removed cameras keep theirs for old videos."""
    names = load_camera_names(cfg)
    names.update({cid: camera.get("name", "") for cid, camera in cameras.items()})
    target = _names_file(cfg)
    temporary = target.with_name(target.name + ".tmp")
    try:
        temporary.write_text(json.dumps(names, ensure_ascii=False), encoding="utf-8")
        temporary.replace(target)
    except OSError as exc:
        logging.warning("Cannot save camera names: %s", exc)


def camera_name(cfg, camera_id):
    return load_camera_names(cfg).get(camera_id) or camera_id.capitalize()


def scan_videos(cfg):
    """All finished videos below the NAS root, newest first."""
    root = Path(cfg["storage"]["network_root_path"])
    found = []

    def add(kind, camera_id, target, video):
        try:
            if target.is_symlink():
                return
            stat = video.stat()
        except OSError:
            return
        relative = target.relative_to(root).as_posix()
        found.append({"id": hashlib.sha1(relative.encode()).hexdigest()[:12], "kind": kind, "camera": camera_id,
                      "path": target, "video": video.relative_to(root).as_posix(),
                      "size": stat.st_size, "time": stat.st_mtime})

    for video in [*root.glob("highlights/*/*.mp4"), *root.glob("keeps/*/*.mp4"), *root.glob("alarms/*/*.mp4")]:
        if not video.name.endswith(".tmp.mp4"):
            add(next((k for k in ("keep", "alarm") if video.name.startswith(k + "_")), "highlight"), video.parent.name, video, video)
    # A recording is its whole session folder; running or failed captures are not offered.
    for video in root.glob("recordings/*/*/recording.mp4"):
        session = video.parent
        if not session.parent.name.startswith(".") and (session / "SESSION_STOPPED").exists():
            add("recording", session.parent.name, session, video)
    return sorted(found, key=lambda item: item["time"], reverse=True)


class VideoBot:
    def __init__(self, cfg, stop_event):
        self.cfg, self.stop = cfg, stop_event
        tcfg = cfg.get("telegram", {})
        self.token = tcfg.get("bot_token", "")
        self.chat_id = str(tcfg.get("chat_id", ""))
        self.allowed_users = {str(user) for user in tcfg.get("allowed_user_ids", [])}
        self.pending = {}  # confirmation token -> (item ids, expiry)

    def start(self):
        tcfg = self.cfg.get("telegram", {})
        if (not tcfg.get("commands_enabled", False) or not self.token or not self.chat_id
                or self.token.startswith("PUT_") or self.chat_id.startswith("PUT_")):
            logging.info("Telegram commands disabled")
            return None
        thread = threading.Thread(target=self.run, daemon=True, name="telegram-bot")
        thread.start()
        return thread

    def api(self, method, http_timeout=15, **params):
        data = urllib.parse.urlencode({k: json.dumps(v) if isinstance(v, (dict, list)) else v
                                       for k, v in params.items()}).encode()
        with urllib.request.urlopen(f"https://api.telegram.org/bot{self.token}/{method}",
                                    data=data, timeout=http_timeout) as response:
            return json.loads(response.read()).get("result")

    def run(self):
        offset, conflict_logged = 0, False
        try:
            self.api("setMyCommands", commands=[{"command": "videos", "description": "Videos anzeigen und löschen"}])
        except Exception as exc:
            logging.warning("Telegram setMyCommands failed (%s)", type(exc).__name__)
        logging.info("Telegram commands active")
        while not self.stop.is_set():
            try:
                updates = self.api("getUpdates", http_timeout=40, offset=offset, timeout=30,
                                   allowed_updates=["message", "callback_query"]) or []
            except urllib.error.HTTPError as exc:
                if exc.code == 409 and not conflict_logged:
                    logging.warning("Telegram: another program is polling this bot token; use a separate bot")
                    conflict_logged = True
                self.stop.wait(60 if exc.code == 409 else 10)
                continue
            except Exception as exc:  # never log the URL, it contains the token
                logging.debug("Telegram polling failed (%s)", type(exc).__name__)
                self.stop.wait(10)
                continue
            for update in updates:
                offset = update["update_id"] + 1
                try:
                    self.handle(update)
                except Exception as exc:
                    logging.warning("Telegram command failed (%s: %s)", type(exc).__name__,
                                    str(exc).replace(self.token, "***"))

    def authorized(self, chat, user):
        return (str(chat.get("id")) == self.chat_id
                and (not self.allowed_users or str(user.get("id")) in self.allowed_users))

    def handle(self, update):
        query, message = update.get("callback_query"), update.get("message")
        if query:
            message = query.get("message") or {}
            if not self.authorized(message.get("chat", {}), query.get("from", {})):
                return
            self.api("answerCallbackQuery", callback_query_id=query["id"])
            text, keyboard = self.action(query.get("data", ""))
            self.api("editMessageText", chat_id=self.chat_id, message_id=message["message_id"], text=text,
                     reply_markup={"inline_keyboard": keyboard}, disable_web_page_preview="true")
        elif message and self.authorized(message.get("chat", {}), message.get("from", {})):
            command = (message.get("text") or "").split(" ")[0].split("@")[0].lower()
            if command in ("/videos", "/start", "/help"):
                text, keyboard = self.listing(0)
                self.api("sendMessage", chat_id=self.chat_id, text=text,
                         reply_markup={"inline_keyboard": keyboard}, disable_web_page_preview="true")

    def describe(self, item):
        when = datetime.fromtimestamp(item["time"]).strftime("%d.%m. %H:%M")
        return f"{KINDS[item['kind']]} {camera_name(self.cfg, item['camera'])} {when} ({item['size'] / 1e6:.0f} MB)"

    def listing(self, page, notice=""):
        items = scan_videos(self.cfg)
        if not items:
            return f"{notice}Keine Videos vorhanden.", []
        pages = (len(items) + PAGE_SIZE - 1) // PAGE_SIZE
        page = max(0, min(page, pages - 1))
        base = self.cfg["storage"].get("network_root_url", "").rstrip("/")
        lines, buttons = [f"{notice}{len(items)} Videos (Seite {page + 1}/{pages})"], []
        for number, item in enumerate(items[page * PAGE_SIZE:(page + 1) * PAGE_SIZE], page * PAGE_SIZE + 1):
            lines.append(f"\n{number}. {self.describe(item)}")
            if base:
                lines.append(f"{base}/{urllib.parse.quote(item['video'])}")
            buttons.append({"text": f"🗑 {number}", "callback_data": f"del:{item['id']}"})
        keyboard = [buttons[i:i + 4] for i in range(0, len(buttons), 4)]
        navigation = []
        if page > 0:
            navigation.append({"text": "◀", "callback_data": f"page:{page - 1}"})
        if page < pages - 1:
            navigation.append({"text": "▶", "callback_data": f"page:{page + 1}"})
        if navigation:
            keyboard.append(navigation)
        keyboard.append([{"text": "🗑 Alle löschen", "callback_data": "all"}])
        return "\n".join(lines), keyboard

    def confirm(self, items, question):
        token = secrets.token_hex(6)
        self.pending = {k: v for k, v in self.pending.items() if v[1] > time.time()}
        self.pending[token] = ([item["id"] for item in items], time.time() + 300)
        return question, [[{"text": "✅ Ja, löschen", "callback_data": f"yes:{token}"},
                           {"text": "Abbrechen", "callback_data": "page:0"}]]

    def action(self, data):
        verb, _, value = data.partition(":")
        if verb == "page" and value.isdigit():
            return self.listing(int(value))
        items = scan_videos(self.cfg)
        if verb == "del":
            match = [item for item in items if item["id"] == value]
            if not match:
                return self.listing(0, "Video existiert nicht mehr.\n\n")
            return self.confirm(match, f"Wirklich löschen?\n{self.describe(match[0])}")
        if verb == "all" and items:
            counts = ", ".join(f"{sum(i['kind'] == k for i in items)}× {label}" for k, label in KINDS.items())
            warning = ("\nAchtung: Noch nicht analysierte Aufnahmen gehen dabei verloren."
                       if any(i["kind"] == "recording" for i in items) else "")
            return self.confirm(items, f"Wirklich ALLE {len(items)} Videos löschen?\n{counts}{warning}")
        if verb == "yes":
            ids, expiry = self.pending.pop(value, ([], 0))
            if expiry < time.time():
                return self.listing(0, "Bestätigung abgelaufen, nichts gelöscht.\n\n")
            deleted = failed = 0
            for item in items:
                if item["id"] not in ids:
                    continue
                try:
                    if item["path"].is_dir():
                        shutil.rmtree(item["path"])
                    else:
                        item["path"].unlink()
                    logging.info("Deleted via Telegram: %s", item["path"])
                    deleted += 1
                except OSError:
                    logging.exception("Cannot delete %s", item["path"])
                    failed += 1
            suffix = f", {failed} fehlgeschlagen" if failed else ""
            return self.listing(0, f"{deleted} gelöscht{suffix}.\n\n")
        return self.listing(0)
