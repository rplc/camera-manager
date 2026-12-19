#!/usr/bin/env python3
"""Offline motion analysis, event clip assembly, Telegram notification, and retention."""
from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sqlite3
import subprocess
import tempfile
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import cv2
import numpy as np


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def load_config(path):
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


class StateDB:
    def __init__(self, path):
        self.conn = sqlite3.connect(path)
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS sessions (
                session_path TEXT PRIMARY KEY,
                camera_id TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                analysis_finished_at REAL,
                highlight_path TEXT,
                highlight_created_at REAL,
                notified_at REAL,
                sources_deleted_at REAL,
                last_error TEXT
            )
        """)
        self.conn.commit()

    def get(self, path):
        row = self.conn.execute("SELECT session_path,camera_id,status,analysis_finished_at,highlight_path,highlight_created_at,notified_at,sources_deleted_at,last_error FROM sessions WHERE session_path=?", (str(path),)).fetchone()
        if not row:
            return None
        keys = ["session_path","camera_id","status","analysis_finished_at","highlight_path","highlight_created_at","notified_at","sources_deleted_at","last_error"]
        return dict(zip(keys, row))

    def upsert(self, session_path, camera_id, **values):
        existing = self.get(session_path)
        if existing is None:
            self.conn.execute("INSERT INTO sessions(session_path,camera_id,status) VALUES(?,?,?)", (str(session_path), camera_id, values.get("status", "pending")))
            existing = self.get(session_path)
        for key, value in values.items():
            if key in {"status","analysis_finished_at","highlight_path","highlight_created_at","notified_at","sources_deleted_at","last_error"}:
                self.conn.execute(f"UPDATE sessions SET {key}=? WHERE session_path=?", (value, str(session_path)))
        self.conn.commit()

    def all(self):
        cur = self.conn.execute("SELECT session_path,camera_id,status,analysis_finished_at,highlight_path,highlight_created_at,notified_at,sources_deleted_at,last_error FROM sessions")
        keys = ["session_path","camera_id","status","analysis_finished_at","highlight_path","highlight_created_at","notified_at","sources_deleted_at","last_error"]
        return [dict(zip(keys, row)) for row in cur.fetchall()]


class Telegram:
    def __init__(self, cfg):
        self.cfg = cfg

    def send(self, text):
        token = self.cfg.get("bot_token", "")
        chat_id = self.cfg.get("chat_id", "")
        if not token or token == "PUT_BOT_TOKEN_HERE" or not chat_id or chat_id == "PUT_CHAT_ID_HERE":
            logging.warning("Telegram not configured; message not sent: %s", text)
            return False
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        data = urllib.parse.urlencode({"chat_id": chat_id, "text": text, "disable_web_page_preview": "true"}).encode()
        try:
            with urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=20) as response:
                payload = json.loads(response.read().decode("utf-8"))
            if not payload.get("ok"):
                logging.error("Telegram API rejected message: %s", payload)
                return False
            return True
        except Exception:
            logging.exception("Telegram send failed")
            return False


def run_ffmpeg_decode(path, cfg, frame_callback):
    ffmpeg = cfg["runtime"].get("ffmpeg_path", "/usr/bin/ffmpeg")
    mcfg = cfg["motion"]
    width = int(mcfg.get("width", 320))
    fps = float(mcfg.get("analysis_fps", 1))
    command = [
        ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error", "-i", str(path),
        "-an", "-vf", f"fps={fps},scale={width}:-2", "-pix_fmt", "gray", "-f", "rawvideo", "pipe:1"
    ]
    proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    frame_width = width
    # scale width:height preserving aspect, -2 rounds height to even; 1080p / 1920 * 320 = 180
    frame_height = int(round(1080 * width / 1920 / 2) * 2)
    frame_bytes = frame_width * frame_height
    frame_index = 0
    try:
        while True:
            raw = proc.stdout.read(frame_bytes)
            if not raw or len(raw) < frame_bytes:
                break
            frame = np.frombuffer(raw, dtype=np.uint8).reshape((frame_height, frame_width))
            frame_callback(frame, frame_index / fps)
            frame_index += 1
    finally:
        if proc.poll() is None:
            proc.stdout.close()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        stderr = proc.stderr.read().decode("utf-8", errors="replace")[-1500:] if proc.stderr else ""
        proc.wait()
    if proc.returncode != 0:
        raise RuntimeError(f"FFmpeg decode failed for {path}: {stderr}")


def detect_motion_events(path, cfg):
    mcfg = cfg["motion"]
    subtractor = cv2.createBackgroundSubtractorMOG2(history=120, varThreshold=32, detectShadows=False)
    warmup = int(mcfg.get("warmup_frames", 10))
    threshold = float(mcfg.get("motion_fraction_threshold", 0.018))
    raw_events = []
    active_start = None
    last_motion = None
    motion_count = 0
    frames_seen = 0

    def callback(frame, timestamp):
        nonlocal active_start, last_motion, motion_count, frames_seen
        mask = subtractor.apply(frame)
        frames_seen += 1
        if frames_seen <= warmup:
            return
        # Ignore tiny speckles with a small morphological opening.
        kernel = np.ones((3, 3), np.uint8)
        mask = cv2.morphologyEx(mask, cv2.MORPH_OPEN, kernel)
        fraction = float(np.count_nonzero(mask)) / mask.size
        if fraction >= threshold:
            if active_start is None:
                active_start = timestamp
            last_motion = timestamp
            motion_count += 1
        elif active_start is not None and last_motion is not None:
            # Event closure handled by gap merging below.
            raw_events.append((active_start, last_motion))
            active_start = None
            last_motion = None

    run_ffmpeg_decode(path, cfg, callback)
    if active_start is not None and last_motion is not None:
        raw_events.append((active_start, last_motion))

    # Merge close detections and discard tiny events.
    merge_gap = float(mcfg.get("merge_gap_seconds", 5))
    min_event = float(mcfg.get("min_event_seconds", 1))
    merged = []
    for start, end in raw_events:
        if merged and start - merged[-1][1] <= merge_gap:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return [(s, e) for s, e in merged if e - s >= min_event or min_event <= 1]


def ffprobe_duration(path, cfg):
    command = [
        cfg["runtime"].get("ffmpeg_path", "/usr/bin/ffmpeg").replace("ffmpeg", "ffprobe"),
        "-v", "error", "-show_entries", "format=duration", "-of", "default=noprint_wrappers=1:nokey=1", str(path)
    ]
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=15, check=True)
        return max(0.0, float(result.stdout.strip()))
    except Exception:
        return 0.0


def make_highlight(session_dir, segments, cfg, output_path):
    mcfg = cfg["motion"]
    pre = float(mcfg.get("pre_roll_seconds", 8))
    post = float(mcfg.get("post_roll_seconds", 12))
    min_clip = float(mcfg.get("min_clip_seconds", 8))
    ffmpeg = cfg["runtime"].get("ffmpeg_path", "/usr/bin/ffmpeg")
    tempdir = Path(tempfile.mkdtemp(prefix="highlight-", dir=str(session_dir)))
    clip_paths = []
    try:
        clip_num = 0
        for segment in segments:
            duration = ffprobe_duration(segment, cfg)
            if duration <= 0:
                logging.warning("Could not read duration for %s; skipping", segment)
                continue
            events = detect_motion_events(segment, cfg)
            logging.info("%s: %d motion events", segment.name, len(events))
            for start, end in events:
                clip_start = max(0.0, start - pre)
                clip_end = min(duration, max(end + post, clip_start + min_clip))
                clip_duration = clip_end - clip_start
                if clip_duration < 1:
                    continue
                clip_path = tempdir / f"clip_{clip_num:04d}.mp4"
                command = [
                    ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
                    "-ss", f"{clip_start:.3f}", "-i", str(segment), "-t", f"{clip_duration:.3f}",
                    "-map", "0:v:0", "-map", "0:a:0?", "-c", "copy", "-avoid_negative_ts", "make_zero",
                    str(clip_path)
                ]
                result = subprocess.run(command, capture_output=True, text=True, timeout=max(60, clip_duration * 3))
                if result.returncode == 0 and clip_path.exists() and clip_path.stat().st_size > 1024:
                    clip_paths.append(clip_path)
                    clip_num += 1
                else:
                    logging.warning("Failed to cut clip from %s: %s", segment, result.stderr[-500:])
        if not clip_paths:
            return None
        output_path.parent.mkdir(parents=True, exist_ok=True)
        if len(clip_paths) == 1:
            shutil.move(str(clip_paths[0]), str(output_path))
        else:
            concat_file = tempdir / "concat.txt"
            with concat_file.open("w", encoding="utf-8") as handle:
                for clip in clip_paths:
                    escaped = str(clip).replace("'", "'\\''")
                    handle.write(f"file '{escaped}'\n")
            command = [
                ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
                "-f", "concat", "-safe", "0", "-i", str(concat_file), "-c", "copy", str(output_path)
            ]
            result = subprocess.run(command, capture_output=True, text=True, timeout=600)
            if result.returncode != 0:
                raise RuntimeError(f"Failed to concatenate clips: {result.stderr[-1000:]}")
        return output_path
    finally:
        shutil.rmtree(tempdir, ignore_errors=True)


def network_url_for_path(path, cfg):
    """Map a local NAS path to its browser/network URL, if configured."""
    storage = cfg.get("storage", {})
    local_root = storage.get("network_root_path", "").strip()
    network_root = storage.get("network_root_url", "").strip().rstrip("/")
    if not local_root or not network_root:
        return None
    try:
        relative = Path(path).resolve().relative_to(Path(local_root).resolve())
    except (ValueError, OSError):
        return None
    return network_root + "/" + urllib.parse.quote(relative.as_posix(), safe="/")


def notify_highlight(row, cfg, telegram):
    path = Path(row["highlight_path"])
    network_url = network_url_for_path(path, cfg)
    text = f"🎬 Kamera-Highlight fertig\nKamera: {row['camera_id']}\nVideo: {path.name}"
    text += f"\n{network_url}" if network_url else f"\nLokaler NAS-Pfad: {path}"
    return telegram.send(text)


def cleanup_old_files(db, cfg):
    ccfg = cfg.get("cleanup", {})
    if not ccfg.get("enabled", False):
        logging.info("Cleanup disabled in config; no files will be deleted")
        return
    now = time.time()
    source_hours = float(ccfg.get("source_video_hours_after_notification", 48))
    highlight_days = float(ccfg.get("highlight_video_days", 7))
    delete_no_highlight = bool(ccfg.get("delete_source_if_no_highlight", False))
    for row in db.all():
        session_dir = Path(row["session_path"])
        if row["status"] == "done" and row["highlight_path"] and row["notified_at"]:
            if not row["sources_deleted_at"] and now - float(row["notified_at"]) >= source_hours * 3600:
                try:
                    if session_dir.exists():
                        shutil.rmtree(session_dir)
                    db.upsert(session_dir, row["camera_id"], sources_deleted_at=now)
                    logging.info("Deleted source session after retention: %s", session_dir)
                except Exception:
                    logging.exception("Failed deleting source session %s", session_dir)
        elif row["status"] == "done" and not row["highlight_path"] and delete_no_highlight and row["analysis_finished_at"]:
            if not row["sources_deleted_at"] and now - float(row["analysis_finished_at"]) >= source_hours * 3600:
                try:
                    if session_dir.exists():
                        shutil.rmtree(session_dir)
                    db.upsert(session_dir, row["camera_id"], sources_deleted_at=now)
                    logging.info("Deleted no-highlight source session after retention: %s", session_dir)
                except Exception:
                    logging.exception("Failed deleting no-highlight source session %s", session_dir)

        if row["highlight_path"] and row["highlight_created_at"]:
            if now - float(row["highlight_created_at"]) >= highlight_days * 86400:
                try:
                    Path(row["highlight_path"]).unlink(missing_ok=True)
                    logging.info("Deleted expired highlight: %s", row["highlight_path"])
                    db.upsert(row["session_path"], row["camera_id"], highlight_path=None)
                except Exception:
                    logging.exception("Failed deleting highlight %s", row["highlight_path"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config.json")
    args = parser.parse_args()
    cfg = load_config(args.config)
    logging.basicConfig(
        level=getattr(logging, cfg.get("runtime", {}).get("log_level", "INFO").upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s"
    )
    storage = cfg["storage"]
    root = Path(storage["network_root_path"])
    recording_root = root / "recordings"
    highlights_root = root / "highlights"
    recording_root.mkdir(parents=True, exist_ok=True)
    highlights_root.mkdir(parents=True, exist_ok=True)
    Path(storage["database_path"]).parent.mkdir(parents=True, exist_ok=True)
    db = StateDB(storage["database_path"])
    telegram = Telegram(cfg.get("telegram", {}))

    # Camera IDs are discovered from recording folders; stream URLs now live in MQTT.
    known_cameras = {p.name for p in recording_root.iterdir() if p.is_dir() and not p.name.startswith(".")}
    settle = float(cfg.get("runtime", {}).get("analysis_settle_seconds", 120))
    for camera_id in known_cameras:
        camera_root = recording_root / camera_id
        if not camera_root.exists():
            continue
        for session_dir in sorted(p for p in camera_root.iterdir() if p.is_dir()):
            if not (session_dir / "SESSION_STOPPED").exists():
                continue
            if time.time() - (session_dir / "SESSION_STOPPED").stat().st_mtime < settle:
                logging.info("Waiting for settled session: %s", session_dir)
                continue
            row = db.get(session_dir)
            if row and row["status"] == "done":
                if row["highlight_path"] and not row["notified_at"]:
                    if notify_highlight(row, cfg, telegram):
                        db.upsert(session_dir, camera_id, notified_at=time.time())
                continue
            segments = sorted(session_dir.glob("segment_*.mp4"))
            if not segments and (session_dir / "recording.mp4").is_file():
                segments = [session_dir / "recording.mp4"]
            if not segments:
                logging.warning("No MP4 recording file found in %s", session_dir)
                continue
            db.upsert(session_dir, camera_id, status="processing", last_error=None)
            logging.info("Analyzing %s (%d segments)", session_dir, len(segments))
            try:
                session_stamp = session_dir.name
                output = highlights_root / camera_id / f"{camera_id}_{session_stamp}_highlight.mp4"
                highlight = make_highlight(session_dir, segments, cfg, output)
                if highlight:
                    db.upsert(session_dir, camera_id, status="done", analysis_finished_at=time.time(),
                              highlight_path=str(highlight), highlight_created_at=time.time(), last_error=None)
                    row = db.get(session_dir)
                    if notify_highlight(row, cfg, telegram):
                        db.upsert(session_dir, camera_id, notified_at=time.time())
                else:
                    db.upsert(session_dir, camera_id, status="done", analysis_finished_at=time.time(),
                              highlight_path=None, highlight_created_at=None, last_error=None)
                    if cfg.get("telegram", {}).get("send_no_motion_notice", False):
                        telegram.send(f"Keine relevanten Bewegungen erkannt: {camera_id}, Sitzung {session_stamp}")
                logging.info("Finished analysis for %s", session_dir)
            except Exception as exc:
                logging.exception("Analysis failed for %s", session_dir)
                db.upsert(session_dir, camera_id, status="failed", last_error=str(exc))
    cleanup_old_files(db, cfg)


if __name__ == "__main__":
    main()
