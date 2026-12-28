#!/usr/bin/env python3
"""Offline motion analysis, event clip assembly, Telegram notification, and retention."""
from __future__ import annotations

import argparse
import collections
from fractions import Fraction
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

from audio_detect import create_detector
from finalizer import ffmpeg_tool
from telegram_bot import camera_name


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

    def _call(self, method, **params):
        token = self.cfg.get("bot_token", "")
        chat_id = self.cfg.get("chat_id", "")
        if not token or token == "PUT_BOT_TOKEN_HERE" or not chat_id or chat_id == "PUT_CHAT_ID_HERE":
            logging.warning("Telegram not configured; message not sent: %s", params.get("text"))
            return None
        data = urllib.parse.urlencode({"chat_id": chat_id, "disable_web_page_preview": "true", **params}).encode()
        try:
            url = f"https://api.telegram.org/bot{token}/{method}"
            with urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=20) as response:
                payload = json.loads(response.read().decode("utf-8"))
            if not payload.get("ok"):
                logging.error("Telegram API rejected message: %s", payload)
                return None
            return payload.get("result") or {}
        except Exception as exc:
            logging.warning("Telegram %s failed (%s)", method, type(exc).__name__)
            return None

    def send(self, text):
        """Return the message id, or None if sending failed."""
        result = self._call("sendMessage", text=text)
        return None if result is None else result.get("message_id", 0)

    def edit(self, message_id, text):
        return self._call("editMessageText", message_id=message_id, text=text) is not None


def run_ffmpeg_decode(path, cfg, frame_callback):
    ffmpeg = ffmpeg_tool(cfg["runtime"], "ffmpeg")
    mcfg = cfg["highlight_video"]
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
    mcfg = cfg["highlight_video"]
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
    ffprobe_path = ffmpeg_tool(cfg["runtime"], "ffprobe")

    command = [
        ffprobe_path,
        "-v", "error", "-show_entries", "format=duration",
        "-of", "default=noprint_wrappers=1:nokey=1", str(path)
    ]

    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=15, check=True)
        return max(0.0, float(result.stdout.strip()))
    except Exception as exc:
        logging.warning("ffprobe failed for %s: %s", path, exc)
        return 0.0


def session_start_time(session_dir):
    """Return the recording start as an aware datetime, if its marker is valid."""
    marker = session_dir / "SESSION_STARTED"
    if not marker.is_file():
        return None
    try:
        value = marker.read_text(encoding="utf-8").strip()
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed
    except (OSError, ValueError):
        logging.warning("Could not parse session start marker: %s", marker)
        return None


def detect_audio_spikes(path, cfg, camera_id, start_time=None):
    """Decode the recording audio and run the same detector as the live analysis."""
    audio_cfg = cfg.get("audio", {})
    if not audio_cfg.get("enabled", True):
        return []

    ffmpeg = ffmpeg_tool(cfg["runtime"], "ffmpeg")
    detector = create_detector(audio_cfg)
    hop_bytes = detector.hop_samples * 2  # signed 16-bit mono
    cooldown = max(0.0, float(audio_cfg.get("cooldown_seconds", 10)))
    command = [
        ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error", "-i", str(path),
        "-vn", "-ac", "1", "-ar", str(detector.sample_rate), "-f", "s16le", "pipe:1"
    ]
    proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    spikes = []
    hops = 0
    last_spike = float("-inf")
    try:
        while True:
            raw = proc.stdout.read(hop_bytes)
            # Ignore a final partial window; it is not comparable to full windows.
            if len(raw) < hop_bytes:
                break
            hops += 1
            result = detector.process(raw)
            if not result or not result["hit"]:
                continue
            offset = max(0.0, (hops * detector.hop_samples - detector.window_samples) / detector.sample_rate)
            label = result["label"] or "Noise"
            if offset - last_spike < cooldown:
                # Same event: keep the strongest detection for the title card.
                if result["score"] is not None and result["score"] > (spikes[-1][2] or 0):
                    spikes[-1] = (spikes[-1][0], label, result["score"])
                continue
            what = (f"RMS={result['rms']:.0f}" if result["score"] is None
                    else f"{result['label']} score={result['score']:.2f}")
            when = f"offset={offset:.1f}s"
            if start_time:
                wall = datetime.fromtimestamp(start_time.timestamp() + offset).astimezone()
                when = f"{wall.strftime('%d.%m.%Y %H:%M:%S')} ({when})"
            logging.info("[%s] audio event at %s: %s", camera_id, when, what)
            spikes.append((offset, label, result["score"]))
            last_spike = offset
    finally:
        if proc.stdout:
            proc.stdout.close()
        try:
            stderr = proc.stderr.read().decode("utf-8", errors="replace")[-1500:] if proc.stderr else ""
        finally:
            proc.wait()
    if proc.returncode != 0:
        raise RuntimeError(f"FFmpeg audio decode failed for {path}: {stderr}")
    logging.info("[%s] %s: audio analysis finished, %d events (%s)", camera_id, path.name, len(spikes), detector.name)
    return spikes


def merge_highlight_events(events, merge_gap):
    """Merge overlapping/nearby motion and audio event windows."""
    merged = []
    for start, end, source in sorted(events, key=lambda item: item[0]):
        if merged and start - merged[-1][1] <= merge_gap:
            old_start, old_end, sources = merged[-1]
            merged[-1] = (old_start, max(old_end, end), sources | {source})
        else:
            merged.append((start, end, {source}))
    return merged


def describe_detections(sources):
    """e.g. 'Motion, Bark (probability 0.62)' for a set of (label, score) tuples."""
    best = {}
    for label, score in sources:
        best[label] = max(best.get(label) or 0, score or 0) or None
    order = sorted(best, key=lambda label: (label != "Motion", label))
    return ", ".join(label if best[label] is None else f"{label} (probability {best[label]:.2f})" for label in order)


def format_video_runtime(seconds):
    """Format an original-recording offset as H:MM:SS or M:SS."""
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours}:{minutes:02d}:{secs:02d}" if hours else f"{minutes}:{secs:02d}"


def probe_video_format(path, cfg):
    ffprobe = ffmpeg_tool(cfg["runtime"], "ffprobe")
    command = [
        ffprobe, "-v", "error", "-select_streams", "v:0",
        "-show_entries", "stream=width,height,r_frame_rate",
        "-of", "json", str(path)
    ]
    result = subprocess.run(command, capture_output=True, text=True, timeout=15, check=True)
    streams = json.loads(result.stdout).get("streams", [])
    if not streams:
        raise RuntimeError(f"No video stream found in {path}")
    stream = streams[0]
    rate = stream.get("r_frame_rate", "25/1")
    try:
        numerator, denominator = rate.split("/", 1)
        fps = float(numerator) / max(1.0, float(denominator))
    except (ValueError, ZeroDivisionError):
        fps = 25.0
    return int(stream["width"]), int(stream["height"]), min(60.0, max(1.0, fps))


def check_timeline(path, cfg, max_seconds):
    """Reject files whose timeline is implausibly long (broken camera timestamps)."""
    ffprobe = ffmpeg_tool(cfg["runtime"], "ffprobe")
    result = subprocess.run(
        [ffprobe, "-v", "error", "-show_entries", "stream=codec_type,duration", "-of", "json", str(path)],
        capture_output=True, text=True, timeout=60, check=True)
    durations = {}
    for stream in json.loads(result.stdout).get("streams", []):
        durations[stream.get("codec_type")] = float(stream.get("duration") or 0)
    if durations.get("video", 0) <= 0 or max(durations.values()) > max_seconds:
        raise RuntimeError(f"Broken timeline in {path.name}: {durations}, allowed up to {max_seconds:.0f}s")


def make_highlight(session_dir, segments, cfg, output_path):
    mcfg = cfg["highlight_video"]
    pre = float(mcfg.get("pre_roll_seconds", 8))
    post = float(mcfg.get("post_roll_seconds", 12))
    min_clip = float(mcfg.get("min_clip_seconds", 8))
    merge_gap = float(mcfg.get("merge_gap_seconds", 5))
    card_seconds = max(0.0, float(mcfg.get("intro_card_seconds", 5)))
    ffmpeg = ffmpeg_tool(cfg["runtime"], "ffmpeg")
    tempdir = Path(tempfile.mkdtemp(prefix="highlight-", dir=str(session_dir)))
    output_parts = []
    expected_seconds = 0.0
    temporary = output_path.with_name(output_path.stem + ".tmp.mp4")
    try:
        clip_num = 0
        recording_offset = 0.0
        for segment in segments:
            duration = ffprobe_duration(segment, cfg)
            if duration <= 0:
                # Must not count as "no motion": the source would be deleted after retention.
                raise RuntimeError(f"Could not read duration for {segment}")
            width, height, fps = probe_video_format(segment, cfg)
            # Exact fraction (e.g. 359/12): a rounded decimal gives clips a different
            # time base than the title cards, which breaks the stream-copy concat.
            rate = str(Fraction(fps).limit_denominator(1001))
            audio_start = session_start_time(session_dir)
            audio_spikes = detect_audio_spikes(segment, cfg, session_dir.parent.name, audio_start)
            motion_events = detect_motion_events(segment, cfg)
            event_windows = [(max(0.0, start - pre), min(duration, end + post), ("Motion", None))
                             for start, end in motion_events]
            for offset, label, score in audio_spikes:
                event_windows.append((max(0.0, offset - pre), min(duration, offset + post), (label, score)))
            merged_events = merge_highlight_events(event_windows, merge_gap)
            audio_only = sum(1 for _start, _end, sources in merged_events if all(label != "Motion" for label, _ in sources))
            combined = sum(1 for _start, _end, sources in merged_events if len({label == "Motion" for label, _ in sources}) > 1)
            logging.info("%s: %d motion events, %d audio spikes, %d highlight intervals (%d audio-only, %d combined)",
                         segment.name, len(motion_events), len(audio_spikes), len(merged_events), audio_only, combined)

            for start, end, sources in merged_events:
                clip_start = max(0.0, start)
                clip_end = min(duration, max(end, clip_start + min_clip))
                clip_duration = clip_end - clip_start
                if clip_duration < 1:
                    continue

                # Each clip and title card is encoded to a common H.264/AAC format,
                # so the concat demuxer can join them reliably even though the card
                # contains silence. The title card shows the clip's offset in the
                # original recording, including preceding source segments.
                if card_seconds > 0:
                    runtime_label = f"Video-Laufzeit {format_video_runtime(recording_offset + clip_start)}"
                    text_file = tempdir / f"card_{clip_num:04d}.txt"
                    text_file.write_text(runtime_label, encoding="utf-8")
                    detail_file = tempdir / f"card_{clip_num:04d}_detail.txt"
                    detail_file.write_text(describe_detections(sources), encoding="utf-8")
                    card_path = tempdir / f"card_{clip_num:04d}.mp4"
                    card_command = [
                        ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
                        "-f", "lavfi", "-i", f"color=c=black:s={width}x{height}:r={rate}:d={card_seconds:.3f}",
                        "-f", "lavfi", "-i", "anullsrc=channel_layout=stereo:sample_rate=48000",
                        "-vf", f"drawtext=fontcolor=white:fontsize=h/18:x=(w-text_w)/2:y=h/2-text_h-h/40:textfile='{text_file.as_posix()}',"
                        f"drawtext=fontcolor=white:fontsize=h/26:x=(w-text_w)/2:y=h/2+h/40:expansion=none:textfile='{detail_file.as_posix()}'",
                        "-t", f"{card_seconds:.3f}", "-r", rate, "-video_track_timescale", "90000",
                        "-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-pix_fmt", "yuv420p",
                        "-c:a", "aac", "-b:a", "128k", "-ar", "48000", "-ac", "2",
                        "-shortest", str(card_path)
                    ]
                    card_result = subprocess.run(card_command, capture_output=True, text=True,
                                                 timeout=max(30, card_seconds * 5))
                    if card_result.returncode != 0 or not card_path.exists() or card_path.stat().st_size <= 1024:
                        raise RuntimeError(f"Failed to create highlight title card: {card_result.stderr[-1000:]}")
                    check_timeline(card_path, cfg, card_seconds + 2)
                    output_parts.append(card_path)
                    expected_seconds += card_seconds

                clip_path = tempdir / f"clip_{clip_num:04d}.mp4"
                command = [
                    ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
                    "-ss", f"{clip_start:.3f}", "-i", str(segment), "-t", f"{clip_duration:.3f}",
                    "-map", "0:v:0", "-map", "0:a:0?", "-vf", f"fps={rate},setpts=N/(({rate})*TB),format=yuv420p",
                    "-video_track_timescale", "90000",
                    "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
                    "-c:a", "aac", "-b:a", "128k", "-ar", "48000", "-ac", "2",
                    "-af", "aresample=async=1:first_pts=0,asetpts=N/SR/TB", "-movflags", "+faststart", str(clip_path)
                ]
                result = subprocess.run(command, capture_output=True, text=True,
                                        timeout=max(60, clip_duration * 5))
                if result.returncode == 0 and clip_path.exists() and clip_path.stat().st_size > 1024:
                    check_timeline(clip_path, cfg, clip_duration + 2)
                    output_parts.append(clip_path)
                    expected_seconds += clip_duration
                    clip_num += 1
                else:
                    raise RuntimeError(f"Failed to encode {describe_detections(sources)} highlight clip from {segment}: {result.stderr[-1000:]}")
            recording_offset += duration

        if not output_parts:
            return None
        output_path.parent.mkdir(parents=True, exist_ok=True)
        concat_file = tempdir / "concat.txt"
        with concat_file.open("w", encoding="utf-8") as handle:
            for part in output_parts:
                escaped = str(part).replace("'", "'\\''")
                handle.write(f"file '{escaped}'\n")
        command = [
            ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
            "-f", "concat", "-safe", "0", "-i", str(concat_file), "-c", "copy", "-movflags", "+faststart",
            str(temporary)
        ]
        result = subprocess.run(command, capture_output=True, text=True, timeout=900)
        if result.returncode != 0:
            raise RuntimeError(f"Failed to concatenate highlight timeline: {result.stderr[-1500:]}")
        check_timeline(temporary, cfg, expected_seconds + len(output_parts) * 0.5 + 5)
        os.replace(temporary, output_path)
        return output_path
    finally:
        temporary.unlink(missing_ok=True)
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


def highlight_link(path, cfg):
    return network_url_for_path(path, cfg) or str(path)


def split_message(lines, limit=4000):
    parts = [""]
    for line in lines:
        if parts[-1] and len(parts[-1]) + len(line) + 1 > limit:
            parts.append("")
        parts[-1] += ("\n" if parts[-1] else "") + line[:limit]
    return parts


class Report:
    """One message for the whole run; it is updated after every analyzed video."""

    def __init__(self, telegram, total):
        self.telegram, self.total, self.message_id = telegram, total, None
        self.entries = {}

    def lines(self, finished=False):
        noun = "Video" if self.total == 1 else "Videos"
        head = (f"Highlight Video Analyse abgeschlossen ({self.total} {noun})." if finished
                else f"Highlight Video Analyse läuft... {self.total} {noun} zu analysieren.")
        return [head, ""] + [f"• {label}: {value}" for label, value in self.entries.values()]

    def start(self):
        self.message_id = self.telegram.send(split_message(self.lines())[0])

    def update(self, key, value):
        self.entries[key] = (self.entries[key][0], value)
        if self.message_id is not None:
            self.telegram.edit(self.message_id, split_message(self.lines())[0])

    def finish(self):
        """Return True if the complete result reached Telegram."""
        first, *rest = split_message(self.lines(finished=True))
        ok = self.message_id is not None and self.telegram.edit(self.message_id, first)
        if not ok:
            ok = self.telegram.send(first) is not None
        for part in rest:
            ok = self.telegram.send(part) is not None and ok
        return ok


def newest_mtime(directory):
    """Age is based on files only, so temporary directories do not rejuvenate a session."""
    times = [p.stat().st_mtime for p in directory.rglob("*") if p.is_file()]
    return max(times) if times else directory.stat().st_mtime


def delete_directory(directory, reason):
    try:
        shutil.rmtree(directory)
        logging.info("Deleted %s: %s", reason, directory)
        return True
    except FileNotFoundError:
        return True
    except OSError:
        logging.exception("Failed deleting %s", directory)
        return False


def cleanup_old_files(db, cfg):
    ccfg = cfg.get("cleanup", {})
    if not ccfg.get("enabled", False):
        logging.info("Cleanup disabled in config; no files will be deleted")
        return
    now = time.time()
    source_days = float(ccfg.get("source_video_days", 7))
    highlight_days = float(ccfg.get("highlight_video_days", 0))  # 0 = keep forever
    failed_days = float(ccfg.get("failed_data_days", 30))        # 0 = keep forever
    log_days = float(ccfg.get("log_days", 7))
    delete_no_highlight = bool(ccfg.get("delete_source_if_no_highlight", True))
    recording_root = Path(cfg["storage"]["network_root_path"]) / "recordings"

    # 1. Processed sessions: remove the whole session folder.
    for row in db.all():
        session_dir = Path(row["session_path"])
        processed = row["status"] == "done" and row["analysis_finished_at"]
        wanted = row["highlight_path"] or delete_no_highlight
        if (processed and wanted and not row["sources_deleted_at"]
                and now - float(row["analysis_finished_at"]) >= source_days * 86400
                and session_dir.parent.parent == recording_root):
            if delete_directory(session_dir, "processed recording"):
                db.upsert(session_dir, row["camera_id"], sources_deleted_at=now)
    root = Path(cfg["storage"]["network_root_path"])
    for label, days, patterns in (
            ("highlight", highlight_days, ["highlights/*/*_highlight.mp4"]),
            # highlights/*/keep_*: KEEP videos saved before they got their own folder
            ("KEEP video", float(ccfg.get("keep_video_days", 0)), ["keeps/*/keep_*.mp4", "highlights/*/keep_*.mp4"]),
            ("alarm video", float(ccfg.get("alarm_video_days", 0)), ["alarms/*/alarm_*.mp4"])):
        if days <= 0:
            continue
        for video in [v for pattern in patterns for v in root.glob(pattern)]:
            try:
                if now - video.stat().st_mtime >= days * 86400:
                    video.unlink()
                    logging.info("Deleted expired %s: %s", label, video)
            except OSError:
                logging.exception("Failed deleting %s", video)

    # 2. Leftovers that will never be processed: unfinished or repeatedly failing sessions, KEEP staging.
    if failed_days > 0:
        for camera_root in recording_root.iterdir():
            if not camera_root.is_dir():
                continue
            staging = camera_root.name == ".keep-staging"
            if camera_root.name.startswith(".") and not staging:
                continue
            for folder in camera_root.iterdir():
                if not folder.is_dir():
                    continue
                if not staging:
                    row = db.get(folder)
                    if (folder / "SESSION_STOPPED").exists() and not (row and row["status"] == "failed"):
                        continue
                try:
                    if now - newest_mtime(folder) >= failed_days * 86400:
                        delete_directory(folder, "unprocessable leftover")
                except OSError:
                    logging.exception("Cannot check %s", folder)

    # 3. Log files written by cron.
    log_dir = Path(ccfg.get("log_dir", "logs"))
    if not log_dir.is_absolute():
        log_dir = Path(__file__).resolve().parent / log_dir
    for log_file in log_dir.glob("*.log*"):
        try:
            if now - log_file.stat().st_mtime >= log_days * 86400:
                log_file.unlink()
                logging.info("Deleted old log: %s", log_file)
        except OSError:
            logging.exception("Failed deleting log %s", log_file)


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
    pending, unsent = [], []
    for camera_id in sorted(known_cameras):
        for session_dir in sorted(p for p in (recording_root / camera_id).iterdir() if p.is_dir()):
            if not (session_dir / "SESSION_STOPPED").exists():
                continue
            row = db.get(session_dir)
            if row and row["status"] == "done":
                if row["highlight_path"] and not row["notified_at"] and Path(row["highlight_path"]).is_file():
                    unsent.append((session_dir, camera_id, Path(row["highlight_path"])))
                continue
            segments = sorted(session_dir.glob("segment_*.mp4"))
            if not segments and (session_dir / "recording.mp4").is_file():
                segments = [session_dir / "recording.mp4"]
            if not segments:
                logging.warning("No MP4 recording file found in %s", session_dir)
                continue
            pending.append((session_dir, camera_id, segments))

    if pending:
        report = Report(telegram, len(pending))
        counts = collections.Counter(camera for _, camera, _ in pending)

        def label(session_dir, camera_id):
            name = camera_name(cfg, camera_id)
            return f"{name} ({session_dir.name})" if counts[camera_id] > 1 else name

        for session_dir, camera_id, _ in pending:
            report.entries[session_dir] = (label(session_dir, camera_id), "⏳")
        for session_dir, camera_id, path in unsent:  # results an earlier run could not send
            report.entries[session_dir] = (f"{camera_name(cfg, camera_id)} (früher, {session_dir.name})",
                                           highlight_link(path, cfg))
        report.start()
        done = [(session_dir, camera_id) for session_dir, camera_id, _ in unsent]
        for session_dir, camera_id, segments in pending:
            db.upsert(session_dir, camera_id, status="processing", last_error=None)
            logging.info("Analyzing %s (%d segments)", session_dir, len(segments))
            try:
                output = highlights_root / camera_id / f"{camera_id}_{session_dir.name}_highlight.mp4"
                highlight = make_highlight(session_dir, segments, cfg, output)
                db.upsert(session_dir, camera_id, status="done", analysis_finished_at=time.time(),
                          highlight_path=str(highlight) if highlight else None,
                          highlight_created_at=time.time() if highlight else None, last_error=None)
                report.update(session_dir, highlight_link(highlight, cfg) if highlight else "keine Ereignisse erkannt")
                if highlight:
                    done.append((session_dir, camera_id))
                logging.info("Finished analysis for %s", session_dir)
            except Exception as exc:
                logging.exception("Analysis failed for %s", session_dir)
                db.upsert(session_dir, camera_id, status="failed", last_error=str(exc))
                report.update(session_dir, "❌ Analyse fehlgeschlagen (siehe Log)")
        if report.finish():
            for session_dir, camera_id in done:
                db.upsert(session_dir, camera_id, notified_at=time.time())
    cleanup_old_files(db, cfg)


if __name__ == "__main__":
    main()
