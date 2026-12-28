#!/usr/bin/env python3
"""Single-input RTSP camera manager: RAM HLS ring, segment-based RECORD/KEEP and audio analysis."""
from __future__ import annotations

import argparse
import json
import logging
import os
import queue
import re
import shutil
import signal
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

try:
    import paho.mqtt.client as mqtt
except ImportError as exc:
    raise SystemExit("Missing paho-mqtt. Install with: pip install 'paho-mqtt>=1.6,<3'") from exc

from alarm import run_video_tap
from audio_detect import LevelDetector, create_detector
from finalizer import FinalizationQueue, concat_ts_segments, ffmpeg_tool
from telegram_bot import VideoBot, save_camera_names


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def redact_sensitive_text(value):
    text = str(value)
    text = re.sub(r"(?i)([?&](?:token|access_token|api_key)=)[^&\s\"'<>]+", r"\1***", text)
    text = re.sub(r"(?i)(rtsp://)[^/@\s]+:[^/@\s]+@", r"\1***@", text)
    return text


def network_url_for_path(path, cfg):
    storage = cfg.get("storage", {})
    local_root = storage.get("network_root_path", "").strip()
    network_root = storage.get("network_root_url", "").strip().rstrip("/")
    if not local_root or not network_root:
        return None
    try:
        rel = Path(path).resolve().relative_to(Path(local_root).resolve())
    except (ValueError, OSError):
        return None
    return network_root + "/" + urllib.parse.quote(rel.as_posix(), safe="/")


def parse_camera_config(payload):
    if not isinstance(payload, dict) or payload.get("origin") != "mqtt-broker" or payload.get("type") != "camera-config":
        raise ValueError("camera config must have origin=mqtt-broker and type=camera-config")
    if type(payload.get("version")) is not int or payload["version"] != 2:
        raise ValueError("unsupported camera config version (expected 2)")
    entries = payload.get("cameras")
    if not isinstance(entries, list):
        raise ValueError("camera config 'cameras' must be an array")
    result = {}
    for item in entries:
        if not isinstance(item, dict):
            raise ValueError("each camera entry must be an object")
        cid = str(item.get("id", "")).strip()
        if not re.fullmatch(r"[A-Za-z0-9_-]+", cid) or cid == "config":
            raise ValueError("camera id must contain letters, numbers, '_' or '-' and cannot be 'config'")
        if cid in result:
            raise ValueError(f"duplicate camera id: {cid}")
        video = str(item.get("video_url") or "").strip()
        screenshot = str(item.get("screenshot_url") or "").strip()
        parsed = urllib.parse.urlsplit(video)
        if parsed.scheme != "rtsp" or not parsed.netloc:
            raise ValueError(f"camera {cid}: video_url must be an absolute RTSP URL")
        if screenshot:
            sp = urllib.parse.urlsplit(screenshot)
            if sp.scheme not in ("http", "https") or not sp.netloc:
                raise ValueError(f"camera {cid}: screenshot_url must be an absolute HTTP(S) URL")
        result[cid] = {"id": cid, "name": str(item.get("name") or "").strip(), "video_url": video, "screenshot_url": screenshot}
    return result


def ffmpeg_input_options(url, runtime):
    return ["-fflags", "+genpts", "-rtsp_transport", runtime.get("rtsp_transport", "tcp"),
            "-analyzeduration", str(int(runtime.get("analyzeduration", 10000000))),
            "-probesize", str(int(runtime.get("probesize", 20000000)))]


def fetch_screenshot(url, timeout=8):
    req = urllib.request.Request(url, headers={"User-Agent": "camera-manager/1"})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        data = response.read(8 * 1024 * 1024)
    if not data.startswith(b"\xff\xd8\xff"):
        raise RuntimeError("camera screenshot endpoint did not return JPEG data")
    return data


def prune_ffmpeg_logs(ring_root, days):
    """Delete old FFmpeg logs of all cameras, including cameras no longer configured."""
    cutoff = time.time() - days * 86400
    for log_file in Path(ring_root).glob("*/ffmpeg_*.log"):
        try:
            if log_file.stat().st_mtime < cutoff: log_file.unlink(missing_ok=True)
        except OSError as exc:
            logging.warning("cannot prune FFmpeg log %s: %s", log_file, exc)


def append_ffmpeg_log(directory, line, max_bytes=10 * 1024 * 1024):
    """One file per day with a size cap (the ring directory lives in RAM)."""
    path = directory / f"ffmpeg_{datetime.now():%Y%m%d}.log"
    try:
        if path.exists() and path.stat().st_size > max_bytes:
            os.replace(path, path.with_suffix(".1.log"))
        with path.open("a", encoding="utf-8") as out: out.write(line)
    except OSError as exc:
        logging.debug("cannot write FFmpeg log %s: %s", path, exc)


class Telegram:
    def __init__(self, cfg): self.cfg = cfg

    def _credentials(self):
        token, chat = self.cfg.get("bot_token", ""), self.cfg.get("chat_id", "")
        if not token or token == "PUT_BOT_TOKEN_HERE" or not chat or chat == "PUT_CHAT_ID_HERE":
            return None
        return token, chat

    @staticmethod
    def _message_id(reply):
        """Truthy message id on success, otherwise False."""
        return reply.get("result", {}).get("message_id", True) if reply.get("ok") else False

    def edit(self, message_id, text, photo):
        """Replace the text of a message (the caption, if it is a photo)."""
        creds = self._credentials()
        if not creds: return False
        token, chat = creds
        method = "editMessageCaption" if photo else "editMessageText"
        data = urllib.parse.urlencode({"chat_id": chat, "message_id": message_id, "caption" if photo else "text": text}).encode()
        try:
            with urllib.request.urlopen(f"https://api.telegram.org/bot{token}/{method}", data=data, timeout=15) as r:
                return bool(json.loads(r.read()).get("ok"))
        except Exception as exc:
            logging.warning("Telegram edit failed (%s)", type(exc).__name__)
            return False

    def send(self, message):
        creds = self._credentials()
        if not creds:
            logging.warning("Telegram not configured; message not sent: %s", message)
            return False
        token, chat = creds
        data = urllib.parse.urlencode({"chat_id": chat, "text": message, "disable_web_page_preview": "true"}).encode()
        try:
            with urllib.request.urlopen(urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage", data=data), timeout=15) as r:
                return self._message_id(json.loads(r.read()))
        except Exception:
            logging.exception("Telegram message failed")
            return False

    def send_photo(self, image, caption):
        creds = self._credentials()
        if not creds: return False
        token, chat = creds
        boundary = "----CameraManagerBoundary7MA4YWxkTrZu0gW"
        body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"chat_id\"\r\n\r\n{chat}\r\n"
                f"--{boundary}\r\nContent-Disposition: form-data; name=\"caption\"\r\n\r\n{caption}\r\n"
                f"--{boundary}\r\nContent-Disposition: form-data; name=\"photo\"; filename=\"camera.jpg\"\r\n"
                "Content-Type: image/jpeg\r\n\r\n").encode() + image + f"\r\n--{boundary}--\r\n".encode()
        req = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendPhoto", data=body,
                                     headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
        try:
            with urllib.request.urlopen(req, timeout=25) as r: return self._message_id(json.loads(r.read()))
        except Exception:
            logging.exception("Telegram photo failed")
            return False


def alarm_state_file(cfg):
    return Path(cfg["storage"]["network_root_path"]) / ".alarm_state.json"


def load_alarm_state(cfg):
    try:
        state = json.loads(alarm_state_file(cfg).read_text(encoding="utf-8"))
        return state if isinstance(state, dict) else {}
    except (OSError, ValueError):
        return {}


ALARM_STATE_LOCK = threading.Lock()


def save_alarm_state(cfg, camera_id, armed):
    """Remember armed cameras, so a restart does not silently disarm them."""
    with ALARM_STATE_LOCK:
        state = load_alarm_state(cfg)
        state[camera_id] = armed
        try:
            alarm_state_file(cfg).write_text(json.dumps(state), encoding="utf-8")
        except OSError as exc:
            logging.warning("Cannot save alarm state: %s", exc)


@dataclass
class Capture:
    """A KEEP or ALARM video that is still collecting; every new trigger moves its end."""
    kind: str
    start: float
    until: float
    max_until: float = float("inf")
    notifier: threading.Thread | None = None
    message_id: object = None
    photo: bool = False
    text: str = ""


@dataclass
class RecordSession:
    folder: Path
    start: float
    stop: float | None = None
    copied: dict = field(default_factory=dict)
    stop_event: threading.Event = field(default_factory=threading.Event)
    thread: threading.Thread | None = None


class CameraPipeline:
    """One FFmpeg input per camera. HLS segments and PCM audio share that input."""
    def __init__(self, camera, cfg, telegram, finalizer, mqtt_client=None):
        self.camera, self.cfg, self.telegram = camera, cfg, telegram
        self.mqtt_client = mqtt_client
        self.finalizer = finalizer
        self.runtime, self.storage = cfg["runtime"], cfg["storage"]
        self.camera_id = camera["id"]
        self.directory = Path(self.storage.get("ring_buffer_dir", "/dev/shm/camera-ring")) / self.camera_id
        self.playlist = self.directory / "index.m3u8"
        self.proc = None
        self.stderr_thread = None
        self.audio_thread = None
        self.lock = threading.RLock()
        self.capture_lock = threading.RLock()
        self.captures = {}  # kind -> Capture that is still collecting
        self.capture_threads = []
        self.last_capture_end = {}
        self.extension_logged = {}
        self.alarm_cfg = cfg.get("alarm", {})
        self.alarm_armed = False
        self.alarm_ready_at = 0.0
        self.alarm_reset = threading.Event()
        self.debug_rms = self.debug_motion = self.debug_next = 0.0
        self.shutting_down = threading.Event()
        self.shutdown_requested_at = None
        self.recording = False
        self.record_finalizing = False
        self.record_session = None
        self.audio_enabled = False
        self.audio_reset = threading.Event()
        self.last_state = "buffering"
        audio_cfg = cfg.get("audio", {})
        self.detector = create_detector(audio_cfg) if audio_cfg.get("enabled", False) else None
        self.last_audio_alert = float("-inf")
        if load_alarm_state(cfg).get(self.camera_id):
            self._arm()

    @property
    def display_name(self):
        return self.camera.get("name") or self.camera_id.capitalize()

    def publish(self, client, state, message="", component="camera"):
        self.last_state = state
        topic = f"{self.cfg['mqtt'].get('topic_prefix', 'cameras').strip('/')}/{self.camera_id}"
        payload = {"camera": self.camera_id, "origin": "camera-manager", "component": component,
                   "state": state, "message": message, "error": message if state == "error" else None,
                   "timestamp": utc_now()}
        try: client.publish(topic, json.dumps(payload, ensure_ascii=False), qos=1, retain=(state == "error" or state == "buffering"))
        except Exception: logging.exception("[%s] MQTT state publish failed", self.camera_id)

    def start_stream(self):
        with self.lock:
            if self.proc is not None and self.proc.poll() is None: return
            self.directory.mkdir(parents=True, exist_ok=True)
            for p in self.directory.iterdir():
                if p.is_file() and not (p.name.startswith("ffmpeg") and p.suffix == ".log"):
                    try: p.unlink()
                    except OSError: logging.warning("[%s] cannot remove stale ring item %s", self.camera_id, p)
            seg = max(2, int(self.storage.get("ring_segment_seconds", 15)))
            count = max(10, int(self.storage.get("ring_list_size", 48)))
            delete = max(2, int(self.storage.get("ring_delete_threshold", 4)))
            ffmpeg = ffmpeg_tool(self.runtime, "ffmpeg")
            cmd = [ffmpeg, "-nostdin", "-hide_banner", "-loglevel", self.runtime.get("ffmpeg_log_level", "warning")]
            cmd += ffmpeg_input_options(self.camera["video_url"], self.runtime)
            cmd += ["-i", self.camera["video_url"],
                    "-map", "0:v:0", "-map", "0:a:0", "-c", "copy", "-f", "hls",
                    "-hls_time", str(seg), "-hls_list_size", str(count), "-hls_delete_threshold", str(delete),
                    "-hls_flags", "delete_segments+append_list+omit_endlist+program_date_time+independent_segments",
                    "-hls_segment_filename", str(self.directory / "segment_%09d.ts"), str(self.playlist),
                    "-map", "0:a:0", "-vn", "-ac", "1", "-ar", str(self.detector.sample_rate if self.detector else 8000),
                    "-f", "s16le", "pipe:1"]
            video_read, video_write = os.pipe()
            cmd += ["-map", "0:v:0", "-an", "-c:v", "copy", "-bsf:v", "dump_extra=freq=keyframe",
                    "-f", "mpegts", f"pipe:{video_write}"]
            try:
                self.proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                             bufsize=0, start_new_session=True, pass_fds=(video_write,))
            except BaseException:
                os.close(video_read)
                raise
            finally:
                os.close(video_write)
            threading.Thread(target=run_video_tap, args=(video_read, ffmpeg, self.alarm_cfg, self._motion_wanted, self._on_motion, self._on_motion_value),
                             daemon=True, name=f"motion-{self.camera_id}").start()
            def drain_stderr(proc=self.proc, directory=self.directory):
                for raw in iter(proc.stderr.readline, b""):
                    # Keep reading even if writing fails, otherwise FFmpeg would block.
                    append_ffmpeg_log(directory, redact_sensitive_text(raw.decode(errors="replace")))
            self.stderr_thread = threading.Thread(target=drain_stderr, daemon=True, name=f"ffmpeg-log-{self.camera_id}")
            self.stderr_thread.start()
            self.audio_thread = threading.Thread(target=self._audio_loop, args=(self.proc,), daemon=True, name=f"audio-{self.camera_id}")
            self.audio_thread.start()
            logging.info("[%s] started single RTSP input (one FFmpeg process; diagnostics %s/ffmpeg_*.log)", self.camera_id, self.directory)

    def _audio_loop(self, proc):
        """Drain FFmpeg's PCM pipe. Must never block: a full pipe stalls the whole stream."""
        detector = self.detector
        if detector: detector.reset()
        needed = detector.hop_samples * 2 if detector else 16000
        pending = bytearray()
        rate = detector.sample_rate if detector else 8000
        hop = needed / 2 / rate
        level = LevelDetector({"sample_rate": rate, "analysis_window_seconds": hop,
                               "minimum_rms": self.alarm_cfg.get("audio_minimum_rms", 800),
                               "spike_multiplier": self.alarm_cfg.get("audio_spike_multiplier", 2.0),
                               # Quiet floor, not loud passages: talking must not raise its own threshold.
                               "baseline_percentile": self.alarm_cfg.get("audio_baseline_percentile", 20),
                               "baseline_seconds": self.alarm_cfg.get("audio_baseline_seconds", 120)})
        while True:
            chunk = proc.stdout.read(needed - len(pending))
            if not chunk:
                break
            pending += chunk
            if len(pending) < needed:
                continue
            raw = bytes(pending); pending.clear()
            if self.alarm_armed and self.alarm_cfg.get("audio_enabled", True):
                try:
                    if self.alarm_reset.is_set():
                        self.alarm_reset.clear(); level.reset()
                    spike = level.process(raw)
                    self._alarm_debug(spike)
                    if spike["hit"]:
                        self.trigger_alarm(f"Geräusch (RMS {spike['rms']:.0f}, Schwelle {spike['threshold']:.0f})")
                except Exception:
                    logging.exception("[%s] alarm audio analysis failed", self.camera_id)
            if not detector or not self.audio_enabled:
                continue
            try:
                if self.audio_reset.is_set():
                    self.audio_reset.clear(); detector.reset()
                result = detector.process(raw)
                if result: self._handle_audio_result(result)
            except Exception:
                logging.exception("[%s] audio analysis failed", self.camera_id)

    def _handle_audio_result(self, result):
        audio_cfg = self.cfg.get("audio", {})
        if audio_cfg.get("debug", False) and self.mqtt_client is not None:
            topic = f"{self.cfg['mqtt'].get('topic_prefix', 'cameras').strip('/')}/{self.camera_id}/audio/debug"
            payload = {"camera": self.camera_id, "origin": "camera-manager", "component": "audio",
                       "state": "debug", "detector": self.detector.name, "spike": bool(result["hit"]),
                       "timestamp": utc_now()}
            for key, digits in (("rms", 1), ("baseline", 1), ("threshold", 2), ("score", 2)):
                if result[key] is not None: payload[key] = round(result[key], digits)
            if result["label"]: payload["label"] = result["label"]
            try: self.mqtt_client.publish(topic, json.dumps(payload), qos=0, retain=False)
            except Exception: logging.debug("[%s] audio debug MQTT publish failed", self.camera_id)
        now = time.monotonic()
        if not result["hit"] or now - self.last_audio_alert < float(audio_cfg.get("cooldown_seconds", 120)):
            return
        self.last_audio_alert = now
        if result["score"] is None:
            title = "🔊 Noise spike detected"
            detail = f"RMS: {result['rms']:.0f}; Schwellwert: {result['threshold']:.0f}"
        else:
            title = "🐕 Hundegebell erkannt"
            detail = f"Klasse: {result['label']}; Score: {result['score']:.2f} (Schwelle {result['threshold']:.2f})"
        local_time = datetime.now().astimezone().strftime("%d.%m.%Y %H:%M")
        msg = f"{title}\nKamera: {self.display_name}\n{detail}\nZeit: {local_time}"
        logging.info("[%s] audio event: %s", self.camera_id, detail)
        if audio_cfg.get("telegram_enabled", True):
            # Screenshot and Telegram can take many seconds; keep them off the audio thread.
            threading.Thread(target=self._send_audio_alert, args=(msg,), daemon=True,
                             name=f"alert-{self.camera_id}").start()

    def _send_audio_alert(self, msg):
        image_url = self.camera.get("screenshot_url", "")
        try:
            if image_url:
                image = fetch_screenshot(image_url, float(self.runtime.get("screenshot_timeout_seconds", 8)))
                if not self.telegram.send_photo(image, msg): self.telegram.send(msg + "\n(Screenshot konnte nicht gesendet werden.)")
            else: self.telegram.send(msg)
        except Exception as exc:
            logging.warning("[%s] screenshot retrieval failed (%s)", self.camera_id, type(exc).__name__)
            self.telegram.send(msg + "\n(Screenshot nicht verfügbar.)")

    def _playlist_entries(self):
        try: lines = self.playlist.read_text(errors="replace").splitlines()
        except OSError: return []
        result=[]; ts=None; duration=None
        for line in lines:
            if line.startswith("#EXT-X-PROGRAM-DATE-TIME:"):
                try: ts=datetime.fromisoformat(line.split(":",1)[1].replace("Z", "+00:00")).timestamp()
                except ValueError: ts=None
            elif line.startswith("#EXTINF:"):
                try: duration=float(line.split(":",1)[1].split(",",1)[0])
                except ValueError: duration=None
            elif line and not line.startswith("#") and duration is not None:
                if ts is not None: result.append((ts,duration,self.directory/Path(line).name))
                if ts is not None: ts += duration
                duration=None
        return result

    @staticmethod
    def _copy_segment(source, destination):
        if destination.exists(): return True
        partial = destination.with_name(destination.name + ".part")
        try:
            # RECORD's segments_ts directory is created lazily; KEEP uses its
            # staging directory. Ensure the parent exists for both paths.
            destination.parent.mkdir(parents=True, exist_ok=True)
            with source.open("rb") as src, partial.open("wb") as dst: shutil.copyfileobj(src,dst,1024*1024)
            os.replace(partial, destination)  # a half-copied segment never gets the final name
            return True
        except OSError as exc:
            if not isinstance(exc, FileNotFoundError):
                logging.warning("cannot copy segment %s: %s", source.name, exc)
            try: partial.unlink(missing_ok=True)
            except OSError: pass
            return False

    @staticmethod
    def _segment_key(source):
        # FFmpeg restarts numbering after a reconnect, so the file name alone is not unique.
        try: return source.name, source.stat().st_mtime_ns
        except OSError: return None

    def _copy_record_segments(self, session):
        for ts,dur,src in self._playlist_entries():
            if ts+dur <= session.start or (session.stop is not None and ts >= session.stop): continue
            key=self._segment_key(src)
            if key is None or key in session.copied: continue
            dest=session.folder/"segments_ts"/f"segment_{int(ts*1000)}.ts"
            if self._copy_segment(src,dest): session.copied[key]=(ts,dur,dest)

    def _record_copy_loop(self, session):
        while not session.stop_event.is_set():
            try: self._copy_record_segments(session)
            except Exception: logging.exception("[%s] segment copy failed", self.camera_id)
            session.stop_event.wait(.35)

    def start_recording(self, client):
        with self.lock:
            if self.shutting_down.is_set():
                self.publish(client,"error","Service is shutting down","recording"); return
            if self.record_finalizing:
                self.publish(client,"finalizing","Previous recording is still being finalized","recording"); return
            if self.recording:
                self.publish(client,"recording","Recording already active","recording"); return
            root=Path(self.storage["network_root_path"])/"recordings"/self.camera_id
            stamp=datetime.now().strftime("%Y%m%d_%H%M%S"); folder=root/stamp
            folder.mkdir(parents=True,exist_ok=False)
            (folder/"SESSION_STARTED").write_text(utc_now()+"\n")
            session=RecordSession(folder, time.time())
            session.thread=threading.Thread(target=self._record_copy_loop,args=(session,),daemon=True,name=f"record-copy-{self.camera_id}")
            self.record_session=session; self.recording=True
            session.thread.start()
        logging.info("[%s] RECORD started (directory=%s)", self.camera_id, folder)
        self.publish(client,"recording",f"Recording from shared ring buffer; session {stamp}","recording")

    def stop_recording(self, client, reason="MQTT STOP"):
        """Mark the session as ended and hand it to the finalizer; returns immediately."""
        with self.lock:
            if not self.recording:
                if self.record_finalizing: self.publish(client,"finalizing","Recording is being finalized","recording")
                else: self.publish(client,"idle","Not recording","recording")
                return
            session=self.record_session
            session.stop=time.time(); self.recording=False; self.record_finalizing=True
            # Publish before queueing so "finalizing" can never overtake the final state.
            self.publish(client,"finalizing",reason,"recording")
        logging.info("[%s] RECORD stop requested (%s; copied_so_far=%d)", self.camera_id, reason, len(session.copied))
        self.finalizer.submit(f"RECORD {self.camera_id}/{session.folder.name}",
                              lambda: self._finalize_recording(client, session, reason))

    def _stream_alive(self):
        proc=self.proc
        return proc is not None and proc.poll() is None

    def _segment_wait_seconds(self):
        return max(20,int(self.storage.get("ring_segment_seconds",15))+10)

    def _wait_for_stop_segment(self, session):
        deadline=session.stop+self._segment_wait_seconds()
        while time.time()<deadline and self._stream_alive():
            if any(ts+dur > session.stop for ts,dur,_ in list(session.copied.values())): return
            if any(ts+dur > session.stop for ts,dur,_ in self._playlist_entries()): return
            time.sleep(.35)

    def _finalize_recording(self, client, session, reason):
        """Runs on the finalization worker."""
        state, message = "error", "Recording finalization failed"
        try:
            self._wait_for_stop_segment(session)
            session.stop_event.set()
            while session.thread.is_alive():
                session.thread.join(timeout=10)
                if session.thread.is_alive(): logging.warning("[%s] still waiting for segment copy (slow NAS?)", self.camera_id)
            self._copy_record_segments(session)  # final pass over the playlist
            if not session.copied:
                logging.error("[%s] RECORD has no copied segments (playlist %s, %d entries)",
                              self.camera_id, self.playlist, len(self._playlist_entries()))
            concat_ts_segments(ffmpeg_tool(self.runtime, "ffmpeg"), list(session.copied.values()),
                               session.folder/"recording.mp4", session.folder/"recording_concat.txt",
                               float(self.runtime.get("recording_finalize_timeout_seconds", 900)))
            (session.folder/"SESSION_STOPPED").write_text(utc_now()+"\n")
            shutil.rmtree(session.folder/"segments_ts", ignore_errors=True)
            state, message = "idle", reason
        except Exception as exc:
            message=str(exc); logging.exception("[%s] recording finalization failed; TS segments kept in %s", self.camera_id, session.folder)
        finally:
            session.stop_event.set()
            with self.lock:
                self.record_session=None; self.record_finalizing=False
                self.publish(client,state,message,"recording")

    def start_audio(self, client):
        if not self.cfg.get("audio", {}).get("enabled", False):
            self.publish(client, "error", "Audio analysis is disabled globally (audio.enabled=false)", "audio")
            return
        self.audio_reset.set()
        self.audio_enabled = True
        logging.info("[%s] AUDIO analysis started", self.camera_id)
        self.publish(client, "analyzing", "Live audio spike analysis enabled", "audio")

    def stop_audio(self, client):
        self.audio_enabled = False
        logging.info("[%s] AUDIO analysis stopped", self.camera_id)
        self.publish(client, "idle", "Live audio spike analysis disabled", "audio")

    def _arm(self):
        self.alarm_ready_at = time.time() + float(self.alarm_cfg.get("arm_delay_seconds", 30))
        self.alarm_reset.set()
        self.alarm_armed = True

    def start_alarm(self, client):
        if not self.alarm_armed: self._arm()
        save_alarm_state(self.cfg, self.camera_id, True)
        delay = max(0, self.alarm_ready_at - time.time())
        self.publish(client, "armed", f"Alarm armed, active in {delay:.0f}s", "alarm")

    def stop_alarm(self, client):
        """Disarm; a video that is already being collected is still finished."""
        self.alarm_armed = False
        save_alarm_state(self.cfg, self.camera_id, False)
        self.publish(client, "idle", "Alarm disarmed", "alarm")

    def _on_motion_value(self, fraction):
        self.debug_motion = max(self.debug_motion, fraction)

    def _alarm_debug(self, spike):
        """With alarm.debug, publish the measured peaks every 2 s for tuning."""
        if not self.alarm_cfg.get("debug", False) or self.mqtt_client is None: return
        self.debug_rms = max(self.debug_rms, spike["rms"])
        if time.monotonic() < self.debug_next: return
        self.debug_next = time.monotonic() + 2
        topic = f"{self.cfg['mqtt'].get('topic_prefix', 'cameras').strip('/')}/{self.camera_id}/alarm/debug"
        payload = {"origin": "camera-manager", "component": "alarm", "state": "debug",
                   "rms": round(self.debug_rms), "rms_threshold": round(spike["threshold"]),
                   "quiet_floor": round(spike["baseline"]),
                   "motion": round(self.debug_motion, 4),
                   "motion_threshold": float(self.alarm_cfg.get("motion_fraction_threshold", 0.006))}
        self.debug_rms = self.debug_motion = 0.0
        try: self.mqtt_client.publish(topic, json.dumps(payload), qos=0, retain=False)
        except Exception: logging.debug("[%s] alarm debug publish failed", self.camera_id)

    def _motion_wanted(self):
        return self.alarm_armed and bool(self.alarm_cfg.get("motion_enabled", True))

    def _on_motion(self, fraction):
        self.trigger_alarm(f"Bewegung ({fraction:.0%} des Bildes)")

    def trigger_alarm(self, reason):
        """Called from the audio and motion threads; must not block."""
        if not self.alarm_armed or time.time() < self.alarm_ready_at: return
        self._trigger_capture(self.mqtt_client, "alarm", float(self.alarm_cfg.get("pre_seconds", 60)),
                              float(self.alarm_cfg.get("post_seconds", 60)), reason)

    def request_keep(self, client):
        self._trigger_capture(client, "keep", max(0, int(self.storage.get("keep_pre_seconds", 300))),
                              max(1, int(self.storage.get("keep_post_seconds", 300))), "MQTT KEEP")

    def _trigger_capture(self, client, kind, pre, post, reason):
        """Start a KEEP/ALARM video, or move the end of the running one to now + post."""
        with self.capture_lock:
            now = time.time()
            if self.shutting_down.is_set():
                if kind == "keep": self.publish(client, "error", "Service is shutting down", kind)
                return
            capture = self.captures.get(kind)
            if capture and now < capture.max_until:
                capture.until = max(capture.until, min(now + post, capture.max_until))
                # Motion fires several times per second: one line per trigger type every 5 s.
                source = reason.split(" ")[0]
                if kind == "keep" or now - self.extension_logged.get(source, 0) >= 5:
                    self.extension_logged[source] = now
                    limit = " (maximum video length reached)" if capture.until >= capture.max_until else ""
                    logging.warning("[%s] %s extended until %s: %s%s", self.camera_id, kind.upper(),
                                    datetime.fromtimestamp(capture.until).strftime("%H:%M:%S"), reason, limit)
                if kind == "keep": self.publish(client, "keeping", "Existing KEEP capture extended", kind)
                return
            # After a length limit the next video continues where the previous one ended.
            start = max(now - pre, self.last_capture_end.get(kind, 0))
            if kind == "alarm": self.extension_logged = {reason.split(" ")[0]: now}
            capture = Capture(kind, start, now + post)
            if kind == "alarm":
                capture.max_until = start + float(self.alarm_cfg.get("max_video_seconds", 900))
                self.last_capture_end[kind] = capture.max_until
                capture.text = (f"🚨 Einbruchsalarm\nKamera: {self.display_name}\nAuslöser: {reason}\n"
                                f"Zeit: {datetime.now():%d.%m.%Y %H:%M:%S}")
                capture.notifier = threading.Thread(target=self._send_alarm_notice, args=(capture,), daemon=True)
                capture.notifier.start()
            self.captures[kind] = capture
            self.capture_threads = [t for t in self.capture_threads if t.is_alive()]
            thread = threading.Thread(target=self._capture_worker, args=(client, capture, now), daemon=True,
                                      name=f"{kind}-{self.camera_id}")
            self.capture_threads.append(thread)
            if kind == "keep": self.publish(client, "keeping", f"Saving {pre}s pre-roll and {post}s post-roll", kind)
            else:
                logging.warning("[%s] ALARM triggered: %s", self.camera_id, reason)
                self.publish(client, "triggered", reason, kind)
            thread.start()

    def _send_alarm_notice(self, capture):
        url = self.camera.get("screenshot_url", "")
        if url:
            try:
                image = fetch_screenshot(url, float(self.runtime.get("screenshot_timeout_seconds", 8)))
                capture.message_id = self.telegram.send_photo(image, capture.text)
                capture.photo = bool(capture.message_id)
            except Exception as exc:
                logging.warning("[%s] alarm screenshot failed (%s)", self.camera_id, type(exc).__name__)
        if not capture.message_id:
            capture.message_id = self.telegram.send(capture.text)

    def _finish_alarm_notice(self, capture, result):
        if capture.notifier: capture.notifier.join(timeout=60)
        text = f"{capture.text}\n{result}"
        if not (capture.message_id and self.telegram.edit(capture.message_id, text, capture.photo)):
            self.telegram.send(text)

    def _capture_worker(self, client, capture, trigger_ts):
        kind, label = capture.kind, capture.kind.upper()
        stamp = datetime.fromtimestamp(trigger_ts).strftime("%Y%m%d_%H%M%S")
        root = Path(self.storage["network_root_path"])
        staging = root/"recordings"/".keep-staging"/f"{self.camera_id}_{kind}_{stamp}"
        copied = {}; collecting = True; shutdown_deadline = None
        # How long to wait past the end for the last segment (e.g. during a reconnect).
        grace = max(180, int(self.runtime.get("reconnect_max_seconds", 60)) * 2)
        try:
            staging.mkdir(parents=True, exist_ok=False)
            while collecting:
                with self.capture_lock: target = capture.until
                if self.shutting_down.is_set():
                    target = min(target, self.shutdown_requested_at)
                    if shutdown_deadline is None: shutdown_deadline = time.monotonic() + self._segment_wait_seconds()
                max_end = 0
                for ts, dur, src in self._playlist_entries():
                    max_end = max(max_end, ts + dur)
                    if ts + dur <= capture.start or ts >= target: continue
                    key = self._segment_key(src)
                    if key is None or key in copied: continue
                    dest = staging/f"{len(copied):05d}_{src.name}"
                    if self._copy_segment(src, dest): copied[key] = (ts, dur, dest)
                complete = time.time() >= target and max_end >= target
                stop_waiting = (shutdown_deadline is not None
                                and (not self._stream_alive() or time.monotonic() >= shutdown_deadline))
                with self.capture_lock:
                    overdue = time.time() > capture.until + grace
                    # A trigger that arrived during this pass extends the capture instead of being lost.
                    extended = not self.shutting_down.is_set() and capture.until > max(target, time.time())
                    if stop_waiting or overdue or (complete and not extended):
                        if overdue: logging.warning("[%s] %s wait timeout; finalizing available segments", self.camera_id, label)
                        if self.captures.get(kind) is capture:  # not already replaced by a follow-up video
                            del self.captures[kind]
                            if kind == "alarm": self.last_capture_end[kind] = target
                        collecting = False
                if collecting: time.sleep(.5)
            folder = root/("keeps" if kind == "keep" else "alarms")/self.camera_id
            output = folder/f"{kind}_{self.camera_id}_{stamp}.mp4"
            self.publish(client, "finalizing", f"{label} waiting for finalization", kind)
            ordered = self.finalizer.submit(f"{label} {self.camera_id}/{stamp}", lambda: concat_ts_segments(
                ffmpeg_tool(self.runtime, "ffmpeg"), list(copied.values()), output,
                staging/"concat.txt", float(self.runtime.get("keep_finalize_timeout_seconds", 900)))).result()
            shutil.rmtree(staging, ignore_errors=True)
            url = network_url_for_path(output, self.cfg)
            self.publish(client, "finished", f"{output}; {len(ordered)} TS segments", kind)
            if kind == "keep":
                self.telegram.send(f"🎬 KEEP-Video gespeichert\nKamera: {self.display_name}\nVideo: {output.name}\n{url or output}")
            else:
                self._finish_alarm_notice(capture, f"Video: {url or output}")
            logging.info("[%s] %s saved: %s", self.camera_id, label, output)
        except Exception as exc:
            logging.exception("[%s] %s failed; staging files kept in %s", self.camera_id, label, staging)
            self.publish(client, "error", str(exc), kind)
            if kind == "alarm": self._finish_alarm_notice(capture, "⚠️ Video konnte nicht erstellt werden (siehe Log)")
        finally:
            with self.capture_lock:
                if self.captures.get(kind) is capture: del self.captures[kind]

    def busy(self):
        with self.lock: recording = self.recording or self.record_finalizing
        with self.capture_lock: capturing = any(t.is_alive() for t in self.capture_threads)
        return recording or capturing

    def begin_shutdown(self, client):
        """Queue the running RECORD and tell captures to wrap up; the stream keeps running."""
        with self.capture_lock:
            self.shutdown_requested_at = time.time(); self.shutting_down.set()
        self.audio_enabled = False
        if self.recording: self.stop_recording(client, "Service shutdown")

    def wait_for_captures(self):
        with self.capture_lock: threads = list(self.capture_threads)
        for thread in threads: thread.join()

    def stop_stream(self):
        with self.lock:
            proc=self.proc; self.proc=None
        if proc and proc.poll() is None:
            proc.send_signal(signal.SIGINT)
            try: proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.terminate()
                try: proc.wait(timeout=4)
                except subprocess.TimeoutExpired: proc.kill(); proc.wait(timeout=3)
        if self.audio_thread and self.audio_thread.is_alive(): self.audio_thread.join(timeout=3)
        if self.stderr_thread and self.stderr_thread.is_alive(): self.stderr_thread.join(timeout=3)

    def status(self,client):
        self.publish(client, "armed" if self.alarm_armed else "idle",
                     "Alarm armed" if self.alarm_armed else "Alarm disarmed", "alarm")
        alive=self.proc is not None and self.proc.poll() is None
        self.publish(client, "buffering" if alive else "error",
                     "Single RTSP stream running" if alive else "RTSP stream not running", "camera")
        with self.lock:
            if self.record_finalizing: self.publish(client, "finalizing", "Recording is being finalized", "recording")
            elif self.recording: self.publish(client, "recording", "Recording active", "recording")
            else: self.publish(client, "idle", "Not recording", "recording")
        self.publish(client, "analyzing" if self.audio_enabled else "idle",
                     "Live audio spike analysis enabled" if self.audio_enabled else "Live audio spike analysis disabled", "audio")


def main():
    parser=argparse.ArgumentParser(); parser.add_argument("--config",default="config.json"); args=parser.parse_args()
    with open(args.config,encoding="utf-8") as f: cfg=json.load(f)
    logging.basicConfig(level=getattr(logging,cfg.get("runtime",{}).get("log_level","INFO").upper(),logging.INFO),format="%(asctime)s %(levelname)s %(message)s")
    root=Path(cfg["storage"]["network_root_path"])
    for p in (root/"recordings",root/"highlights",root/"keeps",root/"alarms",root/"recordings"/".keep-staging"): p.mkdir(parents=True,exist_ok=True)
    Path(cfg["storage"]["database_path"]).parent.mkdir(parents=True,exist_ok=True)
    telegram=Telegram(cfg.get("telegram",{})); finalizer=FinalizationQueue(); cameras={}; camera_lock=threading.RLock(); config_queue=queue.Queue(); command_queue=queue.Queue(); desired=None; deferred=set()
    subscribed_topics=set(); subscription_lock=threading.Lock(); recent_commands={}; recent_commands_lock=threading.Lock()
    retry_at={}; retry_count={}; stop_all=threading.Event(); m=cfg["mqtt"]; prefix=m.get("topic_prefix","cameras").strip("/"); config_topic=m.get("camera_config_topic",f"{prefix}/config").strip("/")
    try: client=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,client_id=m.get("client_id","camera-manager"))
    except AttributeError: client=mqtt.Client(client_id=m.get("client_id","camera-manager"))
    if m.get("username"): client.username_pw_set(m["username"],m.get("password",""))

    def on_connect(c,*_):
        logging.info("MQTT connected; subscribing to %s",config_topic)
        with subscription_lock:
            subscribed_topics.clear()
            c.subscribe(config_topic,qos=1); subscribed_topics.add(config_topic)
            for cid,pipeline in list(cameras.items()):
                topic=f"{prefix}/{cid}"
                c.subscribe(topic,qos=1); subscribed_topics.add(topic)
                pipeline.publish(c,pipeline.last_state,"MQTT reconnected")

    def on_message(c,userdata,msg):
        # Some brokers (e.g. ioBroker) push all states on connect, ignoring subscriptions.
        if msg.topic!=config_topic and not msg.topic.startswith(prefix+"/"):
            logging.debug("Ignoring unsubscribed topic %s",msg.topic); return
        if msg.topic==config_topic:
            try: config_queue.put(json.loads(msg.payload.decode()))
            except Exception as exc: logging.error("Invalid camera config JSON: %s",exc)
            return
        cid=msg.topic[len(prefix)+1:]
        if cid not in cameras:
            logging.warning("Command for unknown camera topic %s",msg.topic); return
        try:
            payload=json.loads(msg.payload.decode())
            if not isinstance(payload,dict) or payload.get("origin")=="camera-manager": return
            state=str(payload.get("state","" )).lower()
            # QoS 1 can redeliver; also protect against duplicate subscriptions/publications.
            fingerprint=(msg.topic, msg.payload)
            now=time.monotonic()
            with recent_commands_lock:
                previous=recent_commands.get(fingerprint, 0)
                if now-previous < 2.0:
                    logging.warning("[%s] duplicate MQTT command suppressed: %s (dup=%s)",cid,state,bool(getattr(msg,"dup",False)))
                    return
                recent_commands[fingerprint]=now
                for key,seen in list(recent_commands.items()):
                    if now-seen>10: recent_commands.pop(key,None)
            logging.info("[%s] MQTT command received: state=%r origin=%r retained=%s dup=%s", cid,
                         state, payload.get("origin"), bool(getattr(msg, "retain", False)), bool(getattr(msg,"dup",False)))
            command_queue.put((cid,state,payload))
        except Exception:
            logging.exception("MQTT command parsing failed for %s",cid)

    def command_worker():
        while not stop_all.is_set():
            try: cid,state,payload=command_queue.get(timeout=.5)
            except queue.Empty: continue
            pipeline=cameras.get(cid)
            if not pipeline:
                command_queue.task_done()
                continue
            try:
                if state=="start_rec": pipeline.start_recording(client)
                elif state=="stop_rec": pipeline.stop_recording(client)
                elif state=="start_audio": pipeline.start_audio(client)
                elif state=="stop_audio": pipeline.stop_audio(client)
                elif state=="keep": pipeline.request_keep(client)
                elif state=="start_alarm": pipeline.start_alarm(client)
                elif state=="stop_alarm": pipeline.stop_alarm(client)
                elif state=="status": pipeline.status(client)
                else: logging.warning("[%s] ignored unknown command %r",cid,state)
            except Exception:
                logging.exception("[%s] command failed",cid); pipeline.publish(client,"error","Command handling failed")
            finally: command_queue.task_done()

    client.on_connect=on_connect; client.on_message=on_message
    command_thread=threading.Thread(target=command_worker,daemon=True,name="mqtt-command-worker")
    command_thread.start()

    def request_stop(*_):
        stop_all.set()

    def shutdown():
        stop_all.set(); logging.info("Shutting down Camera Manager")
        command_thread.join()
        pipelines=list(cameras.values())
        for p in pipelines:
            try: p.begin_shutdown(client)
            except Exception: logging.exception("[%s] shutdown preparation failed",p.camera_id)
        for p in pipelines: p.wait_for_captures()
        finalizer.close()  # drains every queued job while the ring buffers are still running
        for p in pipelines: p.stop_stream()
        time.sleep(1)  # let the MQTT thread send the final states
        try: client.disconnect()
        except Exception: pass
    for name in ("SIGINT","SIGTERM","SIGHUP"):
        if hasattr(signal,name): signal.signal(getattr(signal,name),request_stop)

    def reconcile():
        nonlocal desired
        if desired is None: return
        for cid,new in desired.items():
            if cid not in cameras:
                p=CameraPipeline(new,cfg,telegram,finalizer,client); cameras[cid]=p; retry_at[cid]=0; retry_count[cid]=0
                topic=f"{prefix}/{cid}"
                with subscription_lock:
                    if topic not in subscribed_topics:
                        client.subscribe(topic,qos=1); subscribed_topics.add(topic)
                try: p.start_stream(); p.publish(client,"buffering","Single RTSP input started")
                except Exception as exc: logging.exception("[%s] stream start failed",cid); p.publish(client,"error",str(exc))
                continue
            p=cameras[cid]
            if p.camera!=new:
                video_changed = p.camera.get("video_url") != new.get("video_url")
                if video_changed and p.busy():
                    if cid not in deferred: logging.info("[%s] video URL change deferred until RECORD/KEEP ends",cid); deferred.add(cid)
                    continue
                if video_changed:
                    p.stop_stream(); p.camera=new; p.start_stream()
                    retry_count[cid]=0; retry_at[cid]=0
                    p.publish(client,"buffering","RTSP video URL changed; shared stream restarted")
                else:
                    # Screenshot URL changes do not interrupt the shared RTSP input.
                    p.camera=new
                    logging.info("[%s] screenshot camera settings updated without stream restart",cid)
                deferred.discard(cid)
        for cid in list(set(cameras)-set(desired)):
            p=cameras[cid]
            if p.busy(): deferred.add(cid); continue
            p.stop_stream(); topic=f"{prefix}/{cid}"
            with subscription_lock:
                if topic in subscribed_topics: client.unsubscribe(topic); subscribed_topics.discard(topic)
            cameras.pop(cid); retry_at.pop(cid,None); retry_count.pop(cid,None); deferred.discard(cid)

    logging.info("Starting Camera Manager; waiting for MQTT camera config v2 on %s",config_topic)
    try:
        client.connect(m["host"],int(m.get("port",1883)),int(m.get("keepalive_seconds",30))); client.loop_start()
        VideoBot(cfg,stop_all).start()
        next_log_prune=0
        while not stop_all.wait(1):
            if time.monotonic()>=next_log_prune:
                next_log_prune=time.monotonic()+3600
                prune_ffmpeg_logs(cfg["storage"].get("ring_buffer_dir","/dev/shm/camera-ring"),
                                  float(cfg.get("cleanup",{}).get("log_days",7)))
            while True:
                try: raw=config_queue.get_nowait()
                except queue.Empty: break
                try:
                    parsed=parse_camera_config(raw)
                    if parsed!=desired: desired=parsed; save_camera_names(cfg,parsed); logging.info("Accepted camera config v2 (%d cameras)",len(parsed))
                except Exception as exc: logging.error("Rejected camera config: %s",redact_sensitive_text(exc))
            reconcile()
            for cid,p in list(cameras.items()):
                if p.proc is not None and p.proc.poll() is not None:
                    code=p.proc.returncode; logging.error("[%s] shared FFmpeg stream exited (code %s)",cid,code)
                    p.proc=None; p.audio_thread=None; p.stderr_thread=None; retry_count[cid]+=1
                    initial=max(1,int(cfg["runtime"].get("reconnect_initial_seconds",5))); maximum=max(initial,int(cfg["runtime"].get("reconnect_max_seconds",60)))
                    delay=min(maximum,initial*2**min(retry_count[cid]-1,10)); retry_at[cid]=time.monotonic()+delay
                    p.publish(client,"error",f"Shared RTSP stream exited (code {code}); retry in {delay}s")
                if p.proc is None and time.monotonic()>=retry_at.get(cid,0):
                    try: p.start_stream(); retry_count[cid]=0; retry_at[cid]=float("inf"); p.publish(client,"buffering","Shared RTSP stream reconnected")
                    except Exception as exc:
                        retry_count[cid]=retry_count.get(cid,0)+1; delay=min(60,5*2**min(retry_count[cid]-1,5)); retry_at[cid]=time.monotonic()+delay
                        logging.exception("[%s] RTSP reconnect failed",cid); p.publish(client,"error",f"RTSP reconnect failed: {exc}; retry in {delay}s")
    finally:
        shutdown(); client.loop_stop()


if __name__=="__main__": main()
