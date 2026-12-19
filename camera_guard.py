#!/usr/bin/env python3
"""MQTT-controlled FFmpeg stream-copy recorder and optional live audio spike monitor."""
from __future__ import annotations

import argparse
import collections
import json
import logging
import os
import queue
import re
import signal
import shutil
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

try:
    import paho.mqtt.client as mqtt
except ImportError as exc:
    raise SystemExit("Missing paho-mqtt. Install it with pip or your OS package manager.") from exc


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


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


def load_config(path):
    with open(path, "r", encoding="utf-8") as handle:
        cfg = json.load(handle)
    return cfg



def redact_sensitive_text(value):
    """Mask camera access tokens before writing FFmpeg diagnostics or MQTT errors."""
    text = str(value)
    return re.sub(r"(?i)([?&](?:token|access_token|api_key)=)[^&\s\"'<>]+", r"\1***", text)


def start_logged_process(command, log_path, **popen_kwargs):
    """Start a subprocess and persist stderr while redacting URL query secrets."""
    proc = subprocess.Popen(command, stderr=subprocess.PIPE, **popen_kwargs)

    def drain_stderr():
        try:
            with open(log_path, "a", encoding="utf-8") as handle:
                for raw_line in iter(proc.stderr.readline, b""):
                    line = raw_line.decode("utf-8", errors="replace")
                    handle.write(redact_sensitive_text(line))
                    handle.flush()
        except Exception:
            logging.exception("Could not write redacted FFmpeg log %s", log_path)
        finally:
            try:
                proc.stderr.close()
            except Exception:
                pass

    log_thread = threading.Thread(target=drain_stderr, daemon=True,
                                  name=f"ffmpeg-log-{proc.pid}")
    log_thread.start()
    return proc, log_thread


def parse_camera_config(payload, config_topic):
    """Validate and normalize the retained ioBroker camera configuration."""
    if not isinstance(payload, dict):
        raise ValueError("camera config must be a JSON object")
    if payload.get("origin") != "mqtt-broker":
        raise ValueError("camera config origin must be 'mqtt-broker'")
    if payload.get("type") != "camera-config":
        raise ValueError("camera config type must be 'camera-config'")
    if type(payload.get("version")) is not int or payload.get("version") != 1:
        raise ValueError("unsupported camera config version")
    entries = payload.get("cameras")
    if not isinstance(entries, list):
        raise ValueError("camera config 'cameras' must be an array")

    cameras = {}
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("each camera entry must be an object")
        camera_id = str(entry.get("id", "")).strip()
        if not camera_id or not re.fullmatch(r"[A-Za-z0-9_-]+", camera_id):
            raise ValueError("camera id must contain only letters, numbers, '_' or '-'")
        if camera_id == "config":
            raise ValueError("camera id 'config' is reserved for the configuration topic")
        if camera_id in cameras:
            raise ValueError(f"duplicate camera id: {camera_id}")
        normalized = {"id": camera_id}
        for key in ("video_main_url", "video_sub_url"):
            url = str(entry.get(key) or "").strip()
            if key == "video_main_url" and not url:
                raise ValueError(f"camera {camera_id}: video_main_url is required")
            if url:
                parsed = urllib.parse.urlsplit(url)
                if parsed.scheme not in ("http", "https", "rtsp") or not parsed.netloc:
                    raise ValueError(f"camera {camera_id}: {key} must be an absolute HTTP(S) or RTSP URL")
            normalized[key] = url
        audio_enabled = entry.get("live_audio_analysis", False)
        if not isinstance(audio_enabled, bool):
            raise ValueError(f"camera {camera_id}: live_audio_analysis must be true or false")
        normalized["live_audio_analysis"] = audio_enabled
        cameras[camera_id] = normalized
    return cameras


def ffmpeg_input_options(url, runtime_cfg):
    """Options placed before -i; RTSP uses TCP and bounded stream probing."""
    options = []
    if url.lower().startswith("rtsp://"):
        options += [
            "-fflags", "+genpts",
            "-rtsp_transport", runtime_cfg.get("rtsp_transport", "tcp"),
            "-analyzeduration", str(int(runtime_cfg.get("analyzeduration", 10000000))),
            "-probesize", str(int(runtime_cfg.get("probesize", 20000000))),
        ]
    return options


def capture_screenshot(ffmpeg_path, url, runtime_cfg):
    """Capture one JPEG from either an RTSP or HTTP input using FFmpeg."""
    command = [ffmpeg_path, "-nostdin", "-hide_banner", "-loglevel", "error"]
    command += ffmpeg_input_options(url, runtime_cfg)
    command += ["-i", url, "-map", "0:v:0", "-frames:v", "1", "-an",
                "-f", "image2pipe", "-vcodec", "mjpeg", "pipe:1"]
    result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            timeout=float(runtime_cfg.get("screenshot_timeout_seconds", 10)))
    if result.returncode != 0 or not result.stdout.startswith(b"\xff\xd8\xff"):
        detail = redact_sensitive_text(result.stderr.decode("utf-8", errors="replace")[-500:])
        raise RuntimeError(f"FFmpeg screenshot failed (exit {result.returncode}): {detail}")
    return result.stdout


class Telegram:
    def __init__(self, cfg):
        self.cfg = cfg

    def _credentials(self):
        token = self.cfg.get("bot_token", "")
        chat_id = self.cfg.get("chat_id", "")
        if not token or token == "PUT_BOT_TOKEN_HERE" or not chat_id or chat_id == "PUT_CHAT_ID_HERE":
            logging.warning("Telegram is not configured")
            return None
        return token, chat_id

    def send(self, text):
        credentials = self._credentials()
        if not credentials:
            logging.warning("Telegram message was not sent: %s", text)
            return False
        token, chat_id = credentials
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        data = urllib.parse.urlencode({"chat_id": chat_id, "text": text, "disable_web_page_preview": "true"}).encode()
        try:
            with urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=15) as response:
                payload = json.loads(response.read().decode("utf-8"))
            if not payload.get("ok"):
                logging.error("Telegram API rejected message: %s", payload)
                return False
            return True
        except Exception:
            logging.exception("Telegram send failed")
            return False

    def send_photo(self, image_bytes, caption):
        """Send an in-memory JPEG to Telegram using sendPhoto."""
        credentials = self._credentials()
        if not credentials:
            return False
        token, chat_id = credentials
        boundary = "----PiCameraMonitorBoundary7MA4YWxkTrZu0gW"
        body = (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="chat_id"\r\n\r\n'
            f"{chat_id}\r\n"
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="caption"\r\n\r\n'
            f"{caption}\r\n"
            f"--{boundary}\r\n"
            'Content-Disposition: form-data; name="photo"; filename="camera.jpg"\r\n'
            "Content-Type: image/jpeg\r\n\r\n"
        ).encode("utf-8") + image_bytes + f"\r\n--{boundary}--\r\n".encode("ascii")
        request = urllib.request.Request(
            f"https://api.telegram.org/bot{token}/sendPhoto",
            data=body,
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"}
        )
        try:
            with urllib.request.urlopen(request, timeout=25) as response:
                payload = json.loads(response.read().decode("utf-8"))
            if not payload.get("ok"):
                logging.error("Telegram sendPhoto rejected: %s", payload)
                return False
            return True
        except Exception:
            logging.exception("Telegram photo send failed")
            return False


class AudioMonitor(threading.Thread):
    def __init__(self, camera, cfg, runtime_cfg, telegram, stop_event, mqtt_client=None, state_getter=None):
        super().__init__(daemon=True, name=f"audio-{camera['id']}")
        self.camera = camera
        self.cfg = cfg
        self.runtime_cfg = runtime_cfg
        self.telegram = telegram
        self.stop_event = stop_event
        self.mqtt_client = mqtt_client
        self.state_getter = state_getter or (lambda: "recording")
        self.proc = None
        self.last_alert = 0.0
        self.baseline = collections.deque(maxlen=max(10, int(cfg.get("baseline_seconds", 60))))
        self.rate = int(cfg.get("sample_rate", 8000))
        self.window = max(0.25, float(cfg.get("analysis_window_seconds", 1.0)))

    def stop(self):
        self.stop_event.set()
        proc = self.proc
        if proc and proc.poll() is None:
            try:
                proc.terminate()
            except Exception:
                pass

    def run(self):
        ffmpeg = self.runtime_cfg.get("ffmpeg_path", "/usr/bin/ffmpeg")
        url = self.camera.get("video_sub_url") or self.camera["video_main_url"]
        samples_per_window = int(self.rate * self.window)
        bytes_per_window = samples_per_window * 2
        retry_delay = 5
        logging.info("[%s] starting optional live audio analysis", self.camera["id"])
        while not self.stop_event.is_set():
            command = [ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error"]
            command += ffmpeg_input_options(url, self.runtime_cfg)
            command += ["-i", url, "-vn", "-ac", "1", "-ar", str(self.rate),
                        "-f", "s16le", "pipe:1"]
            try:
                self.proc = subprocess.Popen(command, stdout=subprocess.PIPE,
                                             stderr=subprocess.DEVNULL, bufsize=0)
                while not self.stop_event.is_set():
                    raw = self._read_exact(self.proc.stdout, bytes_per_window)
                    if not raw:
                        break
                    import array
                    values = array.array("h")
                    values.frombytes(raw)
                    if os.sys.byteorder != "little":
                        values.byteswap()
                    if not values:
                        continue
                    rms = (sum(v * v for v in values) / len(values)) ** 0.5
                    now = time.monotonic()
                    baseline = sorted(self.baseline)[len(self.baseline) // 2] if self.baseline else 0
                    threshold = max(float(self.cfg.get("minimum_rms", 1800)),
                                    baseline * float(self.cfg.get("spike_multiplier", 3.0)))
                    is_spike = len(self.baseline) >= 5 and rms >= threshold
                    if self.cfg.get("debug", False) and self.mqtt_client is not None:
                        topic = (f"{self.runtime_cfg.get('mqtt_topic_prefix', 'cameras')}/"
                                 f"{self.camera['id']}")
                        payload = {
                            "camera": self.camera["id"], "origin": "camera-manager",
                            "component": "audio", "state": self.state_getter(),
                            "audio": {"rms": round(rms, 1), "baseline_rms": round(baseline, 1),
                                      "threshold": round(threshold, 1), "spike": bool(is_spike),
                                      "baseline_samples": len(self.baseline),
                                      "sample_rate": self.rate, "window_seconds": self.window},
                            "timestamp": utc_now()
                        }
                        try:
                            self.mqtt_client.publish(topic, json.dumps(payload), qos=0, retain=False)
                        except Exception:
                            logging.exception("[%s] failed to publish audio debug values", self.camera["id"])
                    if not is_spike:
                        self.baseline.append(rms)
                    cooldown = float(self.cfg.get("cooldown_seconds", 120))
                    if is_spike and now - self.last_alert >= cooldown:
                        self.last_alert = now
                        msg = (f"🔊 Noise spike detected\n"
                               f"Kamera: {self.camera['id']}\n"
                               f"RMS: {rms:.0f}; Schwellwert: {threshold:.0f}\n"
                               f"Zeit: {utc_now()}\n"
                               "Hinweis: Lautstärkespitze, keine zuverlässige Bellerkennung.")
                        if self.cfg.get("telegram_enabled", True):
                            screenshot_stream_url = self.camera.get("video_main_url", "").strip()
                            if screenshot_stream_url:
                                try:
                                    image_bytes = capture_screenshot(ffmpeg, screenshot_stream_url, self.runtime_cfg)
                                    if not self.telegram.send_photo(image_bytes, msg):
                                        logging.error("[%s] Telegram screenshot notification failed; sending text alert", self.camera["id"])
                                        self.telegram.send(msg + "\n(Screenshot konnte nicht gesendet werden.)")
                                except Exception:
                                    logging.exception("[%s] screenshot retrieval/send failed; sending text alert instead",
                                                      self.camera["id"])
                                    self.telegram.send(msg + "\n(Screenshot konnte nicht abgerufen/gesendet werden.)")
                            else:
                                self.telegram.send(msg)
                        logging.info("[%s] audio spike rms=%.0f threshold=%.0f", self.camera["id"], rms, threshold)
                if self.proc and self.proc.poll() is None:
                    self.proc.terminate()
                    try:
                        self.proc.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        self.proc.kill()
                if not self.stop_event.is_set():
                    logging.warning("[%s] audio stream ended; reconnecting in %ss", self.camera["id"], retry_delay)
                    self.stop_event.wait(retry_delay)
            except Exception:
                logging.exception("[%s] audio monitor failed; reconnecting", self.camera["id"])
                self.stop_event.wait(retry_delay)
            finally:
                if self.proc and self.proc.poll() is None:
                    self.proc.kill()
                    self.proc.wait()
                self.proc = None
        logging.info("[%s] audio monitor stopped", self.camera["id"])

    @staticmethod
    def _read_exact(stream, count):
        chunks = []
        remaining = count
        while remaining:
            chunk = stream.read(remaining)
            if not chunk:
                return b""
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)


class CameraRecorder:
    def __init__(self, camera, cfg, telegram):
        self.camera = camera
        self.cfg = cfg
        self.telegram = telegram
        self.lock = threading.RLock()
        self.proc = None
        self.log_thread = None
        self.session_dir = None
        self.audio_thread = None
        self.audio_stop = threading.Event()
        self.last_state = "stopped"
        self.desired_recording = False
        self.retry_count = 0

    @property
    def camera_id(self):
        return self.camera["id"]

    def _publish_state(self, client, state, message=""):
        self.last_state = state
        topic = f"{self.cfg['mqtt'].get('topic_prefix', 'cameras')}/{self.camera_id}"
        payload = json.dumps({
            "camera": self.camera_id,
            "origin": "camera-manager",
            "component": "recording",
            "state": state,
            "message": message,
            "error": message if state == "error" else None,
            "timestamp": utc_now()
        }, ensure_ascii=False)
        try:
            client.publish(topic, payload, qos=1, retain=True)
        except Exception:
            logging.exception("[%s] failed to publish state", self.camera_id)

    def start(self, client, automatic=False):
        with self.lock:
            if not automatic:
                # MQTT START is idempotent. Once a start has been requested, only
                # the supervisor may retry a failed FFmpeg process.
                if self.desired_recording:
                    if self.proc and self.proc.poll() is None:
                        self._publish_state(client, "recording", "Already recording")
                    else:
                        self._publish_state(client, "starting", "Recording start/reconnect already pending")
                    return
                self.desired_recording = True
                self.retry_count = 0
            if self.proc and self.proc.poll() is None:
                self._publish_state(client, "recording", "Already recording")
                return
            try:
                storage = self.cfg["storage"]
                session_id = datetime.now().strftime("%Y%m%d_%H%M%S")
                self.session_dir = Path(storage["network_root_path"]) / "recordings" / self.camera_id / session_id
                self.session_dir.mkdir(parents=True, exist_ok=False)
                (self.session_dir / "SESSION_STARTED").write_text(utc_now() + "\n", encoding="utf-8")
                output = str(self.session_dir / "segment_%06d.mp4")
            except Exception as exc:
                logging.exception("[%s] could not prepare recording directory", self.camera_id)
                self._publish_state(client, "error", f"Could not prepare recording directory: {exc}")
                self.session_dir = None
                return
            command = [
                self.cfg["runtime"].get("ffmpeg_path", "/usr/bin/ffmpeg"),
                "-nostdin", "-hide_banner", "-loglevel",
                self.cfg["runtime"].get("ffmpeg_log_level", "warning"),
                *ffmpeg_input_options(self.camera.get("video_sub_url") or self.camera["video_main_url"], self.cfg["runtime"]),
                "-i", self.camera.get("video_sub_url") or self.camera["video_main_url"],
                "-map", "0:v:0", "-map", "0:a:0?",
                "-c", "copy", "-f", "segment",
                "-segment_time", str(int(storage.get("segment_seconds", 300))),
                "-reset_timestamps", "1", "-segment_format", "mp4",
                output
            ]
            logging.info("[%s] starting recording (input URL redacted)", self.camera_id)
            try:
                self.proc, self.log_thread = start_logged_process(
                    command, self.session_dir / "ffmpeg.log", stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL)
            except Exception as exc:
                logging.exception("[%s] FFmpeg could not start", self.camera_id)
                self._publish_state(client, "error", f"FFmpeg could not start: {exc}")
                self.proc = None
                return
            startup_wait = float(self.cfg["runtime"].get("recording_startup_wait_seconds", 3))
            time.sleep(max(0.2, startup_wait))
            if self.proc.poll() is not None:
                exit_code = self.proc.returncode
                if self.log_thread:
                    self.log_thread.join(timeout=2)
                log_tail = ""
                try:
                    log_tail = (self.session_dir / "ffmpeg.log").read_text(encoding="utf-8", errors="replace")[-1200:]
                except Exception:
                    pass
                detail = f"FFmpeg exited during startup (exit code {exit_code})."
                if log_tail.strip():
                    detail += f" FFmpeg: {log_tail.strip()[-800:]}"
                self._publish_state(client, "error", detail)
                self.proc = None
                self.log_thread = None
                return
            self._publish_state(client, "recording", f"Session {session_id}")
            if self.cfg.get("audio", {}).get("enabled", False) and self.camera.get("live_audio_analysis", False):
                self.audio_stop.clear()
                self.audio_thread = AudioMonitor(
                    self.camera, self.cfg["audio"],
                    {**self.cfg["runtime"], "mqtt_topic_prefix": self.cfg["mqtt"].get("topic_prefix", "cameras")},
                    self.telegram, self.audio_stop, client, lambda: self.last_state
                )
                self.audio_thread.start()

    def stop(self, client, reason="MQTT STOP"):
        with self.lock:
            self.desired_recording = False
            self.retry_count = 0
            if self.proc is None:
                self.audio_stop.set()
                self._publish_state(client, "stopped", "Not recording")
                return
            proc = self.proc
            session_dir = self.session_dir
            self.audio_stop.set()
            if self.audio_thread and self.audio_thread.is_alive():
                self.audio_thread.stop()
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT)
                timeout = float(self.cfg["runtime"].get("shutdown_timeout_seconds", 20))
                try:
                    proc.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    logging.warning("[%s] FFmpeg did not stop cleanly; sending terminate", self.camera_id)
                    proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=3)
            self.proc = None
            if self.log_thread:
                self.log_thread.join(timeout=2)
                self.log_thread = None
            if self.audio_thread and self.audio_thread.is_alive():
                self.audio_thread.join(timeout=4)
            self.audio_thread = None
            if session_dir:
                (session_dir / "SESSION_STOPPED").write_text(utc_now() + "\n", encoding="utf-8")
            self._publish_state(client, "stopped", reason)

    def status(self, client):
        with self.lock:
            running = self.proc is not None and self.proc.poll() is None
            self._publish_state(client, "recording" if running else "stopped")



class RingBuffer:
    """Always-on main-stream HLS ring buffer plus per-camera KEEP capture."""
    def __init__(self, camera, cfg, telegram):
        self.camera = camera
        self.cfg = cfg
        self.telegram = telegram
        self.runtime = cfg["runtime"]
        self.storage = cfg["storage"]
        self.camera_id = camera["id"]
        self.directory = Path(self.storage.get("ring_buffer_dir", "/dev/shm/camera-ring")) / self.camera_id
        self.playlist = self.directory / "index.m3u8"
        self.proc = None
        self.log_thread = None
        self.log_path = None
        self.lock = threading.RLock()
        self.keep_lock = threading.RLock()
        self.keep_active = False
        self.keep_start = None
        self.keep_until = None
        self.keep_cancel = threading.Event()
        self.keep_thread = None

    def _prune_ffmpeg_logs(self):
        """Keep ring-buffer diagnostics bounded by age and file count."""
        retention_days = max(1, int(self.storage.get("ring_log_retention_days", 7)))
        max_files = max(1, int(self.storage.get("ring_log_max_files", 20)))
        cutoff = time.time() - retention_days * 86400
        logs = sorted(self.directory.glob("ffmpeg*.log"), key=lambda path: path.stat().st_mtime, reverse=True)
        kept = 0
        for path in logs:
            try:
                expired = path.stat().st_mtime < cutoff
                over_limit = kept >= max_files
                if expired or over_limit:
                    path.unlink(missing_ok=True)
                    logging.debug("[%s] pruned old ring-buffer log %s", self.camera_id, path.name)
                else:
                    kept += 1
            except OSError as exc:
                logging.warning("[%s] could not prune ring-buffer log %s: %s", self.camera_id, path, exc)

    def start(self):
        with self.lock:
            if self.proc is not None and self.proc.poll() is None:
                return
            self.directory.mkdir(parents=True, exist_ok=True)
            # The RAM cache is disposable, but FFmpeg diagnostic logs are retained
            # across restarts and pruned separately using age and count limits.
            for item in self.directory.iterdir():
                if not item.is_file() or (item.name.startswith("ffmpeg") and item.suffix == ".log"):
                    continue
                try:
                    item.unlink()
                except OSError:
                    logging.warning("[%s] could not remove stale ring file %s", self.camera_id, item)
            self._prune_ffmpeg_logs()
            segment_seconds = max(2, int(self.storage.get("ring_segment_seconds", 15)))
            list_size = max(10, int(self.storage.get("ring_list_size", 48)))
            delete_threshold = max(2, int(self.storage.get("ring_delete_threshold", 4)))
            url = self.camera["video_main_url"]
            ffmpeg = self.runtime.get("ffmpeg_path", "/usr/bin/ffmpeg")
            command = [ffmpeg, "-nostdin", "-hide_banner", "-loglevel",
                       self.runtime.get("ffmpeg_log_level", "warning")]
            command += ffmpeg_input_options(url, self.runtime)
            command += ["-i", url, "-map", "0:v:0", "-map", "0:a:0?", "-c", "copy",
                        "-f", "hls", "-hls_time", str(segment_seconds),
                        "-hls_list_size", str(list_size),
                        "-hls_delete_threshold", str(delete_threshold),
                        "-hls_flags", "delete_segments+append_list+omit_endlist+program_date_time+independent_segments",
                        "-hls_segment_filename", str(self.directory / "segment_%09d.ts"),
                        str(self.playlist)]
            log_stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            log_path = self.directory / f"ffmpeg_{log_stamp}_{os.getpid()}.log"
            self.log_path = log_path
            logging.info("[%s] starting permanent main-stream ring buffer (FFmpeg log: %s)",
                         self.camera_id, log_path)
            try:
                self.proc, self.log_thread = start_logged_process(
                    command, log_path, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
            except Exception:
                self.log_thread = None
                self.log_path = None
                raise

    def stop(self):
        self.keep_cancel.set()
        with self.lock:
            proc = self.proc
            self.proc = None
            if proc and proc.poll() is None:
                proc.send_signal(signal.SIGINT)
                try:
                    proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    proc.terminate()
                    try:
                        proc.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=3)
            if self.log_thread:
                self.log_thread.join(timeout=2)
                self.log_thread = None
        if self.keep_thread and self.keep_thread.is_alive():
            self.keep_thread.join(timeout=5)

    def publish_state(self, client, state, message="", component="ring_buffer"):
        topic = f"{self.cfg['mqtt'].get('topic_prefix', 'cameras')}/{self.camera_id}"
        payload = json.dumps({
            "camera": self.camera_id,
            "origin": "camera-manager",
            "component": component,
            "state": state,
            "message": message,
            "error": message if state == "error" else None,
            "timestamp": utc_now(),
        }, ensure_ascii=False)
        try:
            # Errors are retained so ioBroker can still see them after a reconnect.
            # A successful buffering status replaces a retained ring-buffer error.
            client.publish(topic, payload, qos=1, retain=(state == "error" or state == "buffering"))
        except Exception:
            logging.exception("[%s] failed to publish %s state", self.camera_id, component)

    def request_keep(self, client):
        now = datetime.now(timezone.utc)
        pre = max(0, int(self.storage.get("keep_pre_seconds", 300)))
        post = max(1, int(self.storage.get("keep_post_seconds", 300)))
        with self.keep_lock:
            if self.keep_active:
                self.keep_until = max(self.keep_until, now.timestamp() + post)
                self.publish_state(client, "keeping", "Existing KEEP capture extended", "keep")
                logging.info("[%s] KEEP requested during active capture; extending window", self.camera_id)
                return
            self.keep_active = True
            self.keep_start = now.timestamp() - pre
            self.keep_until = now.timestamp() + post
            self.keep_cancel.clear()
            self.keep_thread = threading.Thread(target=self._keep_worker, args=(client, now),
                                                daemon=True, name=f"keep-{self.camera_id}")
            self.keep_thread.start()
        self.publish_state(client, "keeping", f"Saving {pre}s before and {post}s after trigger", "keep")
        logging.info("[%s] KEEP requested; capturing pre/post-roll", self.camera_id)

    def _playlist_entries(self):
        try:
            lines = self.playlist.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            return []
        entries = []
        program_time = None
        duration = None
        for line in lines:
            if line.startswith("#EXT-X-PROGRAM-DATE-TIME:"):
                value = line.split(":", 1)[1].strip()
                try:
                    program_time = datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
                except ValueError:
                    program_time = None
            elif line.startswith("#EXTINF:"):
                try:
                    duration = float(line.split(":", 1)[1].split(",", 1)[0])
                except ValueError:
                    duration = None
            elif line and not line.startswith("#") and duration is not None:
                name = Path(line.strip()).name
                if program_time is not None and name:
                    entries.append((program_time, duration, self.directory / name))
                    program_time += duration
                duration = None
        return entries

    def _keep_worker(self, client, trigger):
        pre = max(0, int(self.storage.get("keep_pre_seconds", 300)))
        initial_post = max(1, int(self.storage.get("keep_post_seconds", 300)))
        start_ts = trigger.timestamp() - pre
        job_stamp = trigger.strftime("%Y%m%d_%H%M%S")
        staging_root = Path(self.storage["network_root_path"]) / "recordings" / ".keep-staging"
        staging = staging_root / f"{self.camera_id}_{job_stamp}"
        copied = {}
        hard_timeout = max(120, int(self.runtime.get("reconnect_max_seconds", 60)) * 2)
        try:
            staging.mkdir(parents=True, exist_ok=False)
            last_target_end = trigger.timestamp() + initial_post
            while not self.keep_cancel.is_set():
                with self.keep_lock:
                    target_end = self.keep_until if self.keep_until is not None else last_target_end
                last_target_end = target_end
                entries = self._playlist_entries()
                max_end = 0.0
                for seg_start, seg_duration, source in entries:
                    seg_end = seg_start + seg_duration
                    max_end = max(max_end, seg_end)
                    if seg_end <= start_ts or seg_start >= target_end or source.name in copied:
                        continue
                    if not source.exists():
                        continue
                    destination = staging / f"{len(copied):05d}_{source.name}"
                    try:
                        shutil.copy2(source, destination)
                        copied[source.name] = (seg_start, seg_duration, destination)
                    except FileNotFoundError:
                        # HLS may have retired a segment between playlist read and copy.
                        continue
                now_ts = time.time()
                if now_ts >= target_end and max_end >= target_end:
                    break
                if now_ts >= target_end + hard_timeout:
                    logging.warning("[%s] KEEP post-roll timed out; finalizing available segments", self.camera_id)
                    break
                self.keep_cancel.wait(0.75)

            if self.keep_cancel.is_set():
                self.publish_state(client, "cancelled", "KEEP capture cancelled during shutdown", "keep")
                shutil.rmtree(staging, ignore_errors=True)
                return
            ordered = sorted(copied.values(), key=lambda item: item[0])
            if not ordered:
                raise RuntimeError("No completed HLS segments were available for KEEP capture")
            concat_file = staging / "concat.txt"
            with concat_file.open("w", encoding="utf-8") as handle:
                for _, _, path in ordered:
                    escaped = str(path.resolve()).replace("'", "'\\''")
                    handle.write(f"file '{escaped}'\n")
            output_dir = Path(self.storage["network_root_path"]) / "highlights" / self.camera_id
            output_dir.mkdir(parents=True, exist_ok=True)
            output = output_dir / f"keep_{self.camera_id}_{job_stamp}.mp4"
            command = [self.runtime.get("ffmpeg_path", "/usr/bin/ffmpeg"),
                       "-nostdin", "-hide_banner", "-loglevel", "warning",
                       "-f", "concat", "-safe", "0", "-i", str(concat_file),
                       "-map", "0", "-c", "copy", "-movflags", "+faststart", str(output)]
            result = subprocess.run(command, stdin=subprocess.DEVNULL,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                                    timeout=float(self.runtime.get("keep_finalize_timeout_seconds", 180)))
            if result.returncode != 0:
                detail = result.stderr.decode("utf-8", errors="replace")[-1000:]
                raise RuntimeError(f"FFmpeg could not finalize KEEP clip: {detail}")
            actual_seconds = sum(duration for _, duration, _ in ordered)
            actual_pre = max(0, trigger.timestamp() - ordered[0][0])
            network_url = network_url_for_path(output, self.cfg)
            message = f"{output}; {len(ordered)} segments, ~{actual_seconds:.0f}s total, ~{actual_pre:.0f}s pre-roll"
            self.publish_state(client, "finished", message, "keep")
            telegram_text = (f"🎬 KEEP-Video gespeichert\nKamera: {self.camera_id}\n"
                             f"Video: {output.name}\n{network_url or str(output)}")
            if not self.telegram.send(telegram_text):
                logging.warning("[%s] KEEP Telegram notification failed", self.camera_id)
            logging.info("[%s] KEEP clip saved: %s (%s segments)", self.camera_id, output, len(ordered))
            shutil.rmtree(staging, ignore_errors=True)
        except Exception as exc:
            logging.exception("[%s] KEEP capture failed", self.camera_id)
            self.publish_state(client, "error", str(exc), "keep")
        finally:
            with self.keep_lock:
                self.keep_active = False
                self.keep_start = None
                self.keep_until = None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config.json")
    args = parser.parse_args()
    cfg = load_config(args.config)
    logging.basicConfig(
        level=getattr(logging, cfg.get("runtime", {}).get("log_level", "INFO").upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s"
    )
    root = Path(cfg["storage"]["network_root_path"])
    (root / "recordings").mkdir(parents=True, exist_ok=True)
    (root / "highlights").mkdir(parents=True, exist_ok=True)
    (root / "recordings" / ".keep-staging").mkdir(parents=True, exist_ok=True)
    Path(cfg["storage"]["database_path"]).parent.mkdir(parents=True, exist_ok=True)

    telegram = Telegram(cfg.get("telegram", {}))
    cameras = {}
    ring_buffers = {}
    camera_lock = threading.RLock()
    config_queue = queue.Queue()
    desired_cameras = None
    deferred_config_ids = set()
    ring_retry_at = {}
    ring_retry_count = {}
    retry_at = {}
    retry_count = {}

    mcfg = cfg["mqtt"]
    prefix = mcfg.get("topic_prefix", "cameras").strip("/")
    config_topic = mcfg.get("camera_config_topic", f"{prefix}/config").strip("/")
    client_id = mcfg.get("client_id", "camera-manager")
    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    except AttributeError:
        client = mqtt.Client(client_id=client_id)
    if mcfg.get("username"):
        client.username_pw_set(mcfg["username"], mcfg.get("password", ""))

    def on_connect(client_obj, userdata, flags, reason_code, properties=None):
        logging.info("MQTT connected: %s", reason_code)
        client_obj.subscribe(config_topic, qos=1)
        logging.info("Subscribed to camera configuration topic %s", config_topic)
        with camera_lock:
            current_ids = list(cameras)
            for camera_id in current_ids:
                topic = f"{prefix}/{camera_id}"
                client_obj.subscribe(topic, qos=1)
                cameras[camera_id]._publish_state(
                    client_obj, cameras[camera_id].last_state,
                    'MQTT connected; send {"state":"start|stop|keep|status"}')
                logging.info("Subscribed to %s", topic)

    def on_message(client_obj, userdata, message):
        if message.topic == config_topic:
            try:
                payload = json.loads(message.payload.decode("utf-8"))
                config_queue.put(payload)
            except Exception as exc:
                logging.error("Invalid JSON on camera configuration topic %s: %s", config_topic, exc)
            return
        with camera_lock:
            camera_id = message.topic[len(prefix) + 1:] if message.topic.startswith(prefix + "/") else None
            recorder = cameras.get(camera_id) if camera_id else None
            ring = ring_buffers.get(camera_id) if camera_id else None
            if recorder is None or ring is None:
                logging.warning("Command for unknown camera topic %s", message.topic)
                return
            try:
                payload = json.loads(message.payload.decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("MQTT payload must be a JSON object")
                if payload.get("origin") == "camera-manager":
                    return
                command = str(payload.get("state", "")).strip().lower()
                if command not in ("start", "stop", "keep", "status"):
                    logging.warning("[%s] ignored invalid MQTT state command: %r", camera_id, command)
                    return
                logging.info("MQTT command %s state=%s", message.topic, command)
                if command == "keep":
                    ring.request_keep(client_obj)
                elif command == "start":
                    recorder.start(client_obj)
                elif command == "stop":
                    recorder.stop(client_obj)
                elif command == "status":
                    recorder.status(client_obj)
            except Exception:
                logging.exception("Command handling failed for %s", camera_id)
                recorder._publish_state(client_obj, "error", "Invalid MQTT command or command handling exception")

    client.on_connect = on_connect
    client.on_message = on_message

    stop_all = threading.Event()

    def shutdown(signum=None, frame=None):
        if stop_all.is_set():
            return
        stop_all.set()
        logging.info("Shutting down")
        with camera_lock:
            recorder_list = list(cameras.values())
            ring_list = list(ring_buffers.values())
        for recorder in recorder_list:
            recorder.stop(client, reason="Service shutdown")
        for ring in ring_list:
            ring.stop()
        try:
            client.disconnect()
        except Exception:
            pass

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    def camera_is_busy(camera_id):
        recorder = cameras[camera_id]
        ring = ring_buffers[camera_id]
        with recorder.lock:
            recording_busy = recorder.desired_recording or (recorder.proc is not None and recorder.proc.poll() is None)
        with ring.keep_lock:
            keep_busy = ring.keep_active
        return recording_busy or keep_busy

    def reconcile_camera_config():
        """Apply the latest desired snapshot; defer only cameras with active work."""
        if desired_cameras is None:
            return
        desired_ids = set(desired_cameras)
        with camera_lock:
            current_ids = set(cameras)

        for camera_id in sorted(desired_ids):
            new_camera = desired_cameras[camera_id]
            if camera_id not in current_ids:
                recorder = CameraRecorder(new_camera, cfg, telegram)
                ring = RingBuffer(new_camera, cfg, telegram)
                with camera_lock:
                    cameras[camera_id] = recorder
                    ring_buffers[camera_id] = ring
                    ring_retry_at[camera_id] = 0.0
                    ring_retry_count[camera_id] = 0
                    retry_at[camera_id] = 0.0
                    retry_count[camera_id] = 0
                client.subscribe(f"{prefix}/{camera_id}", qos=1)
                logging.info("[%s] camera added from MQTT configuration", camera_id)
                try:
                    ring.start()
                    if ring.proc and ring.proc.poll() is None:
                        ring_retry_at[camera_id] = float("inf")
                        ring.publish_state(client, "buffering", "Main-stream ring buffer running")
                except Exception as exc:
                    logging.exception("[%s] could not start main-stream ring buffer", camera_id)
                    ring.publish_state(client, "error", f"Could not start main-stream ring buffer: {exc}")
                continue

            with camera_lock:
                recorder = cameras[camera_id]
                ring = ring_buffers[camera_id]
                old_camera = recorder.camera
                if old_camera == new_camera:
                    deferred_config_ids.discard(camera_id)
                    continue
                if camera_is_busy(camera_id):
                    if camera_id not in deferred_config_ids:
                        logging.info("[%s] configuration change deferred until recording/KEEP finishes", camera_id)
                        deferred_config_ids.add(camera_id)
                    continue

                main_changed = old_camera.get("video_main_url") != new_camera.get("video_main_url")
                recorder.camera = new_camera
                ring.camera = new_camera
                deferred_config_ids.discard(camera_id)
                if main_changed:
                    logging.info("[%s] main-stream URL changed; restarting only this ring buffer", camera_id)
                    ring.stop()
                    ring_retry_count[camera_id] = 0
                    ring_retry_at[camera_id] = 0.0
                    try:
                        ring.start()
                        if ring.proc and ring.proc.poll() is None:
                            ring_retry_at[camera_id] = float("inf")
                            ring.publish_state(client, "buffering", "Main-stream ring buffer restarted after configuration change")
                    except Exception as exc:
                        logging.exception("[%s] ring buffer restart after configuration change failed", camera_id)
                        ring.publish_state(client, "error", f"Ring buffer restart failed: {exc}")
                else:
                    logging.info("[%s] camera settings updated; no ring-buffer restart required", camera_id)

        # Remove cameras absent from the latest complete snapshot, once they are idle.
        with camera_lock:
            remove_ids = set(cameras) - desired_ids
        for camera_id in sorted(remove_ids):
            with camera_lock:
                if camera_id not in cameras:
                    continue
                if camera_is_busy(camera_id):
                    if camera_id not in deferred_config_ids:
                        logging.info("[%s] removal deferred until recording/KEEP finishes", camera_id)
                        deferred_config_ids.add(camera_id)
                    continue
                recorder = cameras[camera_id]
                ring = ring_buffers[camera_id]
                recorder.stop(client, reason="Camera removed from MQTT configuration")
                ring.stop()
                client.unsubscribe(f"{prefix}/{camera_id}")
                cameras.pop(camera_id, None)
                ring_buffers.pop(camera_id, None)
                ring_retry_at.pop(camera_id, None)
                ring_retry_count.pop(camera_id, None)
                retry_at.pop(camera_id, None)
                retry_count.pop(camera_id, None)
                deferred_config_ids.discard(camera_id)
                logging.info("[%s] camera removed", camera_id)

    logging.info("Starting Camera Manager; waiting for MQTT camera configuration on %s", config_topic)
    try:
        client.connect(mcfg["host"], int(mcfg.get("port", 1883)), int(mcfg.get("keepalive_seconds", 30)))
        client.loop_start()
        wait_seconds = max(1, int(mcfg.get("camera_config_wait_seconds", 30)))
        wait_warning_at = time.monotonic() + wait_seconds
        while not stop_all.wait(1):
            # Process every queued configuration, retaining only the newest complete snapshot.
            while True:
                try:
                    raw_config = config_queue.get_nowait()
                except queue.Empty:
                    break
                try:
                    parsed = parse_camera_config(raw_config, config_topic)
                    if parsed != desired_cameras:
                        desired_cameras = parsed
                        logging.info("Received valid MQTT camera configuration (%d cameras)", len(parsed))
                    elif desired_cameras is None:
                        desired_cameras = parsed
                except Exception as exc:
                    logging.error("Rejected MQTT camera configuration: %s", redact_sensitive_text(exc))
            if desired_cameras is None and time.monotonic() >= wait_warning_at:
                logging.error("No valid camera configuration received on %s; waiting for retained ioBroker configuration", config_topic)
                wait_warning_at = time.monotonic() + 60
            reconcile_camera_config()

            with camera_lock:
                ring_items = list(ring_buffers.items())
                recorder_items = list(cameras.items())

            # Keep each main-stream ring buffer alive permanently.
            for camera_id, ring in ring_items:
                if ring.proc is not None and ring.proc.poll() is not None:
                    exit_code = ring.proc.returncode
                    if ring.log_thread:
                        ring.log_thread.join(timeout=2)
                    logging.error("[%s] ring buffer FFmpeg exited unexpectedly (code %s); log: %s",
                                  camera_id, exit_code, ring.log_path or "unknown")
                    ring_log_tail = ""
                    try:
                        if ring.log_path:
                            ring_log_tail = ring.log_path.read_text(
                                encoding="utf-8", errors="replace")[-1600:].strip()
                    except Exception as exc:
                        ring_log_tail = f"Could not read FFmpeg log: {exc}"
                    if exit_code == 0:
                        detail = "FFmpeg ended normally (exit code 0), but the permanent ring buffer must keep running."
                    else:
                        detail = f"Ring buffer FFmpeg exited unexpectedly (exit code {exit_code})."
                    if ring_log_tail:
                        detail += f" FFmpeg log tail: {ring_log_tail[-900:]}"
                    else:
                        detail += " FFmpeg produced no diagnostic output."
                    ring.publish_state(client, "error", redact_sensitive_text(detail))
                    ring.proc = None
                    ring.log_thread = None
                    ring_retry_count[camera_id] += 1
                    initial = max(1, int(cfg["runtime"].get("reconnect_initial_seconds", 5)))
                    maximum = max(initial, int(cfg["runtime"].get("reconnect_max_seconds", 60)))
                    delay = min(maximum, initial * (2 ** min(ring_retry_count[camera_id] - 1, 10)))
                    ring_retry_at[camera_id] = time.monotonic() + delay
                    logging.warning("[%s] ring buffer reconnect scheduled in %ss", camera_id, delay)
                if ring.proc is None and time.monotonic() >= ring_retry_at[camera_id]:
                    try:
                        ring.start()
                        if ring.proc is not None and ring.proc.poll() is None:
                            ring_retry_count[camera_id] = 0
                            ring_retry_at[camera_id] = float("inf")
                            ring.publish_state(client, "buffering", "Main-stream ring buffer running")
                    except Exception as exc:
                        logging.exception("[%s] ring buffer restart failed", camera_id)
                        ring_retry_count[camera_id] += 1
                        initial = max(1, int(cfg["runtime"].get("reconnect_initial_seconds", 5)))
                        maximum = max(initial, int(cfg["runtime"].get("reconnect_max_seconds", 60)))
                        delay = min(maximum, initial * (2 ** min(ring_retry_count[camera_id] - 1, 10)))
                        ring_retry_at[camera_id] = time.monotonic() + delay
                        ring.publish_state(client, "error", f"Could not restart ring buffer: {exc}; retry in {delay}s")

            # Supervise each requested recording.
            for camera_id, recorder in recorder_items:
                with recorder.lock:
                    if recorder.proc is not None and recorder.proc.poll() is not None:
                        exit_code = recorder.proc.returncode
                        if recorder.log_thread:
                            recorder.log_thread.join(timeout=2)
                        recorder.proc = None
                        recorder.log_thread = None
                        recorder.audio_stop.set()
                        if recorder.audio_thread and recorder.audio_thread.is_alive():
                            recorder.audio_thread.stop()
                        log_tail = ""
                        if recorder.session_dir:
                            try:
                                log_tail = (recorder.session_dir / "ffmpeg.log").read_text(
                                    encoding="utf-8", errors="replace")[-1200:]
                            except Exception:
                                pass
                        detail = f"FFmpeg exited unexpectedly (exit code {exit_code})."
                        if log_tail.strip():
                            detail += f" FFmpeg: {log_tail.strip()[-800:]}"
                        recorder._publish_state(client, "error", redact_sensitive_text(detail))
                        recorder.retry_count += 1
                        initial = max(1, int(cfg["runtime"].get("reconnect_initial_seconds", 5)))
                        maximum = max(initial, int(cfg["runtime"].get("reconnect_max_seconds", 60)))
                        delay = min(maximum, initial * (2 ** min(recorder.retry_count - 1, 10)))
                        retry_at[camera_id] = time.monotonic() + delay
                        logging.warning("[%s] recording reconnect scheduled in %ss", camera_id, delay)
                if (recorder.desired_recording and recorder.proc is None
                        and time.monotonic() >= retry_at[camera_id]):
                    logging.info("[%s] attempting recording reconnect", camera_id)
                    recorder.start(client, automatic=True)
                    if recorder.proc is not None and recorder.proc.poll() is None:
                        recorder.retry_count = 0
                        retry_at[camera_id] = 0.0
                    else:
                        recorder.retry_count += 1
                        initial = max(1, int(cfg["runtime"].get("reconnect_initial_seconds", 5)))
                        maximum = max(initial, int(cfg["runtime"].get("reconnect_max_seconds", 60)))
                        delay = min(maximum, initial * (2 ** min(recorder.retry_count - 1, 10)))
                        retry_at[camera_id] = time.monotonic() + delay
    finally:
        shutdown()
        client.loop_stop()


if __name__ == "__main__":
    main()
