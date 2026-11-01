#!/usr/bin/env python3
"""MQTT-controlled FFmpeg stream-copy recorder and optional live audio spike monitor."""
from __future__ import annotations

import argparse
import collections
import json
import logging
import os
import signal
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


def load_config(path):
    with open(path, "r", encoding="utf-8") as handle:
        cfg = json.load(handle)
    return cfg


class Telegram:
    def __init__(self, cfg):
        self.cfg = cfg

    def send(self, text):
        token = self.cfg.get("bot_token", "")
        chat_id = self.cfg.get("chat_id", "")
        if not token or token == "PUT_BOT_TOKEN_HERE" or not chat_id or chat_id == "PUT_CHAT_ID_HERE":
            logging.warning("Telegram is not configured; message was not sent: %s", text)
            return False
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


class AudioMonitor(threading.Thread):
    def __init__(self, camera, cfg, runtime_cfg, telegram, stop_event):
        super().__init__(daemon=True, name=f"audio-{camera['id']}")
        self.camera = camera
        self.cfg = cfg
        self.runtime_cfg = runtime_cfg
        self.telegram = telegram
        self.stop_event = stop_event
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
        url = self.camera["input_url"]
        command = [
            ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error",
            "-i", url, "-vn", "-ac", "1", "-ar", str(self.rate),
            "-f", "s16le", "pipe:1"
        ]
        logging.info("[%s] starting optional live audio analysis", self.camera["id"])
        try:
            self.proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0)
            samples_per_window = int(self.rate * self.window)
            bytes_per_window = samples_per_window * 2
            while not self.stop_event.is_set():
                raw = self._read_exact(self.proc.stdout, bytes_per_window)
                if not raw:
                    break
                # RMS of signed 16-bit little-endian PCM using stdlib only.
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
                # Don't let spikes immediately raise the adaptive baseline.
                is_spike = len(self.baseline) >= 5 and rms >= threshold
                if not is_spike:
                    self.baseline.append(rms)
                cooldown = float(self.cfg.get("cooldown_seconds", 120))
                if is_spike and now - self.last_alert >= cooldown:
                    self.last_alert = now
                    msg = (f"🔊 Lautstärkespitze erkannt: {self.camera['id']}\n"
                           f"RMS: {rms:.0f}; adaptiver Schwellwert: {threshold:.0f}\n"
                           f"Zeit: {utc_now()}\n"
                           "Hinweis: Lautstärkespitze, keine zuverlässige Bellerkennung.")
                    if self.cfg.get("telegram_enabled", True):
                        self.telegram.send(msg)
                    logging.info("[%s] audio spike rms=%.0f threshold=%.0f", self.camera["id"], rms, threshold)
        except Exception:
            logging.exception("[%s] audio monitor failed", self.camera["id"])
        finally:
            if self.proc and self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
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
        self.session_dir = None
        self.audio_thread = None
        self.audio_stop = threading.Event()
        self.last_state = "stopped"

    @property
    def camera_id(self):
        return self.camera["id"]

    def _publish_state(self, client, state, message=""):
        self.last_state = state
        topic = f"{self.cfg['mqtt'].get('topic_prefix', 'cameras')}/{self.camera_id}/rec/state"
        payload = json.dumps({
            "camera": self.camera_id, "state": state, "message": message, "timestamp": utc_now()
        }, ensure_ascii=False)
        try:
            client.publish(topic, payload, qos=1, retain=True)
        except Exception:
            logging.exception("[%s] failed to publish state", self.camera_id)

    def start(self, client):
        with self.lock:
            if self.proc and self.proc.poll() is None:
                self._publish_state(client, "recording", "Already recording")
                return
            storage = self.cfg["storage"]
            session_id = datetime.now().strftime("%Y%m%d_%H%M%S")
            self.session_dir = Path(storage["recordings_dir"]) / self.camera_id / session_id
            self.session_dir.mkdir(parents=True, exist_ok=False)
            (self.session_dir / "SESSION_STARTED").write_text(utc_now() + "\n", encoding="utf-8")
            output = str(self.session_dir / "segment_%06d.mp4")
            command = [
                self.cfg["runtime"].get("ffmpeg_path", "/usr/bin/ffmpeg"),
                "-nostdin", "-hide_banner", "-loglevel",
                self.cfg["runtime"].get("ffmpeg_log_level", "warning"),
                "-i", self.camera["input_url"],
                "-map", "0:v:0", "-map", "0:a:0?",
                "-c", "copy", "-f", "segment",
                "-segment_time", str(int(storage.get("segment_seconds", 300))),
                "-reset_timestamps", "1", "-segment_format", "mp4",
                output
            ]
            logging.info("[%s] starting recording: %s", self.camera_id, " ".join(command[:8]) + " ...")
            try:
                self.proc = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            except Exception as exc:
                self._publish_state(client, "error", f"FFmpeg could not start: {exc}")
                return
            time.sleep(1.0)
            if self.proc.poll() is not None:
                self._publish_state(client, "error", "FFmpeg exited immediately; check URL, permissions and FFmpeg logs")
                self.proc = None
                return
            self._publish_state(client, "recording", f"Session {session_id}")
            if self.cfg.get("audio", {}).get("enabled", False) and self.camera.get("live_audio_analysis", False):
                self.audio_stop.clear()
                self.audio_thread = AudioMonitor(
                    self.camera, self.cfg["audio"], self.cfg["runtime"], self.telegram, self.audio_stop
                )
                self.audio_thread.start()

    def stop(self, client, reason="MQTT STOP"):
        with self.lock:
            if self.proc is None:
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


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config.json")
    args = parser.parse_args()
    cfg = load_config(args.config)
    logging.basicConfig(
        level=getattr(logging, cfg.get("runtime", {}).get("log_level", "INFO").upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s"
    )
    Path(cfg["storage"]["recordings_dir"]).mkdir(parents=True, exist_ok=True)
    Path(cfg["storage"]["highlights_dir"]).mkdir(parents=True, exist_ok=True)
    Path(cfg["storage"]["database_path"]).parent.mkdir(parents=True, exist_ok=True)

    telegram = Telegram(cfg.get("telegram", {}))
    cameras = {c["id"]: CameraRecorder(c, cfg, telegram) for c in cfg["cameras"] if c.get("enabled", True)}
    if not cameras:
        raise SystemExit("No enabled cameras configured")

    mcfg = cfg["mqtt"]
    client_id = mcfg.get("client_id", "pi-camera-monitor")
    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    except AttributeError:
        client = mqtt.Client(client_id=client_id)
    if mcfg.get("username"):
        client.username_pw_set(mcfg["username"], mcfg.get("password", ""))

    prefix = mcfg.get("topic_prefix", "cameras").strip("/")
    def on_connect(client_obj, userdata, flags, reason_code, properties=None):
        logging.info("MQTT connected: %s", reason_code)
        for camera_id in cameras:
            command_topic = f"{prefix}/{camera_id}/rec/cmd"
            client_obj.subscribe(command_topic, qos=1)
            cameras[camera_id]._publish_state(client_obj, "online", "MQTT connected")
            logging.info("Subscribed to %s", command_topic)

    def on_message(client_obj, userdata, message):
        camera_id = message.topic.split("/")
        if len(camera_id) < 4:
            return
        camera_id = camera_id[1]
        if camera_id not in cameras:
            logging.warning("Command for unknown/disabled camera topic %s", message.topic)
            return
        command = message.payload.decode("utf-8", errors="replace").strip().upper()
        logging.info("MQTT command %s payload=%s", message.topic, command)
        try:
            if command == "START":
                cameras[camera_id].start(client_obj)
            elif command == "STOP":
                cameras[camera_id].stop(client_obj)
            elif command == "STATUS":
                cameras[camera_id].status(client_obj)
            else:
                cameras[camera_id]._publish_state(client_obj, "ignored", f"Unknown command: {command[:80]}")
        except Exception:
            logging.exception("Command handling failed for %s", camera_id)
            cameras[camera_id]._publish_state(client_obj, "error", "Command handling exception")

    client.on_connect = on_connect
    client.on_message = on_message

    stop_all = threading.Event()
    def shutdown(signum=None, frame=None):
        if stop_all.is_set():
            return
        stop_all.set()
        logging.info("Shutting down")
        for recorder in cameras.values():
            recorder.stop(client, reason="Service shutdown")
        try:
            client.disconnect()
        except Exception:
            pass
    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    logging.info("Starting Pi Camera Monitor for %s", ", ".join(cameras))
    client.connect(mcfg["host"], int(mcfg.get("port", 1883)), int(mcfg.get("keepalive_seconds", 30)))
    client.loop_start()
    try:
        while not stop_all.wait(1):
            # Publish error state if an active FFmpeg process dies unexpectedly.
            for recorder in cameras.values():
                with recorder.lock:
                    if recorder.proc is not None and recorder.proc.poll() is not None:
                        proc = recorder.proc
                        recorder.proc = None
                        recorder.audio_stop.set()
                        if recorder.audio_thread and recorder.audio_thread.is_alive():
                            recorder.audio_thread.stop()
                        recorder._publish_state(client, "error", "FFmpeg exited unexpectedly; check URL and stream availability")
    finally:
        shutdown()
        client.loop_stop()


if __name__ == "__main__":
    main()
