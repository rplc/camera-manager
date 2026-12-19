#!/usr/bin/env python3
"""Single-input RTSP camera manager: RAM HLS ring, segment-based RECORD/KEEP and audio analysis."""
from __future__ import annotations

import argparse
import array
import collections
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
from datetime import datetime, timezone
from pathlib import Path

try:
    import paho.mqtt.client as mqtt
except ImportError as exc:
    raise SystemExit("Missing paho-mqtt. Install with: pip install 'paho-mqtt>=1.6,<3'") from exc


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
        result[cid] = {"id": cid, "video_url": video, "screenshot_url": screenshot}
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


class Telegram:
    def __init__(self, cfg): self.cfg = cfg

    def _credentials(self):
        token, chat = self.cfg.get("bot_token", ""), self.cfg.get("chat_id", "")
        if not token or token == "PUT_BOT_TOKEN_HERE" or not chat or chat == "PUT_CHAT_ID_HERE":
            return None
        return token, chat

    def send(self, message):
        creds = self._credentials()
        if not creds:
            logging.warning("Telegram not configured; message not sent: %s", message)
            return False
        token, chat = creds
        data = urllib.parse.urlencode({"chat_id": chat, "text": message, "disable_web_page_preview": "true"}).encode()
        try:
            with urllib.request.urlopen(urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage", data=data), timeout=15) as r:
                return bool(json.loads(r.read()).get("ok"))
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
            with urllib.request.urlopen(req, timeout=25) as r: return bool(json.loads(r.read()).get("ok"))
        except Exception:
            logging.exception("Telegram photo failed")
            return False


class CameraPipeline:
    """One FFmpeg input per camera. HLS segments and PCM audio share that input."""
    def __init__(self, camera, cfg, telegram, mqtt_client=None):
        self.camera, self.cfg, self.telegram = camera, cfg, telegram
        self.mqtt_client = mqtt_client
        self.runtime, self.storage = cfg["runtime"], cfg["storage"]
        self.camera_id = camera["id"]
        self.directory = Path(self.storage.get("ring_buffer_dir", "/dev/shm/camera-ring")) / self.camera_id
        self.playlist = self.directory / "index.m3u8"
        self.proc = None
        self.stderr_thread = None
        self.audio_thread = None
        self.stop_event = threading.Event()
        self.lock = threading.RLock()
        self.keep_lock = threading.RLock()
        self.keep_active = False
        self.keep_until = None
        self.keep_cancel = threading.Event()
        self.keep_thread = None
        self.recording = False
        self.record_finalizing = False
        self.audio_enabled = False
        self.record_start = None
        self.record_stop = None
        self.record_dir = None
        self.record_copied = {}
        self.record_thread = None
        self.last_state = "buffering"
        self.audio_baseline = collections.deque(maxlen=max(10, int(cfg.get("audio", {}).get("baseline_seconds", 60))))
        self.last_audio_alert = 0.0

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
            old_logs = sorted(self.directory.glob("ffmpeg_*.log"), key=lambda p: p.stat().st_mtime, reverse=True)
            cutoff = time.time() - 7 * 86400
            for index, log_file in enumerate(old_logs):
                try:
                    if index >= 20 or log_file.stat().st_mtime < cutoff:
                        log_file.unlink(missing_ok=True)
                except OSError as exc:
                    logging.warning("[%s] cannot prune FFmpeg log %s: %s", self.camera_id, log_file, exc)
            seg = max(2, int(self.storage.get("ring_segment_seconds", 15)))
            count = max(10, int(self.storage.get("ring_list_size", 48)))
            delete = max(2, int(self.storage.get("ring_delete_threshold", 4)))
            ffmpeg = self.runtime.get("ffmpeg_path", "/usr/bin/ffmpeg")
            cmd = [ffmpeg, "-nostdin", "-hide_banner", "-loglevel", self.runtime.get("ffmpeg_log_level", "warning")]
            cmd += ffmpeg_input_options(self.camera["video_url"], self.runtime)
            cmd += ["-i", self.camera["video_url"],
                    "-map", "0:v:0", "-map", "0:a:0", "-c", "copy", "-f", "hls",
                    "-hls_time", str(seg), "-hls_list_size", str(count), "-hls_delete_threshold", str(delete),
                    "-hls_flags", "delete_segments+append_list+omit_endlist+program_date_time+independent_segments",
                    "-hls_segment_filename", str(self.directory / "segment_%09d.ts"), str(self.playlist),
                    "-map", "0:a:0", "-vn", "-ac", "1", "-ar", str(int(self.cfg.get("audio", {}).get("sample_rate", 8000))),
                    "-f", "s16le", "pipe:1"]
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            log_path = self.directory / f"ffmpeg_{stamp}_{os.getpid()}.log"
            self.stop_event.clear()
            self.proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0)
            def drain_stderr(proc=self.proc, path=log_path):
                with path.open("a", encoding="utf-8") as out:
                    for raw in iter(proc.stderr.readline, b""):
                        out.write(redact_sensitive_text(raw.decode(errors="replace"))); out.flush()
            self.stderr_thread = threading.Thread(target=drain_stderr, daemon=True, name=f"ffmpeg-log-{self.camera_id}")
            self.stderr_thread.start()
            self.audio_thread = threading.Thread(target=self._audio_loop, args=(self.proc,), daemon=True, name=f"audio-{self.camera_id}")
            self.audio_thread.start()
            logging.info("[%s] started single RTSP input (one FFmpeg process; diagnostics %s)", self.camera_id, log_path)

    def _audio_loop(self, proc):
        audio_cfg = self.cfg.get("audio", {})
        rate = int(audio_cfg.get("sample_rate", 8000)); window = max(.25, float(audio_cfg.get("analysis_window_seconds", 1)))
        needed = int(rate * window) * 2
        while proc.poll() is None:
            chunks = []
            remaining = needed
            while remaining:
                chunk = proc.stdout.read(remaining)
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk)
            if not chunks:
                break
            if remaining:
                break
            raw = b"".join(chunks)
            enabled = bool(audio_cfg.get("enabled", False) and self.audio_enabled)
            if not enabled:
                continue
            values = array.array("h"); values.frombytes(raw)
            if os.sys.byteorder != "little": values.byteswap()
            if not values: continue
            rms = (sum(v*v for v in values) / len(values)) ** .5
            baseline_values = sorted(self.audio_baseline)
            baseline = baseline_values[len(baseline_values)//2] if baseline_values else 0
            threshold = max(float(audio_cfg.get("minimum_rms", 1800)), baseline * float(audio_cfg.get("spike_multiplier", 3)))
            spike = len(self.audio_baseline) >= 5 and rms >= threshold
            if not spike: self.audio_baseline.append(rms)
            now = time.monotonic()
            if audio_cfg.get("debug", False) and self.mqtt_client is not None:
                topic = f"{self.cfg['mqtt'].get('topic_prefix', 'cameras').strip('/')}/{self.camera_id}/audio/debug"
                debug_payload = {"camera": self.camera_id, "origin": "camera-manager", "component": "audio",
                                 "state": "debug", "rms": round(rms, 1), "baseline": round(baseline, 1),
                                 "threshold": round(threshold, 1), "spike": bool(spike), "timestamp": utc_now()}
                try: self.mqtt_client.publish(topic, json.dumps(debug_payload), qos=0, retain=False)
                except Exception: logging.debug("[%s] audio debug MQTT publish failed", self.camera_id)
            if spike and now - self.last_audio_alert >= float(audio_cfg.get("cooldown_seconds", 120)):
                self.last_audio_alert = now
                local_time = datetime.now().astimezone().strftime("%d.%m.%Y %H:%M")
                msg = (f"🔊 Noise spike detected\nKamera: {self.camera_id}\nRMS: {rms:.0f}; Schwellwert: {threshold:.0f}\n"
                       f"Zeit: {local_time}")
                if audio_cfg.get("telegram_enabled", True):
                    image_url = self.camera.get("screenshot_url", "")
                    try:
                        if image_url:
                            image = fetch_screenshot(image_url, float(self.runtime.get("screenshot_timeout_seconds", 8)))
                            if not self.telegram.send_photo(image, msg): self.telegram.send(msg + "\n(Screenshot konnte nicht gesendet werden.)")
                        else: self.telegram.send(msg)
                    except Exception as exc:
                        logging.warning("[%s] screenshot retrieval failed (%s)", self.camera_id, type(exc).__name__)
                        self.telegram.send(msg + "\n(Screenshot nicht verfügbar.)")
                logging.info("[%s] audio spike rms=%.0f threshold=%.0f", self.camera_id, rms, threshold)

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
        try:
            # RECORD's segments_ts directory is created lazily; KEEP uses its
            # staging directory. Ensure the parent exists for both paths.
            destination.parent.mkdir(parents=True, exist_ok=True)
            with source.open("rb") as src, destination.open("xb") as dst: shutil.copyfileobj(src,dst,1024*1024)
            return True
        except FileNotFoundError: return False
        except FileExistsError: return True

    def _record_copy_loop(self, stop_event):
        while not stop_event.is_set():
            with self.lock:
                start, directory = self.record_start, self.record_dir
            if start is not None and directory:
                for ts,dur,src in self._playlist_entries():
                    if ts + dur <= start: continue
                    dest=directory/"segments_ts"/f"segment_{int(ts*1000)}.ts"
                    if self._copy_segment(src,dest): self.record_copied[src.name]=(ts,dur,dest)
            stop_event.wait(.35)

    def start_recording(self, client):
        with self.lock:
            if self.recording or self.record_finalizing:
                self.publish(client,"recording","Recording already active or being finalized","recording"); return
            root=Path(self.storage["network_root_path"])/"recordings"/self.camera_id
            stamp=datetime.now().strftime("%Y%m%d_%H%M%S"); folder=root/stamp
            folder.mkdir(parents=True,exist_ok=False)
            (folder/"SESSION_STARTED").write_text(utc_now()+"\n")
            self.record_dir=folder; self.record_start=time.time(); self.record_stop=None
            self.record_copied={}; self.recording=True
            self._record_stop_event=threading.Event()
            self.record_thread=threading.Thread(target=self._record_copy_loop,args=(self._record_stop_event,),daemon=True,name=f"record-copy-{self.camera_id}")
            self.record_thread.start()
        logging.info("[%s] RECORD started (directory=%s)", self.camera_id, folder)
        self.publish(client,"recording",f"Recording from shared ring buffer; session {stamp}","recording")

    def stop_recording(self, client, reason="MQTT STOP"):
        with self.lock:
            if not self.recording:
                self.publish(client,"idle","Not recording","recording"); return
            self.record_stop=time.time(); self.recording=False; self.record_finalizing=True
            stop_event=self._record_stop_event; thread=self.record_thread
            record_dir=self.record_dir
        logging.info("[%s] RECORD stop requested (%s; copied_so_far=%d)", self.camera_id,
                     reason, len(self.record_copied))
        # Wait until the segment containing STOP is complete and appears in playlist.
        deadline=time.monotonic()+max(20,int(self.storage.get("ring_segment_seconds",15))+10)
        while time.monotonic()<deadline:
            entries=self._playlist_entries()
            if any(a <= self.record_stop < a+d for a,d,_ in entries): break
            time.sleep(.35)
        stop_event.set()
        if thread: thread.join(timeout=5)
        # One final sweep captures the just-completed segment.
        for ts,dur,src in self._playlist_entries():
            if ts+dur <= self.record_start or ts >= self.record_stop: continue
            dest=self.record_dir/"segments_ts"/f"segment_{int(ts*1000)}.ts"
            if self._copy_segment(src,dest): self.record_copied[src.name]=(ts,dur,dest)
        try:
            if not self.record_copied:
                entries = self._playlist_entries()
                if entries:
                    logging.error("[%s] RECORD has no copied segments; playlist range=%s .. %s, requested=%s .. %s",
                                  self.camera_id,
                                  datetime.fromtimestamp(min(x[0] for x in entries)).astimezone().isoformat(timespec="seconds"),
                                  datetime.fromtimestamp(max(x[0]+x[1] for x in entries)).astimezone().isoformat(timespec="seconds"),
                                  datetime.fromtimestamp(self.record_start).astimezone().isoformat(timespec="seconds"),
                                  datetime.fromtimestamp(self.record_stop).astimezone().isoformat(timespec="seconds"))
                else:
                    logging.error("[%s] RECORD has no copied segments and HLS playlist is empty/unavailable (%s)",
                                  self.camera_id, self.playlist)
            self._finalize_recording()
            (record_dir/"SESSION_STOPPED").write_text(utc_now()+"\n")
            self.publish(client,"idle",reason,"recording")
        except Exception as exc:
            logging.exception("[%s] recording finalization failed",self.camera_id); self.publish(client,"error",str(exc),"recording")
        finally:
            with self.lock:
                self.record_dir=None; self.record_start=None; self.record_stop=None; self.record_thread=None
                self.record_finalizing=False

    def _concat_ts_segments(self, segments, output, timeout=180):
        ordered = sorted(segments, key=lambda item: item[0])
        if not ordered:
            raise RuntimeError("No completed ring-buffer segments were captured")
        output.parent.mkdir(parents=True, exist_ok=True)
        concat_file = output.parent / (output.stem + "_concat.txt")
        with concat_file.open("w", encoding="utf-8") as handle:
            for _, _, path in ordered:
                escaped = str(path.resolve()).replace("'", "'\\''")
                handle.write(f"file '{escaped}'\n")
        command = [self.runtime.get("ffmpeg_path", "/usr/bin/ffmpeg"),
                   "-nostdin", "-hide_banner", "-loglevel", "warning", "-fflags", "+genpts",
                   "-f", "concat", "-safe", "0", "-i", str(concat_file),
                   "-map", "0", "-c", "copy", "-movflags", "+faststart", str(output)]
        result = subprocess.run(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.PIPE, timeout=timeout)
        concat_file.unlink(missing_ok=True)
        if result.returncode:
            raise RuntimeError("FFmpeg concat/remux failed: " + result.stderr.decode(errors="replace")[-900:])
        return ordered

    def _finalize_recording(self):
        ts_dir = self.record_dir / "segments_ts"
        output = self.record_dir / "recording.mp4"
        self._concat_ts_segments(list(self.record_copied.values()), output,
                                 float(self.runtime.get("recording_finalize_timeout_seconds", 300)))
        shutil.rmtree(ts_dir, ignore_errors=True)

    def start_audio(self, client):
        if not self.cfg.get("audio", {}).get("enabled", False):
            self.publish(client, "error", "Audio analysis is disabled globally (audio.enabled=false)", "audio")
            return
        self.audio_enabled = True
        self.audio_baseline.clear()
        logging.info("[%s] AUDIO analysis started", self.camera_id)
        self.publish(client, "analyzing", "Live audio spike analysis enabled", "audio")

    def stop_audio(self, client):
        self.audio_enabled = False
        self.audio_baseline.clear()
        logging.info("[%s] AUDIO analysis stopped", self.camera_id)
        self.publish(client, "idle", "Live audio spike analysis disabled", "audio")

    def request_keep(self, client):
        now=datetime.now(timezone.utc); pre=max(0,int(self.storage.get("keep_pre_seconds",300))); post=max(1,int(self.storage.get("keep_post_seconds",300)))
        with self.keep_lock:
            if self.keep_active:
                self.keep_until=max(self.keep_until or 0,time.time()+post)
                self.publish(client,"keeping","Existing KEEP capture extended","keep"); return
            self.keep_active=True; self.keep_until=time.time()+post; self.keep_cancel.clear()
            self.keep_thread=threading.Thread(target=self._keep_worker,args=(client,now.timestamp(),pre),daemon=True,name=f"keep-{self.camera_id}")
            self.keep_thread.start()
        self.publish(client,"keeping",f"Saving {pre}s pre-roll and {post}s post-roll","keep")

    def _keep_worker(self,client,trigger_ts,pre):
        stamp=datetime.fromtimestamp(trigger_ts).strftime("%Y%m%d_%H%M%S")
        staging=Path(self.storage["network_root_path"])/"recordings"/".keep-staging"/f"{self.camera_id}_{stamp}"
        copied={}; start=trigger_ts-pre
        try:
            staging.mkdir(parents=True,exist_ok=False)
            hard= time.monotonic()+max(180,int(self.runtime.get("reconnect_max_seconds",60))*2+int(self.storage.get("keep_post_seconds",300)))
            while not self.keep_cancel.is_set():
                with self.keep_lock: target=self.keep_until or trigger_ts+int(self.storage.get("keep_post_seconds",300))
                max_end=0
                for ts,dur,src in self._playlist_entries():
                    max_end=max(max_end,ts+dur)
                    if ts+dur<=start or ts>=target or src.name in copied: continue
                    dest=staging/f"{len(copied):05d}_{src.name}"
                    if self._copy_segment(src,dest): copied[src.name]=(ts,dur,dest)
                if time.time()>=target and max_end>=target: break
                if time.monotonic()>hard:
                    logging.warning("[%s] KEEP wait timeout; finalizing available segments",self.camera_id); break
                self.keep_cancel.wait(.5)
            if self.keep_cancel.is_set(): shutil.rmtree(staging,ignore_errors=True); self.publish(client,"cancelled","KEEP cancelled during shutdown","keep"); return
            output_dir=Path(self.storage["network_root_path"])/"highlights"/self.camera_id
            output_dir.mkdir(parents=True,exist_ok=True); output=output_dir/f"keep_{self.camera_id}_{stamp}.mp4"
            ordered=self._concat_ts_segments(list(copied.values()),output,
                                             float(self.runtime.get("keep_finalize_timeout_seconds",180)))
            url=network_url_for_path(output,self.cfg); self.publish(client,"finished",f"{output}; {len(ordered)} TS segments", "keep")
            self.telegram.send(f"🎬 KEEP-Video gespeichert\nKamera: {self.camera_id}\nVideo: {output.name}\n{url or output}")
            logging.info("[%s] KEEP saved: %s",self.camera_id,output)
        except Exception as exc:
            logging.exception("[%s] KEEP failed",self.camera_id); self.publish(client,"error",str(exc),"keep")
        finally:
            shutil.rmtree(staging,ignore_errors=True)
            with self.keep_lock: self.keep_active=False; self.keep_until=None

    def busy(self):
        with self.lock: recording=self.recording or self.record_finalizing
        with self.keep_lock: keeping=self.keep_active
        return recording or keeping

    def stop_stream(self):
        self.keep_cancel.set()
        with self.lock:
            self.stop_event.set(); proc=self.proc; self.proc=None
        if proc and proc.poll() is None:
            proc.send_signal(signal.SIGINT)
            try: proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.terminate()
                try: proc.wait(timeout=4)
                except subprocess.TimeoutExpired: proc.kill(); proc.wait(timeout=3)
        if self.audio_thread and self.audio_thread.is_alive(): self.audio_thread.join(timeout=3)
        if self.stderr_thread and self.stderr_thread.is_alive(): self.stderr_thread.join(timeout=3)
        if self.keep_thread and self.keep_thread.is_alive(): self.keep_thread.join(timeout=5)

    def status(self,client):
        alive=self.proc is not None and self.proc.poll() is None
        self.publish(client, "buffering" if alive else "error",
                     "Single RTSP stream running" if alive else "RTSP stream not running", "camera")
        rec_active = self.recording or self.record_finalizing
        self.publish(client, "recording" if rec_active else "idle",
                     "Recording active or being finalized" if rec_active else "Not recording", "recording")
        self.publish(client, "analyzing" if self.audio_enabled else "idle",
                     "Live audio spike analysis enabled" if self.audio_enabled else "Live audio spike analysis disabled", "audio")


def main():
    parser=argparse.ArgumentParser(); parser.add_argument("--config",default="config.json"); args=parser.parse_args()
    with open(args.config,encoding="utf-8") as f: cfg=json.load(f)
    logging.basicConfig(level=getattr(logging,cfg.get("runtime",{}).get("log_level","INFO").upper(),logging.INFO),format="%(asctime)s %(levelname)s %(message)s")
    root=Path(cfg["storage"]["network_root_path"])
    for p in (root/"recordings",root/"highlights",root/"recordings"/".keep-staging"): p.mkdir(parents=True,exist_ok=True)
    Path(cfg["storage"]["database_path"]).parent.mkdir(parents=True,exist_ok=True)
    telegram=Telegram(cfg.get("telegram",{})); cameras={}; camera_lock=threading.RLock(); config_queue=queue.Queue(); command_queue=queue.Queue(); desired=None; deferred=set()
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
        if msg.topic==config_topic:
            try: config_queue.put(json.loads(msg.payload.decode()))
            except Exception as exc: logging.error("Invalid camera config JSON: %s",exc)
            return
        cid=msg.topic[len(prefix)+1:] if msg.topic.startswith(prefix+"/") else ""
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
                elif state=="status": pipeline.status(client)
                else: logging.warning("[%s] ignored unknown command %r",cid,state)
            except Exception:
                logging.exception("[%s] command failed",cid); pipeline.publish(client,"error","Command handling failed")
            finally: command_queue.task_done()

    client.on_connect=on_connect; client.on_message=on_message
    command_thread=threading.Thread(target=command_worker,daemon=True,name="mqtt-command-worker")
    command_thread.start()

    def shutdown(*_):
        if stop_all.is_set(): return
        stop_all.set(); logging.info("Shutting down Camera Manager")
        for p in list(cameras.values()):
            if p.recording: p.stop_recording(client,"Service shutdown")
            p.stop_stream()
        try: client.disconnect()
        except Exception: pass
    signal.signal(signal.SIGINT,shutdown); signal.signal(signal.SIGTERM,shutdown)

    def reconcile():
        nonlocal desired
        if desired is None: return
        for cid,new in desired.items():
            if cid not in cameras:
                p=CameraPipeline(new,cfg,telegram,client); cameras[cid]=p; retry_at[cid]=0; retry_count[cid]=0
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
                    p.stop_stream(); p.camera=new; p.audio_baseline.clear(); p.start_stream()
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
        while not stop_all.wait(1):
            while True:
                try: raw=config_queue.get_nowait()
                except queue.Empty: break
                try:
                    parsed=parse_camera_config(raw)
                    if parsed!=desired: desired=parsed; logging.info("Accepted camera config v2 (%d cameras)",len(parsed))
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
