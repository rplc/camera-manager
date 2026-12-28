"""Live motion detection for the intrusion alarm.

The ring FFmpeg writes a second copy of the camera's video stream into a pipe, so the camera
needs no additional connection. It is only decoded while the alarm is armed.
"""
from __future__ import annotations

import logging
import os
import queue
import subprocess
import threading

try:
    import cv2
    import numpy as np
except ImportError:  # manager keeps working without motion detection
    cv2 = np = None

WIDTH, HEIGHT = 320, 180


class MotionDetector:
    def __init__(self, cfg):
        self.fps = float(cfg.get("motion_fps", 4))
        self.threshold = float(cfg.get("motion_fraction_threshold", 0.006))
        self.global_threshold = float(cfg.get("motion_global_change_threshold", 0.7))
        self.min_frames = int(cfg.get("motion_min_frames", 3))
        self.last_fraction = 0.0
        self.reset()

    def reset(self):
        self.model = cv2.createBackgroundSubtractorMOG2(history=200, varThreshold=16, detectShadows=False)  # shadow filter hides people in dim light
        self.warmup = int(self.fps * 5)
        self.count = 0

    def process(self, frame):
        """Return the changed image fraction if motion was confirmed, else None."""
        mask = self.model.apply(cv2.GaussianBlur(frame, (5, 5), 0))  # suppress sensor noise
        if self.warmup > 0:
            self.warmup -= 1
            return None
        mask = cv2.morphologyEx((mask > 200).astype(np.uint8), cv2.MORPH_OPEN, np.ones((3, 3), np.uint8))
        fraction = self.last_fraction = float(mask.mean())
        if fraction > self.global_threshold:  # light switched, IR change: learn the new picture
            self.reset()
            return None
        self.count = self.count + 1 if fraction >= self.threshold else 0
        return fraction if self.count >= self.min_frames else None


class _Decoder:
    def __init__(self, ffmpeg, cfg, on_motion, on_value):
        self.detector = MotionDetector(cfg)
        self.on_value = on_value
        self.on_motion = on_motion
        self.queue = queue.Queue(maxsize=256)
        command = [ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "quiet", "-fflags", "nobuffer",
                   "-flags", "low_delay", "-probesize", "5000000", "-analyzeduration", "1000000",
                   "-threads", "1", "-f", "mpegts", "-i", "pipe:0", "-an",
                   "-vf", f"fps={self.detector.fps},scale={WIDTH}:{HEIGHT},format=gray", "-f", "rawvideo", "pipe:1"]
        self.proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.DEVNULL, start_new_session=True)
        threading.Thread(target=self._write, daemon=True).start()
        threading.Thread(target=self._read, daemon=True).start()

    def _write(self):
        try:
            while (chunk := self.queue.get()) is not None:
                self.proc.stdin.write(chunk)
                self.proc.stdin.flush()
        except (OSError, ValueError):
            pass

    def _read(self):
        while len(raw := self.proc.stdout.read(WIDTH * HEIGHT)) == WIDTH * HEIGHT:
            try:
                fraction = self.detector.process(np.frombuffer(raw, np.uint8).reshape(HEIGHT, WIDTH))
                self.on_value(self.detector.last_fraction)
                if fraction is not None:
                    self.on_motion(fraction)
            except Exception:
                logging.exception("motion analysis failed")

    def feed(self, chunk):
        """Never blocks. False means the decoder is dead or too slow and must be replaced."""
        if self.proc.poll() is not None:
            return False
        try:
            self.queue.put_nowait(chunk)
            return True
        except queue.Full:
            return False

    def close(self):
        self.proc.kill()
        try:
            self.queue.put_nowait(None)
        except queue.Full:
            pass  # the writer ends with a broken pipe
        self.proc.wait(timeout=5)


def run_video_tap(fd, ffmpeg, cfg, is_armed, on_motion, on_value):
    """Drain the ring FFmpeg's video pipe until EOF. A full pipe would stall the whole stream."""
    decoder, failed = None, False
    try:
        while chunk := os.read(fd, 65536):
            try:
                if not is_armed():
                    if decoder:
                        decoder.close()
                        decoder = None
                    continue
                if failed:
                    continue
                if cv2 is None:
                    logging.warning("Motion detection unavailable: opencv/numpy not installed")
                    failed = True
                    continue
                if decoder is None:
                    decoder = _Decoder(ffmpeg, cfg, on_motion, on_value)
                if not decoder.feed(chunk):
                    logging.warning("Motion decoder stopped or too slow; restarting it")
                    decoder.close()
                    decoder = None
            except Exception:
                logging.exception("Motion detection failed")
                failed = True
    finally:
        os.close(fd)
        if decoder:
            decoder.close()
