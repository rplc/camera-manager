"""Central video finalization: one worker thread, therefore one concat FFmpeg at a time."""
from __future__ import annotations

import logging
import os
import queue
import subprocess
import threading
from concurrent.futures import Future


def ffmpeg_tool(runtime, name):
    """Path of ffmpeg/ffprobe inside runtime.ffmpeg_folder (old key ffmpeg_path still works)."""
    folder = runtime.get("ffmpeg_folder")
    if not folder:
        folder = os.path.dirname(runtime.get("ffmpeg_path", "")) or "/usr/bin"
    return os.path.join(folder, name)


class FinalizationQueue:
    def __init__(self):
        self._queue = queue.Queue()
        self._lock = threading.Lock()
        self._closed = False
        self._thread = threading.Thread(target=self._run, daemon=True, name="finalizer")
        self._thread.start()

    def submit(self, label, func):
        """Enqueue func without blocking; the returned Future carries result or exception."""
        future = Future()
        with self._lock:
            if self._closed:
                raise RuntimeError("Finalization queue is already closed")
            self._queue.put((label, func, future))
        logging.info("Finalization queued: %s (%d waiting)", label, self._queue.qsize())
        return future

    def close(self):
        """Refuse new jobs, process everything already queued, then stop the worker."""
        with self._lock:
            if not self._closed:
                self._closed = True
                self._queue.put(None)
        self._thread.join()

    def _run(self):
        while True:
            item = self._queue.get()
            if item is None:
                return
            label, func, future = item
            logging.info("Finalization started: %s", label)
            try:
                future.set_result(func())
                logging.info("Finalization finished: %s", label)
            except BaseException as exc:  # the worker must survive every job
                logging.warning("Finalization failed: %s: %s", label, exc)
                future.set_exception(exc)


def _probe_duration(ffprobe, path):
    """Return the duration of a file with a video stream, or None if ffprobe is unavailable."""
    if not os.path.isfile(ffprobe):
        logging.warning("ffprobe not found at %s; skipping MP4 content check", ffprobe)
        return None
    result = subprocess.run(
        [ffprobe, "-v", "error", "-select_streams", "v:0",
         "-show_entries", "stream=codec_type:format=duration", "-of", "default=noprint_wrappers=1", str(path)],
        stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60, start_new_session=True)
    values = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
    if result.returncode or values.get("codec_type") != "video":
        raise RuntimeError(f"MP4 check failed: {result.stderr[-500:] or 'no video stream'}")
    try:
        return float(values.get("duration", ""))
    except ValueError:
        raise RuntimeError("MP4 check failed: no duration") from None


def concat_ts_segments(ffmpeg, segments, output, concat_file, timeout):
    """Join (start, duration, path) segments into output, atomically.

    Source segments are never touched here. On failure the concat file is kept for recovery.
    """
    ordered = sorted(segments, key=lambda item: item[0])
    if not ordered:
        raise RuntimeError("No completed ring-buffer segments were captured")
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.stem + ".tmp.mp4")
    with concat_file.open("w", encoding="utf-8") as handle:
        for _, _, path in ordered:
            escaped = str(path.resolve()).replace("'", "'\\''")
            handle.write(f"file '{escaped}'\n")
    command = [ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "warning", "-y", "-fflags", "+genpts",
               "-f", "concat", "-safe", "0", "-i", str(concat_file),
               "-map", "0", "-c", "copy", str(temporary)]
    try:
        try:
            # Own session: Ctrl+C in a terminal must not abort a running finalization.
            result = subprocess.run(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                    stderr=subprocess.PIPE, timeout=timeout, start_new_session=True)
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"FFmpeg concat timed out after {timeout:.0f}s") from None
        if result.returncode:
            raise RuntimeError("FFmpeg concat/remux failed: " + result.stderr.decode(errors="replace")[-900:])
        if not temporary.is_file() or temporary.stat().st_size <= 1024:
            raise RuntimeError("FFmpeg produced no usable output file")
        duration = _probe_duration(os.path.join(os.path.dirname(ffmpeg), "ffprobe"), temporary)
        expected = sum(item[1] for item in ordered)
        # Deliberately loose: catches truncated output without failing on timestamp jitter.
        if duration is not None and duration < expected * 0.5:
            raise RuntimeError(f"MP4 too short: {duration:.0f}s, segments total {expected:.0f}s")
        with temporary.open("rb") as handle:
            os.fsync(handle.fileno())
        os.replace(temporary, output)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    concat_file.unlink(missing_ok=True)
    return ordered
