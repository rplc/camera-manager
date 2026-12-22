"""Audio event detection shared by the live manager and the offline analyzer.

Two detectors:
  yamnet - neural sound classifier, reacts to dog sounds only (needs model file + ai-edge-litert)
  level  - loudness spike relative to the recent loud passages (fallback, cannot tell sounds apart)
"""
from __future__ import annotations

import collections
import logging
from pathlib import Path

import numpy as np

# AudioSet class indices in YAMNet's output
DOG_CLASSES = {69: "Dog", 70: "Bark", 71: "Yip", 72: "Howl", 73: "Bow-wow", 74: "Growling", 75: "Whimper (dog)"}
YAMNET_RATE, YAMNET_WINDOW = 16000, 15600


def _rms(samples):
    return float(np.sqrt(np.mean(np.square(samples, dtype=np.float64)))) if len(samples) else 0.0


class LevelDetector:
    name = "level"

    def __init__(self, cfg):
        self.sample_rate = int(cfg.get("sample_rate", 8000))
        window = max(.25, float(cfg.get("analysis_window_seconds", 1)))
        self.hop_samples = int(self.sample_rate * window)
        self.window_samples = self.hop_samples
        self.minimum_rms = float(cfg.get("minimum_rms", 1800))
        self.multiplier = float(cfg.get("spike_multiplier", 2))
        self.percentile = float(cfg.get("baseline_percentile", 90))
        self.history = collections.deque(maxlen=max(10, int(float(cfg.get("baseline_seconds", 120)) / window)))

    def reset(self):
        self.history.clear()

    def process(self, pcm):
        rms = _rms(np.frombuffer(pcm, dtype="<i2"))
        baseline = float(np.percentile(self.history, self.percentile)) if self.history else 0.0
        threshold = max(self.minimum_rms, baseline * self.multiplier)
        hit = len(self.history) >= 5 and rms >= threshold
        # Always learn, so a radio that stays louder raises the threshold instead of alarming forever.
        self.history.append(rms)
        return {"hit": hit, "rms": rms, "baseline": baseline, "threshold": threshold, "score": None, "label": None}


class YamnetDetector:
    """Not thread safe: use one instance per audio stream."""
    name = "yamnet"
    sample_rate = YAMNET_RATE
    window_samples = YAMNET_WINDOW
    hop_samples = YAMNET_WINDOW // 2

    def __init__(self, cfg, model_path):
        from ai_edge_litert.interpreter import Interpreter
        self.interpreter = Interpreter(model_path=str(model_path), num_threads=1)
        self.interpreter.allocate_tensors()
        self.input = self.interpreter.get_input_details()[0]["index"]
        self.output = self.interpreter.get_output_details()[0]["index"]
        self.threshold = float(cfg.get("bark_threshold", 0.3))
        self.minimum_rms = float(cfg.get("bark_minimum_rms", 100))
        self.reset()

    def reset(self):
        self.buffer = np.zeros(0, dtype=np.int16)

    def process(self, pcm):
        self.buffer = np.concatenate((self.buffer, np.frombuffer(pcm, dtype="<i2")))[-YAMNET_WINDOW:]
        if len(self.buffer) < YAMNET_WINDOW:
            return None
        rms = _rms(self.buffer)
        score, label = 0.0, None
        if rms >= self.minimum_rms:  # skip inference on silence
            self.interpreter.set_tensor(self.input, self.buffer.astype(np.float32) / 32768.0)
            self.interpreter.invoke()
            scores = self.interpreter.get_tensor(self.output)[0]
            best = max(DOG_CLASSES, key=lambda index: scores[index])
            score, label = float(scores[best]), DOG_CLASSES[best]
        return {"hit": score >= self.threshold, "rms": rms, "baseline": None,
                "threshold": self.threshold, "score": score, "label": label}


def create_detector(cfg):
    if str(cfg.get("detector", "yamnet")).lower() == "yamnet":
        model = Path(cfg.get("model_path", "models/yamnet.tflite"))
        if not model.is_absolute():
            model = Path(__file__).resolve().parent / model
        try:
            if not model.is_file():
                raise FileNotFoundError(f"model file missing: {model}")
            return YamnetDetector(cfg, model)
        except Exception as exc:
            logging.warning("Bark detection unavailable (%s); falling back to loudness detection", exc)
    return LevelDetector(cfg)
