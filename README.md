# Camera Manager

MQTT-controlled recorder for Thingino cameras. Each camera is opened **exactly once** via RTSP. A single FFmpeg process simultaneously generates the RAM-based HLS ring buffer and a PCM audio stream for optional audio spike analysis.

## Architecture

```text
Camera -- one RTSP/ch0 connection --> one FFmpeg process
                                      |-- HLS-TS segments in /dev/shm (ring buffer)
                                      └-- PCM audio via stdout --> Python audio analysis

Ring buffer segments --> RECORD: save to NAS during recording --> one MP4
                     --> KEEP: save -5 min to +5 min --> one MP4 clip

Screenshot: separate HTTP GET request to screenshot_url (no additional video stream)
```

- `RECORD` does not start an additional FFmpeg process or open another camera connection. Completed ring buffer segments are copied to the NAS during recording. STOP returns immediately; the session is then finalized in the background into `recording.mp4` without re-encoding. The resulting session contains `recording.mp4` and the `SESSION_STARTED`/`SESSION_STOPPED` markers and remains compatible with `analyze_highlights.py`.
- `KEEP` copies segments from the RAM ring buffer, including the pre- and post-roll, and combines them into a single MP4 file.
- The ring buffer is stored exclusively under `storage.ring_buffer_dir` (default: `/dev/shm/camera-ring`). `ring_list_size` and `ring_segment_seconds` determine the buffer duration. With 48 segments of approximately 15 seconds each, the buffer holds around 12 minutes.
- Audio analysis reads PCM data from the same FFmpeg process. It is disabled by default after startup and can be enabled or disabled individually for each camera using `start_audio`/`stop_audio`. Even when audio analysis is disabled, the PCM output is continuously drained internally to prevent FFmpeg from blocking on a full pipe. `audio.enabled` is an additional global enable switch; `audio.debug` publishes diagnostic values when analysis is enabled.
- Screenshots are retrieved directly from `screenshot_url`. Tokens are masked in FFmpeg logs and error messages where they occur as URL query parameters named `token`, `access_token`, or `api_key`.

**Note on segment boundaries:** RECORD and KEEP operate on completed HLS segments. Therefore, start and end times may be shifted by approximately one segment duration. With `ring_segment_seconds: 15`, deviations of up to approximately 15 seconds are to be expected. The actual segment duration also depends on the camera's keyframes.

## Finalization

RECORD and KEEP share one queue with a single worker, so only one FFmpeg concat runs at a time and MQTT commands are never blocked. Output is written to `*.tmp.mp4`, checked, then atomically renamed. `SESSION_STOPPED` is written only after success. A camera cannot start a new RECORD while its previous one is finalizing.

On shutdown, running RECORD/KEEP captures are closed and the queue is drained before the streams stop. This can take several minutes.

If finalization fails, the TS segments and the concat list are kept (RECORD: the session folder; KEEP: `recordings/.keep-staging/`). Recover manually with:

```bash
ffmpeg -f concat -safe 0 -i recording_concat.txt -map 0 -c copy recording.mp4
touch SESSION_STOPPED   # RECORD only, so the analyzer picks the session up
```

## Cleanup

Runs at the end of `analyze_highlights.py` (`cleanup.enabled`).

| Key | Default | Effect |
|---|---:|---|
| `source_video_days` | 7 | Delete the whole session folder this long after analysis |
| `highlight_video_days` | 0 | Delete highlights in `highlights/` after this many days (0 = never) |
| `keep_video_days` | 0 | Delete KEEP videos in `keeps/` after this many days (0 = never) |
| `alarm_video_days` | 0 (config: 30) | Delete alarm videos in `alarms/` (0 = never) |
| `failed_data_days` | 30 | Delete unfinished/failed sessions and KEEP staging (0 = never) |
| `log_days` | 7 | Delete `log_dir/*.log*` and FFmpeg ring logs |

The manager's own log goes to journald; limit it with `SystemMaxUse=` in `journald.conf`.

## Telegram commands

Camera names in Telegram messages come from the optional `name` attribute of each camera in the MQTT camera config (fallback: the capitalized `id`).

With `telegram.commands_enabled: true` the manager answers `/videos` in the configured `chat_id`: highlights, KEEP videos and finished recordings, with delete buttons (single or all, each with confirmation). In group chats every member can use it unless `telegram.allowed_user_ids` is set. The bot token must not be polled by any other program.

FFmpeg and ffprobe are taken from `runtime.ffmpeg_folder`, e.g. `/opt/ffmpeg-8.1/bin`.

## KEEP

`keep` saves from `storage.keep_pre_seconds` before the first command until `storage.keep_post_seconds` after the **last** one; every further `keep` moves the end. Videos go to `keeps/<camera>/`.

## Intrusion alarm

Publish `start_alarm` / `stop_alarm` to `cameras/<id>` (same JSON format as the other commands). While armed, motion and loud noises trigger a video in `alarms/<camera>/`, from `pre_seconds` before the first trigger to `post_seconds` after the last one. Telegram gets a screenshot immediately; that message is later edited to include the video link.

The armed state survives restarts (`.alarm_state.json` on the NAS). `stop_alarm` still finishes a video that is already running. Disarm while a vacuum robot or pets are moving around. This is a convenience feature, not a certified alarm system.

| `alarm.` key | Default | Meaning |
|---|---:|---|
| `pre_seconds` / `post_seconds` | 60 / 60 | Video before the first and after the last trigger |
| `max_video_seconds` | 900 | Longer events continue in a new video with a new message |
| `arm_delay_seconds` | 30 | No triggers right after arming (time to leave) |
| `audio_enabled` | true | Loudness spikes trigger |
| `audio_minimum_rms` / `audio_spike_multiplier` | 300 / 2.0 | A sound must exceed both: the minimum, and the quiet floor times the multiplier |
| `audio_baseline_percentile` | 20 | Part of the window that counts as the quiet floor |
| `debug` | false | Publish measured values to `cameras/<id>/alarm/debug` every 2 s while armed |
| `audio_baseline_seconds` | 120 | Window for the normal noise level |
| `motion_enabled` | true | Picture changes trigger |
| `motion_fps` | 4 | Analyzed frames per second |
| `motion_fraction_threshold` | 0.006 | Changed image share that counts as motion |
| `motion_global_change_threshold` | 0.7 | Above this it is a light change, not motion |
| `motion_min_frames` | 3 | Consecutive frames required |

Motion detection decodes a local copy of the video from the existing FFmpeg process (no second camera connection) and needs OpenCV/NumPy from `requirements.txt`. Command states: `armed`, `idle`, `triggered`, `finalizing`, `finished`, `error` (component `alarm`).

## Files

- `alarm.py` – Live motion detection for the intrusion alarm
- `telegram_bot.py` – `/videos` command and delete buttons
- `camera_manager.py` – Main program
- `finalizer.py` – Central finalization queue and safe MP4 creation
- `audio_detect.py` – Bark / loudness detection, shared by manager and analyzer
- `analyze_highlights.py` – Offline motion analysis of completed RECORD sessions
- `config.example.json` – Example configuration (MQTT, storage, audio, Telegram, analysis)
- `camera-manager.service.example` – systemd service example
- `crontab.example` – Example configuration for scheduled offline analysis

## Installation

### Ring Buffer

The Camera Manager creates a ring buffer in RAM for each camera to avoid unnecessary disk writes. By default, the ring buffer (see `config.json`) is stored under `/dev/shm/camera-ring`. On Debian, `/dev/shm` is normally mounted automatically as a tmpfs (RAM-based filesystem).

In most cases, no additional configuration is required. To verify:

```bash
findmnt /dev/shm
# Expected output:
# TARGET   SOURCE FSTYPE
# /dev/shm tmpfs  tmpfs

df -h /dev/shm
# The available size depends on your system configuration.
# On a system with 16 GB RAM, this will typically be around 8 GB.
# The ring buffer requires approximately 400 MB per camera,
# depending on resolution, bitrate, etc.
```

#### Setting up tmpfs

Only necessary if you want to store the ring buffer somewhere else or if `/dev/shm` is not mounted as tmpfs.

```bash
sudo mkdir -p /mnt/camera-ring
sudo chown "$USER":"$USER" /mnt/camera-ring
id "$USER"
# Note the user's UID and GID and replace 1000 in the following tmpfs entry.

# Add the following entry to /etc/fstab:
tmpfs /mnt/camera-ring tmpfs defaults,size=4G,uid=1000,gid=1000,nosuid,nodev 0 0

# Then mount it:
sudo mount -a

# Finally, update the path in config.json.
```

### Program Installation and Setup

```bash
sudo apt update
sudo apt install -y ffmpeg python3 python3-venv
sudo mkdir -p /opt/camera-manager
sudo chown -R "$USER":"$USER" /opt/camera-manager
sudo mkdir -p /var/lib/camera-manager
sudo chown -R "$USER":"$USER" /var/lib/camera-manager
cd /opt/camera-manager
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp config.example.json config.json
```

Edit `config.json`, paying particular attention to `mqtt.host`, credentials if required, `storage.network_root_path`, `storage.network_root_url`, and Telegram credentials.

The NAS must be mounted before the service starts, and the service user must have write permissions there. For `storage.network_root_path`, using the disk-by-UUID path is recommended, e.g. `/srv/dev-disk-by-uuid-.../`.

### Dog bark detection

`audio.detector: "yamnet"` classifies the sound (YAMNet, AudioSet) and only reacts to dog classes. Without the model or runtime the program falls back to `"level"` (loudness spikes) and logs a warning.

```bash
.venv/bin/pip install -r requirements-audio.txt
mkdir -p models
curl -fL -o models/yamnet.tflite https://storage.googleapis.com/mediapipe-models/audio_classifier/yamnet/float32/latest/yamnet.tflite
```

Tuning: set `audio.debug: true`, send `start_audio`, watch `cameras/<id>/audio/debug` (`score`, `label`). Raise `bark_threshold` if the radio triggers alarms, lower it if barks are missed. The YAMNet detector always uses 16 kHz and 0.975 s windows.

### FFmpeg Version

**Important:** FFmpeg 7.1.6 has a bug when remuxing AAC audio streams from RTSP sources. Audio packets are received but are not correctly written to the output files.

This issue was reproduced with FFmpeg 7.1.6. FFmpeg 6.1.1 and 8.1.4 have both been tested successfully.

**Use FFmpeg 6.x or 8.x. Avoid FFmpeg 7.x unless you have verified that your specific build works correctly.**

If your distribution provides an affected FFmpeg version, install a separate compatible build and configure its binary path in `config.json`.

Example installation of the tested FFmpeg 8.1.4 build:

```bash
cd /tmp

wget https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/autobuild-2026-12-20-12-53/ffmpeg-n8.1.4-43-gfc652537fd-linux64-gpl-8.1.tar.xz

tar -xf ffmpeg-n8.1.4-43-gfc652537fd-linux64-gpl-8.1.tar.xz

sudo mkdir -p /opt/ffmpeg-8.1

sudo cp -a ffmpeg-n8.1.4-43-gfc652537fd-linux64-gpl-8.1/. /opt/ffmpeg-8.1/
```

Then update the following entry in the Camera Manager's `config.json`:

```json
"ffmpeg_folder": "/opt/ffmpeg-8.1/bin/ffmpeg"
```

The corresponding `ffprobe` path is derived automatically. Make sure that the matching `ffprobe` binary is present in the same directory.

### systemd

Copy `camera-manager.service.example` to `/etc/systemd/system/camera-manager.service` and edit it as required.

```bash
# Add the following to the [Unit] section to ensure that
# the camera-manager service starts only after the disk is mounted:
[Unit]
RequiresMountsFor=/srv/dev-disk-by-uuid-...
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now camera-manager.service
sudo journalctl -u camera-manager.service -f
```

### Offline Motion Analysis

`analyze_highlights.py` processes completed sessions containing `SESSION_STOPPED` and generates highlights based on motion events and audio spikes.

Audio spikes create their own clip intervals using the same pre- and post-roll durations as motion events. Events that occur close together in time are merged into a single clip.

By default, a 5-second black title card is inserted before each highlight clip, displaying its position in the original video (e.g. "Video time 1:15"). The duration can be changed using `highlight_video.intro_card_seconds`. Set it to `0` to disable the title card.

Highlight generation settings are located under `highlight_video`; settings under `cleanup` remain separate. See `crontab.example` for an example cron configuration.

The analysis does not access the camera streams.

```bash
.venv/bin/python analyze_highlights.py --config config.json
```

For automation see `crontab.example` file.

## MQTT Camera Configuration – Version 2

Publish the camera configuration as a retained MQTT message to `cameras/config` (or the topic configured in `mqtt.camera_config_topic`).

Example:

```json
{
  "origin": "mqtt-broker",
  "type": "camera-config",
  "version": 2,
  "cameras": [
    {
      "id": "couch",
      "name": "Couch",
      "video_url": "rtsp://USER:PASSWORD@192.168.5.130/ch0",
      "screenshot_url": "http://192.168.5.130/x/ch0.jpg?token=TOKEN"
    }
  ]
}
```

- `video_url`: Required field; RTSP only. For the intended setup, use `ch0` (1920×1080).
- `screenshot_url`: Optional HTTP(S) JPEG endpoint, e.g. Thingino `/x/ch0.jpg?token=...`.
- Live audio analysis is no longer controlled through the camera configuration. It is enabled or disabled individually for each camera using MQTT `start_audio`/`stop_audio`.
- A camera missing from the complete configuration snapshot is removed. Configuration changes for a camera that is currently recording or processing a KEEP request are deferred until that operation has finished.
- The previous version 1 format using `video_main_url`/`video_sub_url` is intentionally no longer supported.

## MQTT Commands and Status

Commands are sent to `cameras/<camera-id>` (prefix configurable), for example:

```json
{"state":"start_rec","origin":"mqtt-broker"}
{"state":"stop_rec","origin":"mqtt-broker"}
{"state":"start_audio","origin":"mqtt-broker"}
{"state":"stop_audio","origin":"mqtt-broker"}
{"state":"keep","origin":"mqtt-broker"}
{"state":"status","origin":"mqtt-broker"}
```

Status messages have `origin: camera-manager` and contain `component`, `state`, `message`, `error`, and `timestamp`.

For `status` requests, the Manager publishes separate responses for `camera`, `recording`, and `audio`.

Recording states are `recording`, `finalizing`, `idle`, and `error` (there is no separate `starting` state). KEEP uses `keeping`, `finalizing`, `finished`, and `error`. Audio uses `analyzing`, `idle`, and `error`.

The Manager ignores its own messages. Errors and the `buffering` state are published as retained messages. Commands are processed outside the MQTT receive thread; duplicate deliveries are additionally deduplicated for a short period.

## Storage and Runtime Parameters

Important values in `config.json`:

| Parameter | Description | Default |
|---|---|---:|
| `storage.ring_buffer_dir` | RAM directory | `/dev/shm/camera-ring` |
| `storage.ring_segment_seconds` | Target HLS segment duration | 15 s |
| `storage.ring_list_size` | Playlist length | 48 |
| `storage.ring_delete_threshold` | Additional HLS segments before deletion | 4 |
| `storage.keep_pre_seconds` | KEEP pre-roll | 300 s |
| `storage.keep_post_seconds` | KEEP post-roll | 300 s |
| `audio.enabled` | Global audio spike analysis enable switch | `true` |
| `audio.debug` | Additional RMS/baseline/threshold telemetry on `cameras/<id>/audio/debug` | `false` |

RAM usage mainly depends on the actual bitrate of the 1080p camera stream and the number of ring buffer segments. When using three cameras, monitor `/dev/shm` during load testing.

## Troubleshooting

- There should be exactly one FFmpeg process per camera. Running `ps` should not show additional RTSP FFmpeg processes for individual functions.
- FFmpeg diagnostic logs are stored under `<ring_buffer_dir>/<camera-id>/ffmpeg_*.log`.
- If a stream is interrupted, the Manager restarts the shared stream using exponential backoff. Gaps in the ring buffer and recordings are expected during an interruption.
- Use `df -h /dev/shm` to monitor RAM filesystem usage.
- Do not publish credentials or tokens in publicly shared logs or Git commits.