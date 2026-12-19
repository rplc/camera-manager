# Camera Manager (MQTT-configured stream ring buffer)

Python 3 service to manage Thingino camera streams on a Debian/Linux host,
controlled via MQTT. It deliberately does **not** call Thingino recording commands or
change camera configuration.

## Components

- `camera_guard.py`: permanent main-stream HLS ring buffers, MQTT KEEP capture,
  substream recording, and optional live audio spike monitoring.
- `analyze_highlights.py`: offline motion analysis, event clip assembly, Telegram link
  notification, SQLite job state and optional retention cleanup.
- `config.example.json`: static settings (storage locations, MQTT, Telegram, thresholds
  and retention values). Camera URLs are supplied dynamically by ioBroker over MQTT.

This is an initial prototype, not yet a production-hardened surveillance service. Start
with one camera and a local test directory before enabling all cameras or automatic cleanup.

## Camera configuration via MQTT

Camera URLs and per-camera options are **not** stored in `config.json`. ioBroker publishes
the complete camera list as a retained JSON message to `cameras/config` (configurable via
`mqtt.camera_config_topic`). The Camera Manager subscribes at startup and waits for a valid
configuration before starting any camera processes. If ioBroker publishes while the manager
is already running, the new snapshot is applied automatically.

Example payload (publish with **retain=true**, QoS 1):

```json
{
  "origin": "mqtt-broker",
  "type": "camera-config",
  "version": 1,
  "cameras": [
    {
      "id": "couch",
      "video_main_url": "http://192.168.5.130:8080/ch0.mp4?token=CAMERA_TOKEN",
      "video_sub_url": "http://192.168.5.130:8080/ch1.mp4?token=CAMERA_TOKEN",
      "live_audio_analysis": true
    },
    {
      "id": "kitchen",
      "video_main_url": "rtsp://USERNAME:PASSWORD@192.168.5.X/ch0",
      "video_sub_url": "rtsp://USERNAME:PASSWORD@192.168.5.X/ch1",
      "live_audio_analysis": true
    }
  ]
}
```

`video_main_url` is used by the permanent main-stream RAM ring buffer and high-resolution
alert screenshots. `video_sub_url` is used for normal recording and live audio analysis;
if omitted, those functions fall back to the main URL. `live_audio_analysis` controls whether
the optional audio monitor is started during normal recording (global `audio.enabled` must
also be true). A camera present in the array is active; omit it to remove it. There is no
per-camera `enabled` property. Camera IDs may contain letters, numbers, `_` and `-`.

Use `origin: "mqtt-broker"`, `type: "camera-config"` and `version: 1` exactly. The retained
configuration is a complete snapshot, not a patch. An empty `cameras` array removes all
cameras. The manager rejects malformed or unsupported configurations without replacing the
last valid configuration.

Configuration changes are reconciled per camera: a changed main URL restarts only that
camera's ring buffer; a changed sub URL or audio flag affects subsequent recording sessions.
If a camera has a normal recording or KEEP capture in progress, its configuration change or
removal is deferred until that work finishes. Changes to other cameras are applied immediately.

Camera URLs may contain access tokens. The manager masks `token`, `access_token` and
`api_key` query values in FFmpeg diagnostic logs and MQTT error details. Keep the retained
configuration topic access-controlled because it necessarily contains the actual tokens.

There is no separate screenshot URL: alert screenshots are captured as a single JPEG frame
from `video_main_url` by FFmpeg.

## Install on Debian

Install system packages first:

```sh
sudo apt update
sudo apt install -y ffmpeg python3-venv python3-pip python3-opencv python3-numpy
sudo mkdir -p /opt/camera-manager /var/lib/pi-camera-monitor
sudo chown -R "$USER":"$USER" /opt/camera-manager /var/lib/pi-camera-monitor
```

Copy these files into `/opt/camera-manager`. On Debian, prefer the
distribution packages for OpenCV and NumPy. Install MQTT library in a venv that can see
system packages:

```sh
cd /opt/camera-manager
python3 -m venv --system-site-packages .venv
.venv/bin/pip install 'paho-mqtt>=1.6,<3'
cp config.example.json config.json
chmod 600 config.json
```

Edit `config.json`. Configure the OMV share to be mounted persistently (for example at
`/mnt/omv`) **before** running the programs. Do not assume the sample path exists.
Check that the service user can create files there.

## MQTT command/status API (one topic per camera)

There is exactly one MQTT topic per camera. For camera `couch`, commands are published to
`cameras/couch` as JSON. The `state` property is used for both directions, while `origin`
prevents the manager from interpreting its own status messages as commands.

Client-to-manager commands (publish with **retain=false**):

```json
{"origin":"mqtt-broker","state":"start"}
{"origin":"mqtt-broker","state":"stop"}
{"origin":"mqtt-broker","state":"keep"}
{"origin":"mqtt-broker","state":"status"}
```

- `start` / `stop`: start or stop normal substream recording (e.g. dogs-home-alone state).
- `keep`: preserve the configured pre-roll and post-roll from the always-on main-stream ring buffer.
- `status`: request the current normal recording state.

Example:

```sh
mosquitto_pub -h 192.168.5.X -t cameras/couch -m '{"origin":"mqtt-broker","state":"keep"}'
```

Manager-to-client messages are published on the **same topic**. They contain
`"origin":"camera-manager"` and a `component` such as `recording`, `ring_buffer`, `keep` or
`audio`. The manager ignores messages with `origin: camera-manager`, so subscribing to the same
topic does not create command loops. ioBroker should process messages with
`origin: "camera-manager"` as status only and should not echo them back as commands. Use
`origin: "mqtt-broker"` for commands. Do not retain commands from ioBroker/the MQTT side: a retained `start` or
`keep` could be replayed after a manager restart.

Examples of manager messages:

```json
{"camera":"couch","origin":"camera-manager","component":"recording","state":"recording","message":"Session ..."}
{"camera":"couch","origin":"camera-manager","component":"keep","state":"keeping","message":"Saving 300s before and 300s after trigger"}
{"camera":"couch","origin":"camera-manager","component":"keep","state":"finished","message":"..."}
```

`state` is a short status (`starting`, `recording`, `stopped`, `buffering`, `keeping`,
`finished`, `cancelled` or `error`). `message` contains additional detail.

## Main-stream ring buffer and KEEP

A separate FFmpeg process per camera continuously reads `video_main_url` and writes short
MPEG-TS HLS segments into `storage.ring_buffer_dir` (default `/dev/shm/camera-ring`). On
Linux, `/dev/shm` is a tmpfs, so the rolling buffer is held in RAM and does not cause
continuous NAS disk writes. The default is 15-second segments, 48 playlist entries
(about 12 minutes), plus a small HLS deletion reserve. This gives room for the default
five-minute pre-roll and five-minute post-roll.

When KEEP is pressed, completed segments overlapping the requested time window are
copied to `<network_root_path>/recordings/.keep-staging` on persistent storage so HLS can safely recycle its
RAM segments. After the post-roll is complete, FFmpeg concatenates/remuxes those segments
into one MP4 without re-encoding. A camera outage can shorten the captured window; the
camera's single MQTT topic reports KEEP progress, success or an error (`component: "keep"`).
If the manager is stopped during a KEEP capture, that capture is cancelled.

The ring buffer is started automatically for every camera in the latest MQTT configuration and supervised
independently of the dogs-home-alone recording state. It reconnects when its FFmpeg
process exits. The RAM directory is disposable: a manager restart clears old playlist/segment files
and starts filling a fresh buffer. FFmpeg diagnostic logs are kept separately across
ring-buffer restarts, with timestamped filenames (`ffmpeg_<UTC timestamp>_<manager PID>.log`).
They are pruned on each ring-buffer start by both age and count: defaults are seven days
and at most 20 logs per camera. This bounds diagnostic-log storage even if a camera
reconnects repeatedly. Allow at least five minutes after startup before expecting a full
pre-roll.

Default configuration values:

- `ring_buffer_dir`: `/dev/shm/camera-ring`
- `ring_segment_seconds`: `15`
- `ring_list_size`: `48`
- `ring_delete_threshold`: `4`
- `ring_log_retention_days`: `7` (retain per-camera FFmpeg ring-buffer logs for up to seven days)
- `ring_log_max_files`: `20` (hard per-camera cap on retained ring-buffer FFmpeg logs)
- `keep_pre_seconds`: `300`
- `keep_post_seconds`: `300`

For a hard 3 GB limit, mount a dedicated tmpfs at the configured directory. This is
recommended so the ring buffer cannot consume unbounded shared memory.

1. Create the mountpoint:

```sh
sudo mkdir -p /dev/shm/camera-ring
ls -ld /dev/shm/camera-ring
```

Expected: the directory exists. Its effective permissions are checked after the tmpfs is
mounted in step 5.

2. Edit `/etc/fstab`:

```sh
sudoedit /etc/fstab
```

Add this exact line:

```fstab
tmpfs /dev/shm/camera-ring tmpfs rw,nosuid,nodev,noatime,size=3G,mode=1777 0 0
```

3. Mount it:

```sh
sudo mount /dev/shm/camera-ring
```

If it is already mounted, use `sudo mount -o remount /dev/shm/camera-ring` after changing
its options. Alternatively, `sudo mount -a` applies all `/etc/fstab` entries.

4. Verify the mount:

```sh
findmnt -T /dev/shm/camera-ring
df -h /dev/shm/camera-ring
mountpoint /dev/shm/camera-ring
```

Expected output (values/columns may vary slightly):

- `findmnt`: `TARGET` is `/dev/shm/camera-ring`, `FSTYPE` is `tmpfs`, and `OPTIONS`
  contains `size=3G`.
- `df -h`: `Filesystem` is `tmpfs`, `Size` is about `3.0G`, and `Mounted on` is
  `/dev/shm/camera-ring`. `Used` should be close to zero before the manager starts.
- `mountpoint`: `/dev/shm/camera-ring is a mountpoint`.

5. Check write access as the service user (`rplc` in the supplied systemd example; adjust
if your service runs under another account):

```sh
sudo -u rplc touch /dev/shm/camera-ring/.write-test
sudo -u rplc rm /dev/shm/camera-ring/.write-test
```

Expected: both commands complete without an error. If they report `Permission denied`,
check the mount's `mode=1777` option and the service user's permissions.

At 8 Mbit/s per camera, three cameras and roughly 13 minutes of HLS retention require
about 2.34 GB of RAM in the worst-case estimate. Actual use follows the real camera
bitrates and segment durations. The dedicated 3 GB tmpfs provides a hard upper bound;
check its free space before enabling all cameras. The 16 GB Lenovo host has ample RAM
headroom under the current estimate.

## Normal recording

Normal recordings are written under:

`<network_root_path>/recordings/<camera-id>/<session-id>/segment_000000.mp4`

They use `video_sub_url` (unless it is absent) and run only when ioBroker publishes
`{"state":"start"}` to the camera topic, for example when the calendar state
`dogs home alone` becomes active. Publishing `{"state":"stop"}` terminates FFmpeg gracefully and finalizes the current MP4 segment. The offline analyzer only
processes sessions with a `SESSION_STOPPED` marker.

The recorder and the main-stream ring buffer use FFmpeg `-c copy`; neither re-encodes
video. Segment sizes depend on the stream bitrate and configured segment duration.

When a requested recording or ring-buffer FFmpeg process exits (for example because a
camera is rebooting, being updated, temporarily unreachable, or rejecting its credentials),
the supervisor retries indefinitely with a backoff of 5–60 seconds. The live audio monitor
also reconnects after its input ends. This recovers from temporary outages; it cannot make
a changed RTSP password work automatically. Update the configured URL/password if a
firmware update changes credentials. A process that remains alive but silently stops
producing data may not always be detected; monitor MQTT state and logs during testing.

## Live audio spikes

The live audio monitor is an optional separate FFmpeg connection. It samples mono PCM at
8 kHz and compares one-second RMS loudness against an adaptive baseline. It is **not a bark
classifier**: music, sudden TV sounds, impacts and barking can all trigger it. Tune
`minimum_rms` (minimum RMS level for an alarm), `spike_multiplier` (loudness must reach x time
background loudness) and `cooldown_seconds` (time between the same camera sends a
notification) with real samples.

To enable it:
1. Verify a single camera can be recorded reliably.
2. Set `audio.enabled` to `true`.
3. Set that camera's `live_audio_analysis` to `true`.

A detected spike sends a Telegram photo from the main stream. The Telegram photo caption
contains `Noise spike detected`, the camera ID, measured RMS, threshold and timestamp.
If the screenshot cannot be captured, a text-only alert is sent instead.

For threshold tuning, set `audio.debug` to `true`. The manager then publishes one debug
sample per analysis window to the camera's single MQTT topic. The JSON includes
`component: "audio"`, the current recording `state`, `audio.rms`, `audio.baseline_rms`,
`audio.threshold`, `audio.spike`, the number of baseline samples, sample rate and window
length. Set it back to `false` after tuning to avoid continuous MQTT traffic.

## Offline motion analysis

The analyzer uses OpenCV MOG2 on low-resolution grayscale frames decoded by FFmpeg at a
low frame rate. This is conventional computer vision, not AI/ML. The default is 1 fps at
320 px width to keep CPU load modest. The analyzer runs sequentially, one file at
a time, and should be scheduled overnight (cron/systemd timer) rather than run alongside
recording until performance has been measured.

Each motion event becomes a short clip cut with FFmpeg stream copy. This avoids expensive
re-encoding on the host, but clip boundaries may be approximate because cuts snap to nearby
keyframes. Clips from one camera/session are concatenated into one highlight MP4.

## NAS network links in Telegram

Telegram notifications for KEEP videos and nightly motion highlights use a path mapping
from the local filesystem mount to a browser-reachable network URL. Configure both values
under `storage`:

```json
{
  "network_root_path": "/mnt/omv/cameras",
  "network_root_url": "http://192.168.5.X/cameras"
}
```

The manager creates and uses these fixed subdirectories below `storage.network_root_path`:
- `recordings/` for normal recordings
- `highlights/` for KEEP clips and generated highlights
- `recordings/.keep-staging/` for temporary KEEP assembly files

These directories are intentionally not configurable separately. Only the common root is set in the configuration.

The local path must be the common root containing `recordings` and `highlights`; the URL
must point to the corresponding root as exposed by your OMV web server or another HTTP
file server. For example, a saved file at
`/mnt/omv/cameras/highlights/couch/keep_couch_20261217_120000.mp4` becomes
`http://192.168.5.X/cameras/highlights/couch/keep_couch_20261217_120000.mp4` in Telegram.

The URL must actually be reachable from the phone/client opening Telegram (for example
inside your LAN or over WireGuard). A bare SMB share path is not a browser URL; use an
HTTP(S) endpoint if you want a directly clickable link. If either mapping value is empty
or the file is outside the configured local root, the notification falls back to the
local filesystem path.

## Test procedure

1. Publish a retained camera configuration containing only one camera.
2. Set `live_audio_analysis: false` for that camera, `audio.enabled: false`, and `cleanup.enabled: false`.
3. Start the service in a terminal and verify that the main-stream ring buffer starts.
4. Wait at least five minutes, then publish `{"origin":"mqtt-broker","state":"keep"}` to `cameras/couch`.
5. Wait another five minutes; verify the resulting MP4 in `<network_root_path>/highlights` and its Telegram network link.
6. Test normal recording separately by publishing `{"origin":"mqtt-broker","state":"start"}` and `{"origin":"mqtt-broker","state":"stop"}` to `cameras/couch`; verify it uses the substream.
7. Add the remaining cameras to the retained configuration once the first camera is stable.
8. Test live audio separately.
9. Run the analyzer manually against the same static config.
10. Enable cleanup only after verifying notifications and paths.

## Run manually

```sh
.venv/bin/python camera_guard.py --config config.json
```

In another shell, publish commands. Run the offline analyzer manually:

```sh
.venv/bin/python analyze_highlights.py --config config.json
```

## Safety notes

- The cleanup feature is disabled by default. Keep it disabled until the file paths and
  notification links have been verified.
- The analyzer will not delete source sessions unless cleanup is enabled and the session
  was successfully notified (unless `delete_source_if_no_highlight` is explicitly enabled).
- Never place a bot token in a public repository or share `config.json` without redacting it.


## Audio-Alarm-Screenshots

Die Stream-URLs und `live_audio_analysis` kommen ausschließlich aus dem retained MQTT-
Kamerakonfigurationsobjekt `cameras/config` (siehe oben). Der Camera Manager extrahiert bei
einem Alarm ein Einzelbild direkt aus `video_main_url` und sendet es als Telegram-Foto.
Der Abruf-Timeout wird über `runtime.screenshot_timeout_seconds` (Standard: 10 Sekunden)
gesteuert.

## MQTT status and errors

All status events are published as JSON to the single topic `cameras/<camera-id>`. Every
manager message has `origin: "camera-manager"`, a `component`, a `state`, a `message` and a
timestamp. Recording errors include the FFmpeg exit code and, when available, the tail of
that session's `ffmpeg.log`. Ring-buffer and KEEP errors use the same topic and identify
their component. Audio debug values are included as an `audio` object when enabled.

## Stream troubleshooting

Test the configured stream outside the application first, using the same URL and token:

```sh
ffprobe -read_intervals %+10 -v warning -show_streams \
  "http://CAMERA-IP:8080/ch0.mp4?token=TOKEN"
```

A live `ffprobe` normally keeps reading until interrupted; `-read_intervals %+10`
collects only a short sample. For a recording test, use `-i URL -t 30 -c copy` and write
to a local test directory. A zero-byte output
usually means FFmpeg did not receive/parse usable packets before it was stopped or failed;
inspect the FFmpeg stderr log rather than relying on VLC's codec display alone.
