# Camera Manager (RTSP ring buffer prototype)

Python 3 prototype to manage up to three Thingino RTSP camera streams on a Debian/Linux host,
controlled via MQTT. It deliberately does **not** call Thingino recording commands or
change camera configuration.

## Components

- `camera_guard.py`: permanent main-stream HLS ring buffers, MQTT KEEP capture,
  substream recording, and optional live audio spike monitoring.
- `analyze_highlights.py`: offline motion analysis, event clip assembly, Telegram link
  notification, SQLite job state and optional retention cleanup.
- `config.example.json`: all stream URLs, storage locations, MQTT, Telegram, thresholds
  and retention values.

This is an initial prototype, not yet a production-hardened surveillance service. Start
with one camera and a local test directory before enabling all cameras or automatic cleanup.

## Important: stream URL and audio

Each camera has two stream URLs: `video_main_url` is the main stream (normally Thingino
`ch0`, 1920×1080). It is used by the always-on RAM ring buffer and for high-resolution
alert screenshots. `video_sub_url` is the lower-resolution substream (normally `ch1`,
for example 768×432). It is used for the normal recording while the dogs are home alone
and for live audio spike analysis. If omitted, those functions fall back to
`video_main_url`. Replace the examples with the exact RTSP URLs that VLC successfully
opens. RTSP inputs use TCP and increased stream-probe limits. The supervisor retries
when FFmpeg exits; a completely stalled process that never exits may require additional
watchdog handling. Credentials containing reserved URL characters must be URL-encoded
(for example `@` as `%40`, `#` as `%23`, and `:` as `%3A`).

There is no separate screenshot URL: alert screenshots are captured as a single JPEG
frame from `video_main_url` by FFmpeg. This deliberately keeps screenshots at 1080p;
the occasional extra main-stream connection for a screenshot is acceptable.

The audio detector opens a **second connection** to each camera when enabled. Since the
camera streams have been fragile, set `cameras[].live_audio_analysis` to `false` at first.
Verify recording stability before testing live audio. Set `audio.enabled` to `true` only
when ready.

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

## MQTT topics

For camera ID `couch`:

- Normal recording command: `cameras/couch/rec/cmd`
- Normal recording state: `cameras/couch/rec/state`
- KEEP command: `cameras/couch/keep/cmd`
- KEEP state: `cameras/couch/keep/state`

Payloads for `rec/cmd` (case-insensitive): `START`, `STOP`, `STATUS`. These control the
substream recording used while the dogs are home alone. `START` starts a stream-copy
FFmpeg segment recording; `STOP` finalizes the current MP4 segment; `STATUS` republishes
the current state.

Publish `KEEP` (or `SAVE`) to `keep/cmd` to preserve the preceding and following time
window from the main-stream ring buffer. The default is 300 seconds before and 300 seconds
after the button press. A second KEEP press during an active capture extends the existing
capture rather than creating a duplicate overlapping clip. The result is written to
`storage.highlights_dir/<camera-id>/keep_<camera>_<timestamp>.mp4`.

This MQTT API is handled by the manager, not by Thingino. Avoid reusing the same command
topic for the old Thingino subscriber if you later enable that subscriber; only one
component should own a topic's behavior.

## Main-stream ring buffer and KEEP

A separate FFmpeg process per camera continuously reads `video_main_url` and writes short
MPEG-TS HLS segments into `storage.ring_buffer_dir` (default `/dev/shm/camera-ring`). On
Linux, `/dev/shm` is a tmpfs, so the rolling buffer is held in RAM and does not cause
continuous NAS disk writes. The default is 15-second segments, 48 playlist entries
(about 12 minutes), plus a small HLS deletion reserve. This gives room for the default
five-minute pre-roll and five-minute post-roll.

When KEEP is pressed, completed segments overlapping the requested time window are
copied to `storage.keep_staging_dir` on persistent storage so HLS can safely recycle its
RAM segments. After the post-roll is complete, FFmpeg concatenates/remuxes those segments
into one MP4 without re-encoding. A camera outage can shorten the captured window; the
KEEP state topic reports success or an error. If the manager is stopped during a KEEP
capture, that capture is cancelled.

The ring buffer is started automatically for every enabled camera and supervised
independently of the dogs-home-alone recording state. It reconnects when its FFmpeg
process exits. The RAM directory is disposable: a manager restart clears old ring files
and starts filling a fresh buffer. Allow at least five minutes after startup before
expecting a full pre-roll.

Default configuration values:

- `ring_buffer_dir`: `/dev/shm/camera-ring`
- `ring_segment_seconds`: `15`
- `ring_list_size`: `48`
- `ring_delete_threshold`: `4`
- `keep_pre_seconds`: `300`
- `keep_post_seconds`: `300`

For a hard 3 GB limit, mount a dedicated tmpfs at the configured directory. Add this
line to `/etc/fstab` (create the mountpoint first):

```sh
sudo mkdir -p /dev/shm/camera-ring
# Add to /etc/fstab:
# tmpfs /dev/shm/camera-ring tmpfs rw,nosuid,nodev,noatime,size=3G,mode=1777 0 0
sudo mount /dev/shm/camera-ring
 df -h /dev/shm/camera-ring
```

At 8 Mbit/s per camera, three cameras and roughly 13 minutes of HLS retention require
about 2.34 GB of RAM in the worst-case estimate. Actual use follows the real camera
bitrates and segment durations. The dedicated 3 GB tmpfs provides a hard upper bound;
check its free space before enabling all cameras. The 16 GB Lenovo host has ample RAM
headroom under the current estimate.

## Normal recording

Normal recordings are written under:

`recordings_dir/<camera-id>/<session-id>/segment_000000.mp4`

They use `video_sub_url` (unless it is absent) and run only when ioBroker sends START,
for example when the calendar state `dogs home alone` becomes active. STOP terminates
FFmpeg gracefully and finalizes the current MP4 segment. The offline analyzer only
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

A detected spike sends a Telegram text message if Telegram is configured.

## Offline motion analysis

The analyzer uses OpenCV MOG2 on low-resolution grayscale frames decoded by FFmpeg at a
low frame rate. This is conventional computer vision, not AI/ML. The default is 1 fps at
320 px width to keep CPU load modest. The analyzer runs sequentially, one file at
a time, and should be scheduled overnight (cron/systemd timer) rather than run alongside
recording until performance has been measured.

Each motion event becomes a short clip cut with FFmpeg stream copy. This avoids expensive
re-encoding on the host, but clip boundaries may be approximate because cuts snap to nearby
keyframes. Clips from one camera/session are concatenated into one highlight MP4.

## NAS link in Telegram

`storage.highlights_dir` is a **filesystem path mounted on the host**. Telegram cannot turn a
filesystem path into a remotely clickable link. Set `telegram.link_base_url` to a browser-
reachable URL that maps to the highlights directory (for example a private OMV web/share
URL accessible over your WireGuard network), or leave it blank while testing. If blank, the
notification includes the local path and clearly labels it as a local path, not a link.

Do not expose the NAS publicly just to make links work. Use an authenticated private URL
or VPN-reachable endpoint.

## Test procedure

1. Use one camera, `enabled: true`; disable the other two.
2. Set `live_audio_analysis: false`, `audio.enabled: false`, and `cleanup.enabled: false`.
3. Start the service in a terminal and verify that the main-stream ring buffer starts.
4. Wait at least five minutes, then publish `KEEP` to `cameras/couch/keep/cmd`.
5. Wait another five minutes; verify the resulting MP4 in `highlights_dir`.
6. Test normal recording separately by sending `START` and `STOP` to `cameras/couch/rec/cmd`; verify it uses the substream.
7. Only then enable the other cameras.
8. Test live audio separately.
9. Run the analyzer manually against the same config.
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

Für jede Kamera werden zwei Videostreams konfiguriert:

```json
{
  "id": "couch",
  "video_main_url": "rtsp://USER:PASS@CAMERA-IP:554/ch0",
  "video_sub_url": "rtsp://USER:PASS@CAMERA-IP:554/ch1",
  "enabled": true,
  "live_audio_analysis": true
}
```

`video_main_url` ist der Hauptstream (1080p) für den permanenten RAM-Ringbuffer und
hochaufgelöste Telegram-Screenshots. `video_sub_url` ist der kleinere Nebenstream
(z. B. 768×432) für die normale Aufnahme während `dogs home alone` und die
Live-Audioanalyse. Falls er fehlt, verwenden diese Funktionen den Hauptstream.
Ein separates `screenshot_url` ist nicht mehr erforderlich: Das Programm extrahiert
bei einem Alarm ein Einzelbild direkt aus `video_main_url` und sendet es als Telegram-Foto.
Der Abruf-Timeout wird über `runtime.screenshot_timeout_seconds` (Standard: 10 Sekunden)
gesteuert.

## MQTT-Fehlerstatus beim Recording

Der Retained-State auf `cameras/<camera-id>/rec/state` enthält weiterhin
`state` und `message`. Zusätzlich enthält er nun `error`: Bei `state: "error"`
steht dort dieselbe Fehlerbeschreibung, andernfalls ist der Wert `null`.

Beispiel:

```json
{
  "camera": "couch",
  "state": "error",
  "message": "FFmpeg exited unexpectedly (exit code 1). FFmpeg: ...",
  "error": "FFmpeg exited unexpectedly (exit code 1). FFmpeg: ...",
  "timestamp": "2026-11-07T19:00:00+00:00"
}
```

Fehler werden unter anderem gemeldet, wenn das Aufnahmeverzeichnis nicht angelegt
werden kann, FFmpeg nicht gestartet werden kann, FFmpeg bereits während des
Starts beendet wird oder ein laufender FFmpeg-Prozess unerwartet abstürzt.
Die letzten FFmpeg-Meldungen werden außerdem in `ffmpeg.log` im jeweiligen
Session-Verzeichnis gespeichert und bei Prozessfehlern nach Möglichkeit in den
MQTT-Fehlertext übernommen. Ein FFmpeg-Prozess, der zwar weiterläuft, aber keine
Daten mehr liefert, kann damit noch nicht in jedem Fall als Fehler erkannt werden.


## RTSP troubleshooting

Test RTSP outside the application first, using the same URL and credentials:

```sh
ffprobe -rtsp_transport tcp -analyzeduration 10M -probesize 20M \
  -read_intervals %+10 -v warning -show_streams \
  "rtsp://USER:PASS@CAMERA-IP:554/ch0"
```

A live `ffprobe` normally keeps reading until interrupted; `-read_intervals %+10`
collects only a short sample. For a recording test, add the same input options before
`-i`, then use `-t 30 -c copy` and write to a local test directory. A zero-byte output
usually means FFmpeg did not receive/parse usable packets before it was stopped or failed;
inspect the FFmpeg stderr log rather than relying on VLC's codec display alone.
