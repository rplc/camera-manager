# Pi Camera Monitor (initial prototype)

Python 3 prototype to record up to three Thingino camera streams on a Raspberry Pi 3 B+,
controlled via MQTT. It deliberately does **not** call Thingino recording commands or
change camera configuration.

## Components

- `camera_guard.py`: MQTT control API, FFmpeg stream-copy recording, optional live audio
  spike monitoring.
- `analyze_highlights.py`: offline motion analysis, event clip assembly, Telegram link
  notification, SQLite job state and optional retention cleanup.
- `config.example.json`: all stream URLs, storage locations, MQTT, Telegram, thresholds
  and retention values.

This is an initial prototype, not yet a production-hardened surveillance service. Start
with one camera and a local test directory before enabling all cameras or automatic cleanup.

## Important: stream URL and audio

The configured `input_url` is only an example. Replace it with the exact URL that VLC
successfully opens. Thingino URLs vary by build/configuration. If your working stream is
HTTP fragmented MP4 rather than RTSP, put that exact URL here. FFmpeg can usually read
both, but the input format and reconnect behavior differ.

The audio detector opens a **second connection** to each camera when enabled. Since the
camera streams have been fragile, set `cameras[].live_audio_analysis` to `false` at first.
Verify recording stability before testing live audio. Set `audio.enabled` to `true` only
when ready.

## Install on Raspberry Pi OS

Install system packages first:

```sh
sudo apt update
sudo apt install -y ffmpeg python3-venv python3-pip python3-opencv python3-numpy
sudo mkdir -p /opt/pi-camera-monitor /var/lib/pi-camera-monitor
sudo chown -R "$USER":"$USER" /opt/pi-camera-monitor /var/lib/pi-camera-monitor
```

Copy these files into `/opt/pi-camera-monitor`. On Debian/Raspberry Pi OS, prefer the
distribution packages for OpenCV and NumPy. Install MQTT library in a venv that can see
system packages:

```sh
cd /opt/pi-camera-monitor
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

- Command: `cameras/couch/rec/cmd`
- State: `cameras/couch/rec/state`

Payloads accepted by `camera_guard.py` (case-insensitive): `START`, `STOP`, `STATUS`.
`START` starts a stream-copy FFmpeg segment recording. `STOP` terminates FFmpeg gracefully
and waits for the current MP4 segment to be finalized. `STATUS` republishes current state.
The state payload is JSON and includes the camera ID, state, timestamp, and message.

This MQTT API is handled by the Pi, not by Thingino. It does not depend on the camera's
MQTT dispatcher. Avoid reusing the same command topic for the old Thingino subscriber if
you later enable that subscriber; only one component should own a topic's behavior.

## Recording

Recordings are written under:

`recordings_dir/<camera-id>/<session-id>/segment_000000.mp4`

The session directory gets a `SESSION_STOPPED` marker after a clean stop. The offline analyzer
only processes sessions with that marker, so it won't analyze a segment that is still being
written. If the Pi loses power, an unfinished session may lack this marker and needs manual
review before adding the marker.

The recorder uses FFmpeg's segment muxer and `-c copy`; it does not decode/re-encode video.
Segment size depends on the camera bitrate and `segment_seconds`.

## Live audio spikes

The live audio monitor is an optional separate FFmpeg connection. It samples mono PCM at
8 kHz and compares one-second RMS loudness against an adaptive baseline. It is **not a bark
classifier**: music, sudden TV sounds, impacts and barking can all trigger it. Tune
`minimum_rms` (minimum dbm for alarm), `spike_multiplier` (loudness must reach x time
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
320 px width to keep the Pi 3 B+ load modest. The analyzer runs sequentially, one file at
a time, and should be scheduled overnight (cron/systemd timer) rather than run alongside
recording until performance has been measured.

Each motion event becomes a short clip cut with FFmpeg stream copy. This avoids expensive
re-encoding on the Pi, but clip boundaries may be approximate because cuts snap to nearby
keyframes. Clips from one camera/session are concatenated into one highlight MP4.

## NAS link in Telegram

`storage.highlights_dir` is a **filesystem path mounted on the Pi**. Telegram cannot turn a
filesystem path into a remotely clickable link. Set `telegram.link_base_url` to a browser-
reachable URL that maps to the highlights directory (for example a private OMV web/share
URL accessible over your WireGuard network), or leave it blank while testing. If blank, the
notification includes the local path and clearly labels it as a local path, not a link.

Do not expose the NAS publicly just to make links work. Use an authenticated private URL
or VPN-reachable endpoint.

## Test procedure

1. Use one camera, `enabled: true`; disable the other two.
2. Set `live_audio_analysis: false`, `audio.enabled: false`, and `cleanup.enabled: false`.
3. Test MQTT from a client:
   `mosquitto_pub -h 192.168.5.212 -t cameras/couch/rec/cmd -m STATUS`
4. Start the service in a terminal and observe logs.
5. Send `START`, record 1–2 minutes, then send `STOP`.
6. Confirm the MP4 plays and audio is present.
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
