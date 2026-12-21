# Camera Manager

MQTT-gesteuerter Recorder für Thingino-Kameras. Jede Kamera wird **genau einmal** per RTSP geöffnet. Ein einzelner FFmpeg-Prozess erzeugt daraus gleichzeitig den RAM-HLS-Ringbuffer und einen PCM-Audiostream für die optionale Audio-Spike-Analyse.

## Architektur

```text
Kamera -- eine RTSP/ch0-Verbindung --> ein FFmpeg-Prozess
                                      |-- HLS-TS-Segmente in /dev/shm (Ringbuffer)
                                      `-- PCM-Audio über stdout --> Python-Audioanalyse

Ringbuffer-Segmente --> RECORD: während der Aufnahme auf NAS sichern --> MP4-Segmente
                    `-> KEEP: -5 min bis +5 min sichern --> ein MP4-Clip

Screenshot: separater HTTP-GET auf screenshot_url (kein zusätzlicher Videostream)
```

- `RECORD` startet keinen zusätzlichen FFmpeg-Prozess und keine weitere Kameraverbindung. Abgeschlossene Ringbuffer-Segmente werden während der Aufnahme auf das NAS kopiert und beim STOP einzeln ohne Re-Encoding in MP4-Container remuxt. Die resultierende Session enthält `segment_*.mp4` sowie `SESSION_STARTED`/`SESSION_STOPPED` und bleibt damit mit `analyze_highlights.py` kompatibel.
- `KEEP` kopiert Segmente aus dem RAM-Ringbuffer, einschließlich Vor- und Nachlauf, und fügt sie zu einem MP4 zusammen.
- Der Ringbuffer liegt ausschließlich unter `storage.ring_buffer_dir` (standardmäßig `/dev/shm/camera-ring`). `ring_list_size` und `ring_segment_seconds` begrenzen den zeitlichen Puffer. Bei 48 × ca. 15 Sekunden stehen rund 12 Minuten zur Verfügung.
- Audioanalyse liest PCM aus demselben FFmpeg-Prozess. Sie ist nach dem Start standardmäßig deaktiviert und wird je Kamera mit `start_audio`/`stop_audio` geschaltet. Auch wenn sie deaktiviert ist, wird dessen PCM-Ausgabe intern geleert, damit FFmpeg nicht an einer vollen Pipe blockiert. `audio.enabled` ist der zusätzliche globale Freigabeschalter; `audio.debug` veröffentlicht bei aktivierter Analyse Diagnosewerte.
- Screenshots werden direkt von `screenshot_url` abgerufen. Tokens werden in FFmpeg-Logs bzw. Fehlermeldungen maskiert, soweit sie als URL-Query-Parameter `token`, `access_token` oder `api_key` vorkommen.

**Hinweis zu Segmentgrenzen:** RECORD und KEEP arbeiten mit abgeschlossenen HLS-Segmenten. Start und Ende können deshalb um ungefähr eine Segmentlänge verschoben sein. Bei `ring_segment_seconds: 15` ist eine Abweichung von bis zu etwa 15 Sekunden zu erwarten. Die tatsächliche Segmentlänge hängt zusätzlich von den Keyframes der Kamera ab.

## Dateien

- `camera_manager.py` – Hauptprogramm
- `analyze_highlights.py` – Offline-Bewegungsanalyse der abgeschlossenen RECORD-Sessions
- `config.example.json` – lokale Konfiguration (MQTT, Speicher, Audio, Telegram, Analyse)
- `camera-manager.service.example` – systemd-Beispiel
- `crontab.example` – Beispiel für die regelmäßige Offline-Analyse

## Installation

### Ring Buffer

Der Camera Manager legt einen Ring Buffer für jede Kamera im RAM an, um unnötige Schreiboperationen auf der Festplatte zu vermeiden. Standardmäßig wird der Ring Buffer (siehe config.json) unter /dev/shm/camera-ring abgelegt, wobei /dev/shm unter Debian normalerweise automatisch als tmpfs (RAM-Dateisystem) eingebunden wird.
Somit ist normalerweise keine zusätzliche Konfiguration erforderlicher, zur Überprüfung:

```bash
findmnt /dev/shm
# Erwartete Ausgabe:
# TARGET   SOURCE FSTYPE
# /dev/shm tmpfs  tmpfs

df -h /dev/shm
# sollte grob 8GB returnen, Ring-Buffer braucht pro Kamera ca 400MB (abhängig natürlich von Auflösung/Bitrate, ...)
```

#### tmpfs Einrichtung

Nur notwendig, wenn der Ring-Buffer an einem anderen Ort liegen soll oder /dev/shm kein tmpfs ist.

```bash
sudo mkdir -p /mnt/camera-ring
sudo chown "$USER":"$USER" /mnt/camera-ring
id "$USER"
# UID und GID vom user merken und die 1000 im folgenden tmpfs Eintrag ersetzen

# Eintrag in /etc/fstab
tmpfs /mnt/camera-ring tmpfs defaults,size=4G,uid=1000,gid=1000,nosuid,nodev 0 0

# Anschließend in cli
sudo mount -a

# anschließend Pfad in der config.json anpassen
```

### Programm Installation/Einrichtung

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

`config.json` anpassen: insbesondere `mqtt.host`, Zugangsdaten falls benötigt, `storage.network_root_path`, `storage.network_root_url` und Telegram-Zugangsdaten. Das NAS muss vor dem Start gemountet sein und der Dienstbenutzer muss dort schreiben dürfen. Für `storage.network_root_path` ruhig die disk-by-uuid verwenden also z.B. `/srv/dev-disk-by-uuid-.../`

Danach starten:

```bash
.venv/bin/python camera_manager.py --config config.json
```

Abhängigkeit: `paho-mqtt>=1.6,<3`.

### FFmpeg Version != 7

**Achtung:** FFmpeg 7.1.6 hat einen ACC Audio Stream bug beim remuxing von RTSP streams. Bitte FFmpeg Version 6.\* oder 8.\* verwenden.

z.B.
```bash
cd /tmp

wget https://github.com/FFmpeg-Builds/FFmpeg-Builds/releases/download/autobuild-2026-12-20-12-53/ffmpeg-n8.1.4-43-gfc652537fd-linux64-gpl-8.1.tar.xz

tar -xf ffmpeg-n8.1.4-43-gfc652537fd-linux64-gpl-8.1.tar.xz

sudo mkdir -p /opt/ffmpeg-8.1

sudo cp -a ffmpeg-n8.1.4-43-gfc652537fd-linux64-gpl-8.1/. /opt/ffmpeg-8.1/
```

Und anschließend in der config.json vom camera-manager den Eintrag anpassen:

```json
"ffmpeg_path": "/opt/ffmpeg-8.1/bin/ffmpeg"
```

### systemd

`camera-manager.service.example` nach `/etc/systemd/system/camera-manager.service` kopieren und editieren.

```bash
# Folgendes einfügen, damit sicher gestellt ist, dass der camera-manager Service erst startet, sobald die Festplatte gemounted wurde
[Unit]
RequiresMountsFor=/srv/dev-disk-by-uuid-...
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now camera-manager.service
sudo journalctl -u camera-manager.service -f
```

### Offline-Bewegungsanalyse

`analyze_highlights.py` verarbeitet abgeschlossene Sessions mit `SESSION_STOPPED` und erzeugt Highlights aus Bewegungsereignissen und Audio-Spikes. Audio-Spikes erzeugen dabei eigene Clip-Intervalle mit denselben Vor-/Nachlaufzeiten wie Bewegungsereignisse; zeitlich nahe Ereignisse werden zu einem gemeinsamen Clip zusammengeführt. Vor jedem Highlight-Clip wird standardmäßig eine 5 Sekunden lange schwarze Titelkarte mit dessen Position im Originalvideo (z. B. „Video-Laufzeit 1:15“) eingeblendet. Die Dauer lässt sich über `highlight_video.intro_card_seconds` ändern; mit `0` wird die Titelkarte deaktiviert. Die Einstellungen für die Highlight-Erstellung liegen unter `highlight_video`; die Einstellungen unter `cleanup` bleiben separat. Beispiel-Cron siehe `crontab.example`. Die Analyse greift nicht auf Kamerastreams zu.

```bash
.venv/bin/python analyze_highlights.py --config config.json
```

## MQTT-Kamerakonfiguration – Version 2

Kamerakonfiguration als retained MQTT-Nachricht auf `cameras/config` (oder dem in `mqtt.camera_config_topic` eingestellten Topic) publizieren. Beispiel:

```json
{
  "origin": "mqtt-broker",
  "type": "camera-config",
  "version": 2,
  "cameras": [
    {
      "id": "couch",
      "video_url": "rtsp://USER:PASSWORD@192.168.5.130/ch0",
      "screenshot_url": "http://192.168.5.130/x/ch0.jpg?token=TOKEN"
    }
  ]
}
```

- `video_url`: Pflichtfeld, ausschließlich RTSP. Für das vorgesehene Setup `ch0` (1920×1080).
- `screenshot_url`: optionaler HTTP(S)-JPEG-Endpunkt, z. B. Thingino `/x/ch0.jpg?token=...`.
- Die Live-Audioanalyse wird nicht mehr über die Kamerakonfiguration gesteuert, sondern je Kamera per MQTT `start_audio`/`stop_audio`.
- Eine Kamera, die im vollständigen Snapshot fehlt, wird entfernt. Konfigurationsänderungen an einer gerade aufzeichnenden oder KEEP-erfassenden Kamera werden bis zum Ende dieser Aktion zurückgestellt.
- Die bisherige Version 1 mit `video_main_url`/`video_sub_url` wird bewusst nicht mehr akzeptiert.

## MQTT-Befehle und Status

Befehle gehen an `cameras/<camera-id>` (Prefix konfigurierbar), beispielsweise:

```json
{"state":"start_rec","origin":"mqtt-broker"}
{"state":"stop_rec","origin":"mqtt-broker"}
{"state":"start_audio","origin":"mqtt-broker"}
{"state":"stop_audio","origin":"mqtt-broker"}
{"state":"keep","origin":"mqtt-broker"}
{"state":"status","origin":"mqtt-broker"}
```

Statusmeldungen haben `origin: camera-manager` und enthalten `component`, `state`, `message`, `error` und `timestamp`. Bei `status` publiziert der Manager getrennte Antworten für `camera`, `recording` und `audio`. Die Recording-States sind `recording`, `idle` und `error` (kein separater `starting`-State); Audio verwendet `analyzing`, `idle` und `error`. Der Manager ignoriert eigene Nachrichten. Fehler und der Zustand `buffering` werden retained publiziert. Befehle werden außerhalb des MQTT-Empfangsthreads abgearbeitet; doppelte Zustellungen werden zusätzlich kurzzeitig dedupliziert.

## Speicher- und Betriebsparameter

Wichtige Werte in `config.json`:

| Parameter | Bedeutung | Standard |
|---|---|---:|
| `storage.ring_buffer_dir` | RAM-Verzeichnis | `/dev/shm/camera-ring` |
| `storage.ring_segment_seconds` | HLS-Segmentziel | 15 s |
| `storage.ring_list_size` | Playlist-Länge | 48 |
| `storage.ring_delete_threshold` | zusätzliche HLS-Segmente vor Löschung | 4 |
| `storage.keep_pre_seconds` | KEEP-Vorlauf | 300 s |
| `storage.keep_post_seconds` | KEEP-Nachlauf | 300 s |
| `audio.enabled` | globale Freigabe der Audio-Spike-Analyse | `true` |
| `audio.debug` | zusätzliche RMS-/Baseline-/Schwellwert-Telemetrie auf `cameras/<id>/audio/debug` | `false` |

Die RAM-Belegung hängt vor allem von der tatsächlichen Bitrate des 1080p-Kamerastreams und der Anzahl der Ringbuffer-Segmente ab. Bei drei Kameras bitte `/dev/shm` während des Belastungstests beobachten.

## Fehlerdiagnose

- Pro Kamera existiert genau ein FFmpeg-Prozess. `ps` sollte nicht je Funktion einen weiteren RTSP-FFmpeg-Prozess zeigen.
- FFmpeg-Diagnoseprotokolle liegen unter `<ring_buffer_dir>/<camera-id>/ffmpeg_*.log`.
- Bei Stream-Abbruch startet der Manager den gemeinsamen Stream mit exponentiellem Backoff neu. Während einer Unterbrechung entstehen erwartungsgemäß Lücken in Ringbuffer und Aufzeichnung.
- `df -h /dev/shm` kontrolliert den RAM-Dateisystemverbrauch.
- Zugangsdaten und Token nicht in öffentlich geteilten Logs oder Git-Commits veröffentlichen.
