# lms-reolink-bridge

Play music from **Lyrion Music Server (LMS)** on your **Reolink cameras**: each
camera shows up in Lyrion as a normal Squeezebox player, and the audio reaches
the camera speaker through **go2rtc** talkback.

```
Lyrion (LMS) <--slimproto :3483--> lms-reolink-bridge <--HTTP WAV 24 kHz--> go2rtc <--RTSP talkback PCMU 8 kHz--> Reolink camera
```

## Highlights

- Cameras appear as players in Lyrion: play, pause, resume, volume (including
  Lyrion pause fades and mute), multi-track playlists
- **Hot channel**: a permanent silent stream per camera, so playback starts in
  ~0.2 s instead of the 8-12 s of a per-play talkback setup
- **Software volume** applied directly on PCM samples (instant, no restarts)
- Correct SlimProto state machine: end-of-track is reported (`STMd`), so
  playlists advance to the next song and the player stops at the end
- **Backpressure pacing**: the live channel dictates the real-time pace, so no
  audio is ever discarded, even if the source delivers faster than real time
- **Announcements mixed into the bridge** (`POST /announce`): the music is
  held, the announcement plays on the same channel and the music resumes where
  it was. The go2rtc producer never changes, so the talkback to the camera is
  never torn down (v2.3 and earlier: each announcement through the go2rtc API
  switched the producer twice and the talkback came back late, choppy or never)
- **Honest keeper**: an open connection is not enough. The keeper reads the
  go2rtc API and checks that the sender toward the camera (the RTSP backchannel
  of the camera source) is attached to the live producer. It re-opens the
  channel only when no sender exists, after `TALKBACK_PATIENCE` checks and at
  most every `TALKBACK_REOPEN_EVERY`; with a sender attached to a stopped track
  it only warns, because re-opening cannot repair it (see Limitations). It
  recovers after go2rtc/camera restarts (poll 2 s, retry 5 s), never interrupts
  a third-party announcement in progress, and drops stalled consumers automatically
- Single Python file, standard library only (plus ffmpeg in the image)

## Requirements

- Lyrion Music Server 9.x (slimproto port 3483 reachable from the bridge)
- go2rtc 1.9.x with your Reolink streams configured (the camera must support
  two-way audio / PCMU talkback)
- Docker (recommended) or Python 3.12+ with ffmpeg on PATH

## Quick start

```yaml
# compose.yaml
services:
  lms-cam-bridge:
    build: .
    container_name: lms-cam-bridge
    restart: unless-stopped
    network_mode: host        # go2rtc must reach the bridge HTTP ports
    environment:
      LMS_HOST: "192.168.0.10"
      LMS_PORT: "3483"
      GO2RTC_BASE: "http://192.168.0.10:1984"
      PLAYERS: "CAM01:CAM01:02:00:00:0d:01:01:8101,CAM02:CAM02:02:00:00:0d:02:02:8102,CAM03:CAM03:02:00:00:0d:03:03:8103"
      DEFAULT_VOLUME: "0.3"
```

```bash
docker compose up -d --build   # after any change: rebuild (COPY happens at build time)
docker logs -f lms-cam-bridge
```

Then open Lyrion: the players appear (rename them as you like from the Lyrion
UI). Play something and set the volume from Lyrion: the slider works, with the
same perceptual curve as a real player.

### Inside a Docker network (Frigate)

When go2rtc runs inside the Frigate container, put the bridge on the same
Docker network and talk to it by container name: no port needs to be published
on the host, and the bridge ports are not reachable from the LAN. `GET /status`
and `POST /announce` are then reachable only from the host (container IP) and
from the other containers of that network.

```yaml
# compose.yaml (production example)
services:
  lms-cam-bridge:
    build: .
    container_name: lms-cam-bridge
    restart: unless-stopped
    networks:
      - proxy
    environment:
      LMS_HOST: "192.168.0.10"       # Lyrion in host network: still the host IP
      GO2RTC_BASE: "http://frigate:1984"
      PLAYERS: "CAM01:CAM01:02:00:00:0d:01:01:8101,CAM02:CAM02:02:00:00:0d:02:02:8102,CAM03:CAM03:02:00:00:0d:03:03:8103"
      DEFAULT_VOLUME: "0.3"

networks:
  proxy:
    external: true
```

After a **bridge** restart, restart go2rtc (`docker restart frigate`): see
Limitations.

## Configuration

| Variable | Default | Description |
|---|---|---|
| `LMS_HOST` | localhost | Lyrion host |
| `LMS_PORT` | 3483 | slimproto port |
| `GO2RTC_BASE` | http://localhost:1984 | go2rtc API base URL (with `network_mode: host` and go2rtc inside Frigate, `http://127.0.0.1:1984` needs no published port) |
| `PLAYERS` | required | comma list of `NAME:GO2RTC_STREAM:MAC:HTTP_PORT`; the MAC must be unique per player |
| `DEFAULT_VOLUME` | 0.4 | volume (0-1) before the first volume command from Lyrion |
| `LOG_LEVEL` | INFO | logging level |
| `API_PORT` | 8190 | announce API port (`0` disables it) |
| `API_BIND` | 0.0.0.0 | announce API bind address |
| `ANNOUNCE_VOLUME` | 1.0 | announcement gain (0-1.5), independent from the Lyrion volume; per-request `volume=` overrides it |
| `ANNOUNCE_MAX_SEC` | 120 | announcements longer than this are cut |
| `TALKBACK_CHECK` | 5 | seconds between checks of a connected channel (`0` disables the check) |
| `TALKBACK_PATIENCE` | 12 | checks without any sender toward the camera before re-opening the channel (12 x 5 s: after a go2rtc restart the backchannel attaches in 15-20 s) |
| `TALKBACK_REOPEN_EVERY` | 300 | minimum seconds between two forced re-opens |

## Announcements / TTS

Send the announcement to the bridge, not to go2rtc:

```bash
# by URL (WAV, MP3, OGG, ... anything ffmpeg can decode)
curl -X POST "http://<bridge>:8190/announce?cams=CAM01,CAM03&url=https://example/chime.wav"

# or with the audio in the request body
curl -X POST -H 'Content-Type: audio/wav' --data-binary @annuncio.wav \
     "http://<bridge>:8190/announce?cams=CAM03&volume=0.8"
```

`cams` accepts player names or go2rtc stream names (case-insensitive). The
bridge downloads/decodes the audio to 24 kHz mono and queues it per camera
(up to 8, entries older than 30 s are dropped). While it plays, the music is
held and the elapsed time reported to Lyrion does not advance; then the music
resumes from the same position. `GET /status` returns, per player, the live
connections, the announcement state and what go2rtc really sees.

Do not inject announcements through `go2rtc /api/ffmpeg` on a bridge camera:
it works (the keeper waits for the announcement to end and then re-opens the
channel), but every switch of producer tears down and re-opens the talkback to
the camera (1-2 s, sometimes it does not come back).

## Limitations

- Reolink talkback audio is 8 kHz mu-law: telephone quality. Fine for
  background music and announcements, not hi-fi
- The camera audio channel is held open permanently (that is what makes the
  start instant); a per-play mode is possible but adds 8-12 s of latency
- Run only one bridge instance against the same Lyrion (player MACs must be
  unique)
- **Reolink + go2rtc 1.9.x: the camera accepts the SETUP of the backchannel once
  per session of its source.** Re-injecting the live channel while the sender is
  already attached logs `can't add track: wrong response on SETUP` and leaves
  the sender on the stopped track (silence). Consequences: after a **bridge**
  restart the audio stays mute until go2rtc is restarted (`docker restart
  frigate`), and never re-inject the channel by hand while it is working.
  The bridge logs `talkback agganciato a una traccia ferma` in that state
- Do not call `DELETE /api/streams?src=...` on Frigate: it removes the stream
  from the go2rtc memory and Frigate loses the camera until go2rtc restarts

## Tests

Fully offline, loopback only: no real Lyrion, go2rtc or cameras involved.

```bash
python3 -m unittest discover -s tests -v
```

The suite (33 tests) covers volume parsing (Lyrion sends 16.16 fixed-point
gains), the volume applied on the live channel, default volume, end-of-track
events, failed sources, server stop, pause/resume, two-track playlists, pacing
of over-producing sources, odd-length PCM chunks, keeper resilience, the
announcement-aware recovery, the stalled/zombie consumer protection, the
parsing of the real go2rtc 1.9.x `/api/streams` format, the forced re-open
when no sender reaches the camera, the patience while the backchannel attaches,
the no-reopen rule on a stale binding, and the announce API
(body and URL, volume, status, errors) with the mix into the live channel.

## License

MIT