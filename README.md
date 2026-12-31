# playout

The playout server for the [A Dana Life](https://twitch.tv/ADanaLife_) dashcam
slow-TV stream: it loops a directory of dashcam clips and publishes them as
**one continuous, gapless RTSP stream** that OBS composites and restreams.

It replaces the libvlc-based `vlc-server` in
[tripbot](https://github.com/adanalife/tripbot). libvlc's stream output
terminates the RTP stream at every clip boundary, forcing the consumer to
reconnect per clip (a 1.5–3.5s visible seam); splicing clips *without*
re-encoding corrupts the decoder instead (inter-frames referencing content
from the previous clip). This server removes both failure modes structurally:

- clips are **decoded**, normalized, and fed through **one long-lived
  encoder** — inputs swap in front of it, so the output is a single unbroken
  H.264 stream with no per-clip EOF and no stale-reference corruption.
- `ENCODER=passthrough` skips decode and encode entirely: the airing corpus is
  transcoded to one uniform spec (identical params, IDR-leading closed GOPs),
  which is what makes splicing the compressed streams safe, and `h264parse`
  re-sends SPS/PPS at every IDR so each splice and every late joiner resyncs.
  Stage and prod both run this — x264 can't hold 1080p60 realtime on the minipc.

## Architecture

Rust on [gstreamer-rs](https://gitlab.freedesktop.org/gstreamer/gstreamer-rs).

```text
playlist manager (active clip + prerolled next)
  → uridecodebin3 per clip (gapless input swaps)
  → concat (rewrites segments so running time never resets across boundaries)
  → decode path only: videoconvert ! videoscale ! videorate ! capsfilter
                      (1920×1080 @ 60fps)
  → tee
      ├─ encode:   [x264enc / vah264enc →] h264parse → rtspclientsink → MediaMTX
      ├─ map-only: fakesink, when the MediaMTX relay is parked — the pipeline
      │            keeps playing so the console map still advances
      └─ window:   queue → autovideosink (optional local preview)
```

[MediaMTX](https://github.com/bluenviron/mediamtx) sits between playout and
its consumers so the OBS-facing RTSP endpoint survives playout restarts, and
off-cluster viewers get TCP transport.

## Control plane

- **NATS commands** on `tripbot.<env>.playout.<verb>.<platform>`
  (fire-and-forget): `play.random`, `play.file`, `play.at`, `skip`, `back`,
  `seek`, `playlist.mode`. The platform leaf keeps instances isolated — a Twitch-triggered skip
  can't advance the YouTube stream. tripbot's `playout-client` is the publisher.
- **Corpora**: each clip belongs to the corpus named by its top-level subdir
  of `VIDEO_DIR` — `s2/`, `s2fast/`, anything else `s1`. The ambient rotation
  (cold boot, natural boundaries, `play.random`, `skip`/`back`) draws only from
  the **mode**, a set of corpora: `CORPORA` (comma-separated, default `s1`) at
  boot, replaced live by `playlist.mode` (`{"corpora": ["s1", "s2"]}`).
  `play.random {"corpus": "s2"}` sneaks into a corpus outside the mode, rides
  that block to its end, then returns to the mode. `play.file`/`play.at` reach
  any clip.
- **Resume**: the active clip + position are republished every 5s to the
  `TRIPBOT_PLAYOUT_LASTPLAYED` JetStream last-value cache, which a restarting
  instance reads to pick up where it left off. NATS being down degrades to
  looping the corpus uncommanded, never to no stream.
- **HTTP** on `:8080`: `/health/live`, `/health/ready` (ready = pipeline
  PLAYING), `/version`, `/playout/current` (bare basename of the active clip),
  `/debug/pipeline` (live topology as Graphviz).
- **Metrics**: OTLP push to the in-cluster Alloy receiver (which fans out to
  VictoriaMetrics and Grafana Cloud), gated on
  `OTEL_EXPORTER_OTLP_ENDPOINT` so local runs export nothing.
- **Watchdog**: an RTSP DESCRIBE probe every 30s, since `rtspclientsink` in
  RECORD mode reports PLAYING without proving data flow. Three consecutive
  failures exit non-zero for a k8s restart.
  A second probe on the same cadence reads the output-frame count, and three
  in a row with no new frame exit the same way — the wedge that holds both
  PLAYING and the RTSP session.

## Compositor

A second binary, `compositor`, does the job downstream of playout: it mixes
the dashcam relay, the full-screen HUD page and the background-audio bed into
one program, encodes it once, and pushes it to a platform's RTMP ingest.

```text
black base ─┐
dashcam  (rtspsrc → decode) ─┼→ video mixer → tee ─┬─ clock-paced fakesink
HUD page (wpevideosrc)      ─┘                     ├─ 1 fps JPEG preview
silence ─┐                                              └─ output ┐
bed (decode → dynamics → fader → level) ─┴→ audiomixer → tee ─────┴→ H.264 + AAC → flvmux → rtmp2sink
```

The mixers are fed by permanent test sources and drained by permanent
fakesinks, so the core keeps time with no input and no output. The dashcam,
the HUD, the bed and the stream output are each a bin attached to that core: a
source that errors, ends or is repointed is rebuilt on its own (every 2s until
it holds), and the output starts, stops and reconnects without the picture
stopping. If the video mixer itself produces no frame for 90–120s, the process exits for a restart (the frame watchdog playout runs, over the mixer's frame count).

It is controlled over the **obs-websocket v5 protocol** (JSON and MessagePack
encodings, password auth), so a client that drives OBS drives it unchanged.
It serves the slice the fleet uses and answers anything else with
obs-websocket's "unknown request type":

| Requests | |
| --- | --- |
| `GetStreamStatus` `StartStream` `StopStream` `SetStreamServiceSettings` | the stream output; `StreamStateChanged` events |
| `GetStats` | frame rate, rendered and skipped frames, CPU and memory |
| `GetInputList` `GetInputSettings` `SetInputSettings` | two inputs: `HUD` (a `url`) and `Background Audio` (`input`, `is_local_file`, `local_file`, `looping`) |
| `GetMediaInputStatus` | the bed's state; `MediaInputPlaybackEnded` and `InputVolumeMeters` events |
| `GetCurrentProgramScene` `GetSourceScreenshot` | a JPEG preview of the program |
| `GetVersion` | |

Configuration is environment variables:

| Variable | Default | |
| --- | --- | --- |
| `WIDTH` `HEIGHT` `FPS` | `1920` `1080` `60` | the program canvas |
| `VERTICAL` | `false` | `true` turns the scene a quarter turn clockwise for a portrait platform: the program goes out `HEIGHT` wide and `WIDTH` tall |
| `VIDEO_KBPS` `AUDIO_KBPS` | `6000` `160` | |
| `DASHCAM_RTSP_URL` | unset | the playout relay; unset leaves the base black |
| `HUD_URL` | unset | the HUD page; needs the `wpevideosrc` element (Linux only) |
| `BED_FILE` / `BED_URL` | unset (the image sets `BED_FILE` to the idle car hum) | the bed at boot: a looping local file, or a network stream |
| `BED_VOLUME` | `0.2` | the bed's fader; a 2:1 compressor at -18 dB and a -3 dB limiter run ahead of it, as in the obs scene |
| `STREAM_SERVER` `STREAM_KEY` | unset | the ingest, e.g. `rtmp://host/app` plus a key |
| `STREAM_AUTOSTART` | `true` | start the stream at boot when a server and key are set |
| `WEBSOCKET_PASSWORD` | unset | unset turns authentication off |
| `WEBSOCKET_PORT` `HTTP_PORT` | `4455` `8080` | the control socket; `/health/ready` and `/version` |
| `COMPOSITOR_MIXER` `COMPOSITOR_DECODE` `COMPOSITOR_ENCODE` | software elements | launch fragments for the three stages a GPU deployment replaces; a mixer whose name starts `va` (`vacompositor`) keeps frames in GPU memory through to the encoder, so pair it with `vah264dec` and a VA encoder |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | pushes the `compositor_*` metrics there (frames mixed, buffers and failures per input, output failures), labeled with the platform and environment below; unset exports nothing |
| `SENTRY_DSN` `DEPLOYMENT_ENVIRONMENT` `STREAM_PLATFORM` | unset `development` `unknown` | errors and panics go to Sentry when the environment is `prod-1`, tagged with the platform |

`docker build --target compositor .` builds its image; the default target is
still playout. The image carries the car-hum drone at
`/opt/tripbot/assets/carhum/`, rendered at build time by the obs repo's
`carhum/render-variants.sh` (pinned to an obs release in the `carhum` stage),
under the file names tripbot's bed and audio watchdog send.

`dev-image.yml` publishes that target as `ghcr.io/adanalife/compositor:main`
and `release.yml` as `ghcr.io/adanalife/compositor:<version>` at each tag,
which `cdk8s/versions.yaml` pins prod to; `cdk8s/compositor_app.py` deploys it as `compositor-<platform>` for the
platforms an env lists in `compositor_platforms`, parked at zero replicas
beside the platform's OBS. The Service answers on OBS's WebSocket port, so a
client moves over by pointing its OBS address at `compositor-<platform>`.

## Local development

```sh
brew install mise go-task gstreamer mediamtx ffmpeg
mise install            # rust, pinned in .tool-versions
pre-commit install

task mediamtx           # terminal 1: local RTSP server on :8554
VIDEO_DIR=~/clips task run   # terminal 2: publish the loop
task play               # terminal 3: watch it
```

`task probe` streams packet timestamps off the RTSP feed — the check for
boundary EOFs and PTS discontinuities.

`curl localhost:8080/debug/pipeline | dot -Tsvg > pipe.svg` dumps the live
pipeline topology (elements, pads, negotiated caps) — handy for confirming
the passthrough-vs-encode wiring on a running pod. Or point
[`gst-dots-viewer`](https://gstreamer.freedesktop.org) at the saved `.dot`.

## Releasing

Trunk-based `main` + [release-please](https://github.com/googleapis/release-please), with towncrier changelog fragments:

1. Feature PRs target `main` (squash-merge, conventional title); each adds a
   fragment (`task changelog:add TYPE=<type> MSG="…"` — no PR number needed, the release
   fills it in) or carries the `skip-changelog` label.
2. `dev-image.yml` floats `ghcr.io/adanalife/playout:main` on every main push —
   what stage deploys.
3. `release-please.yml` maintains a standing release PR that bumps the version,
   the prod pin (`cdk8s/versions.yaml`), and the committed dist from the
   conventional commits, and collates the `changelog.d/` fragments into
   `CHANGELOG.md` on the PR branch.
4. **To ship: squash-merge the release PR.** That tags `vX.Y.Z`, creates the
   GitHub Release, and the tag fires `release.yml` to build the image to GHCR.
   No manual version/changelog steps — the version follows from the commit types
   (`feat:` → minor, `fix:` → patch, `feat!:`/`BREAKING CHANGE` → major).
