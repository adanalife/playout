# playout image: gapless dashcam playout publishing RTSP to MediaMTX.
#
# amd64 only — the minipc (stage-1 + prod-1) is amd64 and nothing schedules
# playout onto the Pi 5. Add an arm64 leg if that changes.
#
# Bases come from the GHCR mirrors (adanalife/infra's mirror-base-images.yml),
# never Docker Hub: Hub's pull rate limit repeatedly broke fleet CI (manifest
# GETs count against the quota even on full layer-cache hits).
FROM ghcr.io/adanalife/mirror/rust:1.97-trixie AS build

# DL3008: deliberately unpinned — Debian apt versions age out of the repo, so
# a pinned build breaks on every point release; the base tag pins the distro.
# hadolint ignore=DL3008
RUN apt-get update && apt-get install -y --no-install-recommends \
    libgstreamer1.0-dev \
    libgstreamer-plugins-base1.0-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src

# Build identity stamped into the binary (served at /version). release.yml
# passes real values; the defaults mark unstamped images as dev builds.
ARG VERSION=dev
ARG SHA=unknown
RUN VERSION=$VERSION SHA=$SHA BUILT_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ) \
    cargo build --release

# Runtime: trixie matches the build stage's glibc and ships GStreamer 1.26.
FROM ghcr.io/adanalife/mirror/debian:trixie-slim AS base

# x264enc lives in -ugly, rtspclientsink in -rtsp, software H.264 decode in
# -libav, the VA plugin (vah264enc + hw decode) in -bad; the Intel driver
# needs non-free enabled.
# hadolint ignore=DL3008
RUN sed -i 's/Components: main/Components: main non-free non-free-firmware/' \
    /etc/apt/sources.list.d/debian.sources \
    && apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    gstreamer1.0-plugins-base \
    gstreamer1.0-plugins-good \
    gstreamer1.0-plugins-bad \
    gstreamer1.0-plugins-ugly \
    gstreamer1.0-libav \
    gstreamer1.0-rtsp \
    gstreamer1.0-tools \
    intel-media-va-driver-non-free \
    libva2 \
    && rm -rf /var/lib/apt/lists/*

# The car-hum drone, rendered by the obs repo's own script so the two images
# carry the same set under the same names. Those names are a contract with
# tripbot, which addresses each file by absolute path: a voicing it offers, or
# the audio watchdog's fallback, that is missing here plays as silence.
FROM ghcr.io/adanalife/mirror/debian:trixie-slim AS carhum

# hadolint ignore=DL3008
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    python3-numpy \
    python3-scipy \
    && rm -rf /var/lib/apt/lists/*

ADD https://github.com/adanalife/obs.git#v2.24.0 /obs
RUN bash /obs/carhum/render-variants.sh /out

# The compositor image (`--target compositor`): the playout image's GStreamer
# set plus the WebKit source that renders the HUD page. A stage of its own so
# WebKit and Mesa stay out of the playout image, and on Debian forky for its
# GStreamer 1.28: the VA mixer blends a layer's per-pixel alpha from 1.28 on,
# and before that draws the HUD opaque over the dashcam.
FROM ghcr.io/adanalife/mirror/debian:forky-slim AS compositor

# wpevideosrc lives in -wpe; it renders through EGL/GLES, which Mesa provides
# in software when there is no GPU. The font is the fallback for any HUD text
# the page does not bring a web font for.
# hadolint ignore=DL3008
RUN sed -i 's/Components: main/Components: main non-free non-free-firmware/' \
    /etc/apt/sources.list.d/debian.sources \
    && apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    gstreamer1.0-plugins-base \
    gstreamer1.0-plugins-good \
    gstreamer1.0-plugins-bad \
    gstreamer1.0-plugins-ugly \
    gstreamer1.0-libav \
    gstreamer1.0-tools \
    intel-media-va-driver-non-free \
    libva2 \
    gstreamer1.0-wpe \
    libegl1 \
    libegl-mesa0 \
    libgles2 \
    libgl1-mesa-dri \
    fonts-dejavu-core \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /src/target/release/compositor /usr/local/bin/compositor
COPY --from=carhum /out /opt/tripbot/assets/carhum

RUN gst-inspect-1.0 --exists wpevideosrc \
    && gst-inspect-1.0 --exists compositor \
    && gst-inspect-1.0 --exists audiomixer \
    && gst-inspect-1.0 --exists level \
    && gst-inspect-1.0 --exists jpegenc \
    && gst-inspect-1.0 --exists avenc_aac \
    && gst-inspect-1.0 --exists flvmux \
    && gst-inspect-1.0 --exists rtmp2sink

# WebKit renders the HUD on the CPU and hands over plain frames; the
# compositor's HUD source asks for exactly that.
ENV LIBGL_ALWAYS_SOFTWARE=true
# WebKit's sandbox is bubblewrap, which needs user namespaces a container
# does not grant, and the web process aborts without it. The only page loaded
# is the fleet's own onscreens server.
ENV WEBKIT_DISABLE_SANDBOX_THIS_IS_DANGEROUS=1

# The bed a pod boots on, so the program has sound before any client picks
# one.
ENV BED_FILE=/opt/tripbot/assets/carhum/car-hum-idle.flac

ENTRYPOINT ["compositor"]

# The playout image: the default target, so a plain `docker build` is playout.
FROM base AS playout

COPY --from=build /src/target/release/playout /usr/local/bin/playout

# Fail the build early if the load-bearing elements are missing from the
# plugin packages above (they have moved between packages across releases).
RUN gst-inspect-1.0 --exists uridecodebin3 \
    && gst-inspect-1.0 --exists concat \
    && gst-inspect-1.0 --exists x264enc \
    && gst-inspect-1.0 --exists rtspclientsink

ENTRYPOINT ["playout"]
