"""Per-environment playout deployment config.

A slim, self-contained EnvConfig holding only the fields the playout
deployment needs — the same shape as the obs repo's config.py.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import yaml

_VERSIONS_FILE = Path(__file__).resolve().parent / "versions.yaml"


@lru_cache(maxsize=1)
def _versions() -> dict:
    return yaml.safe_load(_VERSIONS_FILE.read_text()) or {}


# The fleet-wide supported-platform set, owned by platform-gateway (its Go
# adapter registry is the source of truth) and synced into this repo's
# platforms.json via `task platforms:sync`. It's what every env's `platforms`
# is set from. Never hand-edit platforms.json — add an adapter in the gateway
# + re-sync.
_PLATFORMS_FILE = Path(__file__).resolve().parents[1] / "platforms.json"


def _load_supported_platforms() -> tuple[str, ...]:
    with _PLATFORMS_FILE.open() as f:
        return tuple(json.load(f)["platforms"])


SUPPORTED_PLATFORMS = _load_supported_platforms()

# The canonical service-name / port / env-key vocabulary the fleet shares, owned
# by tripbot (generated from its pkg/contract Go constants) and synced into this
# repo's contract.json via `task contract:sync`. playout's Service name is what
# tripbot's PLAYOUT_HOST dials, so it comes from here rather than being
# restated. Never hand-edit contract.json — change the Go constants + re-sync.
_CONTRACT_FILE = Path(__file__).resolve().parents[1] / "contract.json"

with _CONTRACT_FILE.open() as _f:
    _CONTRACT = json.load(_f)

SERVICES: dict[str, str] = _CONTRACT["services"]
PORTS: dict[str, int] = _CONTRACT["ports"]


@dataclass(frozen=True)
class EnvConfig:
    name: str
    namespace: str
    image_tag: str  # floating tag (main) for components without a pin

    # tripbot env token in the NATS command subjects (tripbot.<nats_env>.playout.*),
    # matching what cmd/tripbot publishes — NOT the k8s env name.
    nats_env: str

    # Platform instances to render.
    platforms: tuple[str, ...]

    # x264enc | vah264enc (VAAPI — needs gpu) | passthrough (stream-copy;
    # publishes the corpus's compressed H.264 without re-encoding — needs
    # every clip on the uniform corpus spec)
    encoder: str
    cpu_request: str

    # Which PVC holds the dashcam corpus: the NFS-backed `vlc-dashcam` or the
    # node-local copy `vlc-dashcam-local`.
    dashcam_claim: str = "vlc-dashcam"
    # ponytail: no env sets this while prod runs `passthrough` (no encode, no
    # iGPU), but the knob and its resource request stay so a future env with
    # spare iGPU headroom can switch to VAAPI encode by flipping one flag.
    gpu: bool = False  # request gpu.intel.com/i915 (VAAPI encode)
    # PVC over the pipeline's output export, mounted read-only beside the corpus
    # so /frame and /clip can answer for a clip that doesn't air here yet (the
    # console's video page, as season-2 clips are ingested). Nothing in it
    # reaches the playlist. Stage only: prod's stream path never mounts the NAS.
    parked_claim: str = ""
    priority_class: str = ""  # prod-stream on prod; "" elsewhere
    # Platforms that also get a compositor instance (the program mix that
    # pushes to the platform's ingest), born parked beside the platform's OBS.
    compositor_platforms: tuple[str, ...] = ()
    # The compositor's program: width, height, fps and video kbps. The default
    # is what the software encoder holds on about one core.
    compositor_program: tuple[int, int, int, int] = (1280, 720, 30, 3000)
    # Encode on the iGPU (claims gpu.intel.com/i915); decode and mixing stay
    # on the CPU.
    compositor_gpu: bool = False

    def tag_for(self, component: str) -> str:
        """Pinned release tag from versions.yaml when present, else the floating tag."""
        return _versions().get(self.name, {}).get(component, self.image_tag)

    def pull_policy_for(self, component: str) -> str:
        """Pinned tags are immutable → IfNotPresent; floating tags → Always."""
        return "IfNotPresent" if self.is_pinned(component) else "Always"

    def is_pinned(self, component: str) -> bool:
        """True when this env deploys an immutable release tag (from
        versions.yaml) rather than the floating tag. A pinned tag can be a
        brand-new version whose image isn't built yet — the case the PreSync
        image gate guards."""
        return component in _versions().get(self.name, {})


ENVS: dict[str, EnvConfig] = {
    "prod-1": EnvConfig(
        name="prod-1",
        namespace="prod-1",
        nats_env="production",
        # Every supported platform synthesizes an instance, born parked at
        # replicas:0; a console scale-up brings one live and sticks (Argo ignores
        # .spec.replicas, so which platforms are live is runtime state, not
        # git state). Parking frees the instance's CPU request on the minipc.
        platforms=SUPPORTED_PLATFORMS,
        image_tag="latest",  # overridden by the versions.yaml pin
        dashcam_claim="vlc-dashcam-local",  # corpus copy on the minipc's T5 USB SSD
        # A floor, not a size: stream-copy draws 30-40m steady and stays under
        # 150m through clip boundaries and still grabs. Nothing caps CPU, so the
        # request only bites on a saturated node, where it is the share this
        # pod is guaranteed — it sits just above the peak.
        cpu_request="200m",
        priority_class="prod-stream",
        # Stream-copy the uniform corpus straight to MediaMTX. x264 is
        # disqualified here: it can't hold 1080p60 realtime on this box
        # (2026-07-14 youtube A/B, 2026-07-15 twitch runaway).
        encoder="passthrough",
        compositor_platforms=("youtube",),
        # What obs-youtube sends, at the 1080p60 bitrate YouTube recommends.
        compositor_program=(1920, 1080, 60, 6800),
        compositor_gpu=True,
    ),
    "stage-1": EnvConfig(
        name="stage-1",
        namespace="stage-1",
        nats_env="staging",
        image_tag="main",
        # Same as prod: one instance per supported platform, born parked, brought
        # live by a console scale-up.
        platforms=SUPPORTED_PLATFORMS,
        # Same encode mode as prod so the stage soak transfers.
        cpu_request="200m",
        encoder="passthrough",
        parked_claim="dashcam-parked",
        compositor_platforms=("twitch",),
    ),
}
