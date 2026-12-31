"""CompositorInstance — one compositor deployment for a single streaming platform.

`CompositorInstance(platform="twitch", env=...)` emits `compositor-twitch`
objects (ConfigMap + Deployment + Service). The compositor reads the dashcam
from the platform's MediaMTX relay, renders the onscreens HUD page over it,
mixes in the bed and pushes one encode to the platform's ingest.

It answers the obs-websocket protocol on the port OBS does, so pointing a
client's OBS address at this Service instead of `obs-<platform>` is the whole
cutover for that client. The Service keeps a name of its own because the obs
repo's Argo app owns `obs-<platform>` in the same namespace.
"""

from __future__ import annotations

import hashlib
import json

from config import PORTS, SERVICES, EnvConfig
from constructs import Construct
from playout_app import (
    CONFIG_HASH_ANNOTATION,
    OTLP_ENDPOINT,
    PART_OF,
    SENTRY_SECRET,
    _obj,
    emit_image_gate,
)

IMAGE = "ghcr.io/adanalife/compositor"
WEBSOCKET_PORT = PORTS["obs_websocket"]  # the binary's WEBSOCKET_PORT default
HTTP_PORT = PORTS["obs_server"]  # the binary's HTTP_PORT default

# The password the fleet's obs-websocket clients send; it has to match the
# one the obs repo's ConfigMap sets (OBS_WEBSOCKET_PASSWD) or a client pointed
# here is refused.
WEBSOCKET_PASSWORD = "adanalife"

# The album library the infra repo provisions on the minipc, at the path OBS
# mounts it — so a bed `local_file` a client sends resolves here unchanged.
MUSIC_CLAIM = "obs-music-local"
MUSIC_MOUNT = "/opt/tripbot/assets/music"

# OBS resolves these by service name (Twitch's "auto") or in its entrypoint;
# the compositor pushes plain RTMP and needs the ingest spelled out. A
# platform left out has no fixed ingest and streams only once a client sets
# one over the socket.
STREAM_SERVERS = {
    "twitch": "rtmp://live.twitch.tv/app",
    "youtube": "rtmps://a.rtmps.youtube.com:443/live2",
    "facebook": "rtmps://live-api-s.facebook.com:443/rtmp/",
}


def stream_key_secret(platform: str) -> str:
    """The Secret the obs repo's ExternalSecret materializes for a streaming
    platform; it carries STREAM_KEY, the name the compositor reads too."""
    if platform == "twitch":
        return "obs-stream-key"
    return f"{SERVICES[f'obs_{platform}']}-stream-key"


class CompositorInstance(Construct):
    def __init__(self, scope: Construct, platform: str, *, env: EnvConfig):
        name = f"compositor-{platform}"
        super().__init__(scope, name)
        ns = env.namespace

        labels = {
            "app": name,
            "app.kubernetes.io/name": "compositor",
            "app.kubernetes.io/instance": name,
            "app.kubernetes.io/part-of": PART_OF,
        }

        width, height, fps, kbps = env.compositor_program
        data = {
            "WIDTH": str(width),
            "HEIGHT": str(height),
            "FPS": str(fps),
            "VIDEO_KBPS": str(kbps),
            # The binary's defaults are software elements. On the iGPU all
            # three stages are VA ones and a frame stays in GPU memory from
            # the decoder to the encoder. The encoder keeps the software
            # path's settings: constant bitrate, a 2s GOP, no B-frames. It is
            # the low-power (fixed-function) one, which runs on the video
            # engine alone; vah264enc also takes render-engine time, the
            # engine the node's streams compete for.
            **(
                {
                    "COMPOSITOR_DECODE": "vah264dec",
                    "COMPOSITOR_MIXER": "vacompositor",
                    "COMPOSITOR_ENCODE": (
                        f"vah264lpenc bitrate={kbps} "
                        f"rate-control=cbr key-int-max={fps * 2} b-frames=0"
                    ),
                }
                if env.compositor_gpu
                else {}
            ),
            "DASHCAM_RTSP_URL": (
                f"rtsp://{SERVICES[f'mediamtx_{platform}']}:"
                f"{PORTS['mediamtx_rtsp']}/dashcam"
            ),
            "HUD_URL": (
                f"http://{SERVICES[f'onscreens_{platform}']}:"
                f"{PORTS['onscreens_http']}/onscreens/render/hud"
            ),
            "WEBSOCKET_PASSWORD": WEBSOCKET_PASSWORD,
            # Sentry's platform tag and environment (the k8s namespace, as on
            # playout; only prod-1 reports), and the same two metric labels.
            "STREAM_PLATFORM": platform,
            "DEPLOYMENT_ENVIRONMENT": ns,
            "OTEL_EXPORTER_OTLP_ENDPOINT": OTLP_ENDPOINT,
            **(
                {"STREAM_SERVER": STREAM_SERVERS[platform]}
                if platform in STREAM_SERVERS
                else {}
            ),
        }
        cm_name = f"{name}-config"
        _obj(
            self,
            "config",
            api_version="v1",
            kind="ConfigMap",
            name=cm_name,
            namespace=ns,
            labels=labels,
            data=data,
        )
        cfg_hash = hashlib.sha256(
            json.dumps(data, sort_keys=True).encode()
        ).hexdigest()[:10]

        gpu = {"gpu.intel.com/i915": "1"} if env.compositor_gpu else {}
        image_ref = f"{IMAGE}:{env.tag_for('compositor')}"
        container = {
            "name": "compositor",
            "image": image_ref,
            "imagePullPolicy": env.pull_policy_for("compositor"),
            "securityContext": {
                "allowPrivilegeEscalation": False,
                "capabilities": {"drop": ["ALL"]},
            },
            "envFrom": [
                {"configMapRef": {"name": cm_name}},
                # Absent where the env does not stream: with no key the
                # compositor runs the program and leaves the output idle.
                {"secretRef": {"name": stream_key_secret(platform), "optional": True}},
                # Sentry DSN, the Secret playout's chart emits per namespace.
                # Optional: the binary no-ops without SENTRY_DSN.
                {"secretRef": {"name": SENTRY_SECRET, "optional": True}},
            ],
            "volumeMounts": [
                {"name": "music", "mountPath": MUSIC_MOUNT, "readOnly": True}
            ],
            # shortcut: the memory figures are OBS's stage request and a guess
            # at a ceiling, upgrade them from the first day's measured RSS.
            "resources": {
                "requests": {"cpu": env.cpu_request, "memory": "512Mi", **gpu},
                "limits": {"memory": "4Gi", **gpu},
            },
            "ports": [
                {"name": "websocket", "containerPort": WEBSOCKET_PORT},
                {"name": "http", "containerPort": HTTP_PORT},
            ],
            # The process exits on a fatal pipeline error, so the probes only
            # have to catch a control plane that stopped answering.
            "livenessProbe": {
                "httpGet": {"path": "/health/ready", "port": "http"},
                "initialDelaySeconds": 15,
                "periodSeconds": 30,
            },
            "readinessProbe": {
                "httpGet": {"path": "/health/ready", "port": "http"},
                "periodSeconds": 10,
            },
        }

        _obj(
            self,
            "deployment",
            api_version="apps/v1",
            kind="Deployment",
            name=name,
            namespace=ns,
            labels=labels,
            spec={
                # Born parked, like every other per-platform unit: a console
                # scale-up brings it live and Argo ignores .spec.replicas.
                "replicas": 0,
                "selector": {"matchLabels": {"app": name}},
                # One publisher per stream key: the outgoing pod has to let go
                # of the ingest before the incoming one connects.
                "strategy": {"type": "Recreate"},
                "template": {
                    "metadata": {
                        "labels": labels,
                        "annotations": {CONFIG_HASH_ANNOTATION: cfg_hash},
                    },
                    "spec": {
                        "securityContext": {
                            "seccompProfile": {"type": "RuntimeDefault"}
                        },
                        # The image is amd64 only, and the music claim is
                        # node-local to the minipc.
                        "nodeSelector": {"kubernetes.io/arch": "amd64"},
                        **(
                            {"priorityClassName": env.priority_class}
                            if env.priority_class
                            else {}
                        ),
                        "containers": [container],
                        "volumes": [
                            {
                                "name": "music",
                                "persistentVolumeClaim": {
                                    "claimName": MUSIC_CLAIM,
                                    "readOnly": True,
                                },
                            }
                        ],
                    },
                },
            },
        )

        # A release pins the new version before its image is built, and the
        # Deployment is Recreate: a sync onto a missing tag would stop the
        # running pod first. Hold the sync until the tag exists.
        if env.is_pinned("compositor"):
            emit_image_gate(
                self,
                name=name,
                namespace=ns,
                labels=labels,
                image_ref=image_ref,
            )

        _obj(
            self,
            "service",
            api_version="v1",
            kind="Service",
            name=name,
            namespace=ns,
            labels=labels,
            spec={
                "selector": {"app": name},
                "ports": [
                    {
                        "name": "websocket",
                        "port": WEBSOCKET_PORT,
                        "targetPort": "websocket",
                    },
                    {"name": "http", "port": HTTP_PORT, "targetPort": "http"},
                ],
            },
        )
