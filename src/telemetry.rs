//! playout's metrics, pushed by `otlp`.
//!
//! Signals: a 5s recorder samples the playhead and pipeline running time
//! (both read off the pipeline clock, so they say how long the pipeline has
//! been up and prove nothing about frames), a tee-sink pad probe counts
//! output frames and timestamp gaps (true output fps and visible-stall
//! detection — the only signal that goes flat when the pipeline wedges),
//! and counters track clip spawns (every boundary or redirect), clip
//! errors, and NATS commands by verb. ponytail:
//! no per-boundary drift histogram yet — the spawn log lines carry what
//! drift analysis needs; add one if dashboards outgrow log-based analysis.

use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use opentelemetry::global;
use opentelemetry::metrics::{Counter, Gauge};

use crate::SharedPlayer;
pub use crate::otlp::attrs;

/// NATS control-plane connection state, exported by the recorder as
/// `playout_nats_connected`. Flipped by async_nats's connect/disconnect
/// events (see `nats::connect`). Starts false: until the
/// first successful connect the control plane is down and playback commands
/// (play.*, skip, back, seek) are silently dropped even though the corpus keeps
/// looping — the exact boot-race this metric exists to surface.
static NATS_CONNECTED: AtomicBool = AtomicBool::new(false);

/// Record whether the NATS control-plane connection is currently up. Called
/// from the nats module on connect (true) and disconnect (false).
pub fn set_nats_connected(connected: bool) {
    NATS_CONNECTED.store(connected, Ordering::Relaxed);
}

/// Frames through the output tee since boot — the same count as
/// `playout_output_frames_total`, kept where the process can read it back
/// (an OTel counter is write-only). The frame watchdog restarts the pod when
/// it stops moving.
static OUTPUT_FRAME_COUNT: AtomicU64 = AtomicU64::new(0);

/// Count one frame leaving the pipeline. Called from the tee's pad probe.
pub fn record_output_frame() {
    OUTPUT_FRAME_COUNT.fetch_add(1, Ordering::Relaxed);
    OUTPUT_FRAMES.add(1, attrs());
}

/// Frames through the output tee since boot.
pub fn output_frames() -> u64 {
    OUTPUT_FRAME_COUNT.load(Ordering::Relaxed)
}

pub static CLIP_SPAWNS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("playout")
        .u64_counter("playout_clip_spawns_total")
        .with_description("Clips spliced into concat (boundaries + redirect commands)")
        .build()
});

pub static CLIP_ERRORS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("playout")
        .u64_counter("playout_clip_errors_total")
        .with_description("Clip bins torn down after a decode/negotiation error")
        .build()
});

pub static PUBLISH_ERRORS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("playout")
        .u64_counter("playout_publish_errors_total")
        .with_description("Publish-branch errors absorbed by dropping to the map-only fakesink (rejected or kicked RTSP publish)")
        .build()
});

pub static PUBLISH_GAP: LazyLock<Gauge<f64>> = LazyLock::new(|| {
    global::meter("playout")
        .f64_gauge("playout_publish_gap_seconds")
        .with_description(
            "Duration of the most recent publish gap: from the moment this process detached \
             (error recovery) or first observed the RTSP path free (deploy handoffs — up to \
             one 500ms acquire poll late) until its publish put the first keyframe on the \
             wire. Excludes that poll latency and the readers' reconnect, so the on-screen \
             blackout runs slightly longer than this value.",
        )
        .build()
});

pub static COMMANDS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("playout")
        .u64_counter("playout_commands_total")
        .with_description("NATS playback commands dispatched, by verb")
        .build()
});

static OUTPUT_FRAMES: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("playout")
        .u64_counter("playout_output_frames_total")
        .with_description("Video frames leaving the pipeline (buffers through the output tee); rate() is output fps")
        .build()
});

pub static OUTPUT_FRAME_GAPS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    global::meter("playout")
        .u64_counter("playout_output_frame_gaps_total")
        .with_description("Output frames whose DTS jumped >1.5 frame intervals past the previous one (visible stalls/drops)")
        .build()
});

/// Sample playhead + pipeline running time every 5s (matches the lastplayed
/// ticker cadence). Both are clock-derived and keep advancing through a
/// wedge; liveness is `playout_output_frames_total`.
pub fn spawn_recorder(player: SharedPlayer) {
    tokio::spawn(async move {
        let meter = global::meter("playout");
        let playhead = meter
            .i64_gauge("playout_playhead_position_ms")
            .with_description("Position in the active clip")
            .build();
        let running = meter
            .u64_gauge("playout_pipeline_running_time_ms")
            .with_description(
                "Pipeline running time: clock time since the pipeline started. Advances ~1s/s even \
                 when no frame flows — use rate(playout_output_frames_total) for liveness",
            )
            .build();
        let nats_connected = meter
            .u64_gauge("playout_nats_connected")
            .with_description(
                "1 while the NATS control-plane connection is up, 0 while down. A 0 means \
                 playback commands (play.*, skip, back, seek) are being dropped even though the \
                 corpus still loops — catches the boot-race where playout starts before NATS.",
            )
            .build();
        loop {
            if let Some((_, pos)) = player.playhead() {
                playhead.record(pos, attrs());
            }
            if let Some(rt) = player.running_time() {
                running.record(rt.mseconds(), attrs());
            }
            nats_connected.record(NATS_CONNECTED.load(Ordering::Relaxed) as u64, attrs());
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    /// Every Prometheus series both binaries' instruments export, read off the
    /// instrument builders: a counter gains `_total` if it lacks it, a
    /// histogram splits into `_bucket`/`_count`/`_sum`, a gauge keeps its name.
    // ponytail: scans the two files' source; an instrument built in another
    // file needs this test to read that file too.
    fn series_names() -> Vec<String> {
        let src = concat!(
            include_str!("telemetry.rs"),
            include_str!("bin/compositor/telemetry.rs")
        );
        let mut names = Vec::new();
        for kind in ["_counter(\"", "_gauge(\"", "_histogram(\""] {
            for (i, _) in src.match_indices(kind) {
                let rest = &src[i + kind.len()..];
                let name = &rest[..rest.find('"').unwrap()];
                match kind {
                    "_counter(\"" if !name.ends_with("_total") => {
                        names.push(format!("{name}_total"))
                    }
                    "_histogram(\"" => {
                        names.extend(["_bucket", "_count", "_sum"].map(|s| format!("{name}{s}")))
                    }
                    _ => names.push(name.to_string()),
                }
            }
        }
        names.sort();
        names.dedup();
        names
    }

    /// infra's alert check reads the committed metrics.json; renaming a metric
    /// without updating it would let an alert on the old name go quiet.
    #[test]
    fn metrics_json_lists_every_instrument() {
        let doc: serde_json::Value = serde_json::from_str(include_str!("../metrics.json")).unwrap();
        let committed: Vec<String> = doc["metrics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            committed,
            series_names(),
            "metrics.json is stale: set its \"metrics\" to the right-hand list"
        );
    }
}
