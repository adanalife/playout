//! OTLP metrics push to the in-cluster Alloy receiver, which fans them out
//! to VictoriaMetrics and Grafana Cloud — the Rust counterpart of the Go
//! fleet's pkg/telemetry. Gates off when OTEL_EXPORTER_OTLP_ENDPOINT is
//! unset (local runs, or the ESO secret not yet synced), like the Go fleet.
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
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::global;
use opentelemetry::metrics::{Counter, Gauge};
use opentelemetry_otlp::{MetricExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use tracing::{info, warn};

use crate::SharedPlayer;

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

/// `service.platform` stamped onto every metric data point. Grafana Cloud's
/// OTLP gateway promotes a data-point attribute to a per-series Prometheus
/// label, whereas the same attribute on the *resource* only reaches
/// target_info — so the shared dashboards' `service_platform=~"$platform"`
/// filter matches series only when it's stamped here. The Go fleet does the
/// identical per-record stamp (pkg/instrumentation platformAttr). Set once by
/// `init`; empty on local/test runs so no attribute is attached.
static PLATFORM_ATTR: OnceLock<[KeyValue; 1]> = OnceLock::new();

/// Data-point attributes to stamp on every metric record — the platform, once
/// `init` has run, else nothing.
pub fn attrs() -> &'static [KeyValue] {
    PLATFORM_ATTR.get().map_or(&[], |a| a.as_slice())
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

fn parse_headers(raw: &str) -> Vec<(String, String)> {
    raw.split(',')
        .filter_map(|kv| kv.split_once('='))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect()
}

/// Bring up the OTLP meter provider, or None when no endpoint is configured.
/// The caller holds the provider and shuts it down at exit to flush.
pub fn init(platform: &str, deployment_env: &str) -> Option<SdkMeterProvider> {
    // Stamped onto every data point via attrs(); this is what becomes the
    // service_platform series label the dashboards filter on.
    let _ = PLATFORM_ATTR.set([KeyValue::new("service.platform", platform.to_string())]);
    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok()?;
    // Endpoint + auth headers passed explicitly, same env-var contract as the
    // Go fleet. The in-cluster receiver needs no auth, so the header var is
    // typically empty; it stays wired for a collector that does.
    let headers = parse_headers(&std::env::var("OTEL_EXPORTER_OTLP_HEADERS").unwrap_or_default());
    let exporter = match MetricExporter::builder()
        .with_http()
        .with_endpoint(format!("{}/v1/metrics", endpoint.trim_end_matches('/')))
        .with_headers(headers.into_iter().collect())
        .build()
    {
        Ok(e) => e,
        Err(e) => {
            warn!(err = %e, "OTLP metric exporter failed to build; telemetry disabled");
            return None;
        }
    };
    // Fleet label convention (Go pkg/telemetry via OTEL_RESOURCE_ATTRIBUTES):
    // service.namespace=tripbot, deployment.environment. Grafana Cloud promotes
    // these standard resource attributes onto every metric series as the
    // service_namespace / deployment_environment Prometheus labels the shared
    // dashboards and alert rules key off. deployment.environment is the k8s
    // namespace (prod-1 / stage-1), matching the fleet's value. service.platform
    // is custom, so the gateway files it into target_info only — the series
    // label the `by (service_platform, ...)` queries need comes from the
    // per-record stamp in attrs(), not from here.
    let resource = Resource::builder()
        .with_service_name("playout")
        .with_attributes([
            KeyValue::new("service.version", crate::VERSION),
            KeyValue::new("service.namespace", "tripbot"),
            KeyValue::new("service.platform", platform.to_string()),
            KeyValue::new("deployment.environment", deployment_env.to_string()),
        ])
        .build();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter)
        .with_resource(resource)
        .build();
    global::set_meter_provider(provider.clone());
    info!(endpoint = %endpoint, "OTLP metrics export enabled");
    Some(provider)
}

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
    use super::parse_headers;

    #[test]
    fn parse_headers_reads_a_base64_credential_shape() {
        // A credentialed collector's shape: one Authorization
        // header whose base64 value carries both `=` padding and its own
        // internal `=`. Splitting on the LAST `=`, or splitting on every one,
        // would truncate the credential into a silent 401.
        assert_eq!(
            parse_headers("Authorization=Basic MTIzNDU2OnRva2Vu=="),
            [("Authorization".into(), "Basic MTIzNDU2OnRva2Vu==".into())]
        );

        // Several headers, and the surrounding whitespace an env var picks up.
        assert_eq!(
            parse_headers(" X-Scope-OrgID = 42 ,Authorization=Bearer abc "),
            [
                ("X-Scope-OrgID".into(), "42".into()),
                ("Authorization".into(), "Bearer abc".into()),
            ]
        );

        // Unset OTEL_EXPORTER_OTLP_HEADERS reaches here as "" (the caller
        // defaults it), which must mean "no headers", not one empty header.
        assert!(parse_headers("").is_empty());

        // An entry with no `=` is dropped rather than becoming a valueless
        // header. That is the intended shape, but it means a typo'd secret
        // exports unauthenticated instead of failing loudly — the metrics just
        // stop arriving. Pinned here so the trade-off is a choice, not a
        // surprise.
        assert!(parse_headers("Authorization").is_empty());
        assert_eq!(
            parse_headers("garbage,Authorization=Bearer abc"),
            [("Authorization".into(), "Bearer abc".into())]
        );
    }

    /// Every Prometheus series this file's instruments export, read off the
    /// instrument builders: a counter gains `_total` if it lacks it, a
    /// histogram splits into `_bucket`/`_count`/`_sum`, a gauge keeps its name.
    // ponytail: scans this file's source; an instrument built in another file
    // needs this test to read that file too.
    fn series_names() -> Vec<String> {
        let src = include_str!("telemetry.rs");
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
