//! The OTLP metrics push both binaries share: the exporter to the in-cluster
//! Alloy receiver, which fans out to VictoriaMetrics and Grafana Cloud — the
//! Rust counterpart of the Go fleet's pkg/telemetry. Gates off when
//! OTEL_EXPORTER_OTLP_ENDPOINT is unset, like the Go fleet.

use std::sync::OnceLock;

use opentelemetry::{KeyValue, global};
use opentelemetry_otlp::{MetricExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use tracing::{info, warn};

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

fn parse_headers(raw: &str) -> Vec<(String, String)> {
    raw.split(',')
        .filter_map(|kv| kv.split_once('='))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect()
}

/// Bring up the OTLP meter provider, or None when no endpoint is configured.
/// The caller holds the provider and shuts it down at exit to flush.
pub fn init(
    service: &'static str,
    platform: &str,
    deployment_env: &str,
) -> Option<SdkMeterProvider> {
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
        .with_service_name(service)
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
}
