//! compositor: mixes the dashcam relay, the full-screen HUD page and the
//! background-audio bed into one program, encodes it once and pushes it to a
//! platform's RTMP ingest. Controlled over the obs-websocket protocol, so the
//! clients that drive OBS drive this.

mod dynamics;
#[path = "../../otlp.rs"]
mod otlp;
mod pipeline;
mod telemetry;
// playout's module, shared for its frame watchdog; the RTSP publish probe
// beside it has no use here.
#[allow(dead_code)]
#[path = "../../watchdog.rs"]
mod watchdog;
mod ws;

use anyhow::{Context, Result};
use gstreamer as gst;
use serde_json::{Map, Value, json};
use tracing::{error, info};

use pipeline::{Compositor, Config};

/// Build identity served at /version, stamped the same way as playout's.
pub const VERSION: &str = match option_env!("VERSION") {
    Some(v) => v,
    None => env!("CARGO_PKG_VERSION"),
};
pub const SHA: &str = match option_env!("SHA") {
    Some(s) => s,
    None => "unknown",
};
pub const BUILT_AT: &str = match option_env!("BUILT_AT") {
    Some(t) => t,
    None => "unknown",
};

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn env_num<T: std::str::FromStr>(key: &str, default: T) -> Result<T> {
    match std::env::var(key) {
        Ok(v) => v
            .parse()
            .map_err(|_| anyhow::anyhow!("{key}={v} is not a valid number")),
        Err(_) => Ok(default),
    }
}

/// The bed the process boots on: a local file loops (the drone that has to
/// stay audible on its own), a URL plays as a network stream.
fn boot_bed(file: &str, url: &str) -> Map<String, Value> {
    let settings = if file.is_empty() {
        json!({"is_local_file": false, "looping": false, "input": url})
    } else {
        json!({"is_local_file": true, "looping": true, "local_file": file, "input": url})
    };
    settings.as_object().cloned().unwrap_or_default()
}

fn config() -> Result<Config> {
    let fps: u32 = env_num("FPS", 60)?;
    let video_kbps: u32 = env_num("VIDEO_KBPS", 6000)?;
    // Software defaults, so the binary runs anywhere. A GPU deployment swaps
    // all three for elements that keep frames in VA memory end to end.
    let encode = format!(
        "videoconvert ! x264enc bitrate={video_kbps} key-int-max={} speed-preset=veryfast tune=zerolatency",
        fps * 2
    );
    Ok(Config {
        width: env_num("WIDTH", 1920)?,
        height: env_num("HEIGHT", 1080)?,
        vertical: env_or("VERTICAL", "false") == "true",
        fps,
        audio_kbps: env_num("AUDIO_KBPS", 160)?,
        mixer: env_or("COMPOSITOR_MIXER", "compositor background=black"),
        decode: env_or("COMPOSITOR_DECODE", "avdec_h264 ! videoconvert"),
        encode: env_or("COMPOSITOR_ENCODE", &encode),
        dashcam_url: env_or("DASHCAM_RTSP_URL", ""),
        hud_url: env_or("HUD_URL", ""),
        bed_volume: env_num("BED_VOLUME", 0.2)?,
        bed_settings: boot_bed(&env_or("BED_FILE", ""), &env_or("BED_URL", "")),
        stream_server: env_or("STREAM_SERVER", ""),
        stream_key: env_or("STREAM_KEY", ""),
    })
}

/// Leave with a failure, once the error just logged has reached Sentry:
/// `exit` runs no destructors, so it is sent here or not at all. The pipeline
/// is left as it is: stopping it joins streaming threads, and one of those
/// stalling may be the failure being reported.
fn die() {
    if let Some(client) = sentry::Hub::current().client() {
        client.flush(Some(std::time::Duration::from_secs(2)));
    }
    std::process::exit(1);
}

async fn listen(port: u16, app: axum::Router) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port))
        .await
        .with_context(|| format!("binding port {port}"))?;
    axum::serve(listener, app).await.context("serving")
}

/// Whether a deploy env reports to Sentry: prod only, as playout does. Stage
/// runs parked platforms and absent upstreams, so its errors describe the
/// environment rather than a defect.
fn sends_to_sentry(deploy_env: &str) -> bool {
    deploy_env == "prod-1"
}

fn main() -> Result<()> {
    // Shares playout's Sentry project (SENTRY_DSN from the environment; unset
    // leaves the client disabled); the release name tells the two binaries
    // apart. Init precedes the tokio runtime so the transport thread outlives
    // every worker, and the guard lives to the end of main so it flushes.
    let deploy_env = env_or("DEPLOYMENT_ENVIRONMENT", "development");
    let _sentry = sends_to_sentry(&deploy_env).then(|| {
        sentry::init(
            sentry::ClientOptions::new()
                .release(format!("compositor@{VERSION}"))
                .environment(deploy_env),
        )
    });
    let platform = env_or("STREAM_PLATFORM", "unknown");
    sentry::configure_scope(|scope| scope.set_tag("platform", &platform));
    run(&platform)
}

#[tokio::main]
async fn run(platform: &str) -> Result<()> {
    use sentry_tracing::{BreadcrumbLayer, ErrorLayer};
    use tracing::Level;
    use tracing_subscriber::Layer;
    use tracing_subscriber::filter::{LevelFilter, filter_fn};
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        // ERROR events become Sentry events; WARN/INFO attach as breadcrumbs.
        // The breadcrumb layer goes first so a breadcrumb lands on the event
        // it precedes.
        .with(BreadcrumbLayer::new().with_filter(filter_fn(|metadata| {
            matches!(*metadata.level(), Level::WARN | Level::INFO)
        })))
        .with(ErrorLayer::new().with_filter(LevelFilter::ERROR))
        .init();
    gst::init().context("initializing GStreamer")?;

    // Ahead of the pipeline: a counter first used before this is set up would
    // stay unexported.
    let _meters = otlp::init(
        "compositor",
        platform,
        &env_or("DEPLOYMENT_ENVIRONMENT", "development"),
    );

    let cfg = config()?;
    let websocket_port: u16 = env_num("WEBSOCKET_PORT", 4455)?;
    let http_port: u16 = env_num("HTTP_PORT", 8080)?;
    let autostart = env_or("STREAM_AUTOSTART", "true") == "true";
    let can_stream = pipeline::stream_url(&cfg.stream_server, &cfg.stream_key).is_some();
    info!(
        version = VERSION,
        width = cfg.width,
        height = cfg.height,
        vertical = cfg.vertical,
        fps = cfg.fps,
        mixer = cfg.mixer,
        "compositor starting"
    );

    let comp = Compositor::new(cfg)?;
    comp.play()?;
    if autostart && can_stream {
        comp.start_stream().map_err(|(code, comment)| {
            anyhow::anyhow!("starting the stream: {comment} ({code})")
        })?;
    }

    let bus = {
        let comp = comp.clone();
        tokio::task::spawn_blocking(move || comp.run())
    };
    // A mixer that stops producing frames posts no error and leaves the
    // control socket answering, so liveness stays 200 over a frozen picture.
    // Exit outright: a teardown would join the streaming thread that stalled.
    let mixed = comp.clone();
    tokio::spawn(watchdog::run_frames(move || mixed.frames(), die));
    // Every repair — a source retry, the bed's loop, the stream reconnect —
    // is made by the bus loop, and one that hangs stopping an element makes
    // no more of them while the mixer's frames keep flowing.
    let looped = comp.clone();
    tokio::spawn(watchdog::run_counter(
        "bus loop",
        move || looped.passes(),
        die,
    ));
    let app = ws::router(comp.clone(), &env_or("WEBSOCKET_PASSWORD", ""));
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    let outcome = tokio::select! {
        fatal = bus => fatal.context("bus loop panicked").and_then(|r| r),
        served = listen(websocket_port, app.clone()) => served,
        served = listen(http_port, app) => served,
        _ = terminate.recv() => Ok(()),
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    if let Err(e) = &outcome {
        error!(err = format!("{e:#}"), "compositor exiting");
        // The bus loop is still parked on a blocking thread; leave now
        // rather than wait for the runtime to join it.
        die();
    }
    comp.shutdown();
    info!("compositor stopped");
    std::process::exit(0);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_prod_reports_to_sentry() {
        assert!(sends_to_sentry("prod-1"));
        assert!(!sends_to_sentry("stage-1"));
        assert!(!sends_to_sentry("development"));
    }

    #[test]
    fn a_boot_file_loops_and_a_boot_url_streams() {
        let file = boot_bed("/assets/carhum.flac", "http://radio/s");
        assert_eq!(file["is_local_file"], true);
        assert_eq!(file["looping"], true);
        assert_eq!(
            pipeline::media_uri(&file).as_deref(),
            Some("file:///assets/carhum.flac")
        );
        let url = boot_bed("", "http://radio/s");
        assert_eq!(url["looping"], false);
        assert_eq!(pipeline::media_uri(&url).as_deref(), Some("http://radio/s"));
        assert_eq!(pipeline::media_uri(&boot_bed("", "")), None);
    }
}
