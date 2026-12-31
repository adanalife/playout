use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use gst::glib;
use gst::prelude::*;
use gstreamer as gst;
use tokio::signal::unix::{SignalKind, signal};
use tracing::{error, info, warn};

mod frame;
mod http;
mod nats;
mod otlp;
mod player;
mod publish;
mod telemetry;
mod watchdog;

use player::{Player, SharedPlayer};

/// Build identity served at /version (the fleet-wide version-discovery
/// contract). Release images stamp VERSION/SHA via Docker build-args and
/// BUILT_AT at image build; plain cargo builds fall back to the crate version.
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

/// The deploy-env id (`prod-1` / `stage-1`) the fleet partitions telemetry by —
/// both the Sentry environment tag and the `deployment.environment` OTLP label.
/// Distinct from `ENV`, which is the NATS subject env (`production` /
/// `staging`) and only stands in for local runs.
fn deployment_env() -> String {
    env_or("DEPLOYMENT_ENVIRONMENT", &env_or("ENV", "development"))
}

/// Whether a deploy env reports to Sentry. Only prod does: stage runs the same
/// binary against parked platforms and upstreams that are routinely absent, so
/// its errors describe the environment rather than a defect, and they'd spend a
/// shared event budget saying so. Stage errors still reach Loki and the
/// dashboards, which is where a stage question gets answered anyway.
fn sends_to_sentry(deploy_env: &str) -> bool {
    deploy_env == "prod-1"
}

/// Recursively collect the `.mp4` files (case-insensitive) under `dir`,
/// sorted by full path. The season-2 corpora live in subdirs (`s2/`,
/// `s2fast/`), so a flat scan would miss them. An empty corpus is a
/// deployment fault: bail loudly and let the pod crash-loop rather than
/// publish a dead stream.
fn scan_video_dir(dir: &str) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    let mut dirs = vec![PathBuf::from(dir)];
    while let Some(d) = dirs.pop() {
        for entry in
            std::fs::read_dir(&d).with_context(|| format!("reading VIDEO_DIR {}", d.display()))?
        {
            let Ok(entry) = entry else { continue };
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else if path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("mp4"))
            {
                files.push(path);
            }
        }
    }
    files.sort();
    if files.is_empty() {
        bail!("no .mp4 files found in {dir}");
    }
    Ok(files)
}

/// The ambient mode at boot, from `CORPORA` (comma-separated corpus names).
/// A restart with no word from tripbot lands here, so it must never be a set
/// with nothing to play: unknown names are dropped, and a set matching no
/// clip falls back to every corpus the playlist holds.
fn boot_mode(spec: &str, corpora: &[&'static str]) -> Vec<&'static str> {
    let names: Vec<&str> = spec.split(',').collect();
    let mode = player::parse_corpora(&names);
    if corpora.iter().any(|c| mode.contains(c)) {
        return mode;
    }
    let present = player::parse_corpora(corpora);
    warn!(
        CORPORA = spec,
        ?present,
        "CORPORA matches no clip; playing every corpus"
    );
    present
}

/// Local preview branch: render decoded video to a desktop window instead of
/// publishing it. ponytail: this and the `OUTPUT=window|both` arms stay wired in
/// every build so eyeballing the pipeline on a laptop is an env var away, never a
/// recompile. Deployed envs all publish RTSP, so nothing sets it there.
fn make_window_branch() -> Result<Vec<gst::Element>> {
    let queue = gst::ElementFactory::make("queue").build()?;
    let convert = gst::ElementFactory::make("videoconvert").build()?;
    let sink = gst::ElementFactory::make("autovideosink").build()?;
    Ok(vec![queue, convert, sink])
}

/// One output frame is a "gap" when its timestamp lands more than
/// `threshold_ns` after the previous frame's — a visible stall or drop. The
/// caller feeds DTS (monotonic in decode order), so a jump means a late frame,
/// not B-frame PTS reordering. `prev_ns == u64::MAX` is the "no previous frame
/// yet" sentinel (first buffer never counts).
fn is_frame_gap(prev_ns: u64, ts_ns: u64, threshold_ns: u64) -> bool {
    prev_ns != u64::MAX && ts_ns > prev_ns.saturating_add(threshold_ns)
}

/// Which branches the tee feeds for OUTPUT, as `(publish, window)`. The window
/// needs decoded video, so passthrough can only publish.
fn tee_branches(output: &str, passthrough: bool) -> Result<(bool, bool)> {
    Ok(match output {
        "rtsp" => (true, false),
        "window" | "both" if passthrough => {
            bail!("OUTPUT={output} needs decoded video; ENCODER=passthrough supports only rtsp")
        }
        "window" => (false, true),
        "both" => (true, true),
        _ => bail!("OUTPUT must be rtsp, window, or both (got {output})"),
    })
}

/// How long a clean exit may take once the process has given up. A healthy
/// teardown is a second or two.
const TEARDOWN_GRACE: Duration = Duration::from_secs(20);

/// Give up on the process: flag the failure and quit the main loop, so it exits
/// non-zero through the normal teardown — and `exit` outright if that teardown
/// has not finished within `grace`. The teardown runs on the machinery that
/// just failed: a main loop blocked in a callback never sees the quit, and
/// stopping the pipeline joins its streaming threads, one of which may be
/// parked in a read that never returns. Liveness answers 200 the whole time,
/// so nothing else would ever restart that pod.
fn give_up(
    failed: &AtomicBool,
    main_loop: &glib::MainLoop,
    grace: Duration,
    exit: impl FnOnce() + Send + 'static,
) {
    failed.store(true, Ordering::SeqCst);
    main_loop.quit();
    std::thread::spawn(move || {
        std::thread::sleep(grace);
        error!(?grace, "teardown did not finish after giving up; exiting");
        exit();
    });
}

fn main() -> Result<()> {
    // Reads SENTRY_DSN from the environment; unset (local runs) leaves the
    // client disabled. The environment tag carries the deploy-env id so
    // playout's issues filter alongside the rest of the fleet's. Skipping init
    // entirely is what silences a non-sending env — leaving the DSN out of
    // ClientOptions wouldn't, since apply_defaults reads SENTRY_DSN itself.
    // Init precedes the tokio runtime so the transport thread outlives every
    // worker, and the guard lives to the end of main so it flushes on exit.
    let deploy_env = deployment_env();
    let _sentry = sends_to_sentry(&deploy_env).then(|| {
        sentry::init(
            sentry::ClientOptions::new()
                .release(format!("playout@{VERSION}"))
                .environment(deploy_env.clone()),
        )
    });
    // One binary serves per-platform deployments (playout-youtube,
    // playout-twitch) sharing one Sentry project; the `platform` tag makes
    // twitch vs youtube errors filterable within it, matching the Go fleet.
    let platform = env_or("STREAM_PLATFORM", "youtube");
    sentry::configure_scope(|scope| scope.set_tag("platform", &platform));
    run(platform, deploy_env)
}

#[tokio::main]
async fn run(platform: String, deployment_env: String) -> Result<()> {
    use sentry_tracing::{BreadcrumbLayer, ErrorLayer, SpanLayer};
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
        // INFO+ spans become Sentry spans, ERROR events become Sentry events, and
        // WARN/INFO attach as breadcrumbs. The breadcrumb layer goes first so a
        // breadcrumb lands on the event it precedes.
        .with(SpanLayer::new().with_filter(LevelFilter::INFO))
        .with(BreadcrumbLayer::new().with_filter(filter_fn(|metadata| {
            matches!(*metadata.level(), Level::WARN | Level::INFO)
        })))
        .with(ErrorLayer::new().with_filter(LevelFilter::ERROR))
        .init();
    info!(version = VERSION, sha = SHA, "playout starting");

    let video_dir = env_or("VIDEO_DIR", "/opt/data/Dashcam/_all");
    let output = env_or("OUTPUT", "rtsp"); // rtsp | window | both
    let rtsp_url = env_or("RTSP_URL", "rtsp://localhost:8554/dashcam");
    let encoder_name = env_or("ENCODER", "x264enc");
    let nats_env = env_or("ENV", "development");
    let nats_url = env_or("NATS_URL", "nats://localhost:4222");
    // The deploy env labels playout's series, so they share the dashboards'
    // env filter with the Go fleet's.
    let meter_provider = otlp::init("playout", &platform, &deployment_env);

    let files = scan_video_dir(&video_dir)?;
    let parked_dirs: Vec<PathBuf> = env_or("PARKED_DIRS", "")
        .split(',')
        .filter(|d| !d.is_empty())
        .map(PathBuf::from)
        .collect();
    let corpora: Vec<&'static str> = files
        .iter()
        .map(|f| player::corpus_of(f.strip_prefix(&video_dir).unwrap_or(f)))
        .collect();
    let mode = boot_mode(&env_or("CORPORA", "s1"), &corpora);
    info!(
        clips = files.len(),
        video_dir = %video_dir,
        ?parked_dirs,
        ?mode,
        output = %output,
        encoder = %encoder_name,
        "playlist ready"
    );

    let passthrough = encoder_name == "passthrough";
    let (publish, window) = tee_branches(&output, passthrough)?;

    let http_listener = http::bind().await?;

    gst::init()?;
    let pipeline = gst::Pipeline::new();

    // concat splices the per-clip decode bins into one continuous stream:
    // it rewrites each clip's segment so downstream running time never
    // resets, which is exactly what the encoder needs to stay unbroken.
    let concat = gst::ElementFactory::make("concat").build()?;
    let tee = gst::ElementFactory::make("tee").build()?;

    // Output-frame telemetry, tapped once at the tee's sink pad — upstream of
    // the branch split, so it counts frames regardless of how many outputs are
    // wired. Every buffer here is one frame: raw video in the decoded path,
    // one parsed H.264 access unit in passthrough. rate(playout_output_frames_total)
    // is the true output fps. A timestamp jump past the gap threshold is a frame
    // the viewer saw stall or drop — concat keeps running time continuous across
    // splices, so a gap means a real hitch, not a boundary.
    // Gap detection keys off DTS: in passthrough the buffers arrive in decode
    // order, where PTS is non-monotonic (B-frame reorder) and would false-fire
    // on every reordered frame — DTS is monotonic, so a jump is a genuine late
    // frame. Raw video carries no DTS, so dts_or_pts falls back to PTS, which
    // is already in presentation order there.
    // ponytail: thresholds hard-coded for the corpus's fixed 1080p60; derive
    // from the caps framerate if playout ever runs a non-60 stream.
    const FRAME_INTERVAL_NS: u64 = 1_000_000_000 / 60;
    const GAP_THRESHOLD_NS: u64 = FRAME_INTERVAL_NS * 3 / 2;
    let last_ts = AtomicU64::new(u64::MAX);
    tee.static_pad("sink")
        .expect("tee always has a static sink pad")
        .add_probe(gst::PadProbeType::BUFFER, move |_, info| {
            if let Some(gst::PadProbeData::Buffer(ref buf)) = info.data {
                telemetry::record_output_frame();
                if let Some(ts) = buf.dts_or_pts() {
                    let prev = last_ts.swap(ts.nseconds(), Ordering::Relaxed);
                    if is_frame_gap(prev, ts.nseconds(), GAP_THRESHOLD_NS) {
                        telemetry::OUTPUT_FRAME_GAPS.add(1, telemetry::attrs());
                    }
                }
            }
            gst::PadProbeReturn::Ok
        });

    if passthrough {
        // Compressed splice: no raw-video processing exists to normalize
        // clips, so the corpus contract (uniform 1080p60, closed GOPs) is
        // the spec enforcement — a non-spec clip changes caps mid-stream.
        let q1 = gst::ElementFactory::make("queue").build()?;
        pipeline.add_many([&concat, &q1, &tee])?;
        gst::Element::link_many([&concat, &q1, &tee])?;
    } else {
        let q1 = gst::ElementFactory::make("queue").build()?;
        let convert = gst::ElementFactory::make("videoconvert").build()?;
        let q2 = gst::ElementFactory::make("queue").build()?;
        let scale = gst::ElementFactory::make("videoscale").build()?;
        let q3 = gst::ElementFactory::make("queue").build()?;
        let rate = gst::ElementFactory::make("videorate").build()?;
        let q4 = gst::ElementFactory::make("queue").build()?;
        let caps = gst::ElementFactory::make("capsfilter").build()?;
        caps.set_property(
            "caps",
            gst::Caps::builder("video/x-raw")
                .field("width", 1920i32)
                .field("height", 1080i32)
                .field("framerate", gst::Fraction::new(60, 1))
                .build(),
        );
        pipeline.add_many([
            &concat, &q1, &convert, &q2, &scale, &q3, &rate, &q4, &caps, &tee,
        ])?;
        gst::Element::link_many([
            &concat, &q1, &convert, &q2, &scale, &q3, &rate, &q4, &caps, &tee,
        ])?;
    }

    // With an RTSP OUTPUT the publish attaches only when the MediaMTX path
    // allows it. Path free at boot: publish immediately (the broadcast
    // path). Path unavailable — the relay is parked (the console's chat-map
    // mode scales it to 0 without restarting playout), or another playout
    // still holds the path (a rolling deploy's outgoing pod) — run map-only
    // on the permanent fakesink, which keeps the pipeline playing so the
    // console map still advances off the NATS playhead, and let the acquirer
    // attach the publish the moment the path frees.
    let out = publish
        .then(|| {
            publish::Output::new(
                pipeline.clone(),
                tee.clone(),
                encoder_name.clone(),
                rtsp_url.clone(),
            )
        })
        .transpose()?;
    if let Some(out) = &out {
        if watchdog::path_free(&rtsp_url).await {
            out.attach_publish()?;
        } else {
            info!(rtsp_url = %rtsp_url, "publish path unavailable; starting map-only");
            out.wake();
        }
        tokio::spawn(Arc::clone(out).run_acquirer());
    }
    if window {
        publish::link_branch(&pipeline, &tee, &make_window_branch()?)?;
    }

    let player: SharedPlayer = Arc::new(Player {
        pipeline: pipeline.clone(),
        concat,
        files,
        parked_dirs,
        corpora,
        mode: Mutex::new(mode),
        riding: Mutex::new(None),
        clips: Mutex::new(Vec::new()),
        passthrough,
        recoveries: AtomicUsize::new(0),
        doomed: Mutex::new(Vec::new()),
        durations: Mutex::new(HashMap::new()),
    });

    // Control plane is best-effort: if NATS is down, playout still loops the
    // corpus — it just can't be commanded or resume its exact spot.
    let control = nats::connect(nats_env, platform, nats_url)
        .await
        .map(Arc::new);
    let resume = match &control {
        Some(c) => c.resume_target(&player).await,
        None => None,
    };

    // Active clip + prerolled next; every EOS tops the pair back up.
    // Cold boot (no resume state) starts on a random clip; otherwise every
    // clean deploy replays the same first clip on stream.
    let (first, offset) = resume.unwrap_or_else(|| (player.random_index(), 0));
    player.spawn(first, offset);
    player.spawn(player.next_after(first), 0);

    telemetry::spawn_recorder(player.clone());
    tokio::spawn(http::run(http_listener, player.clone()));
    if let Some(control) = control {
        tokio::spawn(control.clone().run_commands(player.clone()));
        tokio::spawn(control.run_ticker(player.clone(), Duration::from_secs(5)));
    }

    let main_loop = glib::MainLoop::new(None, false);

    // stdin commands: `j` = jump to the prerolled clip, `q` = clean shutdown.
    // EOF is ignored so a detached stdin (a container) doesn't stop playback.
    let player_stdin = Arc::clone(&player);
    let loop_stdin = main_loop.clone();
    std::thread::spawn(move || {
        for line in std::io::stdin().lines() {
            let Ok(line) = line else { break };
            match line.trim() {
                "j" => {
                    let player = Arc::clone(&player_stdin);
                    glib::idle_add_once(move || player.jump());
                }
                "q" => {
                    loop_stdin.quit();
                    break;
                }
                _ => {}
            }
        }
    });

    // k8s stops the pod with SIGTERM: quit the main loop so the pipeline
    // drops to Null below, which tears down the RTSP publish cleanly.
    let loop_signal = main_loop.clone();
    tokio::spawn(async move {
        let mut term = signal(SignalKind::terminate()).expect("installing SIGTERM handler");
        let mut int = signal(SignalKind::interrupt()).expect("installing SIGINT handler");
        tokio::select! {
            _ = term.recv() => info!("SIGTERM received, shutting down"),
            _ = int.recv() => info!("SIGINT received, shutting down"),
        }
        loop_signal.quit();
    });

    let failed = Arc::new(AtomicBool::new(false));
    let fatal = {
        let failed = failed.clone();
        let main_loop = main_loop.clone();
        move || {
            give_up(&failed, &main_loop, TEARDOWN_GRACE, || {
                std::process::exit(1)
            })
        }
    };
    let fatal_bus = fatal.clone();
    let player_bus = Arc::clone(&player);
    let out_bus = out.clone();
    let bus = pipeline.bus().unwrap();
    let _watch = bus.add_watch(move |_, msg| {
        match msg.view() {
            gst::MessageView::Error(err) => {
                let src = err.src().map(|s| s.path_string()).unwrap_or_default();
                if err.src().is_some_and(|s| player_bus.on_clip_error(s)) {
                    warn!(
                        src = %src,
                        err = %err.error(),
                        debug = ?err.debug(),
                        "clip error absorbed"
                    );
                } else if err
                    .src()
                    .is_some_and(|s| out_bus.as_ref().is_some_and(|o| o.on_error(s)))
                {
                    warn!(
                        src = %src,
                        err = %err.error(),
                        debug = ?err.debug(),
                        "publish error absorbed; map-only until the path frees"
                    );
                } else {
                    error!(
                        src = %src,
                        err = %err.error(),
                        debug = ?err.debug(),
                        "pipeline error"
                    );
                    fatal_bus();
                }
            }
            gst::MessageView::Eos(_) => {
                // Clip EOS is dropped at the concat pads; this should be
                // unreachable for a 24/7 stream.
                error!("unexpected end of stream");
                fatal_bus();
            }
            _ => {}
        }
        glib::ControlFlow::Continue
    })?;

    // The DESCRIBE watchdog exits non-zero when a live publish dies without
    // a bus error to show for it (rtspclientsink in RECORD mode never proves
    // data flow), so k8s restarts us. It self-gates on the publish flag:
    // map-only stretches — relay parked, or waiting out another publisher —
    // are legitimately publisher-less and must not trip it. The window-only
    // local mode has no relay to watch.
    if let Some(out) = &out {
        tokio::spawn(watchdog::run(
            rtsp_url.clone(),
            out.publishing_flag(),
            fatal.clone(),
        ));
    }

    // The frame watchdog covers the wedge every other check reads as healthy:
    // the pipeline holds PLAYING and its RTSP session, the clock-derived
    // playhead keeps ticking, and no frame leaves the tee. Ungated — frames
    // flow in every output mode, map-only included.
    tokio::spawn(watchdog::run_frames(telemetry::output_frames, fatal));

    pipeline.set_state(gst::State::Playing)?;
    player.mark_active();
    main_loop.run();
    pipeline.set_state(gst::State::Null)?;

    if let Some(provider) = meter_provider {
        let _ = provider.shutdown();
    }

    if failed.load(Ordering::SeqCst) {
        bail!("pipeline failed");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{boot_mode, give_up, is_frame_gap, scan_video_dir, sends_to_sentry, tee_branches};

    /// The clean exit is asked for at once; the hard one waits out the grace
    /// and then fires whether or not anything is still listening — here
    /// nothing is, since no one runs this main loop, which is the stuck case.
    #[test]
    fn giving_up_exits_outright_when_the_teardown_never_finishes() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        let failed = AtomicBool::new(false);
        let main_loop = gstreamer::glib::MainLoop::new(None, false);
        let (exit, exited) = std::sync::mpsc::channel();
        let grace = Duration::from_millis(200);
        let asked = Instant::now();
        give_up(&failed, &main_loop, grace, move || {
            exit.send(Instant::now()).unwrap()
        });
        assert!(failed.load(Ordering::SeqCst));
        let at = exited.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(at - asked >= grace, "exited before the grace ran out");
    }

    /// The boot mode is what a restart plays with no word from tripbot, and
    /// the cold-boot clip is drawn from it: a mode matching no clip is a
    /// random pick over nothing, a modulo-by-zero panic before first frame.
    #[test]
    fn boot_mode_always_matches_a_clip() {
        let corpora = ["s1", "s1", "s2"];
        assert_eq!(boot_mode("s1", &corpora), ["s1"]);
        assert_eq!(boot_mode(" s2 ,s1", &corpora), ["s1", "s2"]);
        // A corpus not mounted here, an unknown name, or nothing at all falls
        // back to every corpus the playlist holds.
        assert_eq!(boot_mode("s2fast", &corpora), ["s1", "s2"]);
        assert_eq!(boot_mode("s3", &corpora), ["s1", "s2"]);
        assert_eq!(boot_mode("", &corpora), ["s1", "s2"]);
        // The default against a season-2-only mount.
        assert_eq!(boot_mode("s1", &["s2fast"]), ["s2fast"]);
    }

    #[test]
    fn only_prod_reports_to_sentry() {
        assert!(sends_to_sentry("prod-1"));
        assert!(!sends_to_sentry("stage-1"));
        assert!(!sends_to_sentry("development"));
        // The NATS subject env is not a deploy-env id — if the tag ever
        // regresses to it, this env must not start sending.
        assert!(!sends_to_sentry("production"));
    }

    #[test]
    fn output_picks_tee_branches_and_passthrough_only_publishes() {
        assert_eq!(tee_branches("rtsp", false).unwrap(), (true, false));
        assert_eq!(tee_branches("window", false).unwrap(), (false, true));
        assert_eq!(tee_branches("both", false).unwrap(), (true, true));
        assert_eq!(tee_branches("rtsp", true).unwrap(), (true, false));
        assert!(tee_branches("window", true).is_err());
        assert!(tee_branches("both", true).is_err());
        assert!(tee_branches("RTSP", false).is_err());
        assert!(tee_branches("", false).is_err());
    }

    #[test]
    fn frame_gap_detection() {
        let interval = 1_000_000_000u64 / 60; // 16.67ms
        let threshold = interval * 3 / 2;
        assert!(!is_frame_gap(u64::MAX, 12345, threshold)); // first buffer
        assert!(!is_frame_gap(0, interval, threshold)); // steady 60fps step
        // Either side of the threshold: the widest step that is still not a gap,
        // and the narrowest one that is. A drifting comparison shows up here
        // before it shows up as a miscounted stall on the dashboard.
        assert!(!is_frame_gap(0, threshold, threshold));
        assert!(is_frame_gap(0, threshold + 1, threshold));
        assert!(is_frame_gap(0, interval * 2, threshold)); // a frame missing
        assert!(!is_frame_gap(interval * 5, interval * 4, threshold)); // non-increasing timestamp
        // Late frames near the u64 ceiling must not wrap into a false negative.
        assert!(!is_frame_gap(u64::MAX - 1, u64::MAX, threshold));
    }

    #[test]
    fn scan_walks_subdirs_case_insensitively() {
        let root = std::env::temp_dir().join(format!("playout-scan-test-{}", std::process::id()));
        let sub = root.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(root.join("a.MP4"), b"").unwrap();
        std::fs::write(sub.join("b.mp4"), b"").unwrap();
        std::fs::write(sub.join("notes.txt"), b"").unwrap();

        let files = scan_video_dir(root.to_str().unwrap()).unwrap();
        let names: Vec<_> = files
            .iter()
            .map(|p| p.file_name().unwrap().to_str().unwrap().to_string())
            .collect();
        assert_eq!(names, ["a.MP4", "b.mp4"]);

        std::fs::remove_dir_all(&root).unwrap();
        assert!(scan_video_dir(root.to_str().unwrap()).is_err());
    }
}
