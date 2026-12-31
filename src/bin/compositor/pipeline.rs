//! The compositing pipeline: a black base layer, the dashcam relay and the
//! HUD page mixed into one picture, a silent base and the background-audio
//! bed mixed into one track, and a detachable encode-and-push branch.
//!
//! Everything that can fail or change at runtime is a bin attached to an
//! always-running core. The two mixers are fed by permanent live test sources
//! and drained by permanent clock-paced fakesinks, so the core keeps time with
//! no input and no output: a source that errors, ends or is repointed is
//! removed and rebuilt on its own, and the stream output comes and goes
//! without the picture stopping.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use gst::prelude::*;
use gstreamer as gst;
use serde_json::{Map, Value, json};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

use crate::dynamics::{CHANNELS, Dynamics, RATE};
use crate::{otlp, telemetry};

/// How long a failed source or a dropped stream output waits before its next
/// attempt.
const RETRY: Duration = Duration::from_secs(2);
/// A stream output that held this long was up: its next failure starts a new
/// streak rather than extending the last one.
const OUTPUT_HELD: Duration = Duration::from_secs(30);
/// How long the bed may go unmetered before a zero reading is sent for it.
const METER_GAP: Duration = Duration::from_millis(500);

/// How long past its last buffer's running time an ended source keeps its
/// mixer pad.
// shortcut: a fixed wait well past the mixers' latency rather than asking the
// pad whether it has drained (`AggregatorPad::is_eos`, in gstreamer-base);
// raise it if `min-upstream-latency` ever comes near it.
const DRAIN: gst::ClockTime = gst::ClockTime::from_seconds(2);

/// Input names on the control socket. The bed's is the one tripbot addresses.
pub const HUD: &str = "HUD";
pub const BED: &str = "Background Audio";
const DASHCAM: &str = "Dashcam";

/// obs-websocket event subscription bits for the events raised here.
pub const SUB_OUTPUTS: u32 = 1 << 6;
pub const SUB_MEDIA_INPUTS: u32 = 1 << 8;
pub const SUB_INPUT_VOLUME_METERS: u32 = 1 << 16;

const PREVIEW_WIDTH: u32 = 640;

#[derive(Clone, Debug)]
pub struct Event {
    pub intent: u32,
    pub kind: &'static str,
    pub data: Value,
}

#[derive(Clone, Debug)]
pub struct Config {
    /// The scene's size. A vertical program is this scene turned a quarter
    /// turn clockwise, so it goes out `height` wide and `width` tall.
    pub width: u32,
    pub height: u32,
    pub vertical: bool,
    pub fps: u32,
    pub audio_kbps: u32,
    /// Launch fragments for the three stages that differ between a software
    /// run and one that keeps frames on the GPU.
    pub mixer: String,
    pub decode: String,
    pub encode: String,
    pub dashcam_url: String,
    pub hud_url: String,
    pub bed_volume: f64,
    pub bed_settings: Map<String, Value>,
    pub stream_server: String,
    pub stream_key: String,
}

/// A request the control socket refuses, as an obs-websocket status code and
/// a comment.
pub type Refusal = (u16, String);

fn refuse<T>(code: u16, comment: impl Into<String>) -> Result<T, Refusal> {
    Err((code, comment.into()))
}

/// One runtime-replaceable source feeding a mixer.
struct Slot {
    name: &'static str,
    mixer: gst::Element,
    /// Layer order and on-canvas size, for the video slots.
    layer: Option<(u32, i32, i32)>,
    /// The source's timestamps start at zero (a file, an HTTP stream) rather
    /// than following the pipeline clock, so they are shifted to "now" when
    /// the source joins a pipeline that has been running for a while.
    from_zero: bool,
    desc: Option<String>,
    live: Option<(gst::Element, gst::Pad)>,
    /// Sources that ended while the mixer still held their last buffers, each
    /// with the running time its pad is released at.
    draining: Vec<(gst::Element, gst::Pad, gst::ClockTime)>,
    /// The running time the last ended source's sound stops at. A start
    /// before then joins there, so one pass or track follows the other with
    /// neither a hole nor an overlap.
    tail_end: Option<gst::ClockTime>,
    retry_at: Option<Instant>,
    /// Failures in a row; the source's first buffer clears it.
    fails: Arc<AtomicU32>,
    /// Applied ahead of a source's `fader`. Kept across sources, so a loop
    /// point does not restart the envelope.
    dynamics: Arc<Mutex<Dynamics>>,
    media_state: &'static str,
}

impl Slot {
    fn new(name: &'static str, mixer: &gst::Element) -> Self {
        Slot {
            name,
            mixer: mixer.clone(),
            layer: None,
            from_zero: false,
            desc: None,
            live: None,
            draining: Vec::new(),
            tail_end: None,
            retry_at: None,
            fails: Arc::default(),
            dynamics: Arc::default(),
            media_state: "OBS_MEDIA_STATE_NONE",
        }
    }

    fn owns(&self, src: &gst::Object) -> bool {
        self.live.as_ref().is_some_and(|(bin, _)| {
            src == bin.upcast_ref::<gst::Object>() || src.has_as_ancestor(bin)
        })
    }

    fn stop(&mut self, pipeline: &gst::Pipeline) {
        if let Some((bin, pad)) = self.live.take() {
            self.remove(pipeline, &bin, &pad);
        }
    }

    fn remove(&self, pipeline: &gst::Pipeline, bin: &gst::Element, pad: &gst::Pad) {
        // Release first: it flushes the mixer pad, which unblocks a source
        // thread parked in the mixer so the state change below can join it.
        self.mixer.release_request_pad(pad);
        // Locked before it stops: the pipeline re-applies its own state to
        // every child when a sink finishes starting, and would set this one
        // playing again between the two calls below.
        bin.set_locked_state(true);
        bin.set_state(gst::State::Null).ok();
        pipeline.remove(bin).ok();
    }

    /// Set aside a source that reached its end, `end` into its own running
    /// time. Its last buffers are still queued in the mixer, and releasing
    /// the pad now would drop them, so the pad stays until they have played.
    fn retire(&mut self, end: gst::ClockTime) {
        if let Some((bin, pad)) = self.live.take() {
            let offset = bin.src_pads().first().map_or(0, |src| src.offset());
            let end = end + gst::ClockTime::from_nseconds(offset.max(0) as u64);
            self.tail_end = Some(end);
            self.draining.push((bin, pad, end + DRAIN));
        }
    }

    /// Release the retired sources whose tails have played out.
    fn reap(&mut self, pipeline: &gst::Pipeline) {
        let Some(now) = pipeline.current_running_time() else {
            return;
        };
        for (bin, pad, _) in self
            .draining
            .extract_if(.., |(_, _, at)| *at <= now)
            .collect::<Vec<_>>()
        {
            self.remove(pipeline, &bin, &pad);
        }
    }

    fn start(&mut self, pipeline: &gst::Pipeline) -> Result<()> {
        self.stop(pipeline);
        self.retry_at = None;
        let Some(desc) = self.desc.clone() else {
            self.media_state = "OBS_MEDIA_STATE_NONE";
            return Ok(());
        };
        self.media_state = "OBS_MEDIA_STATE_OPENING";
        // Ghosted by hand: the parser's own ghosting would also wrap the
        // not-yet-linked input of whatever follows a decoder, and the
        // decoder's pads could then never link to it.
        let parsed = gst::parse::bin_from_description(&desc, false)
            .with_context(|| format!("building {}", self.name))?;
        let out = parsed
            .by_name("out")
            .and_then(|out| out.static_pad("src"))
            .with_context(|| format!("{} has no output pad", self.name))?;
        if let Some(pad) = parsed
            .by_name("fader")
            .and_then(|fader| fader.static_pad("sink"))
        {
            let dynamics = self.dynamics.clone();
            pad.add_probe(gst::PadProbeType::BUFFER, move |_, info| {
                if let Some(gst::PadProbeData::Buffer(buf)) = &mut info.data
                    && let Ok(mut audio) = buf.make_mut().map_writable()
                {
                    dynamics.lock().unwrap().process(&mut audio);
                }
                gst::PadProbeReturn::Ok
            });
        }
        // The bus loop decides whether a source that ends loops, ends or is
        // replaced, so end of stream is reported there along with the running
        // time the last buffer ended at. A source that starts from zero is a
        // file with an end worth hearing: its end of stream goes on to the
        // mixer pad, which plays out what it holds and is then retired. A
        // live source's is dropped — its pad is released at once.
        let owner = parsed.downgrade();
        let (drains, end) = (self.from_zero, AtomicU64::new(0));
        let probed = gst::PadProbeType::BUFFER | gst::PadProbeType::EVENT_DOWNSTREAM;
        let (name, fails) = (self.name, self.fails.clone());
        let labels = telemetry::input_attrs(name);
        out.add_probe(probed, move |pad, info| {
            match &info.data {
                Some(gst::PadProbeData::Buffer(buf)) => {
                    telemetry::INPUT_BUFFERS.add(1, &labels);
                    let streak = fails.swap(0, Ordering::Relaxed);
                    if streak > 0 {
                        info!(input = name, streak, "source recovered");
                    }
                    let segment = pad.sticky_event::<gst::event::Segment>(0);
                    let start = segment
                        .as_ref()
                        .and_then(|s| s.segment().downcast_ref::<gst::ClockTime>())
                        .zip(buf.pts())
                        .and_then(|(s, pts)| s.to_running_time(pts));
                    if let Some(start) = start {
                        let stop = start + buf.duration().unwrap_or(gst::ClockTime::ZERO);
                        end.store(stop.nseconds(), Ordering::Relaxed);
                    }
                }
                Some(gst::PadProbeData::Event(ev)) if ev.type_() == gst::EventType::Eos => {
                    if let Some(bin) = owner.upgrade() {
                        let ended = gst::Structure::builder("slot-ended")
                            .field("end", end.load(Ordering::Relaxed))
                            .build();
                        bin.post_message(
                            gst::message::Application::builder(ended).src(&bin).build(),
                        )
                        .ok();
                    }
                    if !drains {
                        return gst::PadProbeReturn::Drop;
                    }
                }
                _ => {}
            }
            gst::PadProbeReturn::Ok
        });
        let src = gst::GhostPad::with_target(&out)?;
        src.set_active(true)?;
        parsed.add_pad(&src)?;
        let bin: gst::Element = parsed.upcast();
        if self.from_zero
            && let Some(now) = pipeline.current_running_time()
        {
            let at = self.tail_end.take().map_or(now, |end| end.max(now));
            src.set_offset(at.nseconds() as i64);
        }
        let pad = self
            .mixer
            .request_pad_simple("sink_%u")
            .context("mixer refused a new input")?;
        if let Some((zorder, width, height)) = self.layer {
            pad.set_property("zorder", zorder);
            pad.set_property("width", width);
            pad.set_property("height", height);
        }
        let linked = pipeline
            .add(&bin)
            .map_err(anyhow::Error::from)
            .and_then(|()| src.link(&pad).map(drop).map_err(anyhow::Error::from))
            .and_then(|()| bin.sync_state_with_parent().map_err(anyhow::Error::from));
        self.live = Some((bin, pad));
        if let Err(e) = linked {
            self.stop(pipeline);
            return Err(e).with_context(|| format!("attaching {}", self.name));
        }
        Ok(())
    }

    /// Start now, or schedule another attempt when the source cannot be built.
    fn start_or_retry(&mut self, pipeline: &gst::Pipeline) {
        if let Err(e) = self.start(pipeline) {
            self.fail(&format!("{e:#}"));
        }
    }

    /// Record a failure and schedule the next attempt. A source that stays
    /// down is retried every `RETRY` but warned about only on failures 1, 2,
    /// 4, 8, … of the streak, so a day of outage is a dozen lines, not 43,000.
    fn fail(&mut self, err: &str) {
        telemetry::INPUT_FAILURES.add(1, &telemetry::input_attrs(self.name));
        let streak = self.fails.fetch_add(1, Ordering::Relaxed) + 1;
        if streak.is_power_of_two() {
            warn!(input = self.name, err, streak, "source failed");
        } else {
            debug!(input = self.name, err, streak, "source failed");
        }
        self.media_state = "OBS_MEDIA_STATE_ERROR";
        self.retry_at = Some(Instant::now() + RETRY);
    }
}

#[derive(Default)]
struct OutputCounters {
    /// Video frames handed to the output, and those that made it past its
    /// leaky queue into the encoder; the difference was shed under congestion.
    offered: AtomicU64,
    encoded: AtomicU64,
    bytes: AtomicU64,
}

struct Output {
    bin: gst::Element,
    queue: gst::Element,
    tee_pads: Vec<(gst::Element, gst::Pad)>,
    attached_at: Instant,
}

/// The failure streak after an output that lasted `held` fails, given the
/// streak before it. An ingest that stays down is retried every `RETRY` and
/// warned about on failures 1, 2, 4, 8, … of the streak, as a source is.
fn output_streak(prev: u32, held: Duration) -> u32 {
    if held >= OUTPUT_HELD { 1 } else { prev + 1 }
}

struct Inner {
    dashcam: Slot,
    hud: Slot,
    bed: Slot,
    hud_url: String,
    bed_settings: Map<String, Value>,
    stream_server: String,
    stream_key: String,
    /// The stream is meant to be up: set by StartStream, cleared by
    /// StopStream. While it is set, a dropped output is retried.
    want_stream: bool,
    output: Option<Output>,
    output_retry_at: Option<Instant>,
    /// Consecutive output failures, none of them after a spell up.
    output_fails: u32,
    stream_since: Option<Instant>,
    cpu_sample: Option<(Instant, f64)>,
    fps_sample: Option<(Instant, u64)>,
    /// When the bed's level was last reported, measured or zero.
    metered_at: Instant,
}

pub struct Compositor {
    pipeline: gst::Pipeline,
    cfg: Config,
    video_tee: gst::Element,
    audio_tee: gst::Element,
    preview: gst::Element,
    pub events: broadcast::Sender<Event>,
    frames: Arc<AtomicU64>,
    render_skipped: Arc<AtomicU64>,
    counters: Arc<OutputCounters>,
    /// Times the bus loop has come round (see `run`).
    passes: AtomicU64,
    inner: Mutex<Inner>,
}

/// The file or network location a media source's settings name, as a URI.
/// These are the ffmpeg_source keys tripbot writes.
pub fn media_uri(settings: &Map<String, Value>) -> Option<String> {
    let text = |key: &str| {
        settings
            .get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    };
    if settings
        .get("is_local_file")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        let path = text("local_file")?;
        gst::glib::filename_to_uri(path, None).ok().map(Into::into)
    } else {
        text("input").map(str::to_string)
    }
}

/// The publish URL for an ingest server and a stream key.
pub fn stream_url(server: &str, key: &str) -> Option<String> {
    if server.is_empty() || key.is_empty() {
        return None;
    }
    Some(format!("{}/{}", server.trim_end_matches('/'), key))
}

/// A value as a quoted launch-description string. Locations arrive from
/// config and from the control socket; unescaped, a quote in one would end
/// the string and let the rest be parsed as pipeline elements.
fn quoted(value: &str) -> String {
    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
}

/// How many frames are absent between two consecutive output timestamps.
fn frames_missing(prev_ns: u64, pts_ns: u64, interval_ns: u64) -> u64 {
    let steps = (pts_ns.saturating_sub(prev_ns) + interval_ns / 2) / interval_ns.max(1);
    steps.saturating_sub(1)
}

/// A `level` reading in dB as the linear multiplier obs-websocket reports.
fn db_to_mul(db: f64) -> f64 {
    if db.is_finite() {
        10f64.powf(db / 20.0)
    } else {
        0.0
    }
}

impl Compositor {
    pub fn new(cfg: Config) -> Result<Arc<Self>> {
        let (w, h, fps) = (cfg.width, cfg.height, cfg.fps);
        // A VA mixer's frames stay in GPU memory through to the encoder, so
        // the stages between the two take them there: the turn is done by
        // the GPU, and only the preview's one frame a second is downloaded.
        let va = cfg.mixer.starts_with("va");
        let mem = if va { "(memory:VAMemory)" } else { "" };
        let download = if va { "vapostproc ! " } else { "" };
        let (turn, out_w, out_h) = match (cfg.vertical, va) {
            (false, _) => (String::new(), w, h),
            (true, false) => ("! videoflip method=clockwise ".to_owned(), h, w),
            (true, true) => (
                format!(
                    "! vapostproc video-direction=90r ! video/x-raw{mem},width={h},height={w} "
                ),
                h,
                w,
            ),
        };
        let preview_h = PREVIEW_WIDTH * out_h / out_w;
        // async=false on every permanent sink: none of them may gate the
        // pipeline reaching PLAYING on data that a broken source never sends.
        // The base layer is there to keep the mixer in time, not to be seen:
        // the mixer's own background fills the canvas, so it is a few pixels
        // rather than a full frame generated and copied on every tick.
        let desc = format!(
            "videotestsrc is-live=true pattern=black \
               ! video/x-raw,width=16,height=16,framerate={fps}/1 \
               ! {mixer} name=vmix ! video/x-raw{mem},width={w},height={h},framerate={fps}/1 {turn}! tee name=vtee \
             vtee. ! queue ! fakesink sync=true async=false \
             vtee. ! queue leaky=downstream max-size-buffers=2 ! videorate drop-only=true max-rate=1 \
               ! {download}videoscale ! videoconvert ! video/x-raw,width={PREVIEW_WIDTH},height={preview_h} \
               ! jpegenc quality=70 ! fakesink name=preview sync=false async=false enable-last-sample=true \
             audiotestsrc is-live=true wave=silence ! audio/x-raw,rate=48000,channels=2 \
               ! audiomixer name=amix ! audio/x-raw,rate=48000,channels=2 ! tee name=atee \
             atee. ! queue ! fakesink sync=true async=false",
            mixer = cfg.mixer,
        );
        let pipeline = gst::parse::launch(&desc)
            .context("building the core pipeline")?
            .downcast::<gst::Pipeline>()
            .map_err(|_| anyhow::anyhow!("core description did not parse to a pipeline"))?;
        let by_name = |name: &str| {
            pipeline
                .by_name(name)
                .with_context(|| format!("no element {name}"))
        };
        let (vmix, amix) = (by_name("vmix")?, by_name("amix")?);
        // Sources join after the mixers are running; without a floor, the
        // first one with latency of its own (the RTSP jitterbuffer) would
        // arrive late on every buffer until the pipeline renegotiated.
        for mixer in [&vmix, &amix] {
            mixer.set_property("min-upstream-latency", gst::ClockTime::from_mseconds(500));
        }

        // The mixer stamps consecutive frames one interval apart, so a wider
        // step between two of them is exactly the frames it fell behind on
        // and dropped.
        let frames = Arc::new(AtomicU64::new(0));
        let render_skipped = Arc::new(AtomicU64::new(0));
        let (counted, skipped) = (frames.clone(), render_skipped.clone());
        let interval_ns = 1_000_000_000 / u64::from(fps);
        // u64::MAX until the first frame: the probe runs on the mixer's
        // streaming thread only, the atomic is just what `Fn` allows.
        let last_pts = AtomicU64::new(u64::MAX);
        vmix.static_pad("src")
            .context("mixer has no src pad")?
            .add_probe(gst::PadProbeType::BUFFER, move |_, info| {
                counted.fetch_add(1, Ordering::Relaxed);
                telemetry::FRAMES.add(1, otlp::attrs());
                if let Some(gst::PadProbeData::Buffer(buf)) = &info.data
                    && let Some(pts) = buf.pts().map(gst::ClockTime::nseconds)
                {
                    let prev = last_pts.swap(pts, Ordering::Relaxed);
                    if prev != u64::MAX {
                        skipped
                            .fetch_add(frames_missing(prev, pts, interval_ns), Ordering::Relaxed);
                    }
                }
                gst::PadProbeReturn::Ok
            });

        let layer = |z| Some((z, w as i32, h as i32));
        let mut dashcam = Slot::new(DASHCAM, &vmix);
        dashcam.layer = layer(1);
        if !cfg.dashcam_url.is_empty() {
            dashcam.desc = Some(format!(
                "rtspsrc location={} protocols=tcp latency=200 \
                   ! rtph264depay ! h264parse ! {} ! queue name=out",
                quoted(&cfg.dashcam_url),
                cfg.decode
            ));
        }
        let mut hud = Slot::new(HUD, &vmix);
        hud.layer = layer(2);
        let mut bed = Slot::new(BED, &amix);
        bed.from_zero = true;

        let mut inner = Inner {
            dashcam,
            hud,
            bed,
            hud_url: cfg.hud_url.clone(),
            bed_settings: cfg.bed_settings.clone(),
            stream_server: cfg.stream_server.clone(),
            stream_key: cfg.stream_key.clone(),
            want_stream: false,
            output: None,
            output_retry_at: None,
            output_fails: 0,
            stream_since: None,
            cpu_sample: None,
            fps_sample: None,
            metered_at: Instant::now(),
        };
        inner.hud.desc = hud_desc(&inner.hud_url);
        inner.bed.desc = bed_desc(&inner.bed_settings, cfg.bed_volume);

        let (events, _) = broadcast::channel(256);
        Ok(Arc::new(Compositor {
            video_tee: by_name("vtee")?,
            audio_tee: by_name("atee")?,
            preview: by_name("preview")?,
            pipeline,
            cfg,
            events,
            frames,
            render_skipped,
            counters: Arc::default(),
            passes: AtomicU64::new(0),
            inner: Mutex::new(inner),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn emit(&self, intent: u32, kind: &'static str, data: Value) {
        // No subscriber is the normal case between client connections.
        self.events.send(Event { intent, kind, data }).ok();
    }

    /// Start the core and every configured source.
    pub fn play(&self) -> Result<()> {
        self.pipeline
            .set_state(gst::State::Playing)
            .context("starting the core pipeline")?;
        let mut inner = self.lock();
        let Inner {
            dashcam, hud, bed, ..
        } = &mut *inner;
        for slot in [dashcam, hud, bed] {
            slot.start_or_retry(&self.pipeline);
        }
        Ok(())
    }

    /// Frames the mixer has produced since the process started.
    pub fn frames(&self) -> u64 {
        self.frames.load(Ordering::Relaxed)
    }

    /// Times the bus loop has come round: about five a second, and none while
    /// a repair it is making (stopping a source, detaching the output) hangs.
    pub fn passes(&self) -> u64 {
        self.passes.load(Ordering::Relaxed)
    }

    pub fn shutdown(&self) {
        self.pipeline.set_state(gst::State::Null).ok();
    }

    /// Drive the pipeline's bus until it fails for good: route each error to
    /// the source or output that owns it, run the retries, and turn level
    /// readings and end-of-media into control-socket events.
    pub fn run(&self) -> Result<()> {
        let bus = self.pipeline.bus().context("pipeline has no bus")?;
        loop {
            if let Some(msg) = bus.timed_pop(gst::ClockTime::from_mseconds(200)) {
                self.on_message(&msg)?;
            }
            self.retry_due();
            self.passes.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn on_message(&self, msg: &gst::Message) -> Result<()> {
        use gst::MessageView;
        match msg.view() {
            MessageView::Error(err) => {
                let Some(src) = msg.src() else {
                    bail!("pipeline error: {}", err.error())
                };
                let detail = format!("{} ({})", err.error(), err.debug().unwrap_or_default());
                let mut inner = self.lock();
                if inner
                    .output
                    .as_ref()
                    .is_some_and(|o| src.has_as_ancestor(&o.bin))
                {
                    let held = inner.output.as_ref().map(|o| o.attached_at.elapsed());
                    let streak = output_streak(inner.output_fails, held.unwrap_or_default());
                    inner.output_fails = streak;
                    telemetry::OUTPUT_FAILURES.add(1, otlp::attrs());
                    if streak.is_power_of_two() {
                        warn!(err = detail, streak, "stream output failed");
                    } else {
                        debug!(err = detail, streak, "stream output failed");
                    }
                    self.detach_output(&mut inner);
                    if inner.want_stream {
                        inner.output_retry_at = Some(Instant::now() + RETRY);
                        self.stream_event(false, "OBS_WEBSOCKET_OUTPUT_RECONNECTING");
                    }
                    return Ok(());
                }
                let Inner {
                    dashcam, hud, bed, ..
                } = &mut *inner;
                for slot in [dashcam, hud, bed] {
                    if slot.owns(src) {
                        slot.stop(&self.pipeline);
                        slot.fail(&detail);
                        return Ok(());
                    }
                }
                // A bin already removed keeps posting while it shuts down.
                if !src.has_as_ancestor(&self.pipeline) {
                    debug!(err = detail, "error from a removed source");
                    return Ok(());
                }
                bail!("pipeline error from {}: {detail}", src.path_string());
            }
            MessageView::Eos(_) => bail!("core pipeline reached end of stream"),
            MessageView::Latency(_) => {
                self.pipeline.recalculate_latency().ok();
            }
            MessageView::Application(app)
                if app.structure().is_some_and(|s| s.name() == "slot-ended") =>
            {
                let Some(src) = msg.src() else { return Ok(()) };
                let end = app.structure().and_then(|s| s.get::<u64>("end").ok());
                let end = gst::ClockTime::from_nseconds(end.unwrap_or(0));
                let mut inner = self.lock();
                let looping = inner
                    .bed_settings
                    .get("looping")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let Inner {
                    dashcam, hud, bed, ..
                } = &mut *inner;
                if bed.owns(src) {
                    bed.retire(end);
                    if looping {
                        bed.start_or_retry(&self.pipeline);
                        // A loop point is not a reopen: the source was
                        // playing and, unless the restart failed, still is.
                        if bed.live.is_some() {
                            bed.media_state = "OBS_MEDIA_STATE_PLAYING";
                        }
                    } else {
                        bed.media_state = "OBS_MEDIA_STATE_ENDED";
                        info!(input = BED, "playback ended");
                        self.emit(
                            SUB_MEDIA_INPUTS,
                            "MediaInputPlaybackEnded",
                            json!({"inputName": BED}),
                        );
                    }
                } else {
                    // A live source that ends is a dropped connection.
                    for slot in [dashcam, hud] {
                        if slot.owns(src) {
                            slot.stop(&self.pipeline);
                            slot.fail("stream ended");
                        }
                    }
                }
            }
            MessageView::Element(el) => {
                let Some(s) = el.structure().filter(|s| s.name() == "level") else {
                    return Ok(());
                };
                let channel = |field: &str| -> Vec<f64> {
                    s.get::<gst::glib::ValueArray>(field)
                        .map(|a| a.iter().filter_map(|v| v.get::<f64>().ok()).collect())
                        .unwrap_or_default()
                };
                let (rms, peak) = (channel("rms"), channel("peak"));
                let levels: Vec<[f64; 3]> = rms
                    .iter()
                    .zip(&peak)
                    .map(|(r, p)| [db_to_mul(*r), db_to_mul(*p), db_to_mul(*p)])
                    .collect();
                {
                    let mut inner = self.lock();
                    inner.bed.media_state = "OBS_MEDIA_STATE_PLAYING";
                    inner.metered_at = Instant::now();
                }
                self.meter(&levels);
            }
            _ => {}
        }
        Ok(())
    }

    fn retry_due(&self) {
        let now = Instant::now();
        let mut inner = self.lock();
        let Inner {
            dashcam, hud, bed, ..
        } = &mut *inner;
        for slot in [dashcam, hud, bed] {
            slot.reap(&self.pipeline);
            if slot.retry_at.is_some_and(|at| at <= now) {
                slot.start_or_retry(&self.pipeline);
            }
        }
        // The level element only reports while the bed delivers audio. OBS
        // meters a silent input at zero, and a client watching for dead air
        // treats a missing meter as unknown rather than silent, so a bed that
        // is absent, stalled or stuck opening is metered at zero here.
        if now.duration_since(inner.metered_at) >= METER_GAP {
            inner.metered_at = now;
            self.meter(&[[0.0; 3]; 2]);
        }
        if inner.want_stream && inner.output_retry_at.is_some_and(|at| at <= now) {
            match self.attach_output(&mut inner) {
                Ok(()) => self.stream_event(true, "OBS_WEBSOCKET_OUTPUT_RECONNECTED"),
                Err(e) => {
                    warn!(err = format!("{e:#}"), "stream output failed to restart");
                    inner.output_retry_at = Some(now + RETRY);
                }
            }
        }
    }

    fn meter(&self, levels: &[[f64; 3]]) {
        self.emit(
            SUB_INPUT_VOLUME_METERS,
            "InputVolumeMeters",
            json!({"inputs": [{"inputName": BED, "inputLevelsMul": levels}]}),
        );
    }

    fn stream_event(&self, active: bool, state: &'static str) {
        self.emit(
            SUB_OUTPUTS,
            "StreamStateChanged",
            json!({"outputActive": active, "outputState": state}),
        );
    }

    /// Build the encode-and-push branch and hang it off both tees. Raw frames
    /// are shed at its leaky head queues when the ingest falls behind, so the
    /// tees never block and nothing compressed is ever dropped mid-GOP.
    fn attach_output(&self, inner: &mut Inner) -> Result<()> {
        let url = stream_url(&inner.stream_server, &inner.stream_key)
            .context("no stream server and key configured")?;
        let leaky = "leaky=downstream max-size-time=2000000000 max-size-bytes=0";
        // Raw video is megabytes a frame, so its queue is also held to half a
        // second of frames: two seconds of 1080p60 is hundreds of megabytes.
        let desc = format!(
            "queue name=vq {leaky} max-size-buffers={vframes} ! {encode} ! h264parse \
               ! flvmux name=mux streamable=true ! rtmp2sink name=rtmp sync=false \
             queue name=aq {leaky} max-size-buffers=0 ! audioconvert \
               ! avenc_aac bitrate={abr} ! aacparse ! mux.",
            vframes = (self.cfg.fps / 2).max(1),
            encode = self.cfg.encode,
            abr = self.cfg.audio_kbps * 1000,
        );
        let bin =
            gst::parse::bin_from_description(&desc, false).context("building the stream output")?;
        let part = |name: &str| {
            bin.by_name(name)
                .with_context(|| format!("output has no {name}"))
        };
        let (vq, aq, rtmp) = (part("vq")?, part("aq")?, part("rtmp")?);
        // Set as a property, never spliced into the description: the key
        // stays out of the parser and out of any logged pipeline string.
        rtmp.set_property("location", &url);

        let counters = self.counters.clone();
        let count = |pad: gst::Pad, f: fn(&OutputCounters, &gst::Buffer)| {
            let c = counters.clone();
            pad.add_probe(gst::PadProbeType::BUFFER, move |_, info| {
                if let Some(gst::PadProbeData::Buffer(buf)) = &info.data {
                    f(&c, buf);
                }
                gst::PadProbeReturn::Ok
            });
        };
        let pad_of = |el: &gst::Element, name: &str| {
            el.static_pad(name).context("element lost a static pad")
        };
        count(pad_of(&vq, "sink")?, |c, _| {
            c.offered.fetch_add(1, Ordering::Relaxed);
        });
        count(pad_of(&vq, "src")?, |c, _| {
            c.encoded.fetch_add(1, Ordering::Relaxed);
        });
        count(pad_of(&rtmp, "sink")?, |c, b| {
            c.bytes.fetch_add(b.size() as u64, Ordering::Relaxed);
        });

        let bin: gst::Element = bin.upcast();
        self.pipeline.add(&bin)?;
        // Recorded before linking so a branch that fails halfway is torn down
        // by the same path as a running one.
        inner.output = Some(Output {
            bin: bin.clone(),
            queue: vq.clone(),
            tee_pads: Vec::new(),
            attached_at: Instant::now(),
        });
        let mut link = || -> Result<()> {
            // Start the branch, then feed it: a tee pad linked to a queue that
            // has not started returns FLUSHING for whatever the tee pushes
            // next, and a mixer handed that pauses for good with no bus error.
            bin.sync_state_with_parent()?;
            for (tee, queue, name) in [
                (&self.video_tee, &vq, "video"),
                (&self.audio_tee, &aq, "audio"),
            ] {
                let ghost = gst::GhostPad::builder_with_target(&pad_of(queue, "sink")?)?
                    .name(name)
                    .build();
                ghost.set_active(true)?;
                bin.add_pad(&ghost)?;
                let pad = tee
                    .request_pad_simple("src_%u")
                    .context("tee refused a new branch")?;
                if let Some(out) = inner.output.as_mut() {
                    out.tee_pads.push((tee.clone(), pad.clone()));
                }
                pad.link(&ghost)?;
            }
            Ok(())
        };
        if let Err(e) = link() {
            self.detach_output(inner);
            return Err(e).context("attaching the stream output");
        }
        inner.output_retry_at = None;
        Ok(())
    }

    fn detach_output(&self, inner: &mut Inner) {
        if let Some(out) = inner.output.take() {
            for (tee, pad) in &out.tee_pads {
                tee.release_request_pad(pad);
            }
            // Locked for the same reason as a slot's source.
            out.bin.set_locked_state(true);
            out.bin.set_state(gst::State::Null).ok();
            self.pipeline.remove(&out.bin).ok();
        }
    }

    pub fn start_stream(&self) -> Result<(), Refusal> {
        let mut inner = self.lock();
        if inner.want_stream {
            return refuse(500, "stream output is already active");
        }
        self.counters.offered.store(0, Ordering::Relaxed);
        self.counters.encoded.store(0, Ordering::Relaxed);
        self.counters.bytes.store(0, Ordering::Relaxed);
        if let Err(e) = self.attach_output(&mut inner) {
            return refuse(702, format!("{e:#}"));
        }
        inner.want_stream = true;
        inner.output_fails = 0;
        inner.stream_since = Some(Instant::now());
        info!("stream output started");
        self.stream_event(true, "OBS_WEBSOCKET_OUTPUT_STARTED");
        Ok(())
    }

    pub fn stop_stream(&self) -> Result<(), Refusal> {
        let mut inner = self.lock();
        if !inner.want_stream {
            return refuse(501, "stream output is not active");
        }
        inner.want_stream = false;
        inner.output_retry_at = None;
        inner.stream_since = None;
        self.detach_output(&mut inner);
        info!("stream output stopped");
        self.stream_event(false, "OBS_WEBSOCKET_OUTPUT_STOPPED");
        Ok(())
    }

    pub fn stream_status(&self) -> Value {
        let inner = self.lock();
        let offered = self.counters.offered.load(Ordering::Relaxed);
        let encoded = self.counters.encoded.load(Ordering::Relaxed);
        // How full the output's head queue is: 0 while the ingest keeps up,
        // 1 once frames are being shed.
        let congestion = inner.output.as_ref().map_or(0.0, |o| {
            let level = o.queue.property::<u64>("current-level-time") as f64;
            let max = o.queue.property::<u64>("max-size-time") as f64;
            if max > 0.0 {
                (level / max).min(1.0)
            } else {
                0.0
            }
        });
        json!({
            "outputActive": inner.want_stream,
            "outputReconnecting": inner.want_stream && inner.output.is_none(),
            "outputBytes": self.counters.bytes.load(Ordering::Relaxed),
            "outputDuration": inner.stream_since.map_or(0, |t| t.elapsed().as_millis() as u64),
            "outputCongestion": congestion,
            "outputSkippedFrames": offered.saturating_sub(encoded),
            // What reached the encoder, as OBS counts a stream's frames: a
            // wedged encoder or ingest holds it still, which is what a
            // watcher of this number is looking for.
            "outputTotalFrames": encoded,
        })
    }

    pub fn set_stream_service(&self, server: &str, key: &str) {
        let mut inner = self.lock();
        inner.stream_server = server.to_string();
        inner.stream_key = key.to_string();
    }

    pub fn stats(&self) -> Value {
        let now = Instant::now();
        let total = self.frames();
        let mut inner = self.lock();
        // The rate since the previous read, so it tracks the present rather
        // than averaging over the process's whole life.
        let fps = match inner.fps_sample.replace((now, total)) {
            Some((then, before)) if now > then => {
                (total - before) as f64 / (now - then).as_secs_f64()
            }
            _ => 0.0,
        };
        let (cpu, memory_mb) = process_usage(&mut inner.cpu_sample);
        let offered = self.counters.offered.load(Ordering::Relaxed);
        let encoded = self.counters.encoded.load(Ordering::Relaxed);
        json!({
            "activeFps": fps,
            "cpuUsage": cpu,
            "memoryUsage": memory_mb,
            "renderSkippedFrames": self.render_skipped.load(Ordering::Relaxed),
            "renderTotalFrames": total,
            "outputSkippedFrames": offered.saturating_sub(encoded),
            "outputTotalFrames": offered,
        })
    }

    pub fn input_settings(&self, name: &str) -> Result<Value, Refusal> {
        let inner = self.lock();
        match name {
            HUD => Ok(json!({"url": inner.hud_url})),
            BED => Ok(Value::Object(inner.bed_settings.clone())),
            _ => refuse(600, format!("no input named {name}")),
        }
    }

    /// Repoint an input. Rebuilding the source is the whole mechanism: for the
    /// HUD that is a fresh web process, which is what a hard refresh wants.
    pub fn set_input_settings(
        &self,
        name: &str,
        settings: &Map<String, Value>,
        overlay: bool,
    ) -> Result<(), Refusal> {
        let mut inner = self.lock();
        match name {
            HUD => {
                let Some(url) = settings.get("url").and_then(Value::as_str) else {
                    return refuse(300, "HUD settings need a url");
                };
                inner.hud_url = url.to_string();
                inner.hud.desc = hud_desc(url);
                inner.hud.start_or_retry(&self.pipeline);
            }
            BED => {
                if !overlay {
                    inner.bed_settings.clear();
                }
                inner.bed_settings.extend(settings.clone());
                inner.bed.desc = bed_desc(&inner.bed_settings, self.cfg.bed_volume);
                inner.bed.start_or_retry(&self.pipeline);
            }
            _ => return refuse(600, format!("no input named {name}")),
        }
        Ok(())
    }

    pub fn media_state(&self, name: &str) -> Result<&'static str, Refusal> {
        match name {
            BED => Ok(self.lock().bed.media_state),
            _ => refuse(600, format!("no media input named {name}")),
        }
    }

    /// The newest preview still, as JPEG bytes. None until the first frame.
    pub fn preview_jpeg(&self) -> Option<Vec<u8>> {
        let sample = self
            .preview
            .property::<Option<gst::Sample>>("last-sample")?;
        let map = sample.buffer()?.map_readable().ok()?;
        Some(map.as_slice().to_vec())
    }
}

/// about:blank is how callers hard-refresh a browser source (blank, then the
/// real URL), so it maps to no source at all rather than a page load.
fn hud_desc(url: &str) -> Option<String> {
    if url.is_empty() || url == "about:blank" {
        return None;
    }
    // shortcut: BGRA pins WebKit's software output path, one CPU copy per HUD
    // frame; negotiate GL memory here when the mixer is a GL or VA one.
    Some(format!(
        "wpevideosrc location={} draw-background=false ! video/x-raw,format=BGRA ! queue name=out",
        quoted(url)
    ))
}

fn bed_desc(settings: &Map<String, Value>, volume: f64) -> Option<String> {
    let uri = media_uri(settings)?;
    // The meter sits after the fader, so it reads what the stream carries.
    Some(format!(
        "uridecodebin3 uri={} ! audioconvert ! audioresample \
           ! audio/x-raw,format=F32LE,layout=interleaved,rate={RATE},channels={CHANNELS} \
           ! volume name=fader volume={volume} \
           ! level interval=50000000 post-messages=true ! queue name=out",
        quoted(&uri)
    ))
}

/// This process's CPU use since the last call, as a percentage of one core,
/// and its resident memory in MB. Zero where /proc is not available.
fn process_usage(last: &mut Option<(Instant, f64)>) -> (f64, f64) {
    let field = |path: &str, skip_past: &str, nth: usize| -> Option<f64> {
        let text = std::fs::read_to_string(path).ok()?;
        let rest = text
            .rsplit_once(skip_past)
            .map_or(text.as_str(), |(_, rest)| rest);
        rest.split_whitespace().nth(nth)?.parse().ok()
    };
    // /proc/self/stat after the ")" closing the command name: utime and stime
    // are the 12th and 13th fields, in clock ticks (100 per second on Linux).
    let ticks = field("/proc/self/stat", ")", 11).zip(field("/proc/self/stat", ")", 12));
    let rss_pages = field("/proc/self/statm", "\0", 1).unwrap_or(0.0);
    let now = Instant::now();
    let cpu_seconds = ticks.map_or(0.0, |(user, system)| (user + system) / 100.0);
    let cpu = match last.replace((now, cpu_seconds)) {
        Some((then, before)) if now > then => {
            100.0 * (cpu_seconds - before) / (now - then).as_secs_f64()
        }
        _ => 0.0,
    };
    (cpu, rss_pages * 4096.0 / 1_048_576.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    /// Bytes in one frame (a sample for every channel) of raw audio caps.
    fn frame_bytes(caps: &gst::Caps) -> Option<usize> {
        let s = caps.structure(0)?;
        let bits: usize = s
            .get::<&str>("format")
            .ok()?
            .trim_start_matches(char::is_alphabetic)
            .get(..2)?
            .parse()
            .ok()?;
        Some(bits / 8 * s.get::<i32>("channels").ok()? as usize)
    }

    #[test]
    fn media_uri_follows_the_local_file_switch() {
        let radio = settings(
            json!({"is_local_file": false, "input": "http://radio/stream", "local_file": "/m/a.flac"}),
        );
        assert_eq!(media_uri(&radio).as_deref(), Some("http://radio/stream"));
        let local = settings(
            json!({"is_local_file": true, "input": "http://radio/stream", "local_file": "/m/a b#1.flac"}),
        );
        assert_eq!(
            media_uri(&local).as_deref(),
            Some("file:///m/a%20b%231.flac")
        );
        assert_eq!(media_uri(&settings(json!({"is_local_file": true}))), None);
        assert_eq!(media_uri(&settings(json!({}))), None);
    }

    #[test]
    fn stream_url_joins_server_and_key_and_needs_both() {
        assert_eq!(
            stream_url("rtmp://h/app/", "k").as_deref(),
            Some("rtmp://h/app/k")
        );
        assert_eq!(
            stream_url("rtmp://h/app", "k").as_deref(),
            Some("rtmp://h/app/k")
        );
        assert_eq!(stream_url("", "k"), None);
        assert_eq!(stream_url("rtmp://h/app", ""), None);
    }

    #[test]
    fn blanking_the_hud_removes_the_source() {
        assert_eq!(hud_desc("about:blank"), None);
        assert_eq!(hud_desc(""), None);
        assert!(
            hud_desc("http://onscreens/hud")
                .unwrap()
                .contains("http://onscreens/hud")
        );
    }

    #[test]
    fn quoting_keeps_a_location_one_string() {
        assert_eq!(quoted("http://a/b"), "\"http://a/b\"");
        assert_eq!(
            quoted("a\" ! fakesink name=\"x"),
            "\"a\\\" ! fakesink name=\\\"x\""
        );
        assert_eq!(quoted("a\\b"), "\"a\\\\b\"");
    }

    #[test]
    fn an_output_that_keeps_failing_extends_its_streak_until_one_holds() {
        let quick = Duration::from_secs(1);
        assert_eq!(output_streak(0, quick), 1);
        assert_eq!(output_streak(6, quick), 7);
        assert_eq!(output_streak(6, OUTPUT_HELD), 1);
    }

    #[test]
    fn a_wide_timestamp_step_counts_the_frames_between() {
        let i = 33_333_333;
        assert_eq!(frames_missing(0, i, i), 0);
        assert_eq!(frames_missing(0, i + 1_000, i), 0, "jitter is not a skip");
        assert_eq!(frames_missing(0, 2 * i, i), 1);
        assert_eq!(frames_missing(0, 5 * i, i), 4);
        assert_eq!(frames_missing(i, 0, i), 0, "a step backwards is not a skip");
    }

    #[test]
    fn a_bed_with_no_audio_is_metered_at_zero() {
        gst::init().unwrap();
        let comp = Compositor::new(Config {
            width: 160,
            height: 90,
            vertical: false,
            fps: 5,
            audio_kbps: 64,
            mixer: "compositor".into(),
            decode: String::new(),
            encode: String::new(),
            dashcam_url: String::new(),
            hud_url: String::new(),
            bed_volume: 1.0,
            bed_settings: Map::new(),
            stream_server: String::new(),
            stream_key: String::new(),
        })
        .unwrap();
        let mut events = comp.events.subscribe();
        comp.play().unwrap();
        let bus = comp.clone();
        std::thread::spawn(move || bus.run());
        let deadline = Instant::now() + Duration::from_secs(10);
        let reading = loop {
            match events.try_recv() {
                Ok(ev) if ev.kind == "InputVolumeMeters" => break ev,
                _ => {
                    assert!(Instant::now() < deadline, "no meter event for a silent bed");
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        };
        // The watchdogs read the same idle core: both counts have to climb
        // with no source and no output, or the process would be restarted.
        while comp.frames() < 3 || comp.passes() < 3 {
            assert!(
                Instant::now() < deadline,
                "an idle compositor stood still: {} frames, {} bus-loop passes",
                comp.frames(),
                comp.passes()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        comp.shutdown();
        assert_eq!(reading.intent, SUB_INPUT_VOLUME_METERS);
        assert_eq!(
            reading.data,
            json!({"inputs": [{"inputName": BED, "inputLevelsMul": [[0.0, 0.0, 0.0], [0.0, 0.0, 0.0]]}]})
        );
    }

    /// Starting the stream must not stop the mix it attaches to. A tee pad
    /// linked to a branch that has not started is flushing, a buffer pushed
    /// there comes back FLUSHING, and a mixer handed that pauses for good
    /// without a bus error.
    #[test]
    fn starting_the_stream_leaves_both_mixers_running() {
        gst::init().unwrap();
        // An ingest that accepts and never answers: the output sits in its
        // handshake instead of erroring out.
        let ingest = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let compositor = Compositor::new(Config {
            width: 320,
            height: 180,
            vertical: false,
            fps: 30,
            audio_kbps: 64,
            mixer: "compositor".into(),
            decode: String::new(),
            encode: "videoconvert ! x264enc speed-preset=ultrafast tune=zerolatency".into(),
            dashcam_url: String::new(),
            hud_url: String::new(),
            bed_volume: 1.0,
            bed_settings: Map::new(),
            stream_server: format!("rtmp://{}/live", ingest.local_addr().unwrap()),
            stream_key: "key".into(),
        })
        .unwrap();
        let counts = [&compositor.video_tee, &compositor.audio_tee].map(|tee| {
            let count = Arc::new(AtomicU64::new(0));
            let c = count.clone();
            tee.static_pad("sink")
                .unwrap()
                .add_probe(gst::PadProbeType::BUFFER, move |_, _| {
                    c.fetch_add(1, Ordering::Relaxed);
                    gst::PadProbeReturn::Ok
                });
            count
        });
        let both_pass = |seen: [u64; 2]| {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if (0..2).all(|i| counts[i].load(Ordering::Relaxed) > seen[i]) {
                    return true;
                }
                if Instant::now() > deadline {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        let running = compositor.clone();
        std::thread::spawn(move || running.run());
        compositor.play().unwrap();
        assert!(both_pass([0, 0]), "the mixers never started");

        for attach in 0..40 {
            assert!(compositor.start_stream().is_ok());
            // Buffers already in flight settle, then both counts have to move.
            std::thread::sleep(Duration::from_millis(50));
            let seen = [0, 1].map(|i| counts[i].load(Ordering::Relaxed));
            assert!(both_pass(seen), "start {attach} stopped a mixer");
            assert!(compositor.stop_stream().is_ok());
        }
    }

    #[test]
    fn a_vertical_program_is_the_scene_on_its_side() {
        gst::init().unwrap();
        let comp = Compositor::new(Config {
            width: 160,
            height: 90,
            vertical: true,
            fps: 5,
            audio_kbps: 64,
            mixer: "compositor".into(),
            decode: String::new(),
            encode: String::new(),
            dashcam_url: String::new(),
            hud_url: String::new(),
            bed_volume: 1.0,
            bed_settings: Map::new(),
            stream_server: String::new(),
            stream_key: String::new(),
        })
        .unwrap();
        comp.play().unwrap();
        let pad = comp.video_tee.static_pad("sink").unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let caps = loop {
            if let Some(caps) = pad.current_caps() {
                break caps;
            }
            assert!(Instant::now() < deadline, "the program never negotiated");
            std::thread::sleep(Duration::from_millis(50));
        };
        comp.shutdown();
        let s = caps.structure(0).unwrap();
        assert_eq!(
            (
                s.get::<i32>("width").unwrap(),
                s.get::<i32>("height").unwrap()
            ),
            (90, 160)
        );
    }

    #[test]
    fn level_decibels_become_linear_multipliers() {
        assert!((db_to_mul(0.0) - 1.0).abs() < 1e-9);
        assert!((db_to_mul(-20.0) - 0.1).abs() < 1e-9);
        assert_eq!(db_to_mul(f64::NEG_INFINITY), 0.0);
    }

    /// A one-second bed whose first half is a square wave and second half is
    /// silence, looped and heard at the tee: every pass has to come out as
    /// half a second of sound, then half a second of none. A pass cut short
    /// at the loop point loses its silent tail first.
    #[test]
    fn a_looping_bed_plays_every_pass_whole() {
        gst::init().unwrap();
        let tone = std::env::temp_dir().join(format!("bed-loop-{}.wav", std::process::id()));
        // 48 kHz stereo 16-bit PCM behind the canonical 44-byte header.
        let (rate, frames) = (48_000u32, 48_000u32);
        let mut wav = Vec::new();
        wav.extend_from_slice(b"RIFF");
        wav.extend_from_slice(&(36 + frames * 4).to_le_bytes());
        wav.extend_from_slice(b"WAVEfmt ");
        for field in [16, 1 | 2 << 16, rate, rate * 4, 4 | 16 << 16] {
            wav.extend_from_slice(&field.to_le_bytes());
        }
        wav.extend_from_slice(b"data");
        wav.extend_from_slice(&(frames * 4).to_le_bytes());
        for frame in 0..frames {
            let sample: i16 = match (frame < frames / 2, frame / 48 % 2) {
                (false, _) => 0,
                (true, 0) => 8_000,
                (true, _) => -8_000,
            };
            wav.extend_from_slice(&sample.to_le_bytes());
            wav.extend_from_slice(&sample.to_le_bytes());
        }
        std::fs::write(&tone, wav).unwrap();

        let compositor = Compositor::new(Config {
            width: 320,
            height: 180,
            vertical: false,
            fps: 10,
            audio_kbps: 64,
            mixer: "compositor".into(),
            decode: String::new(),
            encode: String::new(),
            dashcam_url: String::new(),
            hud_url: String::new(),
            bed_volume: 1.0,
            bed_settings: settings(json!({
                "is_local_file": true, "local_file": tone.to_str().unwrap(), "looping": true
            })),
            stream_server: String::new(),
            stream_key: String::new(),
        })
        .unwrap();
        // One entry per 10 ms of the mix (48 kHz stereo): did it carry sound.
        let windows = Arc::new(Mutex::new(Vec::new()));
        let (heard, pending) = (windows.clone(), Mutex::new(Vec::new()));
        compositor.audio_tee.static_pad("sink").unwrap().add_probe(
            gst::PadProbeType::BUFFER,
            move |pad, info| {
                let Some(gst::PadProbeData::Buffer(buf)) = &info.data else {
                    return gst::PadProbeReturn::Ok;
                };
                let bytes_per_window = pad
                    .current_caps()
                    .and_then(|c| frame_bytes(&c))
                    .unwrap_or(4)
                    * 480;
                let mut pending = pending.lock().unwrap();
                pending.extend_from_slice(&buf.map_readable().unwrap());
                let mut heard = heard.lock().unwrap();
                while pending.len() >= bytes_per_window {
                    heard.push(pending.drain(..bytes_per_window).any(|b| b != 0));
                }
                gst::PadProbeReturn::Ok
            },
        );
        let mut events = compositor.events.subscribe();
        let running = compositor.clone();
        std::thread::spawn(move || running.run());
        compositor.play().unwrap();
        // Four passes from the first sound.
        let deadline = Instant::now() + Duration::from_secs(30);
        let heard = loop {
            std::thread::sleep(Duration::from_millis(200));
            let windows = windows.lock().unwrap();
            let first = windows.iter().position(|w| *w);
            if let Some(span) = first.and_then(|first| windows.get(first..first + 400)) {
                break span.to_vec();
            }
            assert!(
                Instant::now() < deadline,
                "four seconds of bed never arrived"
            );
        };
        compositor.shutdown();
        std::fs::remove_file(&tone).ok();

        // The tone is at -12.2 dB and settles at -15.1 through the 2:1
        // compressor; the meter reads every 50 ms, after the fader.
        let mut settled = 0;
        loop {
            let ev = match events.try_recv() {
                Ok(ev) => ev,
                Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                Err(_) => break,
            };
            let rms = ev.data["inputs"][0]["inputLevelsMul"][0][0].as_f64();
            settled += usize::from(rms.is_some_and(|rms| (0.170..0.182).contains(&rms)));
        }
        assert!(settled >= 8, "{settled} readings at the compressed level");

        // Run lengths, in 10 ms windows.
        let mut runs: Vec<(bool, usize)> = Vec::new();
        for sound in heard {
            match runs.last_mut() {
                Some((last, n)) if *last == sound => *n += 1,
                _ => runs.push((sound, 1)),
            }
        }
        // Sound does not start on a window's edge, so a run reads a window
        // long or short and the span can end one window into a ninth.
        assert!(
            matches!(runs.len(), 8 | 9),
            "four passes are eight runs: {runs:?}"
        );
        for (sound, n) in &runs[..7] {
            assert!(
                (49..=51).contains(n),
                "a half-second run lasted {n}0 ms (sound: {sound}): {runs:?}"
            );
        }
    }

    /// A source that cannot be built counts each attempt; one that then
    /// delivers a buffer starts the count over.
    #[test]
    fn a_failure_streak_is_cleared_by_the_first_buffer() {
        gst::init().unwrap();
        let pipeline = gst::parse::launch(
            "audiotestsrc is-live=true wave=silence ! audiomixer name=amix ! fakesink",
        )
        .unwrap()
        .downcast::<gst::Pipeline>()
        .unwrap();
        let mut slot = Slot::new(BED, &pipeline.by_name("amix").unwrap());
        slot.desc = Some("no-such-element name=out".into());
        for _ in 0..3 {
            slot.start_or_retry(&pipeline);
        }
        assert_eq!(slot.fails.load(Ordering::Relaxed), 3);
        assert_eq!(slot.media_state, "OBS_MEDIA_STATE_ERROR");
        assert!(slot.retry_at.is_some(), "a failed source is retried");

        slot.desc = Some("audiotestsrc is-live=true ! identity name=out".into());
        pipeline.set_state(gst::State::Playing).unwrap();
        let (reached, state, _) = pipeline.state(gst::ClockTime::from_seconds(10));
        assert_eq!((reached.is_ok(), state), (true, gst::State::Playing));
        slot.start_or_retry(&pipeline);
        let deadline = Instant::now() + Duration::from_secs(10);
        while slot.fails.load(Ordering::Relaxed) != 0 {
            assert!(
                Instant::now() < deadline,
                "the streak outlived a buffer: {} failures, {}",
                slot.fails.load(Ordering::Relaxed),
                slot.media_state
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        slot.stop(&pipeline);
        pipeline.set_state(gst::State::Null).unwrap();
    }
}
