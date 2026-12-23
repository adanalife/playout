//! The RTSP publish as a detachable branch. The tee always carries a
//! clock-paced fakesink — it paces the pipeline whether or not anything is
//! broadcast, so the pod reports ready and the playhead the console map
//! reads keeps advancing — and the publish branch attaches beside it only
//! while this process holds the MediaMTX path. Nothing load-bearing is ever
//! detached: a publish that can't exist (relay parked, another publisher on
//! the path, a rejected or kicked session) is simply absent.
//!
//! The acquirer task polls the path with an RTSP DESCRIBE and attaches the
//! publish the moment the path is free — never before, so this process never
//! kicks a live publisher off it. Rolling deploys ride this: the new pod
//! goes ready with no publish branch while the old pod still publishes, k8s
//! then SIGTERMs the old pod, its teardown frees the path, and the next poll
//! acquires it. OBS is never repointed — it stays pointed at the same relay
//! across the swap — but its session does not survive it: MediaMTX destroys
//! every reader when the publisher tears down, and OBS reconnects on its own
//! a few hundred milliseconds later.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use gst::prelude::*;
use gstreamer as gst;
use tokio::sync::Notify;
use tracing::{error, info};

use crate::{telemetry, watchdog};

/// Poll cadence while waiting for the path to free. A deploy handoff is
/// old-pod TEARDOWN → next poll → attach, so this is the gap's floor; a
/// DESCRIBE against the in-cluster relay costs well under a millisecond.
const RETRY_INTERVAL: Duration = Duration::from_millis(500);

/// The encode branch ends in an RTSP RECORD publish to MediaMTX; consumers
/// attach to MediaMTX, so this end can restart without them noticing.
///
/// ENCODER=passthrough publishes the corpus clips' compressed H.264 without
/// re-encoding — the airing corpus is transcoded to one uniform spec
/// (identical params, IDR-leading closed GOPs), which is what makes splicing
/// compressed streams safe. h264parse re-sends SPS/PPS at every IDR so each
/// splice and every late joiner resyncs.
fn make_encode_branch(
    encoder_name: &str,
    rtsp_url: &str,
    gap_start: Option<Instant>,
) -> Result<Vec<gst::Element>> {
    let queue = gst::ElementFactory::make("queue").build()?;
    // Never backpressure the tee: rtspclientsink consumes nothing until its
    // RTSP session establishes (and never again after the server closes it),
    // and a full non-leaky queue here would block the tee and freeze the
    // whole pipeline — map, playhead, and all. Dropped buffers only ever
    // precede a working session; readers resync at the next IDR regardless.
    queue.set_property_from_str("leaky", "downstream");
    // The leak bound must clear rtspclientsink's steady-state occupancy: its
    // internal rtpbin holds `latency` (2s default) of stream even on a healthy
    // session, so a cap below that sheds frames continuously — and every shed
    // delta frame breaks readers' reference chains until the next IDR, which
    // viewers see as constant artifacts. The queue's own 1s default sits under
    // that occupancy, so it has to be raised rather than left. 5s = that
    // occupancy + headroom; time-bound only, since the default buffer/byte caps
    // (200 buffers ≈ 3.3s at 60fps) would otherwise bind first and restate the
    // same limit less directly.
    queue.set_property("max-size-time", 5_000_000_000u64);
    queue.set_property("max-size-buffers", 0u32);
    queue.set_property("max-size-bytes", 0u32);
    let parse = gst::ElementFactory::make("h264parse").build()?;
    // Re-send SPS/PPS with every IDR so late joiners always sync.
    parse.set_property("config-interval", -1i32);
    // Hold the branch dark until a keyframe: attached mid-GOP, the sink
    // would otherwise preroll on a headerless delta AU and ANNOUNCE an SDP
    // without sprop-parameter-sets, which MediaMTX rejects (400). The first
    // keyframe through h264parse carries SPS/PPS in-band (config-interval
    // above), the probe removes itself, and the corpus GOP bounds the wait
    // to ~1-2s. Boot attaches start at a keyframe and pass straight through.
    // That first keyframe is the moment the path carries video again, so it
    // is where `playout_publish_gap_seconds` stops its clock: the IDR wait
    // is the bulk of a handoff's on-air gap and would otherwise go uncounted.
    parse
        .static_pad("src")
        .expect("h264parse always has a static src pad")
        .add_probe(gst::PadProbeType::BUFFER, move |_, info| {
            if let Some(gst::PadProbeData::Buffer(ref buf)) = info.data
                && buf.flags().contains(gst::BufferFlags::DELTA_UNIT)
            {
                return gst::PadProbeReturn::Drop;
            }
            if let Some(start) = gap_start {
                let gap_s = start.elapsed().as_secs_f64();
                telemetry::PUBLISH_GAP.record(gap_s, telemetry::attrs());
                info!(gap_s, "publish live: first keyframe on the wire");
            }
            gst::PadProbeReturn::Remove
        });
    let sink = gst::ElementFactory::make("rtspclientsink").build()?;
    sink.set_property("location", rtsp_url);
    // Interleave RTP over the RTSP connection instead of a side UDP flow.
    // rtspclientsink offers UDP first and MediaMTX accepts it, and that hop
    // drops datagrams whenever the node is busy: an IDR is a burst of ~140
    // back-to-back packets, so a briefly-descheduled reader overflows the
    // receive buffer. MediaMTX discards any frame with a packet missing, which
    // readers decode as broken references — visible artifacts until the next
    // keyframe — while every other signal stays clean, including this
    // pipeline's own frame-gap counter. TCP is flow-controlled, so the frames
    // either arrive or block; the hop is pod-to-pod on one node, so the
    // latency this trades for is nil.
    sink.set_property_from_str("protocols", "tcp");

    if encoder_name == "passthrough" {
        return Ok(vec![queue, parse, sink]);
    }

    let encoder = gst::ElementFactory::make(encoder_name)
        .build()
        .with_context(|| format!("creating encoder {encoder_name}"))?;
    if encoder_name == "x264enc" {
        encoder.set_property("bitrate", 8000u32);
        // 2s GOP at 60fps, matching the corpus spec the stream runs today.
        encoder.set_property("key-int-max", 120u32);
        encoder.set_property_from_str("speed-preset", "veryfast");
    }
    Ok(vec![queue, encoder, parse, sink])
}

/// The permanent pacing sink: swallow the stream at real time. `sync=true`
/// paces the sink to the buffer clock, so the pipeline reaches PLAYING and
/// advances the running-time the NATS playhead reports — which is what
/// drives the console map — even with nothing broadcast. fakesink is
/// format-agnostic, so it takes the passthrough H.264 or the decoded path
/// equally.
fn make_fakesink_branch() -> Result<Vec<gst::Element>> {
    let queue = gst::ElementFactory::make("queue").build()?;
    let sink = gst::ElementFactory::make("fakesink").build()?;
    sink.set_property("sync", true);
    // async=false: this sink must not gate preroll. rtspclientsink completes
    // its PAUSED transition without data (it only announces after PLAYING),
    // so the pipeline reaches PLAYING immediately and every clip mechanism —
    // EOS boundaries, corrupt-clip recovery — runs while streaming. A
    // data-gated sink here would hold the pipeline in PAUSED until frames
    // flow, and concat pad churn during that window (a corrupt first clip, a
    // short clip draining to EOS) wedges preroll for good.
    sink.set_property("async", false);
    Ok(vec![queue, sink])
}

/// Add a branch's elements to the pipeline, chain them in order, and feed the
/// first one from a fresh tee request pad. Leaves the elements' states alone:
/// a branch added before the pipeline starts follows it up, and one attached
/// mid-stream is started by its caller. A branch that fails to link is taken
/// back out, so a caller that retries does not pile dead elements into the
/// pipeline.
pub(crate) fn link_branch(
    pipeline: &gst::Pipeline,
    tee: &gst::Element,
    elements: &[gst::Element],
) -> Result<()> {
    let refs: Vec<&gst::Element> = elements.iter().collect();
    pipeline.add_many(&refs)?;
    let linked = gst::Element::link_many(&refs).and_then(|()| tee.link(&elements[0]));
    if linked.is_err() {
        pipeline.remove_many(&refs).ok();
    }
    Ok(linked?)
}

pub(crate) struct Output {
    pipeline: gst::Pipeline,
    tee: gst::Element,
    encoder_name: String,
    rtsp_url: String,
    /// The attached publish branch; empty while not publishing. `on_error`'s
    /// ancestry check reads it, so it is assigned before the branch starts.
    branch: Mutex<Vec<gst::Element>>,
    /// True while the publish branch is attached. Shared with the DESCRIBE
    /// watchdog, which only alarms while a publish should be live.
    publishing: Arc<AtomicBool>,
    /// Wakes the acquirer after a start or drop into map-only.
    wake: Notify,
    /// When the current publish gap opened — set on detach (error recovery)
    /// or on the acquirer's first free-path sighting (deploy handoffs), and
    /// taken on attach; the branch's keyframe probe records
    /// `playout_publish_gap_seconds` when the first keyframe passes. None
    /// while publishing and across a cold boot (no prior publisher, no gap
    /// to measure).
    gap_start: Mutex<Option<Instant>>,
}

impl Output {
    /// Wires the permanent fakesink into the tee and validates the encode
    /// branch is constructible — a bad ENCODER (missing plugin) should fail
    /// boot, not the first attach hours later.
    pub(crate) fn new(
        pipeline: gst::Pipeline,
        tee: gst::Element,
        encoder_name: String,
        rtsp_url: String,
    ) -> Result<Arc<Self>> {
        drop(make_encode_branch(&encoder_name, &rtsp_url, None)?);
        link_branch(&pipeline, &tee, &make_fakesink_branch()?)?;
        Ok(Arc::new(Self {
            pipeline,
            tee,
            encoder_name,
            rtsp_url,
            branch: Mutex::new(Vec::new()),
            publishing: Arc::new(AtomicBool::new(false)),
            wake: Notify::new(),
            gap_start: Mutex::new(None),
        }))
    }

    /// The flag the DESCRIBE watchdog gates its probes on.
    pub(crate) fn publishing_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.publishing)
    }

    pub(crate) fn wake(&self) {
        self.wake.notify_one();
    }

    /// Attach the publish branch beside the fakesink. Sticky events
    /// (stream-start, caps, segment) replay on the fresh tee pad, so a
    /// branch attached mid-stream negotiates like one attached at boot.
    pub(crate) fn attach_publish(&self) -> Result<()> {
        let mut branch = self.branch.lock().unwrap();
        if !branch.is_empty() {
            return Ok(());
        }
        // The gap clock rides into the branch's keyframe probe; a failed
        // attach hands it back so the retry keeps the original start.
        let gap_start = self.gap_start.lock().unwrap().take();
        let mut attach = || -> Result<()> {
            let elements = make_encode_branch(&self.encoder_name, &self.rtsp_url, gap_start)?;
            let refs: Vec<&gst::Element> = elements.iter().collect();
            self.pipeline.add_many(&refs)?;
            // Publish the branch before starting it: a sink that errors during
            // its state change must already be classifiable as the branch's.
            *branch = elements.clone();
            // Start the branch, then feed it. A tee pad linked to a queue
            // that has not started is flushing; a frame pushed there returns
            // FLUSHING through the tee to the clip's demuxer, which stops
            // without a bus error and takes the whole stream with it.
            let started = gst::Element::link_many(&refs)
                .context("linking publish branch")
                .and_then(|()| {
                    for e in elements.iter().rev() {
                        e.sync_state_with_parent()
                            .context("starting publish branch")?;
                    }
                    self.tee
                        .link(&elements[0])
                        .context("feeding publish branch")
                });
            if started.is_err() {
                Self::detach_locked(&self.pipeline, &self.tee, &mut branch);
            }
            started
        };
        if let Err(e) = attach() {
            *self.gap_start.lock().unwrap() = gap_start;
            return Err(e);
        }
        self.publishing.store(true, Ordering::SeqCst);
        info!(url = %self.rtsp_url, "publish attached; waiting for a keyframe");
        Ok(())
    }

    /// Remove the publish branch, if attached. Release the tee pad before
    /// stopping the branch (the same order as clip teardown, for the same
    /// stream-lock reason); the fakesink keeps the tee fed and the pipeline
    /// paced throughout.
    fn detach_publish(&self) {
        let mut branch = self.branch.lock().unwrap();
        Self::detach_locked(&self.pipeline, &self.tee, &mut branch);
        self.publishing.store(false, Ordering::SeqCst);
        *self.gap_start.lock().unwrap() = Some(Instant::now());
    }

    fn detach_locked(
        pipeline: &gst::Pipeline,
        tee: &gst::Element,
        branch: &mut MutexGuard<Vec<gst::Element>>,
    ) {
        let elements = std::mem::take(&mut **branch);
        let Some(first) = elements.first() else {
            return;
        };
        if let Some(peer) = first.static_pad("sink").and_then(|p| p.peer()) {
            tee.release_request_pad(&peer);
        }
        for e in elements.iter().rev() {
            e.set_state(gst::State::Null).ok();
            pipeline.remove(e).ok();
        }
    }

    /// A bus error sourced under the publish branch (a rejected or kicked
    /// RTSP publish): absorb it by dropping the branch and waking the
    /// acquirer. Returns false when the error is not the branch's to absorb.
    pub(crate) fn on_error(&self, src: &gst::Object) -> bool {
        let of_branch = self
            .branch
            .lock()
            .unwrap()
            .iter()
            .any(|e| src == e.upcast_ref::<gst::Object>() || src.has_as_ancestor(e));
        if !of_branch {
            return false;
        }
        telemetry::PUBLISH_ERRORS.add(1, telemetry::attrs());
        self.detach_publish();
        self.wake();
        true
    }

    /// Long-lived: parked until woken, then polls until the publish branch
    /// is attached. Woken by a map-only boot and by `on_error`.
    pub(crate) async fn run_acquirer(self: Arc<Self>) {
        loop {
            self.wake.notified().await;
            info!(
                url = %self.rtsp_url,
                poll_ms = RETRY_INTERVAL.as_millis() as u64,
                "waiting to acquire the publish path"
            );
            while !self.publishing.load(Ordering::SeqCst) {
                tokio::time::sleep(RETRY_INTERVAL).await;
                if !watchdog::path_free(&self.rtsp_url).await {
                    continue;
                }
                // The gap clock for a handoff: the old publisher's exit is
                // invisible from here, so the first free-path sighting is the
                // earliest measurable start. get_or_insert keeps the earlier
                // detach timestamp on the error-recovery path.
                self.gap_start
                    .lock()
                    .unwrap()
                    .get_or_insert_with(Instant::now);
                if let Err(e) = self.attach_publish() {
                    error!(err = %e, "attaching the publish failed; retrying");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A pipeline with just the tee and the permanent fakesink — an `Output`
    /// that has never held the publish path.
    fn map_only_output() -> Arc<Output> {
        gst::init().unwrap();
        let pipeline = gst::Pipeline::new();
        let tee = gst::ElementFactory::make("tee").build().unwrap();
        pipeline.add(&tee).unwrap();
        Output::new(
            pipeline,
            tee,
            "passthrough".to_string(),
            "rtsp://localhost:8554/dashcam".to_string(),
        )
        .unwrap()
    }

    #[test]
    fn link_branch_removes_a_branch_that_fails_to_link() {
        let out = map_only_output();
        let children = out.pipeline.children().len();
        let pads = out.tee.src_pads().len();
        // Audio into video: no common caps, so the chain cannot link.
        let unlinkable =
            ["audioconvert", "videoconvert"].map(|f| gst::ElementFactory::make(f).build().unwrap());
        for _ in 0..3 {
            assert!(link_branch(&out.pipeline, &out.tee, &unlinkable).is_err());
        }
        assert_eq!(out.pipeline.children().len(), children);
        assert_eq!(out.tee.src_pads().len(), pads);

        // The tee end failing: a branch that chains but cannot take the tee.
        out.tee.set_property("allow-not-linked", false);
        let no_sink = [gst::ElementFactory::make("videotestsrc").build().unwrap()];
        assert!(link_branch(&out.pipeline, &out.tee, &no_sink).is_err());
        assert_eq!(out.pipeline.children().len(), children);
        assert_eq!(out.tee.src_pads().len(), pads);
    }

    /// `on_error` decides whether a bus error is survivable, so a false
    /// positive is the dangerous direction: an encoder or pipeline fault
    /// absorbed as a publish blip leaves the pod up with a broken pipeline and
    /// nothing to show for it. It may only claim errors sourced under the
    /// publish branch — and with no branch attached, that is nothing at all.
    #[test]
    fn on_error_refuses_an_error_it_does_not_own() {
        let out = map_only_output();
        let stranger = gst::ElementFactory::make("fakesink").build().unwrap();
        assert!(!out.on_error(stranger.upcast_ref::<gst::Object>()));

        // The pacing fakesink is inside the same pipeline and is not the
        // publish branch: an error there is a real fault, not a lost publish.
        let pacing = out
            .pipeline
            .iterate_elements()
            .into_iter()
            .filter_map(Result::ok)
            .find(|e| e.factory().is_some_and(|f| f.name() == "fakesink"))
            .expect("the permanent fakesink is wired by Output::new");
        assert!(!out.on_error(pacing.upcast_ref::<gst::Object>()));

        // Refusing left the publish state alone — nothing to detach, and the
        // acquirer has no reason to be woken.
        assert!(!out.publishing.load(Ordering::SeqCst));
        assert!(out.branch.lock().unwrap().is_empty());
    }

    /// The other direction of `on_error`: an error sourced under the attached
    /// publish branch (a rejected or kicked RTSP session) is the one fault the
    /// process survives. Absorbing it has to leave the pipeline exactly
    /// map-only — branch out of the pipeline, tee pad released, gap clock
    /// running — or the acquirer's next attach stacks a second branch on a tee
    /// still feeding the dead one.
    #[test]
    fn on_error_absorbs_a_publish_branch_error_and_drops_to_map_only() {
        let out = map_only_output();
        out.attach_publish().unwrap();
        // Already attached: a second attach must not add a second branch.
        out.attach_publish().unwrap();
        assert!(out.publishing.load(Ordering::SeqCst));
        assert_eq!(out.tee.src_pads().len(), 2, "fakesink + one publish branch");
        assert!(out.gap_start.lock().unwrap().is_none());

        let sink = out.branch.lock().unwrap().last().cloned().unwrap();
        assert!(out.on_error(sink.upcast_ref::<gst::Object>()));
        assert!(!out.publishing.load(Ordering::SeqCst));
        assert!(out.branch.lock().unwrap().is_empty());
        assert!(sink.parent().is_none(), "the branch left the pipeline");
        assert_eq!(out.tee.src_pads().len(), 1, "only the fakesink is fed");
        assert!(
            out.gap_start.lock().unwrap().is_some(),
            "the detach opens the publish gap"
        );

        // The acquirer's re-attach works from that state and takes the gap
        // clock with it.
        out.attach_publish().unwrap();
        assert!(out.publishing.load(Ordering::SeqCst));
        assert_eq!(out.tee.src_pads().len(), 2);
        assert!(out.gap_start.lock().unwrap().is_none());

        // An error posted by something inside a branch element — not the
        // element itself — is the branch's too.
        let inner = out.branch.lock().unwrap()[0].static_pad("src").unwrap();
        assert!(out.on_error(inner.upcast_ref::<gst::Object>()));
        assert!(!out.publishing.load(Ordering::SeqCst));
        assert_eq!(out.tee.src_pads().len(), 1);
    }

    /// Attaching the publish must not stop the stream it attaches to. A tee
    /// pad linked to an element that has not started is flushing, a buffer
    /// pushed there comes back FLUSHING, the tee hands that upstream, and the
    /// source stops for good without a bus error: map, playhead and publish
    /// all freeze until a watchdog restarts the process. The source here
    /// pushes as fast as it can, so any such window is hit on every attach.
    #[test]
    fn attaching_the_publish_leaves_the_stream_running() {
        use std::sync::atomic::AtomicU64;

        gst::init().unwrap();
        // A relay that accepts and never answers: the sink sits in its
        // connect for the length of the test instead of erroring out.
        let relay = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("rtsp://{}/dashcam", relay.local_addr().unwrap());

        let pipeline = gst::Pipeline::new();
        let src = gst::ElementFactory::make("fakesrc").build().unwrap();
        src.set_property_from_str("sizetype", "fixed");
        src.set_property("sizemax", 64i32);
        let caps = gst::ElementFactory::make("capsfilter").build().unwrap();
        caps.set_property(
            "caps",
            gst::Caps::builder("video/x-h264")
                .field("stream-format", "byte-stream")
                .field("alignment", "au")
                .build(),
        );
        let tee = gst::ElementFactory::make("tee").build().unwrap();
        pipeline.add_many([&src, &caps, &tee]).unwrap();
        gst::Element::link_many([&src, &caps, &tee]).unwrap();
        let frames = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&frames);
        tee.static_pad("sink")
            .unwrap()
            .add_probe(gst::PadProbeType::BUFFER, move |_, _| {
                counter.fetch_add(1, Ordering::SeqCst);
                gst::PadProbeReturn::Ok
            });
        let out = Output::new(pipeline.clone(), tee, "passthrough".to_string(), url).unwrap();
        pipeline.set_state(gst::State::Playing).unwrap();
        let wait_past = |n: u64| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while frames.load(Ordering::SeqCst) <= n && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            frames.load(Ordering::SeqCst) > n
        };
        assert!(wait_past(0), "the source never started");

        for attach in 0..20 {
            out.attach_publish().unwrap();
            // Frames already in flight settle, then the count has to move.
            std::thread::sleep(Duration::from_millis(20));
            let seen = frames.load(Ordering::SeqCst);
            assert!(wait_past(seen), "attach {attach} stopped the stream");
            out.detach_publish();
        }
        pipeline.set_state(gst::State::Null).unwrap();
    }

    /// A branch attached mid-GOP must stay dark until a keyframe: a delta
    /// frame through first makes the sink ANNOUNCE an SDP without parameter
    /// sets, which the relay rejects. The gate then removes itself — holding
    /// back deltas after the keyframe would shed most of the stream.
    #[test]
    fn publish_branch_holds_back_delta_frames_until_the_first_keyframe() {
        use std::sync::atomic::AtomicUsize;

        gst::init().unwrap();
        let branch =
            make_encode_branch("passthrough", "rtsp://localhost:8554/dashcam", None).unwrap();
        let src = branch[1].static_pad("src").unwrap();
        // Probes run in the order they were added and a dropped buffer skips
        // the rest, so this one counts what the gate let through.
        let passed = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&passed);
        src.add_probe(gst::PadProbeType::BUFFER, move |_, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            gst::PadProbeReturn::Ok
        });
        src.set_active(true).unwrap();
        src.push_event(gst::event::StreamStart::new("test"));
        src.push_event(gst::event::Segment::new(&gst::FormattedSegment::<
            gst::ClockTime,
        >::new()));
        let push = |delta: bool| {
            let mut buf = gst::Buffer::new();
            if delta {
                buf.get_mut()
                    .unwrap()
                    .set_flags(gst::BufferFlags::DELTA_UNIT);
            }
            // The pad has no peer, so a buffer the gate passes ends in
            // not-linked; the counter is the verdict, not the flow return.
            let _ = src.push(buf);
        };

        push(true);
        push(true);
        assert_eq!(passed.load(Ordering::SeqCst), 0, "deltas before a keyframe");
        push(false);
        assert_eq!(passed.load(Ordering::SeqCst), 1, "the keyframe");
        push(true);
        assert_eq!(
            passed.load(Ordering::SeqCst),
            2,
            "deltas after the keyframe"
        );
    }

    /// The publish must not negotiate UDP. rtspclientsink offers UDP ahead of
    /// TCP by default and MediaMTX accepts it, so dropping the property is
    /// silent everywhere else: the pipeline builds, the session establishes,
    /// and the handoff tests pass while the stream quietly loses frames to a
    /// busy node.
    #[test]
    fn publish_branch_forces_tcp_transport() {
        gst::init().unwrap();
        let branch =
            make_encode_branch("passthrough", "rtsp://localhost:8554/dashcam", None).unwrap();
        let sink = branch.last().expect("the branch ends in the sink");
        // GStreamer serializes a flags value to its nick; TCP alone means the
        // UDP flags the default carries are gone.
        let protocols = sink.property_value("protocols").serialize().unwrap();
        assert_eq!(protocols.as_str(), "GST_RTSP_LOWER_TRANS_TCP");
    }
}
