use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use gst::glib;
use gst::prelude::*;
use gstreamer as gst;
use gstreamer_pbutils as gst_pbutils;
use tracing::{error, info, warn};

use crate::telemetry;

/// A live decode bin plus the bookkeeping a playback command needs: which
/// playlist entry it is, the concat pad it feeds, the offset it started at,
/// and the output running time it went active (for the playhead position).
pub(crate) struct Clip {
    bin: gst::Element,
    /// concat sink pad this clip feeds, requested when the clip spawns.
    pad: gst::Pad,
    index: usize,
    /// Seek offset this clip started at, ms (0 = top of clip).
    offset_ms: i64,
    /// Pipeline running time when this clip became active; None until then.
    start_rt: Option<gst::ClockTime>,
    /// Spawned with an offset whose seek `finish_seek` hasn't done yet.
    seek_pending: bool,
    /// `jump` has sent this clip the EOS that ends it.
    ending: bool,
    /// Its start deadline passed with no decoded pad, on the second try.
    stalled: bool,
}

/// Everything the clip-spawning path needs to hang on to. Clip bins come and
/// go at every boundary; the pipeline, concat, and playlist live forever.
pub(crate) struct Player {
    pub(crate) pipeline: gst::Pipeline,
    pub(crate) concat: gst::Element,
    /// Immutable playlist, sorted. Commands index into this.
    pub(crate) files: Vec<PathBuf>,
    /// Directories the console may preview clips from that are not in the
    /// playlist — the pipeline's rendered clips and split pieces for corpora that
    /// don't air here yet (`PARKED_DIRS`). Only `/frame` and `/clip` look in them;
    /// nothing in a parked directory can be played on air.
    pub(crate) parked_dirs: Vec<PathBuf>,
    /// Corpus of each playlist entry, by index (see `corpus_of`).
    pub(crate) corpora: Vec<&'static str>,
    /// Corpora the ambient rotation draws from: cold boot, `play.random`
    /// without a corpus, natural boundaries, skip/back. Never empty of
    /// playlist entries — `set_mode` refuses a set that matches none.
    pub(crate) mode: Mutex<Vec<&'static str>>,
    /// The corpus a `play.random {corpus}` sneak dropped into from outside the
    /// mode. Its clips ride on to the end of their block before the rotation
    /// returns to the mode; any other command, or a mode change, ends the ride.
    pub(crate) riding: Mutex<Option<&'static str>>,
    /// Live clip bins in play order: `[active, prerolled-next]`.
    pub(crate) clips: Mutex<Vec<Clip>>,
    /// Clip bins stop at parsed H.264 instead of decoding, and seeks snap to
    /// keyframes (a compressed stream can't start mid-GOP).
    pub(crate) passthrough: bool,
    /// Consecutive clip-bin failures absorbed without a clip reaching EOS.
    /// Once it exceeds the playlist length the whole corpus is bad and the
    /// error goes fatal instead of spinning through recovery forever.
    pub(crate) recoveries: AtomicUsize,
    /// Bins discarded before they produced a pad: out of the pipeline, still
    /// running, and stopped once their start-up is over (see `discard`).
    pub(crate) doomed: Mutex<Vec<gst::Element>>,
    /// Clip durations (ms) by playlist index, discovered by seek walks under
    /// their per-seek probe budget and cached for the process lifetime (the
    /// corpus is immutable while running, like `files`).
    pub(crate) durations: Mutex<HashMap<usize, i64>>,
}

pub(crate) type SharedPlayer = Arc<Player>;

/// The airing corpora. A clip's corpus is the top-level subdir of `VIDEO_DIR`
/// it sits in: `s2/` and `s2fast/` name theirs, anything else is `s1`.
pub(crate) const CORPORA: [&str; 3] = ["s1", "s2", "s2fast"];

/// Corpus of a playlist entry, from its path relative to `VIDEO_DIR`.
pub(crate) fn corpus_of(rel: &std::path::Path) -> &'static str {
    let mut parts = rel.components();
    let top = parts.next().and_then(|c| c.as_os_str().to_str());
    // A file at the root is s1 whatever its name; only a directory names one.
    if parts.next().is_none() {
        return "s1";
    }
    match top {
        Some("s2") => "s2",
        Some("s2fast") => "s2fast",
        _ => "s1",
    }
}

/// The known corpus names in `names`, deduplicated, in canonical order.
/// Unknown names are dropped (the caller warns).
pub(crate) fn parse_corpora<S: AsRef<str>>(names: &[S]) -> Vec<&'static str> {
    CORPORA
        .into_iter()
        .filter(|c| names.iter().any(|n| n.as_ref().trim() == *c))
        .collect()
}

/// Playlist indices whose corpus is in `set`, ascending.
fn indices_in(corpora: &[&str], set: &[&str]) -> Vec<usize> {
    (0..corpora.len())
        .filter(|&i| set.contains(&corpora[i]))
        .collect()
}

/// Step `n` in-mode entries from `active` (`forward` or back), wrapping.
/// `ids` are the in-mode indices, ascending and non-empty. An `active` outside
/// the mode — a sneaked clip — steps from where it sits in the playlist, so a
/// skip out of it lands on the nearest in-mode entry. n<1 is treated as 1.
fn step_in_mode(active: usize, n: i32, forward: bool, ids: &[usize]) -> usize {
    let m = ids.len();
    let n = (n.max(1) as usize) % m;
    let (pos, member) = match ids.binary_search(&active) {
        Ok(k) => (k, true),
        Err(p) => (p, false),
    };
    if forward {
        // From outside the mode, the first step is ids[pos] itself.
        let k = if member { pos + n } else { pos + n + m - 1 };
        ids[k % m]
    } else {
        ids[(pos + m - n) % m]
    }
}

/// The clip that follows `finished` at a natural boundary: the next in-mode
/// entry, wrapping. While a sneak is `riding` the finished clip's corpus, the
/// sneak rides its block instead — the next entry while it is the same
/// corpus — and then comes home the same way. `in_mode` holds for at least
/// one entry.
fn next_index(
    finished: usize,
    corpora: &[&str],
    riding: Option<&str>,
    in_mode: impl Fn(usize) -> bool,
) -> usize {
    let len = corpora.len();
    let after = finished + 1;
    if riding == Some(corpora[finished]) && after < len && corpora[after] == corpora[finished] {
        return after;
    }
    (1..=len)
        .map(|k| (finished + k) % len)
        .find(|&i| in_mode(i))
        .unwrap_or(after % len)
}

/// Where a signed playhead move lands: walk the playlist from `pos_ms` into
/// the `active` clip by `delta_ms`, wrapping in both directions, and return
/// the landing (index, offset_ms). Any timescale works — after one full lap
/// the walk has seen every clip's duration, so it reduces what's left modulo
/// the corpus length and finishes within one more (now fully cached) lap.
/// `duration_ms` answers per-clip durations; a clip whose duration it can't
/// give can't be positioned within, so a forward walk lands at the top of
/// the clip after it and a backward walk at its own top.
fn seek_walk(
    active: usize,
    pos_ms: i64,
    delta_ms: i64,
    len: usize,
    mut duration_ms: impl FnMut(usize) -> Option<i64>,
) -> (usize, i64) {
    let mut index = active;
    let mut offset = pos_ms.max(0).saturating_add(delta_ms);
    let mut steps = 0;
    let mut lap_total: i64 = 0;
    let mut modded = false;
    while offset < 0 {
        if steps >= len {
            if modded {
                return (index, 0);
            }
            offset = offset.rem_euclid(lap_total);
            steps = 0;
            modded = true;
            break;
        }
        steps += 1;
        index = (index + len - 1) % len;
        match duration_ms(index) {
            Some(d) if d > 0 => {
                offset += d;
                lap_total += d;
            }
            _ => return (index, 0),
        }
    }
    loop {
        match duration_ms(index) {
            Some(d) if d > 0 && offset < d => return (index, offset),
            Some(d) if d > 0 => {
                if steps >= len {
                    if modded {
                        return (index, 0);
                    }
                    offset %= lap_total;
                    steps = 0;
                    modded = true;
                    continue;
                }
                steps += 1;
                offset -= d;
                index = (index + 1) % len;
                lap_total += d;
            }
            _ => {
                if offset == 0 {
                    return (index, 0);
                }
                return ((index + 1) % len, 0);
            }
        }
    }
}

/// Uncached Discoverer parses one seek may spend. Parsing is cheap per clip
/// (a moov-header read) but a walk that outruns its cache would otherwise
/// parse the whole corpus in one burst — enough CPU to starve the encoders
/// sharing the box. Past the budget the walk estimates instead.
const MAX_SEEK_PROBES: usize = 30;

/// Duration source for one seek: cache hits are free, at most `budget` cache
/// misses are answered by `probe` (and cached), and every miss past that is
/// estimated as the mean of the durations known so far — approximate, but
/// O(budget) file I/O however far the walk travels. None (unparseable clip,
/// or nothing known to take a mean of) makes the walk land at that clip's
/// boundary, per its contract.
fn budgeted_durations<'a>(
    cache: &'a Mutex<HashMap<usize, i64>>,
    mut probe: impl FnMut(usize) -> Option<i64> + 'a,
    budget: usize,
) -> impl FnMut(usize) -> Option<i64> + 'a {
    let mut probes = 0;
    let mut mean = None;
    move |index| {
        if let Some(d) = cache.lock().unwrap().get(&index) {
            return Some(*d);
        }
        if probes < budget {
            probes += 1;
            let d = probe(index)?;
            cache.lock().unwrap().insert(index, d);
            return Some(d);
        }
        *mean.get_or_insert_with(|| {
            let cache = cache.lock().unwrap();
            (!cache.is_empty()).then(|| cache.values().sum::<i64>() / cache.len() as i64)
        })
    }
}

/// Keeps a resume/play.at seek from landing in a clip's last moments — the
/// clip would EOS almost immediately after the splice. An unknown duration
/// errs toward seeking.
const SEEK_TAIL_GUARD_MS: i64 = 2000;

/// How long a spawned clip may go without a decoded pad. A healthy bin has
/// one within milliseconds of starting; one that outran its own state change
/// never gets one and posts no error.
const CLIP_START_DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);

fn should_seek_to(offset_ms: i64, duration_ms: Option<i64>) -> bool {
    if offset_ms <= 0 {
        return false;
    }
    match duration_ms {
        Some(d) if d > 0 => offset_ms < d - SEEK_TAIL_GUARD_MS,
        _ => true,
    }
}

impl Player {
    fn uri_at(&self, index: usize) -> String {
        crate::frame::file_uri(&self.files[index])
    }

    fn basename_at(&self, index: usize) -> String {
        self.files[index]
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_owned()
    }

    /// Playlist index of the clip whose basename matches `name`, if any.
    pub(crate) fn find(&self, name: &str) -> Option<usize> {
        self.files
            .iter()
            .position(|p| p.file_name().and_then(|n| n.to_str()) == Some(name))
    }

    // ponytail: stdlib RNG via RandomState's seeded hasher — good enough to
    // pick a clip, no `rand` crate. Upgrade to `rand` only if distribution
    // quality ever matters here (it won't for "play a random dashcam clip").
    fn random_in(&self, ids: &[usize]) -> usize {
        let r = std::collections::hash_map::RandomState::new()
            .build_hasher()
            .finish();
        ids[(r % ids.len() as u64) as usize]
    }

    /// Playlist indices in the current mode, ascending. Never empty.
    fn mode_ids(&self) -> Vec<usize> {
        indices_in(&self.corpora, &self.mode.lock().unwrap())
    }

    /// A random clip from the current mode.
    pub(crate) fn random_index(&self) -> usize {
        self.random_in(&self.mode_ids())
    }

    pub(crate) fn next_after(&self, finished: usize) -> usize {
        let mode = self.mode.lock().unwrap();
        let riding = *self.riding.lock().unwrap();
        next_index(finished, &self.corpora, riding, |i| {
            mode.contains(&self.corpora[i])
        })
    }

    /// Replace the ambient mode. A set matching no playlist entry is refused —
    /// the rotation would have nothing to play. The prerolled clip was picked
    /// under the old mode, so it is re-picked under the new one; the clip on
    /// screen plays out.
    pub(crate) fn set_mode(self: &Arc<Self>, corpora: Vec<&'static str>) {
        if indices_in(&self.corpora, &corpora).is_empty() {
            warn!(
                ?corpora,
                "playlist mode matches no clip; keeping the current mode"
            );
            return;
        }
        info!(?corpora, "playlist mode");
        *self.mode.lock().unwrap() = corpora;
        *self.riding.lock().unwrap() = None;
        let active = self.clips.lock().unwrap().first().map(|c| c.index);
        if let Some(active) = active {
            self.teardown_preroll();
            self.spawn(self.next_after(active), 0);
        }
    }

    fn active_index(&self) -> usize {
        self.clips
            .lock()
            .unwrap()
            .first()
            .map(|c| c.index)
            .unwrap_or(0)
    }

    /// Add a decode bin for playlist `index` and link it into concat. The new
    /// clip prerolls immediately but its buffers block in concat until every
    /// earlier pad has finished — that blocking is what makes the splice
    /// gapless. On EOS the bin tears itself down and spawns the successor, so
    /// the pipeline always holds the active clip plus the prerolled next.
    /// `offset_ms` seeks the clip before concat reaches it (play.at / resume).
    pub(crate) fn spawn(self: &Arc<Self>, index: usize, offset_ms: i64) {
        self.spawn_attempt(index, offset_ms, false);
    }

    /// `spawn`, with `retry` marking the second try at a clip whose first bin
    /// never produced a pad (see `on_clip_stalled`).
    fn spawn_attempt(self: &Arc<Self>, index: usize, offset_ms: i64, retry: bool) {
        let uri = self.uri_at(index);
        info!(index, uri = %uri, offset_ms, "spawning clip");
        telemetry::CLIP_SPAWNS.add(1, telemetry::attrs());
        let decode = gst::ElementFactory::make("uridecodebin3")
            .property("uri", &uri)
            .build()
            .expect("creating uridecodebin3");

        // Passthrough: stop at parsed H.264 — decodebin3 emits the demuxed,
        // parsed stream and never builds a decoder. Relies on the corpus
        // contract (every clip the same uniform spec); a non-H.264 clip fails
        // to negotiate and errors loudly rather than silently re-encoding.
        if self.passthrough {
            decode.set_property("caps", gst::Caps::builder("video/x-h264").build());
        }

        // Video only: audio is composited downstream in OBS, and deselecting
        // here keeps clips with/without audio tracks topology-identical.
        decode.connect("select-stream", false, |args| {
            let stream = args[2].get::<gst::Stream>().unwrap();
            let selected = stream.stream_type().contains(gst::StreamType::VIDEO);
            Some((selected as i32).to_value())
        });

        // Request the concat pad here, not in pad-added: concat plays its
        // sink pads in request order, while pad-added fires in
        // preroll-completion order. Letting preroll order pick the pad order
        // plays clips out of sequence — and on resume the seeked clip
        // prerolls last, so its pad lands behind the "next" clip and the
        // pipeline EOSes at the first boundary.
        let sinkpad = self
            .concat
            .request_pad_simple("sink_%u")
            .expect("requesting concat pad");

        // EOS on this pad = clip finished and concat has moved on: tear
        // down the finished bin off the streaming thread and top up.
        let player = Arc::clone(self);
        let decode_for_eos = decode.clone();
        sinkpad.add_probe(gst::PadProbeType::EVENT_DOWNSTREAM, move |pad, info| {
            let Some(ev) = info.event() else {
                return gst::PadProbeReturn::Ok;
            };
            if ev.type_() != gst::EventType::Eos {
                return gst::PadProbeReturn::Ok;
            }
            let player = Arc::clone(&player);
            let decode = decode_for_eos.clone();
            let pad = pad.clone();
            glib::idle_add_once(move || player.on_clip_eos(&decode, &pad));
            // Drop the EOS: concat handles pad switching itself, and the
            // pipeline-level EOS must never fire (24/7 stream).
            gst::PadProbeReturn::Drop
        });

        let player = Arc::clone(self);
        let concat_pad = sinkpad.clone();
        decode.connect_pad_added(move |decode, pad| {
            // Discarded while it was starting: its concat pad is gone, and
            // with a pad out its start-up is over, so it can stop.
            if player.doomed.lock().unwrap().contains(decode) {
                let player = Arc::clone(&player);
                let decode = decode.clone();
                glib::idle_add_once(move || {
                    player.bury(&decode);
                });
                return;
            }
            // No seek requested: link straight into concat. The clip's buffers
            // block there until every earlier pad finishes.
            if offset_ms <= 0 {
                pad.link(&concat_pad).expect("linking clip into concat");
                return;
            }

            // Seek path (play.at / resume). Constraints, each one learned the
            // hard way: a flush seek issued from a streaming thread (this
            // callback, or a pad probe) deadlocks waiting for the very thread
            // issuing it; the bin must negotiate while LINKED into concat or
            // the decoder picks caps against an unlinked pad and errors
            // not-negotiated; the seek only takes once the bin is streaming
            // end-to-end (first decoded buffer) — issued earlier it is
            // accepted and silently swallowed; and nothing pre-seek — the
            // flush, buffers, or the pre-seek segment, which would rewind
            // downstream running time and fast-forward the clip — may reach
            // concat's shared chain. So: link immediately, and hold a probe
            // that DROPS events (they stay sticky on the pad, and the
            // post-seek ones re-deliver once the probe is gone — concat
            // never sees the pre-seek segment) and BLOCKS the first buffer,
            // which proves the bin fully up; then seek from the main loop
            // and unblock. Concat's first sight of this pad is the post-seek
            // segment and buffers to match — indistinguishable from a clip
            // that begins at the offset.
            let player = Arc::clone(&player);
            let decode = decode.clone();
            let pad_for_seek = pad.clone();
            let probes = Arc::new(Mutex::new(Vec::new()));
            let probes_for_seek = Arc::clone(&probes);
            let scheduled = std::sync::atomic::AtomicBool::new(false);
            // Flush containment must be its own NON-blocking probe: flush
            // events bypass blocking probes entirely (callback included), so
            // the data probe below never even sees them.
            let flush_probe = pad
                .add_probe(gst::PadProbeType::EVENT_FLUSH, |_, _| {
                    gst::PadProbeReturn::Drop
                })
                .expect("adding flush-drop probe");
            let data_probe = pad
                .add_probe(gst::PadProbeType::BLOCK_DOWNSTREAM, move |_, info| {
                    if info.event().is_some() {
                        return gst::PadProbeReturn::Drop;
                    }
                    if scheduled.swap(true, Ordering::SeqCst) {
                        return gst::PadProbeReturn::Ok;
                    }
                    let player = Arc::clone(&player);
                    let decode = decode.clone();
                    let pad = pad_for_seek.clone();
                    let probes = Arc::clone(&probes_for_seek);
                    glib::idle_add_once(move || {
                        player.finish_seek(decode, pad, probes, offset_ms);
                    });
                    gst::PadProbeReturn::Ok
                })
                .expect("blocking clip pad");
            *probes.lock().unwrap() = vec![data_probe, flush_probe];
            pad.link(&concat_pad).expect("linking clip into concat");
        });

        // Push the bookkeeping entry before the bin can start prerolling, so
        // pad-added always finds it.
        self.clips.lock().unwrap().push(Clip {
            bin: decode.clone(),
            pad: sinkpad,
            index,
            offset_ms,
            start_rt: None,
            seek_pending: offset_ms > 0,
            ending: false,
            stalled: false,
        });
        self.pipeline.add(&decode).expect("adding clip bin");
        decode.sync_state_with_parent().expect("starting clip bin");

        let player = Arc::clone(self);
        glib::timeout_add_once(CLIP_START_DEADLINE, move || {
            player.on_clip_stalled(&decode, retry);
        });
    }

    /// The start deadline for `bin` has passed. A bin still queued with no
    /// decoded pad is dead on arrival: nothing will ever flow from it, and
    /// concat freezes the output the moment it reaches that pad. The file is
    /// usually fine — the bin lost a startup race — so the first time the same
    /// clip is spawned again in the same place; a second stall is reported as
    /// the clip's error, which skips past it. Main loop only.
    fn on_clip_stalled(self: &Arc<Self>, bin: &gst::Element, retry: bool) {
        // A discarded bin that never got a pad: long past its start-up.
        if self.bury(bin) || !bin.src_pads().is_empty() {
            return;
        }
        let Some((pos, index, offset_ms, ended)) = ({
            let clips = self.clips.lock().unwrap();
            clips.iter().position(|c| &c.bin == bin).map(|pos| {
                let c = &clips[pos];
                (pos, c.index, c.offset_ms, c.ending && clips.len() > 1)
            })
        }) else {
            return;
        };
        // A command already ended this clip in favor of the one prerolled
        // behind it, and the EOS went to a bin nothing flows through. Cutting
        // the dead clip is all that is left of that command.
        if ended {
            warn!(
                index,
                file = %self.basename_at(index),
                "clip never started and was told to end; cutting to the next"
            );
            telemetry::CLIP_ERRORS.add(1, telemetry::attrs());
            let dead = self.clips.lock().unwrap().remove(pos);
            self.concat.release_request_pad(&dead.pad);
            dead.bin.set_state(gst::State::Null).ok();
            self.pipeline.remove(&dead.bin).ok();
            self.promote();
            return;
        }
        if retry {
            self.clips.lock().unwrap()[pos].stalled = true;
            gst::element_error!(
                bin,
                gst::StreamError::Failed,
                ["no decoded pad within {CLIP_START_DEADLINE:?}, twice"]
            );
            return;
        }
        telemetry::CLIP_ERRORS.add(1, telemetry::attrs());
        warn!(
            index,
            file = %self.basename_at(index),
            was_active = pos == 0,
            "clip never started; spawning it again"
        );
        // The replacement must hold a concat pad before the dead one lets go
        // of its own: concat ends the stream when its last pad is released.
        // For the active clip that pad has to be the very next one, so the
        // preroll behind it goes first and `promote` re-picks it.
        if pos == 0 {
            self.teardown_preroll();
        }
        self.spawn_attempt(index, offset_ms, true);
        let dead = self.clips.lock().unwrap().remove(pos);
        self.concat.release_request_pad(&dead.pad);
        dead.bin.set_state(gst::State::Null).ok();
        self.pipeline.remove(&dead.bin).ok();
        if pos == 0 {
            self.promote();
        }
    }

    /// Complete a pending clip seek from the main loop, then unblock the
    /// pad's probe so data flows into concat. Runs once the first decoded
    /// buffer reaches the pad — the only point where a flush seek on the bin
    /// reliably takes (any earlier and uridecodebin3 accepts but swallows it).
    fn finish_seek(
        self: &Arc<Self>,
        decode: gst::Element,
        pad: gst::Pad,
        probes: Arc<Mutex<Vec<gst::PadProbeId>>>,
        offset_ms: i64,
    ) {
        // A jump cut this clip out before its first buffer: nothing to seek.
        if !self.clips.lock().unwrap().iter().any(|c| c.bin == decode) {
            return;
        }
        let mut offset_ms = offset_ms;
        let duration_ms = decode
            .query_duration::<gst::ClockTime>()
            .map(|d| d.mseconds() as i64);
        // Tail guard and refusal both fall back to top-of-clip.
        if !should_seek_to(offset_ms, duration_ms) {
            info!(offset_ms, "seek lands at the clip tail; starting at top");
            offset_ms = 0;
        }
        if offset_ms > 0 {
            // Past ~584 years in ms the nanosecond ClockTime overflows and
            // panics, and with the duration unknown nothing above has bounded
            // the offset. A day is past any clip's end.
            let pos = gst::ClockTime::from_mseconds((offset_ms as u64).min(86_400_000));
            // Passthrough can't decode-trim to an exact frame: snap to the
            // keyframe at/before the target instead (≤ one GOP early, so the
            // playhead the offset seeds runs up to 2s ahead of true position
            // at the corpus's 2s GOP — fine for resume).
            let flags = if self.passthrough {
                gst::SeekFlags::FLUSH | gst::SeekFlags::KEY_UNIT | gst::SeekFlags::SNAP_BEFORE
            } else {
                gst::SeekFlags::FLUSH | gst::SeekFlags::ACCURATE
            };
            if decode.seek_simple(flags, pos).is_err() {
                warn!(offset_ms, "seek refused; starting clip at top");
                offset_ms = 0;
            }
        }
        for id in probes.lock().unwrap().drain(..) {
            pad.remove_probe(id);
        }
        info!(offset_ms, "clip seeked and unblocked");

        // Record the offset the clip actually starts at (the guards above may
        // have demoted a requested offset to top-of-clip).
        if let Some(clip) = self
            .clips
            .lock()
            .unwrap()
            .iter_mut()
            .find(|c| c.bin == decode)
        {
            clip.offset_ms = offset_ms;
            clip.seek_pending = false;
        }
    }

    /// Natural boundary: the finished bin's EOS reached concat, which has
    /// already switched to the prerolled clip. Tear the finished bin down,
    /// stamp the promoted clip active, and preroll its sequential successor.
    fn on_clip_eos(self: &Arc<Self>, decode: &gst::Element, pad: &gst::Pad) {
        {
            let mut clips = self.clips.lock().unwrap();
            let live = clips.len();
            clips.retain(|c| &c.bin != decode);
            // A bin already torn down — a second EOS, or one racing a cut —
            // has no boundary to mark: promoting again would queue a third
            // clip and restamp the one on air.
            if clips.len() == live {
                return;
            }
        }
        self.recoveries.store(0, Ordering::SeqCst);
        decode.set_state(gst::State::Null).ok();
        self.pipeline.remove(decode).ok();
        self.concat.release_request_pad(pad);
        self.promote();
    }

    /// clips[0] has just gone: stamp the promoted clip active and preroll its
    /// successor, keeping the pipeline at active + prerolled-next.
    fn promote(self: &Arc<Self>) {
        self.mark_active();
        let next = self
            .clips
            .lock()
            .unwrap()
            .first()
            .map(|c| self.next_after(c.index));
        if let Some(next) = next {
            self.spawn(next, 0);
        }
    }

    /// A clip bin posted an error (corrupt file, or caps that won't negotiate
    /// under passthrough): tear the failed bin down and splice in the clip
    /// after it, so a garbage `.mp4` mid-corpus — or a resume that lands on one
    /// — costs one clip, not the pipeline. Returns false when the error is not
    /// a clip's to absorb: encoder, sink, and pipeline errors stay fatal.
    pub(crate) fn on_clip_error(self: &Arc<Self>, src: &gst::Object) -> bool {
        // A torn-down bin's already-queued messages can still arrive; anything
        // no longer under the pipeline is an echo of a handled failure.
        if !src.has_as_ancestor(&self.pipeline) {
            return true;
        }
        let (failed, was_active) = {
            let mut clips = self.clips.lock().unwrap();
            let Some(pos) = clips.iter().position(|c| src.has_as_ancestor(&c.bin)) else {
                return false;
            };
            (clips.remove(pos), pos == 0)
        };
        telemetry::CLIP_ERRORS.add(1, telemetry::attrs());
        if self.recoveries.fetch_add(1, Ordering::SeqCst) >= self.files.len() {
            error!("every clip in the playlist failed consecutively; giving up");
            return false;
        }
        warn!(
            index = failed.index,
            file = %self.basename_at(failed.index),
            was_active,
            "clip failed; skipping past it"
        );
        self.discard(&failed.bin, &failed.pad);
        // Its start deadline is the timer that reported it, so no later one
        // is left to stop it.
        if failed.stalled {
            self.bury(&failed.bin);
        }
        let next = if was_active {
            self.mark_active();
            // Preroll the promoted clip's successor, like a natural boundary.
            self.clips
                .lock()
                .unwrap()
                .first()
                .map(|c| c.index)
                .unwrap_or(failed.index)
        } else {
            // The preroll failed: replace it with the clip after it, not the
            // active clip's successor — that would respawn the bad clip.
            failed.index
        };
        self.spawn(self.next_after(next), 0);
        true
    }

    /// Pipeline running time: how long the pipeline has been playing, by the
    /// clock. Unlike a position query (answered from stream time, which jumps
    /// with every clip's segment) this is monotonic and wall-paced — and it
    /// keeps that pace when the streaming thread is wedged, so it is uptime,
    /// not proof that frames are flowing.
    pub(crate) fn running_time(&self) -> Option<gst::ClockTime> {
        let now = self.pipeline.clock()?.time();
        Some(now.saturating_sub(self.pipeline.base_time()?))
    }

    /// Stamp the current active clip (clips[0]) with the running time it went
    /// live, so the playhead can report position within the clip.
    pub(crate) fn mark_active(&self) {
        let rt = self.running_time();
        if let Some(active) = self.clips.lock().unwrap().first_mut() {
            active.start_rt = rt.or(Some(gst::ClockTime::ZERO));
        }
    }

    /// Drop a clip's bin: release its concat pad, stop it, remove it.
    ///
    /// A bin with no pad yet is still starting, and stopping it then can hang
    /// the caller for good: its typefind thread, announcing the type, waits
    /// for a lock the state change holds, while the state change waits for
    /// that thread to stop. Such a bin only leaves the pipeline here and keeps
    /// running, unlinked; `bury` stops it when its pad appears or its start
    /// deadline passes. Main loop only.
    fn discard(&self, bin: &gst::Element, pad: &gst::Pad) {
        // Listed before the concat pad goes, so a pad-added racing this never
        // links into a released pad.
        self.doomed.lock().unwrap().push(bin.clone());
        // Released before the bin stops: a prerolled bin's streaming thread is
        // parked inside concat waiting for its turn, holding its pad's stream
        // lock — set_state(Null) needs that lock to deactivate the pad and
        // deadlocks unless the release wakes the waiter first. Releasing the
        // *active* pad is also what makes concat cut to the prerolled clip.
        self.concat.release_request_pad(pad);
        if bin.src_pads().is_empty() {
            self.pipeline.remove(bin).ok();
        } else {
            self.bury(bin);
        }
    }

    /// Stop a discarded bin. False when `bin` is not one, or already stopped.
    fn bury(&self, bin: &gst::Element) -> bool {
        let mut doomed = self.doomed.lock().unwrap();
        let Some(pos) = doomed.iter().position(|b| b == bin) else {
            return false;
        };
        doomed.remove(pos);
        drop(doomed);
        bin.set_state(gst::State::Null).ok();
        self.pipeline.remove(bin).ok();
        true
    }

    /// Tear down the prerolled clip(s) behind the active one, releasing their
    /// concat pads — so a following `spawn` becomes concat's next pad.
    fn teardown_preroll(&self) {
        let extra: Vec<Clip> = self.clips.lock().unwrap().drain(1..).collect();
        for c in extra {
            self.discard(&c.bin, &c.pad);
        }
    }

    /// Redirect playback to `index` (optionally seeked): swap it in as the
    /// prerolled clip, then finish the active clip so concat cuts straight to
    /// it through the same long-lived encoder.
    pub(crate) fn play_index(self: &Arc<Self>, index: usize, offset_ms: i64) {
        self.play_riding(index, offset_ms, None);
    }

    /// play_index, recording the sneak (if any) the new clip starts.
    fn play_riding(self: &Arc<Self>, index: usize, offset_ms: i64, riding: Option<&'static str>) {
        *self.riding.lock().unwrap() = riding;
        self.teardown_preroll();
        self.spawn(index, offset_ms);
        self.jump();
    }

    /// A random clip: from `corpus` when named (the way into a block outside
    /// the mode — it rides to the block's end, then returns), else from the
    /// mode. A corpus with no clips falls back to the mode.
    pub(crate) fn play_random(self: &Arc<Self>, corpus: Option<&str>) {
        let named = corpus.and_then(|c| {
            let set = parse_corpora(&[c]);
            if indices_in(&self.corpora, &set).is_empty() {
                warn!(
                    corpus = c,
                    "play.random: no clips in that corpus; using the mode"
                );
                return None;
            }
            set.first().copied()
        });
        let Some(c) = named else {
            self.play_index(self.random_index(), 0);
            return;
        };
        let index = self.random_in(&indices_in(&self.corpora, &[c]));
        // A corpus already in the mode is the ordinary rotation, not a sneak.
        let sneak = (!self.mode.lock().unwrap().contains(&c)).then_some(c);
        self.play_riding(index, 0, sneak);
    }

    /// play.file and play.at: the clip named `name`, from `position_ms` in
    /// (0 = top of clip).
    pub(crate) fn play_at(self: &Arc<Self>, name: &str, position_ms: i64) {
        match self.find(name) {
            Some(i) => self.play_index(i, position_ms),
            None => warn!(file = name, position_ms, "play: not in playlist"),
        }
    }

    /// skip/back count clips in the mode, so a skip can't walk the rotation
    /// into a corpus it excludes.
    pub(crate) fn skip(self: &Arc<Self>, n: i32) {
        let i = step_in_mode(self.active_index(), n, true, &self.mode_ids());
        self.play_index(i, 0);
    }

    pub(crate) fn back(self: &Arc<Self>, n: i32) {
        let i = step_in_mode(self.active_index(), n, false, &self.mode_ids());
        self.play_index(i, 0);
    }

    /// The stdin `j` analogue: finish the active clip *now*. Its EOS probe
    /// promotes the already-prerolled next clip through the same long-lived
    /// encoder — same mechanism as a natural boundary.
    ///
    /// A clip still waiting on its seek can't be finished that way: the seek's
    /// probes drop the EOS, and its flush discards one queued behind them, so
    /// the clip would play out in full. It is cut instead, like a failed clip —
    /// releasing its concat pad is what moves concat on. Main loop only.
    pub(crate) fn jump(self: &Arc<Self>) {
        let Some((bin, pad, seek_pending)) = self.clips.lock().unwrap().first_mut().map(|c| {
            c.ending = !c.seek_pending;
            (c.bin.clone(), c.pad.clone(), c.seek_pending)
        }) else {
            return;
        };
        if !seek_pending {
            bin.send_event(gst::event::Eos::new());
            return;
        }
        info!("cutting a clip whose seek is still pending");
        self.clips.lock().unwrap().retain(|c| c.bin != bin);
        self.discard(&bin, &pad);
        self.promote();
    }

    /// Basename of the active clip (`2018_0704_120000.MP4`), as served over
    /// `/playout/current`. None when nothing is playing.
    pub(crate) fn current_basename(&self) -> Option<String> {
        let index = self.clips.lock().unwrap().first()?.index;
        Some(self.basename_at(index))
    }

    /// Current clip basename + playback position (ms) for the lastplayed
    /// last-value cache. Position = start offset + running time since the
    /// clip went active — clock-derived, so it can neither freeze nor race
    /// ahead the way position queries (stream time) and PTS watermarks
    /// (decode/queue horizon) both do. Falls back to the offset alone before
    /// the clip is stamped active.
    pub(crate) fn playhead(&self) -> Option<(String, i64)> {
        let clips = self.clips.lock().unwrap();
        let active = clips.first()?;
        let basename = self.basename_at(active.index);
        let position_ms = match (self.running_time(), active.start_rt) {
            (Some(now), Some(start)) => {
                active.offset_ms + (now.mseconds() as i64 - start.mseconds() as i64).max(0)
            }
            _ => active.offset_ms,
        };
        Some((basename, position_ms))
    }

    /// Clip duration in ms via a pbutils Discoverer parse of the container
    /// (headers only, no decode). None when the file can't be parsed — seek
    /// walks treat such a clip as a boundary they land at rather than a span
    /// they can measure.
    fn probe_duration_ms(&self, index: usize) -> Option<i64> {
        let disc = gst_pbutils::Discoverer::new(gst::ClockTime::from_seconds(5)).ok()?;
        let info = disc.discover_uri(&self.uri_at(index)).ok()?;
        Some(info.duration()?.mseconds() as i64)
    }

    /// Resolve the seek verb's signed delta against the live playhead into a
    /// landing (index, offset_ms). The walk's duration lookups run on a
    /// bounded probe budget (see `budgeted_durations`), so a corpus-scale
    /// seek lands approximately instead of burst-parsing thousands of clips.
    /// Probing is file I/O, so callers must run this OFF the GLib main loop
    /// (which clip teardown shares) and hand the result to play_index there.
    pub(crate) fn seek_target(&self, delta_ms: i64) -> (usize, i64) {
        let active = self.active_index();
        let pos_ms = self.playhead().map(|(_, p)| p).unwrap_or(0);
        seek_walk(
            active,
            pos_ms,
            delta_ms,
            self.files.len(),
            budgeted_durations(
                &self.durations,
                |i| self.probe_duration_ms(i),
                MAX_SEEK_PROBES,
            ),
        )
    }
}

#[cfg(test)]
impl Player {
    /// A player over a NULL-state pipeline: one `clip_<i>.mp4` per entry of
    /// `corpora`, nothing on disk. Clip bins spawn and tear down but never
    /// stream, so the clip list is the whole observable state.
    pub(crate) fn idle(corpora: &[&'static str], mode: &[&'static str]) -> SharedPlayer {
        gst::init().unwrap();
        let pipeline = gst::Pipeline::new();
        let concat = gst::ElementFactory::make("concat").build().unwrap();
        pipeline.add(&concat).unwrap();
        Arc::new(Player {
            pipeline,
            concat,
            files: (0..corpora.len())
                .map(|i| PathBuf::from(format!("/corpus/clip_{i}.mp4")))
                .collect(),
            parked_dirs: Vec::new(),
            corpora: corpora.to_vec(),
            mode: Mutex::new(mode.to_vec()),
            riding: Mutex::new(None),
            clips: Mutex::new(Vec::new()),
            passthrough: true,
            recoveries: AtomicUsize::new(0),
            doomed: Mutex::new(Vec::new()),
            durations: Mutex::new(HashMap::new()),
        })
    }

    /// (playlist index, start offset ms) of each live clip, in play order.
    pub(crate) fn queue(&self) -> Vec<(usize, i64)> {
        let clips = self.clips.lock().unwrap();
        clips.iter().map(|c| (c.index, c.offset_ms)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{Player, gst};
    use super::{corpus_of, indices_in, next_index, parse_corpora, should_seek_to, step_in_mode};
    use gst::prelude::*;
    use std::path::Path;

    /// Clip bins under the pipeline (everything but concat) and the concat
    /// pads they hold: a torn-down clip must give up both.
    fn bins_and_pads(p: &Player) -> (usize, usize) {
        (p.pipeline.children().len() - 1, p.concat.sink_pads().len())
    }

    fn bin(p: &Player, k: usize) -> gst::Element {
        p.clips.lock().unwrap()[k].bin.clone()
    }

    /// An EOS sent to a clip still waiting on its seek is dropped by the
    /// seek's probes, so a redirect that relied on it would sit behind the
    /// whole clip. The clip is cut on the spot instead.
    #[test]
    fn a_redirect_cuts_an_active_clip_whose_seek_is_pending() {
        let p = Player::idle(&["s1"; 3], &["s1"]);
        p.spawn(1, 5000);
        p.spawn(2, 0);
        // Not yet stamped active: the playhead is the offset it will start at.
        assert_eq!(p.playhead(), Some(("clip_1.mp4".to_string(), 5000)));

        p.back(1);
        // The target is on air with its own successor prerolled behind it.
        assert_eq!(p.queue(), [(0, 0), (1, 0)]);
        assert_eq!(p.current_basename().as_deref(), Some("clip_0.mp4"));
        assert_eq!(bins_and_pads(&p), (2, 2));
    }

    /// A bin that never streamed has no duration to bound the offset by, so
    /// the seek position is what has to stay inside a ClockTime.
    #[test]
    fn an_absurd_seek_offset_does_not_panic() {
        let p = Player::idle(&["s1"; 3], &["s1"]);
        p.spawn(1, i64::MAX);
        let (decode, pad) = {
            let clips = p.clips.lock().unwrap();
            (clips[0].bin.clone(), clips[0].pad.clone())
        };
        p.finish_seek(decode, pad, Default::default(), i64::MAX);
        assert!(!p.clips.lock().unwrap()[0].seek_pending);
    }

    /// One boundary per clip: a second EOS for a bin that is already gone
    /// leaves the queue at active + prerolled-next.
    #[test]
    fn a_second_eos_for_the_same_clip_promotes_nothing() {
        let p = Player::idle(&["s1"; 3], &["s1"]);
        p.spawn(1, 0);
        p.spawn(2, 0);
        let (finished, pad) = {
            let clips = p.clips.lock().unwrap();
            (clips[0].bin.clone(), clips[0].pad.clone())
        };
        p.on_clip_eos(&finished, &pad);
        assert_eq!(p.queue(), [(2, 0), (0, 0)]);

        p.on_clip_eos(&finished, &pad);
        assert_eq!(p.queue(), [(2, 0), (0, 0)]);
        assert_eq!(bins_and_pads(&p), (2, 2));
    }

    /// A clip past its seek ends the ordinary way: the redirect swaps the
    /// preroll and the clip on air stays until its EOS reaches concat.
    #[test]
    fn a_redirect_swaps_the_preroll_and_the_boundary_promotes_it() {
        let p = Player::idle(&["s1"; 3], &["s1"]);
        p.spawn(1, 0);
        p.spawn(2, 0);

        p.back(1);
        assert_eq!(p.queue(), [(1, 0), (0, 0)]);
        assert_eq!(bins_and_pads(&p), (2, 2));

        let (finished, pad) = {
            let clips = p.clips.lock().unwrap();
            (clips[0].bin.clone(), clips[0].pad.clone())
        };
        p.on_clip_eos(&finished, &pad);
        assert_eq!(p.queue(), [(0, 0), (1, 0)]);
        assert_eq!(bins_and_pads(&p), (2, 2));
    }

    /// A bin with no decoded pad at its deadline is replaced by a second try
    /// at the same clip, in the same place in the queue. An idle player's
    /// bins never stream, so every one of them reads as dead on arrival.
    /// A preroll torn down before it has a pad is not stopped on the spot —
    /// that state change can deadlock against its typefind thread — but leaves
    /// the pipeline and is stopped at its start deadline.
    #[test]
    fn a_preroll_with_no_pad_leaves_the_pipeline_and_is_stopped_later() {
        let p = Player::idle(&["s1"; 3], &["s1"]);
        p.spawn(0, 0);
        p.spawn(1, 0);
        let preroll = bin(&p, 1);

        p.play_index(2, 0);
        assert_eq!(p.queue(), [(0, 0), (2, 0)]);
        assert_eq!(bins_and_pads(&p), (2, 2));
        assert_eq!(*p.doomed.lock().unwrap(), std::slice::from_ref(&preroll));

        p.on_clip_stalled(&preroll, false);
        assert!(p.doomed.lock().unwrap().is_empty());
        assert_eq!(p.queue(), [(0, 0), (2, 0)]);
        assert!(!p.bury(&preroll));
    }

    #[test]
    fn a_clip_that_never_started_is_spawned_again_in_place() {
        let p = Player::idle(&["s1"; 4], &["s1"]);
        p.spawn(1, 5000);
        p.spawn(2, 0);

        // The preroll: same clip, still behind the active one.
        let dead = bin(&p, 1);
        p.on_clip_stalled(&dead, false);
        assert_eq!(p.queue(), [(1, 5000), (2, 0)]);
        assert_ne!(bin(&p, 1), dead);
        assert_eq!(bins_and_pads(&p), (2, 2));

        // The clip on air: same clip and offset, on the pad concat plays
        // next, with its successor prerolled again behind it.
        let dead = bin(&p, 0);
        p.on_clip_stalled(&dead, false);
        assert_eq!(p.queue(), [(1, 5000), (2, 0)]);
        assert_ne!(bin(&p, 0), dead);
        assert_eq!(bins_and_pads(&p), (2, 2));

        // A deadline for a bin already torn down moves nothing.
        p.on_clip_stalled(&dead, false);
        assert_eq!(p.queue(), [(1, 5000), (2, 0)]);
    }

    /// A dead clip on air that a command has already ended is cut, so the
    /// commanded clip behind it plays — not spawned again in front of it.
    #[test]
    fn a_dead_clip_already_told_to_end_is_cut_to_the_commanded_one() {
        let p = Player::idle(&["s1"; 4], &["s1"]);
        p.spawn(0, 0);
        p.spawn(1, 0);
        let dead = bin(&p, 0);
        p.play_index(3, 0);
        assert_eq!(p.queue(), [(0, 0), (3, 0)]);

        p.on_clip_stalled(&dead, false);
        assert_eq!(p.queue(), [(3, 0), (0, 0)]);
        assert_eq!(bins_and_pads(&p), (2, 2));
    }

    /// The second try stalling too is the clip's own failure: it goes to the
    /// bus as an error from the bin, which the error path skips past.
    #[test]
    fn a_second_stall_is_posted_as_the_clips_error() {
        let p = Player::idle(&["s1"; 3], &["s1"]);
        p.spawn(0, 0);
        p.spawn(1, 0);
        let dead = bin(&p, 1);
        p.on_clip_stalled(&dead, true);

        let bus = p.pipeline.bus().unwrap();
        let msg = bus.pop_filtered(&[gst::MessageType::Error]).unwrap();
        assert!(p.on_clip_error(msg.src().unwrap()));
        assert_eq!(p.queue(), [(0, 0), (2, 0)]);
        assert!(p.doomed.lock().unwrap().is_empty());
    }

    #[test]
    fn a_failed_clip_is_replaced_by_the_one_after_it() {
        let p = Player::idle(&["s1"; 4], &["s1"]);
        p.spawn(0, 0);
        p.spawn(1, 0);

        // The preroll fails: the clip after it takes its place. The active
        // clip's successor would be the bad clip again.
        let bad = bin(&p, 1);
        assert!(p.on_clip_error(bad.upcast_ref()));
        assert_eq!(p.queue(), [(0, 0), (2, 0)]);

        // The clip on air fails: the preroll is promoted, its successor prerolled.
        assert!(p.on_clip_error(bin(&p, 0).upcast_ref()));
        assert_eq!(p.queue(), [(2, 0), (3, 0)]);
        assert_eq!(bins_and_pads(&p), (2, 2));

        // A late message from a bin already torn down is absorbed and moves nothing.
        assert!(p.on_clip_error(bad.upcast_ref()));
        // An error from under the pipeline that no clip owns is not absorbed.
        assert!(!p.on_clip_error(p.concat.upcast_ref()));
        assert_eq!(p.queue(), [(2, 0), (3, 0)]);
    }

    #[test]
    fn only_consecutive_failures_past_the_playlist_length_are_fatal() {
        let p = Player::idle(&["s1"; 3], &["s1"]);
        p.spawn(0, 0);
        p.spawn(1, 0);
        let fail_preroll = || p.on_clip_error(bin(&p, 1).upcast_ref());

        // One failure per playlist entry is absorbed.
        assert!((0..3).all(|_| fail_preroll()));
        // A clip that plays to its end clears the count.
        let (finished, pad) = {
            let clips = p.clips.lock().unwrap();
            (clips[0].bin.clone(), clips[0].pad.clone())
        };
        p.on_clip_eos(&finished, &pad);
        assert!((0..3).all(|_| fail_preroll()));
        // One more with nothing played in between: the corpus is bad.
        assert!(!fail_preroll());
    }

    #[test]
    fn a_mode_change_repicks_the_preroll_and_a_set_with_no_clips_is_refused() {
        let p = Player::idle(&["s1", "s1", "s2", "s2"], &["s1"]);
        p.spawn(0, 0);
        p.spawn(1, 0);
        *p.riding.lock().unwrap() = Some("s2");

        p.set_mode(vec!["s2fast"]);
        assert_eq!(*p.mode.lock().unwrap(), ["s1"]);
        assert_eq!(*p.riding.lock().unwrap(), Some("s2"));
        assert_eq!(p.queue(), [(0, 0), (1, 0)]);

        // The clip on air plays out; what follows it comes from the new mode.
        p.set_mode(vec!["s2"]);
        assert_eq!(*p.mode.lock().unwrap(), ["s2"]);
        assert_eq!(*p.riding.lock().unwrap(), None);
        assert_eq!(p.queue(), [(0, 0), (2, 0)]);
        assert_eq!(bins_and_pads(&p), (2, 2));
    }

    #[test]
    fn play_random_rides_only_a_corpus_outside_the_mode() {
        let p = Player::idle(&["s1", "s1", "s2", "s2"], &["s1"]);
        p.spawn(0, 0);
        let riding = || *p.riding.lock().unwrap();

        p.play_random(Some("s2"));
        assert!([2, 3].contains(&p.queue()[1].0));
        assert_eq!(riding(), Some("s2"));

        // In the mode already, with no clips, unknown, or unnamed: each is the
        // ordinary rotation, and ends the ride the sneak before it began.
        for corpus in [Some("s1"), Some("s2fast"), Some("s9"), None] {
            p.play_random(Some("s2"));
            p.play_random(corpus);
            assert!([0, 1].contains(&p.queue()[1].0), "{corpus:?}");
            assert_eq!(riding(), None, "{corpus:?}");
        }
        assert_eq!(bins_and_pads(&p), (2, 2));
    }

    #[test]
    fn skip_wraps_and_floors_to_one() {
        let all = [0, 1, 2, 3, 4];
        let skip = |a, n| step_in_mode(a, n, true, &all);
        assert_eq!(skip(0, 1), 1);
        assert_eq!(skip(3, 3), 1); // 3+3=6 % 5
        assert_eq!(skip(4, 1), 0); // wrap
        assert_eq!(skip(2, 0), 3); // n<1 treated as 1
        assert_eq!(skip(2, -4), 3);
        assert_eq!(skip(2, 5), 2); // a whole lap
    }

    #[test]
    fn back_wraps_and_floors_to_one() {
        let all = [0, 1, 2, 3, 4];
        let back = |a, n| step_in_mode(a, n, false, &all);
        assert_eq!(back(1, 1), 0);
        assert_eq!(back(0, 1), 4); // wrap
        assert_eq!(back(2, 3), 4); // 2-3 mod 5
        assert_eq!(back(3, 0), 2); // n<1 treated as 1
    }

    #[test]
    fn skip_and_back_count_only_in_mode_clips() {
        // Playlist s1 s1 s1 s2 s2 s2fast, mode {s1}: ids 0..=2.
        let ids = [0, 1, 2];
        assert_eq!(step_in_mode(2, 1, true, &ids), 0); // never into the s2 tail
        assert_eq!(step_in_mode(0, 1, false, &ids), 2);
        // From a sneaked s2 clip at 4: forward 1 is the next in-mode entry
        // (wrapping to 0), back 1 the previous one.
        assert_eq!(step_in_mode(4, 1, true, &ids), 0);
        assert_eq!(step_in_mode(4, 2, true, &ids), 1);
        assert_eq!(step_in_mode(4, 1, false, &ids), 2);
        assert_eq!(step_in_mode(4, 3, false, &ids), 0);
        // Mode {s2}: ids 3, 4; from s1 clip 1 forward 1 lands on 3.
        assert_eq!(step_in_mode(1, 1, true, &[3, 4]), 3);
        assert_eq!(step_in_mode(1, 1, false, &[3, 4]), 4);
        // Chat-sized n never indexes out of range.
        assert_eq!(
            step_in_mode(0, i32::MAX, true, &ids),
            ids[(i32::MAX as usize) % 3]
        );
    }

    #[test]
    fn corpus_is_the_top_level_subdir() {
        assert_eq!(corpus_of(Path::new("2018_0512_202531_002.MP4")), "s1");
        assert_eq!(
            corpus_of(Path::new("s2/20260205101500_000001_s0000.MP4")),
            "s2"
        );
        assert_eq!(corpus_of(Path::new("s2fast/a.MP4")), "s2fast");
        assert_eq!(corpus_of(Path::new("s2/nested/deeper.mp4")), "s2");
        assert_eq!(corpus_of(Path::new("other/a.mp4")), "s1");
        assert_eq!(corpus_of(Path::new("s1/a.mp4")), "s1");
        // A file named like a corpus is still a root-level s1 clip.
        assert_eq!(corpus_of(Path::new("s2")), "s1");
    }

    #[test]
    fn parse_corpora_keeps_known_names_in_order() {
        assert_eq!(parse_corpora(&["s2", "s1", "s2"]), ["s1", "s2"]);
        assert_eq!(parse_corpora(&[" s2fast ", "s3", ""]), ["s2fast"]);
        assert!(parse_corpora::<&str>(&[]).is_empty());
    }

    #[test]
    fn boundaries_stay_in_mode_and_ride_a_sneaked_block_home() {
        //            0     1     2     3     4     5         6
        let corpora = ["s1", "s1", "s1", "s2", "s2", "s2fast", "s2fast"];
        let next = |finished, mode: &[&str]| {
            next_index(finished, &corpora, None, |i| mode.contains(&corpora[i]))
        };
        let ride = |finished, mode: &[&str], riding| {
            next_index(finished, &corpora, Some(riding), |i| {
                mode.contains(&corpora[i])
            })
        };
        // {s1}: the s1 run wraps on itself, never into the s2 tail.
        assert_eq!(next(1, &["s1"]), 2);
        assert_eq!(next(2, &["s1"]), 0);
        // A sneaked s2 clip rides its block to the end, then comes home.
        assert_eq!(ride(3, &["s1"], "s2"), 4);
        assert_eq!(ride(4, &["s1"], "s2"), 0);
        // An out-of-mode clip nobody sneaked into (an explicit play.file)
        // hands straight back to the mode.
        assert_eq!(next(3, &["s1"]), 0);
        // {s1,s2}: s1 runs into s2, and the last s2 wraps home past s2fast.
        assert_eq!(next(2, &["s1", "s2"]), 3);
        assert_eq!(next(4, &["s1", "s2"]), 0);
        // A fast block {s2fast} loops on itself; a sneak into it from {s1}
        // rides to its end, then wraps home.
        assert_eq!(next(6, &["s2fast"]), 5);
        assert_eq!(ride(5, &["s1"], "s2fast"), 6);
        assert_eq!(ride(6, &["s1"], "s2fast"), 0);
        // An s1 clip on screen when the mode flips to {s2fast} hands straight
        // on, rather than riding the whole s1 corpus first.
        assert_eq!(next(0, &["s2fast"]), 5);
        // {s2} alone loops its block.
        assert_eq!(next(4, &["s2"]), 3);
        assert_eq!(indices_in(&corpora, &["s2"]), [3, 4]);
    }

    #[test]
    fn seek_guards() {
        assert!(!should_seek_to(0, Some(60_000))); // no offset
        assert!(!should_seek_to(-5, Some(60_000)));
        assert!(should_seek_to(30_000, Some(60_000))); // mid-clip
        assert!(!should_seek_to(58_000, Some(60_000))); // tail guard
        assert!(!should_seek_to(59_500, Some(60_000))); // past the end
        assert!(should_seek_to(30_000, None)); // unknown duration errs toward seeking
        assert!(should_seek_to(30_000, Some(0)));
    }

    #[test]
    fn seek_walk_moves_by_signed_spans() {
        use super::seek_walk;
        // Three 180s clips; -1 marks a clip Discoverer couldn't measure.
        let durs = |list: &'static [i64]| {
            move |i: usize| {
                let d = list[i];
                (d >= 0).then_some(d)
            }
        };
        let uniform = durs(&[180_000, 180_000, 180_000]);

        // Within the active clip, both directions.
        assert_eq!(seek_walk(0, 10_000, 5_000, 3, uniform), (0, 15_000));
        assert_eq!(seek_walk(1, 60_000, -30_000, 3, uniform), (1, 30_000));
        assert_eq!(seek_walk(1, 5_000, 0, 3, uniform), (1, 5_000));

        // Across boundaries, wrapping in both directions.
        assert_eq!(seek_walk(0, 170_000, 20_000, 3, uniform), (1, 10_000));
        assert_eq!(seek_walk(0, 0, 400_000, 3, uniform), (2, 40_000));
        assert_eq!(seek_walk(2, 170_000, 20_000, 3, uniform), (0, 10_000));
        assert_eq!(seek_walk(1, 10_000, -30_000, 3, uniform), (0, 160_000));
        assert_eq!(seek_walk(0, 10_000, -30_000, 3, uniform), (2, 160_000));

        // A clip with an unknown duration is a boundary, not a span: forward
        // lands at the top of the clip after it, backward at its own top.
        let holey = durs(&[180_000, -1, 180_000]);
        assert_eq!(seek_walk(0, 0, 200_000, 3, holey), (2, 0));
        assert_eq!(seek_walk(2, 10_000, -30_000, 3, holey), (1, 0));

        // Moves longer than the corpus wrap modulo its total length (540s):
        // +10000s ≡ +280s → clip 1 @ 100s; -10000s ≡ +260s → clip 1 @ 80s.
        assert_eq!(seek_walk(0, 0, 10_000_000, 3, uniform), (1, 100_000));
        assert_eq!(seek_walk(0, 0, -10_000_000, 3, uniform), (1, 80_000));
        // Exact multiples of the corpus land back where they started.
        assert_eq!(seek_walk(1, 30_000, 5_400_000, 3, uniform), (1, 30_000));
        assert_eq!(seek_walk(1, 30_000, -5_400_000, 3, uniform), (1, 30_000));
        // Extreme deltas saturate instead of overflowing, then wrap.
        let (i, off) = seek_walk(0, 0, i64::MIN, 3, uniform);
        assert!(i < 3 && (0..180_000).contains(&off));
    }

    #[test]
    fn budgeted_durations_caps_probes_and_estimates_beyond() {
        use super::budgeted_durations;
        use std::collections::HashMap;
        use std::sync::Mutex;

        let cache: Mutex<HashMap<usize, i64>> = Mutex::new(HashMap::from([(0, 100_000)]));
        let mut probed = Vec::new();
        {
            let mut durs = budgeted_durations(
                &cache,
                |i| {
                    probed.push(i);
                    Some(200_000)
                },
                2,
            );
            assert_eq!(durs(0), Some(100_000)); // cache hit costs no probe
            assert_eq!(durs(1), Some(200_000)); // probed
            assert_eq!(durs(2), Some(200_000)); // probed — budget spent
            assert_eq!(durs(3), Some(166_666)); // mean of {100k, 200k, 200k}
            assert_eq!(durs(1), Some(200_000)); // probe result was cached
        }
        assert_eq!(probed, [1, 2]);
    }

    #[test]
    fn corpus_scale_seek_probes_at_most_the_budget() {
        use super::{budgeted_durations, seek_walk};
        use std::collections::HashMap;
        use std::sync::Mutex;

        let cache = Mutex::new(HashMap::new());
        let probed = std::cell::Cell::new(0usize);
        let durs = budgeted_durations(
            &cache,
            |_| {
                probed.set(probed.get() + 1);
                Some(180_000)
            },
            30,
        );
        // A years-long delta over a cold 4406-clip corpus: the walk must
        // land somewhere sane while parsing only its probe budget.
        let (i, off) = seek_walk(0, 0, 10 * 365 * 24 * 3_600_000, 4406, durs);
        assert!(i < 4406 && (0..180_000).contains(&off));
        assert_eq!(probed.get(), 30);
    }

    /// `delta_ms` is chat input: `!skip 1h30m` in Twitch chat becomes a signed
    /// span that reaches `seek_walk` unclamped, so the examples above can't
    /// stand in for the input space. Sweep it instead and assert the one
    /// property every landing must hold — the playhead is inside a real clip.
    /// A landing past a clip's end feeds `should_seek_to` an offset the clip
    /// can't satisfy; a landing off the end of the playlist panics on the
    /// `files[index]` that follows.
    ///
    /// A plain seeded loop, not a fuzzing harness: the input is four integers
    /// plus a duration table, so `cargo fuzz` (nightly, a second crate, a
    /// libfuzzer dependency) would buy nothing a xorshift can't reach.
    #[test]
    fn seek_walk_always_lands_inside_a_clip() {
        use super::seek_walk;

        let mut state: u64 = 0x2026_0729;
        let mut rand = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        for case_n in 0..200_000u64 {
            let len = 1 + (rand() % 12) as usize;
            // Half the cases use a uniform corpus with deltas that are exact
            // multiples of a clip and of the whole lap. Fully random durations
            // never land a walk exactly on a clip boundary, which is where the
            // off-by-one lives, so chance alone would not reach it.
            let aligned = case_n % 2 == 0;
            // Durations as Discoverer really answers them: mostly real, and
            // occasionally unmeasurable (-1) or zero-length, which the walk
            // treats as boundaries rather than spans.
            let clip_ms = 1 + (rand() % 600_000) as i64;
            let durations: Vec<i64> = (0..len)
                .map(|_| {
                    if aligned {
                        return clip_ms;
                    }
                    match rand() % 10 {
                        0 => -1,
                        1 => 0,
                        _ => 1 + (rand() % 600_000) as i64,
                    }
                })
                .collect();
            let active = (rand() % len as u64) as usize;
            // Positions include a negative one (the playhead clamps it) and an
            // absurd one, so the delta arithmetic saturates rather than wraps.
            let pos_ms = if aligned {
                clip_ms * (rand() % 3) as i64
            } else {
                match rand() % 4 {
                    0 => 0,
                    1 => (rand() % 600_000) as i64,
                    2 => -((rand() % 1_000) as i64),
                    _ => i64::MAX / 2,
                }
            };
            // Both extremes, plus spans far longer than any real corpus — a
            // decade of dashcam footage is ~10^11 ms.
            let delta_ms = if aligned {
                // Whole clips and whole laps, forward and back.
                let steps = (rand() % (4 * len as u64 + 1)) as i64;
                let unit = if rand() % 2 == 0 {
                    clip_ms
                } else {
                    clip_ms * len as i64
                };
                let magnitude = steps * unit;
                if rand() % 2 == 0 {
                    magnitude
                } else {
                    -magnitude
                }
            } else {
                match rand() % 6 {
                    0 => i64::MIN,
                    1 => i64::MAX,
                    2 => (rand() % 10_000_000) as i64,
                    3 => -((rand() % 10_000_000) as i64),
                    4 => 0,
                    _ => (rand() % 1_000_000_000_000) as i64,
                }
            };

            let (index, offset) = seek_walk(active, pos_ms, delta_ms, len, |i| {
                let d = durations[i];
                (d >= 0).then_some(d)
            });

            let case = format!(
                "active={active} pos_ms={pos_ms} delta_ms={delta_ms} durations={durations:?}"
            );
            assert!(index < len, "landed off the playlist: {case} -> {index}");
            assert!(
                offset >= 0,
                "landed at a negative offset: {case} -> {offset}"
            );
            if durations[index] > 0 {
                assert!(
                    offset < durations[index],
                    "landed past the end of clip {index}: {case} -> {offset}"
                );
            }
        }
    }
}
