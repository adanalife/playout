//! Control plane. Commands arrive over **core NATS** (fire-and-forget,
//! `tripbot.<env>.playout.<verb>.<platform>`); the currently-playing clip and
//! playback position flow back through the `TRIPBOT_PLAYOUT_LASTPLAYED`
//! JetStream last-value cache, which a restarted instance reads to resume where
//! it left off. Both names are the wire contract tripbot's playout-client and
//! the console speak.

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream;
use futures::StreamExt;
use gst::glib;
use gstreamer as gst;
use serde::Deserialize;
use tracing::{info, warn};

use crate::SharedPlayer;

/// JetStream stream backing the lastplayed last-value cache.
const LASTPLAYED_STREAM: &str = "TRIPBOT_PLAYOUT_LASTPLAYED";

/// The command verbs this server subscribes to, each under its own platform
/// leaf.
const VERBS: [&str; 7] = [
    "playlist.mode",
    "play.random",
    "play.file",
    "play.at",
    "skip",
    "back",
    "seek",
];

fn subject(env: &str, verb: &str) -> String {
    format!("tripbot.{env}.playout.{verb}")
}

// Payloads — the fields playout acts on. serde ignores the envelope's
// emitted_at and any other keys. One shape covers play.file, play.at, and the
// lastplayed record: a clip plus an optional offset (absent = top of clip).
#[derive(Deserialize)]
struct FileAt {
    file: String,
    #[serde(default)]
    position_ms: i64,
}

#[derive(Deserialize)]
struct NArg {
    #[serde(default)]
    n: i32,
}

/// play.random: an optional corpus to draw from instead of the mode.
#[derive(Deserialize)]
struct RandomArg {
    #[serde(default)]
    corpus: Option<String>,
}

/// playlist.mode: the corpora the ambient rotation draws from.
#[derive(Deserialize)]
struct ModeArg {
    corpora: Vec<String>,
}

#[derive(Deserialize)]
struct DeltaArg {
    #[serde(default)]
    delta_ms: i64,
}

pub struct Control {
    client: async_nats::Client,
    env: String,
    platform: String,
}

/// Connect to NATS and ensure the lastplayed stream exists. Returns None only
/// on a non-retryable config error; a server that's merely unreachable yields a
/// client that keeps dialing in the background (`retry_on_initial_connect`).
///
/// That retry covers the boot-race where a node reboot brings NATS up alongside
/// playout — without it the control plane stays dead for the life of the
/// process. The command subscriptions queue client-side and flush the moment
/// NATS answers, and `playout_nats_connected` tracks the live state via the
/// event callback so the gap is visible on the dashboard.
pub async fn connect(env: String, platform: String, url: String) -> Option<Control> {
    let client = match async_nats::ConnectOptions::new()
        .retry_on_initial_connect()
        .event_callback(|event| async move {
            match event {
                async_nats::Event::Connected => {
                    info!("nats connected");
                    crate::telemetry::set_nats_connected(true);
                }
                async_nats::Event::Disconnected => {
                    warn!("nats disconnected; control plane paused until reconnect");
                    crate::telemetry::set_nats_connected(false);
                }
                _ => {}
            }
        })
        .connect(&url)
        .await
    {
        Ok(c) => c,
        Err(e) => {
            warn!(err = %e, url = %url, "nats connect failed; control plane disabled");
            return None;
        }
    };

    // retry_on_initial_connect returns before the first handshake completes, so
    // wait a bounded spell for it here — otherwise the resume read below races
    // the connection and every boot cold-starts on a random clip. If NATS is
    // genuinely down the wait times out and we proceed anyway: resume is skipped
    // this boot, but the queued subscriptions still wire the control plane up
    // once NATS recovers.
    wait_for_connect(&client, Duration::from_secs(10)).await;

    // Idempotent: the stream outlives any single instance, so most boots find
    // it already declared, and get-or-create leaves an existing stream's
    // config alone rather than erroring on a mismatch.
    let cfg = jetstream::stream::Config {
        name: LASTPLAYED_STREAM.to_string(),
        subjects: vec![format!("{}.*", subject(&env, "lastplayed"))],
        max_messages_per_subject: 1,
        ..Default::default()
    };
    // Declaring the stream is a JetStream round-trip, so it must not sit on the
    // boot path: against an unreachable server the request only burns its own
    // timeout, delaying first frame by that much for a stream nobody can read
    // yet. Hand it to a task that waits for a connection first — boot proceeds
    // either way, and the stream is still declared the moment NATS appears.
    // The task retries until the stream exists: with no stream every ticker
    // publish is dropped for the life of the process and the next boot
    // cold-starts.
    let ensure = client.clone();
    tokio::spawn(ensure_lastplayed_stream(ensure, cfg));
    Some(Control {
        client,
        env,
        platform,
    })
}

/// Declare the lastplayed stream once NATS is connected, retrying with capped
/// exponential backoff until JetStream accepts it. Only a refused attempt
/// grows the backoff: a disconnected client is polled every second, so the
/// stream is declared as soon as NATS is back.
async fn ensure_lastplayed_stream(client: async_nats::Client, cfg: jetstream::stream::Config) {
    let js = jetstream::new(client.clone());
    let mut backoff = Duration::from_secs(1);
    loop {
        if client.connection_state() != async_nats::connection::State::Connected {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        match js.get_or_create_stream(cfg.clone()).await {
            Ok(_) => return,
            Err(e) => warn!(err = %e, retry_in = ?backoff, "ensure lastplayed stream failed"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

/// Poll the client's connection state until it's connected or `timeout`
/// elapses. Used right after `retry_on_initial_connect` so the startup resume
/// read lands on a live connection when NATS is merely slow to come up, without
/// blocking the stream indefinitely when it's down for good.
async fn wait_for_connect(client: &async_nats::Client, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    while client.connection_state() != async_nats::connection::State::Connected {
        if tokio::time::Instant::now() >= deadline {
            warn!("nats not connected within startup window; resume may cold-start");
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

impl Control {
    fn lastplayed_subject(&self) -> String {
        format!("{}.{}", subject(&self.env, "lastplayed"), self.platform)
    }

    /// Read this instance's last-value cache: the clip + position it published
    /// before restart, mapped to a playlist index. None when there's nothing to
    /// resume or the clip has since left the corpus.
    pub async fn resume_target(&self, player: &SharedPlayer) -> Option<(usize, i64)> {
        // The startup window above has already settled whether NATS answers. If
        // it doesn't, a JetStream read here would spend its whole timeout
        // discovering that again — on the boot path, ahead of first frame — and
        // there is nothing to resume from either way.
        if self.client.connection_state() != async_nats::connection::State::Connected {
            warn!("nats not connected; skipping resume, starting on a random clip");
            return None;
        }
        let js = jetstream::new(self.client.clone());
        // Each miss below cold-starts on a random clip; the line says which.
        // A first boot has no stream or no record yet, so those two are not
        // warnings.
        let stream = js
            .get_stream(LASTPLAYED_STREAM)
            .await
            .inspect_err(|err| info!(%err, "no lastplayed stream; not resuming"))
            .ok()?;
        let msg = stream
            .get_last_raw_message_by_subject(&self.lastplayed_subject())
            .await
            .inspect_err(|err| info!(%err, "no lastplayed record; not resuming"))
            .ok()?;
        let ev: FileAt = serde_json::from_slice(&msg.payload)
            .inspect_err(|err| warn!(%err, "lastplayed record undecodable; not resuming"))
            .ok()?;
        let Some(index) = player.find(&ev.file) else {
            warn!(file = %ev.file, "lastplayed clip is not in the corpus; not resuming");
            return None;
        };
        info!(file = %ev.file, position_ms = ev.position_ms, "resuming");
        Some((index, ev.position_ms))
    }

    /// Subscribe to the command subjects and dispatch onto the GLib main loop
    /// (`idle_add_once`) so every pipeline mutation is serialized with the
    /// natural-boundary teardown — no cross-thread races on the clip list.
    ///
    /// One explicit subscription per verb, each with this instance's platform
    /// leaf (`tripbot.<env>.playout.<verb>.<platform>`) — the shape tripbot
    /// publishes. The leaf keeps platforms isolated: a Twitch-triggered skip
    /// must never advance the YouTube stream sharing the env's NATS.
    pub async fn run_commands(self: Arc<Self>, player: SharedPlayer) {
        let base = subject(&self.env, ""); // "tripbot.<env>.playout."
        let mut subs = Vec::new();
        for verb in VERBS {
            let subj = format!("{base}{verb}.{}", self.platform);
            match self.client.subscribe(subj.clone()).await {
                Ok(s) => subs.push(s),
                Err(e) => {
                    warn!(subject = %subj, err = %e, "nats subscribe failed; control plane disabled");
                    return;
                }
            }
            info!(subject = %subj, "nats subscribed");
        }
        let mut merged = futures::stream::select_all(subs);
        while let Some(msg) = merged.next().await {
            let Some(verb) = verb_of(msg.subject.as_str(), &base, &self.platform) else {
                continue;
            };
            let verb = verb.to_owned();
            let player = player.clone();
            let payload = msg.payload.clone();
            // Counted here rather than in `dispatch`: every subject that lands
            // in this loop is a command, so one increment covers all the verbs
            // including seek, which takes its own path below.
            crate::telemetry::COMMANDS.add(
                1,
                &[
                    crate::telemetry::attrs(),
                    &[opentelemetry::KeyValue::new("verb", verb.clone())],
                ]
                .concat(),
            );
            // seek resolves its landing spot before touching the pipeline:
            // the walk discovers clip durations (file I/O), which must stay
            // off the GLib main loop that clip teardown shares. Only the
            // final play_index hops onto it, like every other mutation.
            if verb == "seek" {
                let delta_ms = decode::<DeltaArg>(&verb, &payload).map_or(0, |a| a.delta_ms);
                if delta_ms == 0 {
                    continue;
                }
                tokio::task::spawn_blocking(move || {
                    let (index, offset_ms) = player.seek_target(delta_ms);
                    info!(delta_ms, index, offset_ms, "seek");
                    glib::idle_add_once(move || player.play_index(index, offset_ms));
                });
                continue;
            }
            glib::idle_add_once(move || dispatch(&player, &verb, &payload));
        }
    }

    /// Republish the current clip + position every `interval` so the last-value
    /// cache tracks where playback is. Worst case a restart resumes one
    /// interval behind.
    pub async fn run_ticker(self: Arc<Self>, player: SharedPlayer, interval: Duration) {
        let subj = self.lastplayed_subject();
        let mut tick = tokio::time::interval(interval);
        loop {
            tick.tick().await;
            let Some((file, position_ms)) = player.playhead() else {
                continue;
            };
            // emitted_at is a debug-only latency field in the payload contract,
            // unread on resume; leave it empty rather than pull in a time-format
            // dependency just to stamp it.
            let payload = serde_json::json!({
                "emitted_at": "",
                "file": file,
                "position_ms": position_ms,
            })
            .to_string();
            let _ = self.client.publish(subj.clone(), payload.into()).await;
        }
    }
}

/// Command verb from a full subject: strips the `tripbot.<env>.playout.`
/// prefix and this instance's `.<platform>` leaf. None for foreign subjects.
fn verb_of<'a>(subject: &'a str, base: &str, platform: &str) -> Option<&'a str> {
    subject
        .strip_prefix(base)?
        .strip_suffix(platform)?
        .strip_suffix('.')
}

/// Decode a command payload, warning rather than dropping it in silence. Every
/// command that reaches this point has already been counted by `COMMANDS`, so a
/// payload the producer and consumer disagree about would otherwise vanish with
/// the counter still claiming it landed. Real traffic always decodes — the
/// publisher marshals a struct — so this only fires on genuine contract drift.
fn decode<T: serde::de::DeserializeOwned>(verb: &str, payload: &[u8]) -> Option<T> {
    match serde_json::from_slice(payload) {
        Ok(v) => Some(v),
        Err(err) => {
            warn!(
                verb,
                %err,
                payload = %String::from_utf8_lossy(payload),
                "undecodable command payload"
            );
            None
        }
    }
}

/// Map a command verb + payload to a Player operation. Runs on the main loop.
fn dispatch(player: &SharedPlayer, verb: &str, payload: &[u8]) {
    match verb {
        // An undecodable payload still plays a random clip from the mode: the
        // move is what was asked for, the corpus is the detail.
        "play.random" => {
            let corpus = decode::<RandomArg>(verb, payload).and_then(|a| a.corpus);
            player.play_random(corpus.as_deref());
        }
        "playlist.mode" => {
            if let Some(a) = decode::<ModeArg>(verb, payload) {
                let corpora = crate::player::parse_corpora(&a.corpora);
                if corpora.len() < a.corpora.len() {
                    warn!(asked = ?a.corpora, kept = ?corpora, "playlist.mode: unknown corpus names dropped");
                }
                player.set_mode(corpora);
            }
        }
        "play.file" | "play.at" => {
            if let Some(p) = decode::<FileAt>(verb, payload) {
                player.play_at(&p.file, p.position_ms);
            }
        }
        // skip/back fall back to one clip rather than dropping: the move is
        // what the viewer asked for and the count is the detail.
        "skip" => player.skip(decode::<NArg>(verb, payload).map_or(1, |a| a.n)),
        "back" => player.back(decode::<NArg>(verb, payload).map_or(1, |a| a.n)),
        // Unknown verbs: ignore (only the subscribed command subjects arrive).
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::{LASTPLAYED_STREAM, VERBS, dispatch, subject, verb_of};
    use crate::player::Player;

    /// The wire names are the contract tripbot and the console speak.
    /// commands.json is tripbot's registry, synced verbatim by
    /// `task contract:sync`: every playout command it declares must be one this
    /// server subscribes to, spelled the way `run_commands` spells it, and the
    /// lastplayed record must sit on the declared subject and stream.
    #[test]
    fn wire_names_match_the_contract() {
        let doc: serde_json::Value =
            serde_json::from_str(include_str!("../commands.json")).unwrap();
        let entries = doc["subjects"].as_object().unwrap();
        let declared = |key: &str| entries[key]["subject"].as_str().unwrap().to_string();
        let base = subject("{env}", ""); // "tripbot.{env}.playout."

        let mut commands = 0;
        for (key, entry) in entries {
            if !key.starts_with("playout_") || entry["transport"] != "core" {
                continue;
            }
            commands += 1;
            let verb = verb_of(entry["subject"].as_str().unwrap(), &base, "{platform}");
            assert!(
                verb.is_some_and(|v| VERBS.contains(&v)),
                "{key}: nothing here subscribes to {}",
                entry["subject"]
            );
        }
        // playlist.mode is subscribed to and has no entry: nothing in tripbot
        // publishes it, so the registry has no wire struct to declare it from.
        assert_eq!(commands, VERBS.len() - 1);

        assert_eq!(
            format!("{}.{{platform}}", subject("{env}", "lastplayed")),
            declared("playout_lastplayed")
        );
        assert_eq!(
            format!("{}.*", subject("{env}", "lastplayed")),
            entries["playout_lastplayed"]["wildcard"]
        );
        assert_eq!(LASTPLAYED_STREAM, entries["playout_lastplayed"]["stream"]);
    }

    #[test]
    fn verb_of_strips_base_and_platform_leaf() {
        let base = "tripbot.production.playout.";
        assert_eq!(
            verb_of(
                "tripbot.production.playout.play.random.youtube",
                base,
                "youtube"
            ),
            Some("play.random")
        );
        assert_eq!(
            verb_of("tripbot.production.playout.skip.youtube", base, "youtube"),
            Some("skip")
        );
        // Another platform's leaf must not dispatch here.
        assert_eq!(
            verb_of("tripbot.production.playout.skip.twitch", base, "youtube"),
            None
        );
        // Bare verb without a platform leaf is not a command.
        assert_eq!(
            verb_of("tripbot.production.playout.skip", base, "youtube"),
            None
        );
        assert_eq!(verb_of("other.subject", base, "youtube"), None);
    }

    /// What each verb does with a payload, read off the prerolled clip: the
    /// clip on air never changes here, so every move starts from clip 0.
    #[test]
    fn dispatch_keeps_a_move_whose_detail_is_unreadable_and_drops_an_unreadable_target() {
        let player = Player::idle(&["s1", "s1", "s1", "s2"], &["s1"]);
        player.spawn(0, 0);
        let preroll = |verb: &str, payload: &str| {
            dispatch(&player, verb, payload.as_bytes());
            player.queue().get(1).copied()
        };

        // Keys beyond the ones acted on are the envelope's, and ignored.
        let at = r#"{"emitted_at":"x","file":"clip_2.mp4","position_ms":5000}"#;
        assert_eq!(preroll("play.at", at), Some((2, 5000)));
        assert_eq!(
            preroll("play.file", r#"{"file":"clip_1.mp4"}"#),
            Some((1, 0))
        );
        assert_eq!(preroll("skip", r#"{"n":2}"#), Some((2, 0)));

        // The count is the detail: without one the move is a single clip.
        assert_eq!(preroll("skip", "not json"), Some((1, 0)));
        assert_eq!(preroll("back", "not json"), Some((2, 0)));
        assert_eq!(preroll("skip", "{}"), Some((1, 0)));

        // The target is the command: without one nothing moves.
        for (verb, payload) in [
            ("play.file", r#"{"renamed":"clip_2.mp4"}"#),
            ("play.at", "not json"),
            ("play.file", r#"{"file":"nope.mp4"}"#),
            ("jump", r#"{"file":"clip_2.mp4"}"#),
        ] {
            assert_eq!(preroll(verb, payload), Some((1, 0)), "{verb} {payload}");
        }

        // The corpus is the detail: without one the pick comes from the mode.
        assert_eq!(preroll("play.random", r#"{"corpus":"s2"}"#), Some((3, 0)));
        assert_eq!(*player.riding.lock().unwrap(), Some("s2"));
        let (index, _) = preroll("play.random", "not json").unwrap();
        assert!(index < 3, "picked {index}");
        assert_eq!(*player.riding.lock().unwrap(), None);
    }

    #[test]
    fn playlist_mode_drops_unknown_names_and_needs_a_readable_set() {
        let player = Player::idle(&["s1", "s2"], &["s1"]);
        let mode = |payload: &str| {
            dispatch(&player, "playlist.mode", payload.as_bytes());
            player.mode.lock().unwrap().clone()
        };
        assert_eq!(mode(r#"{"corpora":["s9","s2"]}"#), ["s2"]);
        for payload in [
            r#"{"corpora":["s9"]}"#,
            r#"{"corpora":[]}"#,
            "{}",
            "not json",
        ] {
            assert_eq!(mode(payload), ["s2"], "{payload}");
        }
    }
}
