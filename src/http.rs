use crate::SharedPlayer;
use axum::{
    Router,
    extract::{Path, Query, Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use gst::prelude::*;
use gstreamer as gst;
use serde::Deserialize;
use std::net::SocketAddr;
use std::path::PathBuf;
use tower::ServiceExt;
use tower_http::services::ServeFile;
use tracing::{error, warn};

#[derive(Deserialize)]
struct FrameQuery {
    /// Seconds into the clip; the top of it when absent.
    #[serde(default)]
    at: f64,
}

/// Grabs decode on the blocking pool beside the live encoder, so two at once
/// is the ceiling: the console's clip page is one operator's click, and a
/// burst past that waits rather than starving the stream of CPU.
// ponytail: a fixed cap of 2; make it a setting if a second consumer appears.
static GRABS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

/// A grab slot, or `None` when every slot stays taken for a whole `BUDGET`.
/// A slot is held until its decode returns, so without the bound two grabs
/// stuck on a dead mount would park every later request for good.
async fn grab_slot(
    grabs: &'static tokio::sync::Semaphore,
) -> Option<tokio::sync::SemaphorePermit<'static>> {
    tokio::time::timeout(crate::frame::BUDGET, grabs.acquire())
        .await
        .ok()?
        .ok()
}

/// The file a clip name stands for: its playlist entry, else a file of that
/// name in one of the parked directories. The name must be a bare file name
/// — anything with a path in it resolves to nothing — so there is no path to
/// traverse. Stats the parked directories, so call it off the async runtime:
/// they are an NFS mount, and a stat on a dead one can take its timeout.
pub(crate) fn locate(files: &[PathBuf], parked_dirs: &[PathBuf], name: &str) -> Option<PathBuf> {
    if let Some(p) = files
        .iter()
        .find(|p| p.file_name().and_then(|n| n.to_str()) == Some(name))
    {
        return Some(p.clone());
    }
    if std::path::Path::new(name)
        .file_name()
        .and_then(|n| n.to_str())
        != Some(name)
    {
        return None;
    }
    parked_dirs
        .iter()
        .map(|d| d.join(name))
        .find(|p| p.is_file())
}

/// `locate` for a request: the player's playlist and parked directories, on
/// the blocking pool, within the grab's budget. The response to send instead
/// is the error: 404 for an unknown name, 504 when a stalled mount outlasts
/// the budget.
async fn locate_for(player: &SharedPlayer, name: String) -> Result<PathBuf, Response> {
    let player = player.clone();
    let clip = name.clone();
    let lookup =
        tokio::task::spawn_blocking(move || locate(&player.files, &player.parked_dirs, &name));
    match tokio::time::timeout(crate::frame::BUDGET, lookup).await {
        Ok(Ok(Some(path))) => Ok(path),
        Ok(_) => Err((StatusCode::NOT_FOUND, "no such clip").into_response()),
        Err(_) => {
            warn!(clip = %clip, "clip lookup timed out");
            Err((StatusCode::GATEWAY_TIMEOUT, "clip lookup timed out").into_response())
        }
    }
}

/// One frame of a clip as a JPEG, for the console's clip page. The clip is
/// named by basename, the way `play.at` names it, and resolved against the
/// playlist and then the parked directories (see `locate`) — an unknown
/// name is a 404. The corpus is immutable, so the picture may be cached for
/// a week.
async fn frame(
    State(player): State<SharedPlayer>,
    Path(name): Path<String>,
    Query(q): Query<FrameQuery>,
) -> Response {
    let path = match locate_for(&player, name.clone()).await {
        Ok(path) => path,
        Err(resp) => return resp,
    };
    let at_ms = (q.at.max(0.0) * 1000.0) as u64;
    let Some(slot) = grab_slot(&GRABS).await else {
        warn!(clip = %name, at_ms, "frame grab timed out waiting for a slot");
        return (StatusCode::GATEWAY_TIMEOUT, "frame grab timed out").into_response();
    };
    // The permit rides with the decode, not the request: a timed-out or
    // disconnected request leaves its blocking task running, and that task
    // still holds one of the two slots until `grab` returns.
    let grab = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        crate::frame::grab(&path, at_ms)
    });
    match tokio::time::timeout(crate::frame::BUDGET, grab).await {
        Ok(Ok(Ok(jpeg))) => (
            [
                (header::CONTENT_TYPE, "image/jpeg"),
                (header::CACHE_CONTROL, "public, max-age=604800"),
            ],
            jpeg,
        )
            .into_response(),
        Ok(Ok(Err(err))) => {
            warn!(clip = %name, at_ms, err = %format!("{err:#}"), "frame grab failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "frame grab failed").into_response()
        }
        Ok(Err(join)) => {
            warn!(clip = %name, at_ms, err = %join, "frame grab panicked");
            (StatusCode::INTERNAL_SERVER_ERROR, "frame grab failed").into_response()
        }
        Err(_) => {
            warn!(clip = %name, at_ms, "frame grab timed out");
            (StatusCode::GATEWAY_TIMEOUT, "frame grab timed out").into_response()
        }
    }
}

/// A clip's bytes, for the console's clip page to play. Named and
/// resolved like `/frame`, so an unknown name is a 404 and there is no path to
/// traverse. Range requests are honored, so a browser seeking to the moment
/// the page names reads only the bytes it plays — no decode, no encode, just
/// the file off the mount.
async fn clip(
    State(player): State<SharedPlayer>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    let path = match locate_for(&player, name).await {
        Ok(path) => path,
        Err(resp) => return resp,
    };
    clip_response(&path, req).await
}

async fn clip_response(path: &std::path::Path, req: Request) -> Response {
    // The extension is upper-case on most of the corpus, so the type is named
    // rather than guessed.
    let file = ServeFile::new_with_mime(path, &"video/mp4".parse().expect("valid mime"));
    // The budget bounds the open and the headers; a body that stalls once
    // streaming has begun is left to the client's own timeout.
    let mut resp = match tokio::time::timeout(crate::frame::BUDGET, file.oneshot(req)).await {
        Ok(served) => served.into_response(),
        Err(_) => {
            warn!(clip = %path.display(), "clip open timed out");
            return (StatusCode::GATEWAY_TIMEOUT, "clip open timed out").into_response();
        }
    };
    // Only a served clip is cacheable: a 404 or 416 must not stick for a week.
    if resp.status().is_success() {
        resp.headers_mut().insert(
            header::CACHE_CONTROL,
            header::HeaderValue::from_static("public, max-age=604800"),
        );
    }
    resp
}

/// Process-is-alive signal: if this handler runs at all, the answer is yes.
/// Deeper checks belong on /health/ready — a stuck pipeline should fail
/// readiness, not get the process restarted.
async fn live() -> impl IntoResponse {
    (StatusCode::OK, "OK")
}

/// Ready only while the pipeline is PLAYING; 503 with the reason otherwise,
/// so k8s readiness probes pull the pod out of rotation while it recovers.
async fn ready(State(player): State<SharedPlayer>) -> impl IntoResponse {
    ready_response(player.pipeline.current_state())
}

fn ready_response(state: gst::State) -> (StatusCode, String) {
    if state == gst::State::Playing {
        (StatusCode::OK, "OK".to_string())
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("pipeline not playing (state {state:?})"),
        )
    }
}

fn version_json() -> serde_json::Value {
    serde_json::json!({
        "tag": crate::VERSION,
        "sha": crate::SHA,
        "built_at": crate::BUILT_AT,
    })
}

/// Fleet-wide version-discovery contract: build tag, git sha, and RFC3339
/// build timestamp, as stamped into the binary at build time.
async fn version() -> impl IntoResponse {
    axum::Json(version_json())
}

/// Plain-text basename of the current clip — read verbatim by tripbot's
/// playout-client, so no path, no trailing newline. Empty string when idle.
async fn current(State(player): State<SharedPlayer>) -> String {
    player.current_basename().unwrap_or_default()
}

/// Live pipeline topology as a Graphviz .dot: every element, pad, and
/// negotiated caps at this instant. Pipe to `dot -Tsvg` or drop into
/// gst-dots-viewer to eyeball the passthrough-vs-encode wiring on a running
/// pod. Empty when GStreamer was built without the debug system.
async fn pipeline_dot(State(player): State<SharedPlayer>) -> impl IntoResponse {
    let dot = player
        .pipeline
        .debug_to_dot_data(gst::DebugGraphDetails::ALL);
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "text/vnd.graphviz")],
        dot.to_string(),
    )
}

/// Binds the HTTP port. Called before GStreamer starts, so a taken port ends
/// the process by returning from `main`: an `exit` beside live GStreamer
/// threads can abort inside GLib instead of returning its code.
pub async fn bind() -> anyhow::Result<tokio::net::TcpListener> {
    let port = std::env::var("HTTP_PORT").unwrap_or_else(|_| "8080".to_string());
    let bound = async {
        let number: u16 = port
            .parse()
            .map_err(|err| std::io::Error::other(format!("HTTP_PORT is not a port: {err}")))?;
        tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], number))).await
    };
    bound.await.map_err(|err| {
        error!(port, %err, "HTTP port did not bind; exiting");
        anyhow::Error::new(err).context(format!("binding HTTP port {port}"))
    })
}

fn router(player: SharedPlayer) -> Router {
    Router::new()
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .route("/version", get(version))
        .route("/playout/current", get(current))
        .route("/debug/pipeline", get(pipeline_dot))
        .route("/frame/{name}", get(frame))
        .route("/clip/{name}", get(clip))
        .with_state(player)
}

pub async fn run(listener: tokio::net::TcpListener, player: SharedPlayer) {
    let app = router(player);

    // A panic here would end only this task, leaving a process that plays on
    // with no probe or control surface able to reach it.
    if let Err(err) = axum::serve(listener, app).await {
        error!(%err, "HTTP server failed; exiting");
        // `exit` runs no destructors, so the error above reaches Sentry here
        // or not at all.
        if let Some(client) = sentry::Hub::current().client() {
            client.flush(Some(std::time::Duration::from_secs(2)));
        }
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn grab_slot_gives_up_after_the_budget_when_every_slot_is_held() {
        static ONE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let held = grab_slot(&ONE).await.expect("a free slot is handed out");
        let started = tokio::time::Instant::now();
        assert!(grab_slot(&ONE).await.is_none());
        assert_eq!(started.elapsed(), crate::frame::BUDGET);
        drop(held);
        assert!(grab_slot(&ONE).await.is_some());
    }

    /// GET `path` through the router: status, cache header, body.
    async fn get_route(player: &SharedPlayer, path: &str) -> (StatusCode, Option<String>, String) {
        let req = Request::builder()
            .uri(path)
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = router(player.clone()).oneshot(req).await.unwrap();
        let cache = resp
            .headers()
            .get(header::CACHE_CONTROL)
            .map(|v| v.to_str().unwrap().to_string());
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, cache, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn routes_answer_for_a_player_that_is_not_playing() {
        let player = crate::player::Player::idle(&["s1", "s1"], &["s1"]);

        // tripbot reads this body verbatim: empty when idle, then the bare
        // basename with no path and no newline.
        let (status, _, body) = get_route(&player, "/playout/current").await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, ""));
        player.spawn(1, 0);
        let (_, _, body) = get_route(&player, "/playout/current").await;
        assert_eq!(body, "clip_1.mp4");

        // Liveness answers whatever the pipeline is doing; readiness names
        // the state that keeps the pod out of rotation.
        let (status, _, body) = get_route(&player, "/health/live").await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, "OK"));
        let (status, _, body) = get_route(&player, "/health/ready").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, "pipeline not playing (state Null)");

        // A name outside the playlist is refused before any file is opened,
        // and a refusal is never cached the way a picture is.
        for path in [
            "/frame/nope.mp4",
            "/clip/nope.mp4",
            "/frame/..%2Fclip_0.mp4",
        ] {
            let (status, cache, body) = get_route(&player, path).await;
            assert_eq!(
                (status, body.as_str()),
                (StatusCode::NOT_FOUND, "no such clip"),
                "{path}"
            );
            assert_eq!(cache, None, "{path}");
        }
        let (status, _, _) = get_route(&player, "/nope").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn ready_maps_pipeline_state_to_status() {
        let (status, body) = ready_response(gst::State::Playing);
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "OK");

        for state in [gst::State::Null, gst::State::Ready, gst::State::Paused] {
            let (status, _) = ready_response(state);
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        }
    }

    #[tokio::test]
    async fn clip_honors_a_range_request() {
        let dir = std::env::temp_dir().join(format!("playout-clip-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.MP4");
        std::fs::write(&path, b"0123456789").unwrap();

        let req = Request::builder()
            .header(header::RANGE, "bytes=2-5")
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = clip_response(&path, req).await;
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(resp.headers()[header::CONTENT_TYPE], "video/mp4");
        assert_eq!(resp.headers()[header::CONTENT_RANGE], "bytes 2-5/10");
        assert!(resp.headers().contains_key(header::CACHE_CONTROL));
        let body = axum::body::to_bytes(resp.into_body(), 64).await.unwrap();
        assert_eq!(&body[..], b"2345");

        // An error status carries no cache header.
        for (file, range) in [
            (path.clone(), "bytes=50-60"),
            (dir.join("gone.MP4"), "bytes=0-1"),
        ] {
            let req = Request::builder()
                .header(header::RANGE, range)
                .body(axum::body::Body::empty())
                .unwrap();
            let resp = clip_response(&file, req).await;
            assert!(
                resp.status().is_client_error(),
                "{range}: {}",
                resp.status()
            );
            assert!(!resp.headers().contains_key(header::CACHE_CONTROL));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn locate_prefers_the_playlist_then_falls_back_to_a_parked_dir() {
        let dir = std::env::temp_dir().join(format!("playout-locate-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("new.MP4"), b"x").unwrap();
        let files = vec![PathBuf::from("/corpus/aired.MP4")];
        let parked = vec![dir.clone()];
        assert_eq!(
            locate(&files, &parked, "aired.MP4"),
            Some(PathBuf::from("/corpus/aired.MP4"))
        );
        assert_eq!(
            locate(&files, &parked, "new.MP4"),
            Some(dir.join("new.MP4"))
        );
        assert_eq!(locate(&files, &parked, "missing.MP4"), None);
        // No path in a name: neither a parent nor a sibling directory resolves.
        assert_eq!(locate(&files, &parked, ".."), None);
        assert_eq!(locate(&files, &parked, "../new.MP4"), None);
        assert_eq!(locate(&files, &[], "new.MP4"), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn locate_takes_the_first_parked_dir_holding_the_name() {
        // A rendered clip shares its split piece's name; the clip dirs are
        // listed before the pieces dir so the rendered clip is the one served.
        let root = std::env::temp_dir().join(format!("playout-parked-{}", std::process::id()));
        let (clips, pieces) = (root.join("clips"), root.join("pieces"));
        for d in [&clips, &pieces] {
            std::fs::create_dir_all(d).unwrap();
            std::fs::write(d.join("both.MP4"), b"x").unwrap();
        }
        std::fs::write(pieces.join("piece-only.MP4"), b"x").unwrap();
        let parked = vec![clips.clone(), pieces.clone()];
        assert_eq!(
            locate(&[], &parked, "both.MP4"),
            Some(clips.join("both.MP4"))
        );
        assert_eq!(
            locate(&[], &parked, "piece-only.MP4"),
            Some(pieces.join("piece-only.MP4"))
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn version_json_matches_contract() {
        let v = version_json();
        // The key names are the contract — the fleet's version discovery reads
        // these three and nothing else, so a rename here is a breaking change
        // even though every value would still be non-empty.
        let obj = v.as_object().expect("/version is a JSON object");
        let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, ["built_at", "sha", "tag"]);
        // Every field is a non-empty string in every build, release or local:
        // the consts fall back to the crate version and "unknown".
        for key in keys {
            assert!(
                v[key].as_str().is_some_and(|s| !s.is_empty()),
                "{key} is not a non-empty string"
            );
        }
    }
}
