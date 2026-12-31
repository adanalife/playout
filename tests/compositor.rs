//! Compositor harness: boots the real binary against a real MediaMTX and
//! drives it over the obs-websocket wire tripbot and the console speak — a
//! dashcam arriving over RTSP, a bed file, and the program leaving over RTMP.
//! No mocks; behavior only, at a canvas small enough for a CI runner.
//!
//! Requires `mediamtx` and `gst-launch-1.0` on PATH and skips (passing)
//! without them, unless `PLAYOUT_TOOLS_REQUIRED` says the environment
//! installed them on purpose — the same contract as the playout harness.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

const PASSWORD: &str = "harness-password";
const BED: &str = "Background Audio";
const SUB_OUTPUTS: u64 = 1 << 6;
const SUB_MEDIA_INPUTS: u64 = 1 << 8;
const SUB_INPUT_VOLUME_METERS: u64 = 1 << 16;

/// Child process killed on drop so a failing test never leaks servers.
struct Proc(Child);

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn missing_tools() -> Vec<&'static str> {
    ["mediamtx", "gst-launch-1.0"]
        .into_iter()
        .filter(|bin| {
            Command::new(bin)
                .arg("--version")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_err()
        })
        .collect()
}

/// Sequential claims from a pid-salted window, each probed bindable: binding
/// port 0 and dropping it hands back-to-back callers the same port.
fn free_port() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let base = 40_000 + (u64::from(std::process::id()) * 10_299 % 20_000) as u16;
    loop {
        let port = base + NEXT.fetch_add(1, Ordering::Relaxed) % 5_000;
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

fn wait_for<T>(what: &str, timeout: Duration, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(v) = probe() {
            return v;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    panic!("timed out after {timeout:?} waiting for {what}");
}

fn wait_tcp(port: u16, what: &str) {
    wait_for(
        &format!("{what} to listen on {port}"),
        Duration::from_secs(15),
        || TcpStream::connect(("127.0.0.1", port)).ok(),
    );
}

/// MediaMTX with RTSP (the dashcam relay in, and the read-back of the
/// program) and RTMP (the ingest the compositor pushes to).
fn start_mediamtx() -> (Proc, u16, u16) {
    let (rtsp, rtmp) = (free_port(), free_port());
    let child = Command::new("mediamtx")
        .env("MTX_RTSPADDRESS", format!(":{rtsp}"))
        .env("MTX_RTSPTRANSPORTS", "tcp")
        .env("MTX_RTMPADDRESS", format!(":{rtmp}"))
        .env("MTX_MOQ", "no")
        .env("MTX_HLS", "no")
        .env("MTX_WEBRTC", "no")
        .env("MTX_SRT", "no")
        .env("MTX_API", "no")
        .env("MTX_METRICS", "no")
        .env("MTX_PPROF", "no")
        .env("MTX_PLAYBACK", "no")
        .env("MTX_LOGLEVEL", "error")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawning mediamtx");
    wait_tcp(rtsp, "mediamtx rtsp");
    wait_tcp(rtmp, "mediamtx rtmp");
    (Proc(child), rtsp, rtmp)
}

fn gst_launch(args: &str) -> Command {
    let mut cmd = Command::new("gst-launch-1.0");
    cmd.arg("-q").args(args.split_whitespace());
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    cmd
}

fn describe_ok(rtsp_url: &str) -> bool {
    let authority = rtsp_url.strip_prefix("rtsp://").unwrap();
    let (hostport, _) = authority.split_once('/').unwrap();
    let Ok(mut conn) = TcpStream::connect(hostport) else {
        return false;
    };
    conn.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    conn.write_all(
        format!("DESCRIBE {rtsp_url} RTSP/1.0\r\nCSeq: 1\r\nAccept: application/sdp\r\n\r\n")
            .as_bytes(),
    )
    .unwrap();
    let mut buf = [0u8; 256];
    let n = conn.read(&mut buf).unwrap_or(0);
    String::from_utf8_lossy(&buf[..n]).starts_with("RTSP/1.0 200")
}

/// An OTLP collector that keeps the newest push. The names and attribute
/// values asserted on are plain strings inside the protobuf body.
fn start_collector() -> (u16, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let newest = Arc::new(Mutex::new(Vec::new()));
    let kept = newest.clone();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let mut conn = BufReader::new(conn.unwrap());
            let mut length = 0;
            loop {
                let mut line = String::new();
                if conn.read_line(&mut line).unwrap_or(0) <= 2 {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; length];
            if conn.read_exact(&mut body).is_ok() {
                *kept.lock().unwrap() = body;
            }
            conn.get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .ok();
        }
    });
    (port, newest)
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// A minimal obs-websocket v5 client: just the framing, so the test asserts
/// the wire and not a client library's reading of it.
struct Client {
    ws: Socket,
    /// Speak the MessagePack encoding (binary frames) rather than JSON.
    msgpack: bool,
    events: Vec<Value>,
    next_id: u64,
}

fn sha256_b64(text: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(Sha256::digest(text.as_bytes()))
}

impl Client {
    /// Connect and identify. Err carries the close code when the server
    /// refuses the identify.
    async fn connect(port: u16, password: &str, subscriptions: u64) -> Result<Client, u16> {
        Self::connect_as(port, password, subscriptions, false).await
    }

    async fn connect_as(
        port: u16,
        password: &str,
        subscriptions: u64,
        msgpack: bool,
    ) -> Result<Client, u16> {
        let mut request = format!("ws://127.0.0.1:{port}")
            .into_client_request()
            .unwrap();
        if msgpack {
            let protocol = "obswebsocket.msgpack".parse().unwrap();
            request
                .headers_mut()
                .insert("Sec-WebSocket-Protocol", protocol);
        }
        let (ws, _) = tokio_tungstenite::connect_async(request)
            .await
            .expect("connecting to the control socket");
        let mut client = Client {
            ws,
            msgpack,
            events: Vec::new(),
            next_id: 0,
        };
        let hello = client.read().await.expect("hello");
        assert_eq!(hello["op"], 0, "first frame is Hello: {hello}");
        let auth = &hello["d"]["authentication"];
        let secret = sha256_b64(&format!(
            "{password}{}",
            auth["salt"].as_str().expect("salt")
        ));
        let response = sha256_b64(&format!(
            "{secret}{}",
            auth["challenge"].as_str().expect("challenge")
        ));
        client
            .send(json!({"op": 1, "d": {
                "rpcVersion": 1, "authentication": response, "eventSubscriptions": subscriptions,
            }}))
            .await;
        let identified = client.read().await?;
        assert_eq!(
            identified["op"], 2,
            "identify is answered with Identified: {identified}"
        );
        Ok(client)
    }

    async fn send(&mut self, frame: Value) {
        let message = if self.msgpack {
            Message::Binary(rmp_serde::to_vec(&frame).unwrap().into())
        } else {
            Message::Text(frame.to_string().into())
        };
        self.ws.send(message).await.expect("sending a frame");
    }

    /// The next JSON frame, or the close code that ended the connection.
    async fn read(&mut self) -> Result<Value, u16> {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(20), self.ws.next())
                .await
                .expect("the control socket went quiet for 20s");
            match frame {
                Some(Ok(Message::Text(text))) => {
                    return Ok(serde_json::from_str(&text).expect("json frame"));
                }
                Some(Ok(Message::Binary(bytes))) => {
                    assert!(self.msgpack, "binary frame on a JSON session");
                    return Ok(rmp_serde::from_slice(&bytes).expect("msgpack frame"));
                }
                Some(Ok(Message::Close(close))) => return Err(close.map_or(0, |c| c.code.into())),
                Some(Ok(_)) => continue,
                Some(Err(_)) | None => return Err(0),
            }
        }
    }

    /// One request; the whole response `d`, so callers assert the status too.
    async fn call(&mut self, kind: &str, data: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id.to_string();
        self.send(
            json!({"op": 6, "d": {"requestType": kind, "requestId": id, "requestData": data}}),
        )
        .await;
        loop {
            let frame = self.read().await.expect("connection closed mid-request");
            match frame["op"].as_u64() {
                Some(7) if frame["d"]["requestId"] == id.as_str() => return frame["d"].clone(),
                Some(5) => self.events.push(frame["d"].clone()),
                _ => {}
            }
        }
    }

    /// One successful request's responseData.
    async fn ok(&mut self, kind: &str, data: Value) -> Value {
        let d = self.call(kind, data).await;
        assert_eq!(d["requestStatus"]["code"], 100, "{kind} failed: {d}");
        d["responseData"].clone()
    }

    /// The next event of this type matching `pred`, from the backlog or the wire.
    async fn event(&mut self, kind: &str, pred: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(i) = self
                .events
                .iter()
                .position(|e| e["eventType"] == kind && pred(&e["eventData"]))
            {
                return self.events.remove(i)["eventData"].clone();
            }
            assert!(Instant::now() < deadline, "no {kind} event within 30s");
            let frame = self
                .read()
                .await
                .expect("connection closed awaiting an event");
            if frame["op"] == 5 {
                self.events.push(frame["d"].clone());
            }
        }
    }
}

fn jpeg_of(response: &Value) -> Vec<u8> {
    let data = response["imageData"].as_str().expect("imageData");
    let (header, payload) = data.split_once(',').expect("a data URL");
    assert_eq!(header, "data:image/jpg;base64");
    base64::engine::general_purpose::STANDARD
        .decode(payload)
        .expect("base64 payload")
}

#[tokio::test(flavor = "multi_thread")]
async fn composites_streams_and_answers_the_obs_websocket_slice() {
    let missing = missing_tools();
    if !missing.is_empty() {
        assert!(
            std::env::var_os("PLAYOUT_TOOLS_REQUIRED").is_none(),
            "PLAYOUT_TOOLS_REQUIRED is set, so the compositor harness must run, \
             but these are not on PATH: {missing:?}"
        );
        eprintln!("skipping: not on PATH: {missing:?}");
        return;
    }

    let tmp = std::env::temp_dir().join(format!("compositor-harness-{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    let tone = tmp.join("tone.wav");
    let made = gst_launch(&format!(
        "audiotestsrc num-buffers=50 samplesperbuffer=960 ! audio/x-raw,rate=48000,channels=2 \
         ! wavenc ! filesink location={}",
        tone.display()
    ))
    .status()
    .expect("generating the bed file");
    assert!(
        made.success(),
        "gst-launch could not write {}",
        tone.display()
    );

    let (_mtx, rtsp, rtmp) = start_mediamtx();
    let dashcam_url = format!("rtsp://127.0.0.1:{rtsp}/dashcam");
    let _dashcam = Proc(
        gst_launch(&format!(
            "videotestsrc is-live=true pattern=smpte ! video/x-raw,width=320,height=180,framerate=15/1 \
             ! x264enc tune=zerolatency speed-preset=ultrafast key-int-max=15 \
             ! rtspclientsink protocols=tcp location={dashcam_url}"
        ))
        .spawn()
        .expect("publishing the dashcam"),
    );
    wait_for("the dashcam relay", Duration::from_secs(20), || {
        describe_ok(&dashcam_url).then_some(())
    });

    let (otlp_port, pushed) = start_collector();
    let (ws_port, http_port) = (free_port(), free_port());
    let _compositor = Proc(
        Command::new(env!("CARGO_BIN_EXE_compositor"))
            .env("WIDTH", "320")
            .env("HEIGHT", "180")
            .env("FPS", "15")
            .env("VIDEO_KBPS", "300")
            .env("DASHCAM_RTSP_URL", &dashcam_url)
            .env("BED_FILE", &tone)
            .env("BED_VOLUME", "1.0")
            .env("STREAM_SERVER", format!("rtmp://127.0.0.1:{rtmp}/live"))
            .env("STREAM_KEY", "program")
            .env("STREAM_AUTOSTART", "false")
            .env("WEBSOCKET_PASSWORD", PASSWORD)
            .env("WEBSOCKET_PORT", ws_port.to_string())
            .env("HTTP_PORT", http_port.to_string())
            .env("STREAM_PLATFORM", "harness")
            .env(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                format!("http://127.0.0.1:{otlp_port}"),
            )
            .env("OTEL_METRIC_EXPORT_INTERVAL", "1000")
            .spawn()
            .expect("spawning the compositor"),
    );
    wait_tcp(ws_port, "the control socket");
    wait_tcp(http_port, "the health listener");

    // A wrong password is refused with obs-websocket's auth-failed close.
    assert_eq!(Client::connect(ws_port, "wrong", 0).await.err(), Some(4009));

    let subs = SUB_OUTPUTS | SUB_MEDIA_INPUTS | SUB_INPUT_VOLUME_METERS;
    let mut obs = Client::connect(ws_port, PASSWORD, subs)
        .await
        .expect("identify");

    // Outside the slice: OBS's own "unknown request type".
    assert_eq!(
        obs.call("SetCurrentProgramScene", json!({})).await["requestStatus"]["code"],
        204
    );
    let inputs = obs.ok("GetInputList", json!({})).await;
    let kinds: Vec<_> = inputs["inputs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| {
            (
                i["inputName"].as_str().unwrap(),
                i["inputKind"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(kinds, [("HUD", "browser_source"), (BED, "ffmpeg_source")]);

    // The bed: the looping boot file meters audibly and reads as playing.
    let audible = |data: &Value| {
        data["inputs"].as_array().is_some_and(|inputs| {
            inputs.iter().any(|i| {
                i["inputName"] == BED
                    && i["inputLevelsMul"][0][1]
                        .as_f64()
                        .is_some_and(|peak| peak > 0.05)
            })
        })
    };
    obs.event("InputVolumeMeters", audible).await;
    let state = obs
        .ok("GetMediaInputStatus", json!({"inputName": BED}))
        .await;
    assert_eq!(state["mediaState"], "OBS_MEDIA_STATE_PLAYING");

    // An overlay merge keeps the keys it does not name; with looping off the
    // file plays once and the end is announced, which is what advances an album.
    obs.ok(
        "SetInputSettings",
        json!({"inputName": BED, "inputSettings": {"looping": false}, "overlay": true}),
    )
    .await;
    let settings = obs.ok("GetInputSettings", json!({"inputName": BED})).await;
    assert_eq!(
        settings["inputSettings"]["local_file"],
        tone.to_str().unwrap()
    );
    assert_eq!(settings["inputSettings"]["looping"], false);
    obs.event("MediaInputPlaybackEnded", |data| data["inputName"] == BED)
        .await;
    let state = obs
        .ok("GetMediaInputStatus", json!({"inputName": BED}))
        .await;
    assert_eq!(state["mediaState"], "OBS_MEDIA_STATE_ENDED");

    // The dashcam reaches the program: a black canvas compresses to a far
    // smaller still than the test pattern does.
    let shot = json!({"sourceName": "Main", "imageFormat": "jpg", "imageWidth": 640});
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let jpeg = jpeg_of(&obs.ok("GetSourceScreenshot", shot.clone()).await);
        assert_eq!(jpeg[..2], [0xFF, 0xD8], "a JPEG starts with its SOI marker");
        if jpeg.len() > PATTERN_JPEG_MIN_BYTES {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the dashcam never showed in the preview"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // The stream: off at boot, on by request, readable from the ingest.
    assert_eq!(
        obs.ok("GetStreamStatus", json!({})).await["outputActive"],
        false
    );
    assert_eq!(
        obs.call("StopStream", json!({})).await["requestStatus"]["code"],
        501
    );
    obs.ok("StartStream", json!({})).await;
    let started = obs.event("StreamStateChanged", |_| true).await;
    assert_eq!(started["outputState"], "OBS_WEBSOCKET_OUTPUT_STARTED");
    assert_eq!(
        obs.call("StartStream", json!({})).await["requestStatus"]["code"],
        500
    );
    let program = format!("rtsp://127.0.0.1:{rtsp}/live/program");
    wait_for("the program on the ingest", Duration::from_secs(30), || {
        describe_ok(&program).then_some(())
    });
    let status = obs.ok("GetStreamStatus", json!({})).await;
    assert_eq!(status["outputActive"], true);
    assert_eq!(status["outputReconnecting"], false);
    assert!(
        status["outputBytes"].as_u64().unwrap() > 0,
        "bytes reached the ingest: {status}"
    );
    assert!(status["outputTotalFrames"].as_u64().unwrap() > 0);
    // activeFps is the rate between two reads, so the first only sets the origin.
    obs.ok("GetStats", json!({})).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let stats = obs.ok("GetStats", json!({})).await;
    assert!(stats["renderTotalFrames"].as_u64().unwrap() > 0);
    assert!(
        stats["renderSkippedFrames"].as_u64().unwrap() <= 2,
        "the mixer owes nothing: {stats}"
    );
    assert!(
        stats["activeFps"].as_f64().unwrap() > 5.0,
        "the mixer keeps time: {stats}"
    );

    // The metrics: the mixer's frames and both live inputs' buffers, labeled.
    wait_for("the metrics push", Duration::from_secs(15), || {
        let body = pushed.lock().unwrap();
        [
            "compositor_frames_total",
            "compositor_input_buffers_total",
            "Dashcam",
            BED,
            "harness",
        ]
        .iter()
        .all(|want| body.windows(want.len()).any(|w| w == want.as_bytes()))
        .then_some(())
    });

    // The console's client library speaks the MessagePack encoding.
    let mut packed = Client::connect_as(ws_port, PASSWORD, 0, true)
        .await
        .expect("msgpack identify");
    let status = packed.ok("GetStreamStatus", json!({})).await;
    assert_eq!(status["outputActive"], true);

    obs.ok("StopStream", json!({})).await;
    let stopped = obs
        .event("StreamStateChanged", |data| data["outputActive"] == false)
        .await;
    assert_eq!(stopped["outputState"], "OBS_WEBSOCKET_OUTPUT_STOPPED");
    wait_for(
        "the program to leave the ingest",
        Duration::from_secs(15),
        || (!describe_ok(&program)).then_some(()),
    );
    assert_eq!(
        obs.ok("GetStreamStatus", json!({})).await["outputActive"],
        false
    );

    remove_dir(&tmp);
}

/// Measured through the same preview chain (640 wide, quality 70): a black
/// still is 6.9 kB and the SMPTE pattern 18.8 kB, so the midpoint separates
/// them with room either way.
const PATTERN_JPEG_MIN_BYTES: usize = 12_000;

fn remove_dir(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}
