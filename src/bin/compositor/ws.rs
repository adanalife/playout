//! The control socket: the slice of the obs-websocket v5 protocol that
//! tripbot and the console speak, served over the compositor. A client that
//! drives OBS drives this unchanged; requests outside the slice answer with
//! obs-websocket's own "unknown request type" status.

use std::io::Read;
use std::sync::Arc;

use axum::Router;
use axum::extract::State;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::response::IntoResponse;
use axum::routing::{any, get};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::broadcast::error::RecvError;
use tracing::{debug, warn};

use crate::pipeline::{BED, Compositor, HUD, Refusal};

/// The protocol baseline: every request served here exists in 5.0.0.
const WEBSOCKET_VERSION: &str = "5.0.0";
const RPC_VERSION: u64 = 1;
/// Every non-high-volume event category, the default when a client names none.
const SUB_ALL: u64 = (1 << 11) - 1;
const CLOSE_NOT_IDENTIFIED: u16 = 4007;
const CLOSE_AUTH_FAILED: u16 = 4009;
/// The one scene: there is nothing to switch between.
const SCENE: &str = "Main";
/// The protocol's two encodings, chosen by WebSocket subprotocol: JSON in
/// text frames (the default, and what goobs speaks) or MessagePack in binary
/// frames (what simpleobsws speaks).
const JSON: &str = "obswebsocket.json";
const MSGPACK: &str = "obswebsocket.msgpack";

const REQUESTS: [&str; 12] = [
    "GetVersion",
    "GetStats",
    "GetStreamStatus",
    "StartStream",
    "StopStream",
    "SetStreamServiceSettings",
    "GetInputList",
    "GetInputSettings",
    "SetInputSettings",
    "GetMediaInputStatus",
    "GetCurrentProgramScene",
    "GetSourceScreenshot",
];

#[derive(Clone)]
struct Ctx {
    comp: Arc<Compositor>,
    password: Arc<str>,
}

pub fn router(comp: Arc<Compositor>, password: &str) -> Router {
    Router::new()
        .route("/", any(upgrade))
        .route("/health/ready", get(|| async { "OK\n" }))
        .route(
            "/version",
            get(|| async {
                axum::Json(json!({
                    "version": crate::VERSION,
                    "sha": crate::SHA,
                    "built_at": crate::BUILT_AT,
                }))
            }),
        )
        .with_state(Ctx {
            comp,
            password: password.into(),
        })
}

async fn upgrade(ws: WebSocketUpgrade, State(ctx): State<Ctx>) -> impl IntoResponse {
    ws.protocols([JSON, MSGPACK])
        .on_upgrade(move |socket| serve(socket, ctx))
}

fn sha256_b64(text: &str) -> String {
    B64.encode(Sha256::digest(text.as_bytes()))
}

/// The response obs-websocket expects to a challenge: the password is salted
/// and hashed into a secret, and the secret is hashed with the challenge.
pub fn auth_response(password: &str, salt: &str, challenge: &str) -> String {
    sha256_b64(&format!(
        "{}{challenge}",
        sha256_b64(&format!("{password}{salt}"))
    ))
}

fn nonce() -> std::io::Result<String> {
    let mut bytes = [0u8; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(B64.encode(bytes))
}

fn encode(msgpack: bool, op: u8, d: Value) -> Message {
    let frame = json!({"op": op, "d": d});
    if msgpack {
        // A JSON value always has a MessagePack form.
        Message::Binary(rmp_serde::to_vec(&frame).unwrap_or_default().into())
    } else {
        Message::Text(frame.to_string().into())
    }
}

fn decode(message: &Message) -> Option<Value> {
    match message {
        Message::Text(text) => serde_json::from_str(text).ok(),
        Message::Binary(bytes) => rmp_serde::from_slice(bytes).ok(),
        _ => None,
    }
}

async fn close(socket: &mut WebSocket, code: u16, reason: &'static str) {
    let frame = CloseFrame {
        code,
        reason: reason.into(),
    };
    socket.send(Message::Close(Some(frame))).await.ok();
}

async fn serve(mut socket: WebSocket, ctx: Ctx) {
    let msgpack = socket
        .protocol()
        .is_some_and(|p| p.as_bytes() == MSGPACK.as_bytes());
    let frame = |op: u8, d: Value| encode(msgpack, op, d);
    // With no password configured the hello offers no challenge, which is
    // how the protocol says authentication is off.
    let challenge = if ctx.password.is_empty() {
        None
    } else {
        match (nonce(), nonce()) {
            (Ok(salt), Ok(challenge)) => Some((salt, challenge)),
            _ => {
                warn!("no randomness for an auth challenge; refusing the connection");
                return;
            }
        }
    };
    let mut hello = json!({"obsWebSocketVersion": WEBSOCKET_VERSION, "rpcVersion": RPC_VERSION});
    if let Some((salt, challenge)) = &challenge {
        hello["authentication"] = json!({"salt": salt, "challenge": challenge});
    }
    if socket.send(frame(0, hello)).await.is_err() {
        return;
    }

    let mut events = ctx.comp.events.subscribe();
    let mut identified = false;
    let mut subscriptions = 0u64;
    loop {
        tokio::select! {
            incoming = socket.recv() => {
                let message = match incoming {
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return,
                    Some(Ok(message)) => message,
                };
                let Some(msg) = decode(&message) else { continue };
                let d = &msg["d"];
                match msg["op"].as_u64() {
                    // Identify, and Reidentify from a client changing its subscriptions.
                    Some(op @ (1 | 3)) => {
                        if op == 1 && let Some((salt, challenge)) = &challenge {
                            let expected = auth_response(&ctx.password, salt, challenge);
                            if d["authentication"].as_str() != Some(expected.as_str()) {
                                close(&mut socket, CLOSE_AUTH_FAILED, "authentication failed").await;
                                return;
                            }
                        }
                        if op == 3 && !identified {
                            close(&mut socket, CLOSE_NOT_IDENTIFIED, "not identified").await;
                            return;
                        }
                        identified = true;
                        subscriptions = d["eventSubscriptions"].as_u64().unwrap_or(SUB_ALL);
                        if socket.send(frame(2, json!({"negotiatedRpcVersion": RPC_VERSION}))).await.is_err() {
                            return;
                        }
                    }
                    Some(6) if identified => {
                        let kind = d["requestType"].as_str().unwrap_or_default().to_string();
                        let data = d["requestData"].clone();
                        let comp = ctx.comp.clone();
                        let request = kind.clone();
                        // Requests rebuild pipeline branches, which blocks.
                        let outcome = tokio::task::spawn_blocking(move || handle(&comp, &request, &data))
                            .await
                            .unwrap_or_else(|e| Err((205, format!("request handler failed: {e}"))));
                        let mut reply = json!({"requestType": kind, "requestId": d["requestId"]});
                        match outcome {
                            Ok(data) => {
                                reply["requestStatus"] = json!({"result": true, "code": 100});
                                reply["responseData"] = data;
                            }
                            Err((code, comment)) => {
                                debug!(request = kind, code, comment, "request refused");
                                reply["requestStatus"] = json!({"result": false, "code": code, "comment": comment});
                            }
                        }
                        if socket.send(frame(7, reply)).await.is_err() {
                            return;
                        }
                    }
                    Some(6) => {
                        close(&mut socket, CLOSE_NOT_IDENTIFIED, "not identified").await;
                        return;
                    }
                    _ => {}
                }
            }
            event = events.recv() => match event {
                Ok(ev) if identified && subscriptions & u64::from(ev.intent) != 0 => {
                    let d = json!({"eventType": ev.kind, "eventIntent": ev.intent, "eventData": ev.data});
                    if socket.send(frame(5, d)).await.is_err() {
                        return;
                    }
                }
                Ok(_) | Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return,
            },
        }
    }
}

fn text<'a>(data: &'a Value, field: &str) -> Result<&'a str, Refusal> {
    data[field]
        .as_str()
        .ok_or_else(|| (300, format!("missing request field {field}")))
}

fn handle(comp: &Compositor, kind: &str, data: &Value) -> Result<Value, Refusal> {
    match kind {
        "GetVersion" => Ok(json!({
            "obsVersion": crate::VERSION,
            "obsWebSocketVersion": WEBSOCKET_VERSION,
            "rpcVersion": RPC_VERSION,
            "availableRequests": REQUESTS,
            "supportedImageFormats": ["jpg", "jpeg"],
            "platform": std::env::consts::OS,
            "platformDescription": "adanalife compositor",
        })),
        "GetStats" => Ok(comp.stats()),
        "GetStreamStatus" => Ok(comp.stream_status()),
        "StartStream" => comp.start_stream().map(|()| json!({})),
        "StopStream" => comp.stop_stream().map(|()| json!({})),
        "SetStreamServiceSettings" => {
            let settings = &data["streamServiceSettings"];
            comp.set_stream_service(text(settings, "server")?, text(settings, "key")?);
            Ok(json!({}))
        }
        "GetInputList" => Ok(json!({"inputs": [
            {"inputName": HUD, "inputKind": "browser_source", "unversionedInputKind": "browser_source"},
            {"inputName": BED, "inputKind": "ffmpeg_source", "unversionedInputKind": "ffmpeg_source"},
        ]})),
        "GetInputSettings" => {
            let name = text(data, "inputName")?;
            let kind = if name == HUD {
                "browser_source"
            } else {
                "ffmpeg_source"
            };
            Ok(json!({"inputSettings": comp.input_settings(name)?, "inputKind": kind}))
        }
        "SetInputSettings" => {
            let settings = data["inputSettings"]
                .as_object()
                .ok_or_else(|| (300, "missing request field inputSettings".to_string()))?;
            let overlay = data["overlay"].as_bool().unwrap_or(true);
            comp.set_input_settings(text(data, "inputName")?, settings, overlay)?;
            Ok(json!({}))
        }
        "GetMediaInputStatus" => Ok(json!({
            "mediaState": comp.media_state(text(data, "inputName")?)?,
            "mediaDuration": null,
            "mediaCursor": null,
        })),
        "GetCurrentProgramScene" => {
            Ok(json!({"currentProgramSceneName": SCENE, "sceneName": SCENE}))
        }
        "GetSourceScreenshot" => {
            // shortcut: one fixed-size JPEG refreshed each second, whatever
            // width and quality are asked for; convert the tee's last frame
            // per request if a caller ever needs another size or format.
            let format = text(data, "imageFormat")?;
            if !matches!(format, "jpg" | "jpeg") {
                return Err((400, format!("unsupported imageFormat {format}")));
            }
            let jpeg = comp
                .preview_jpeg()
                .ok_or_else(|| (702, "no frame rendered yet".to_string()))?;
            Ok(json!({"imageData": format!("data:image/{format};base64,{}", B64.encode(jpeg))}))
        }
        _ => Err((204, format!("unknown request type {kind}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The worked example in the obs-websocket protocol's authentication
    /// section, reproduced with an independent SHA-256 (Python's hashlib).
    #[test]
    fn both_encodings_round_trip_a_frame() {
        let d = json!({"requestType": "GetStats", "requestId": "1", "n": 3, "f": 0.5});
        for msgpack in [false, true] {
            let message = encode(msgpack, 6, d.clone());
            assert_eq!(matches!(message, Message::Binary(_)), msgpack);
            assert_eq!(decode(&message), Some(json!({"op": 6, "d": d})));
        }
    }

    #[test]
    fn auth_response_matches_the_protocol() {
        assert_eq!(
            auth_response(
                "supersecretpassword",
                "lM1GncleQOaCu9lT1yeUZhFYnqhsLLP1G5lAGo3ixaI=",
                "+IxH4CnCiqpX1rM9scsNynZzbOe4KhDeYcTNS3PDaeY=",
            ),
            "1Ct943GAT+6YQUUX47Ia/ncufilbe6+oD6lY+5kaCu4="
        );
    }
}
