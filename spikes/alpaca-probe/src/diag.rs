//! `ws-diag`: one raw WebSocket session against an Alpaca stream, printing
//! every server frame (never what we send: the auth frame holds the keys).
//!
//! alpaca-probe ws-diag --path v2/iex --sub '{"action":"subscribe","trades":["SPY"]}'
//!                      [--seconds 10] [--msgpack]

use crate::{Args, Keys};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};

pub const FLAGS: &[&str] = &["host", "path", "sub", "seconds"];
pub const SWITCHES: &[&str] = &["msgpack", "array", "eager"];

fn show(bytes: &[u8], msgpack: bool) -> String {
    let text = if msgpack {
        match rmp_serde::from_slice::<serde_json::Value>(bytes) {
            Ok(v) => v.to_string(),
            Err(e) => format!("<undecodable msgpack: {e}>"),
        }
    } else {
        String::from_utf8_lossy(bytes).into_owned()
    };
    text.chars().take(300).collect()
}

fn frame(v: &serde_json::Value, msgpack: bool) -> Result<Message, String> {
    Ok(if msgpack {
        Message::Binary(
            rmp_serde::to_vec_named(v)
                .map_err(|e| e.to_string())?
                .into(),
        )
    } else {
        Message::Text(v.to_string().into())
    })
}

pub async fn run(keys: &Keys, a: &Args) -> Result<(), String> {
    let path = a.get("path", "v2/iex");
    let msgpack = a.switch("msgpack");
    let secs: u64 = a
        .get("seconds", "10")
        .parse()
        .map_err(|e| format!("--seconds: {e}"))?;
    // Only data hosts and the PAPER trading host: never the live trading API.
    let host = a.get("host", "stream.data.alpaca.markets");
    if !matches!(
        host.as_str(),
        "stream.data.alpaca.markets" | "paper-api.alpaca.markets"
    ) {
        return Err(format!(
            "--host {host:?} is not allowed (data or paper only)"
        ));
    }
    let url = format!("wss://{host}/{path}");
    let mut req = url
        .as_str()
        .into_client_request()
        .map_err(|e| e.to_string())?;
    if msgpack {
        req.headers_mut()
            .insert("Content-Type", "application/msgpack".parse().unwrap());
    }
    println!("connect {url} (msgpack header: {msgpack})");
    let (ws, resp) = tokio_tungstenite::connect_async(req)
        .await
        .map_err(|e| format!("connect: {e}"))?;
    println!("http {}", resp.status());
    let (mut w, mut r) = ws.split();

    // --array wraps frames in a JSON array and --eager sends them before the
    // server's "connected" greeting: both as alpacars 0.10 does.
    let array = a.switch("array");
    let mut sent_auth = false;
    let mut sent_sub = false;
    let wrap = |v: serde_json::Value| if array { serde_json::json!([v]) } else { v };
    let auth = wrap(serde_json::json!({"action": "auth", "key": keys.id, "secret": keys.secret}));
    let sub: serde_json::Value = wrap(
        serde_json::from_str(&a.get("sub", r#"{"action":"subscribe","trades":["SPY"]}"#))
            .map_err(|e| format!("--sub: {e}"))?,
    );
    if a.switch("eager") {
        w.send(frame(&auth, msgpack)?)
            .await
            .map_err(|e| e.to_string())?;
        w.send(frame(&sub, msgpack)?)
            .await
            .map_err(|e| e.to_string())?;
        println!("> auth (keys not shown), then {sub}, before reading anything");
        sent_auth = true;
        sent_sub = true;
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(secs);
    loop {
        let msg = tokio::select! {
            m = r.next() => m,
            _ = tokio::time::sleep_until(deadline) => { println!("-- {secs}s elapsed"); break }
        };
        let Some(msg) = msg else {
            println!("-- stream ended");
            break;
        };
        match msg {
            Ok(Message::Text(t)) => println!("< text {}", show(t.as_bytes(), false)),
            // Binary frames carry JSON (paper trading stream) or msgpack.
            Ok(Message::Binary(b)) => {
                let json = serde_json::from_slice::<serde_json::Value>(&b).is_ok();
                println!("< binary {}", show(&b, !json))
            }
            Ok(Message::Close(c)) => {
                println!("< close {c:?}");
                break;
            }
            Ok(Message::Ping(p)) => {
                let _ = w.send(Message::Pong(p)).await;
                continue;
            }
            Ok(other) => println!("< {other:?}"),
            Err(e) => {
                println!("! error {e}");
                break;
            }
        }
        if !sent_auth {
            w.send(frame(&auth, msgpack)?)
                .await
                .map_err(|e| e.to_string())?;
            println!("> auth (keys not shown)");
            sent_auth = true;
        } else if !sent_sub {
            w.send(frame(&sub, msgpack)?)
                .await
                .map_err(|e| e.to_string())?;
            println!("> {sub}");
            sent_sub = true;
        }
    }
    Ok(())
}

/// Runs one raw data-stream session that sends correct frames (single
/// objects; msgpack for options) and hands every decoded event to `on_event`
/// as (`T`, `S`). Used by `feed-rates --raw` while alpacars 0.10's streams
/// are rejected by the server (see docs/phase0/alpacars-stream-issues.html).
pub async fn raw_events<F>(
    keys: &Keys,
    url: &str,
    msgpack: bool,
    sub: serde_json::Value,
    mut on_event: F,
) -> Result<(), String>
where
    F: FnMut(&str, &str) + Send,
{
    let mut req = url.into_client_request().map_err(|e| e.to_string())?;
    if msgpack {
        req.headers_mut()
            .insert("Content-Type", "application/msgpack".parse().unwrap());
    }
    let (ws, _) = tokio_tungstenite::connect_async(req)
        .await
        .map_err(|e| format!("connect {url}: {e}"))?;
    let (mut w, mut r) = ws.split();
    let auth = serde_json::json!({"action": "auth", "key": keys.id, "secret": keys.secret});
    w.send(frame(&auth, msgpack)?)
        .await
        .map_err(|e| e.to_string())?;
    w.send(frame(&sub, msgpack)?)
        .await
        .map_err(|e| e.to_string())?;
    while let Some(msg) = r.next().await {
        let events: Vec<serde_json::Value> = match msg.map_err(|e| e.to_string())? {
            Message::Text(t) => serde_json::from_str(&t).unwrap_or_default(),
            Message::Binary(b) => serde_json::from_slice(&b)
                .or_else(|_| rmp_serde::from_slice(&b))
                .unwrap_or_default(),
            Message::Ping(p) => {
                let _ = w.send(Message::Pong(p)).await;
                continue;
            }
            Message::Close(c) => return Err(format!("closed by server: {c:?}")),
            _ => continue,
        };
        for ev in &events {
            let t = ev.get("T").and_then(|v| v.as_str()).unwrap_or("");
            if t == "error" {
                return Err(format!("server error: {ev}"));
            }
            let s = ev.get("S").and_then(|v| v.as_str()).unwrap_or("");
            on_event(t, s);
        }
    }
    Err("stream ended".into())
}
