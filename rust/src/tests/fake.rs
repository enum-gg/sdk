//! An API made of one socket, for the tests here.
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{
    accept_async,
    tungstenite::{Message as Frame, protocol::CloseFrame},
};

use crate::{Client, Error, Event, EventStream, StreamBuilder, Update};

/// What the fake does when a client subscribes.
pub enum Do {
    Send(Value),
    /// Sends text that need not be JSON.
    Text(&'static str),
    Close(u16),
}

pub struct Answer {
    pub status: u16,
    pub body: String,
    pub retry_after: u64,
}

pub fn answer(status: u16, body: impl ToString) -> Answer {
    Answer {
        status,
        body: body.to_string(),
        retry_after: 0,
    }
}

pub fn problem(status: u16, code: &str) -> Answer {
    answer(status, json!({ "error": code, "message": "No." }))
}

#[derive(Default)]
pub struct Seen {
    /// Every subscribe message, by connection.
    pub subscribed: Vec<(usize, Value)>,
    /// Every call, as "GET /path", without those that open the stream.
    pub calls: Vec<String>,
    pub bodies: Vec<String>,
    pub connections: Vec<Instant>,
    pub headers: String,
}

type Handler = Box<dyn Fn(usize, &Value) -> Vec<Do> + Send + Sync>;
type Rest = Box<dyn Fn(&str) -> Answer + Send + Sync>;

pub struct Fake {
    pub client: Client,
    pub seen: Arc<Mutex<Seen>>,
    live: Arc<Mutex<Option<mpsc::UnboundedSender<Do>>>>,
}

impl Fake {
    /// `rest` answers calls, and "GET /v1/stream" with 101 to let a stream open.
    /// `stream` gets the number of the connection, from 1, and what it asked.
    pub async fn new(
        rest: impl Fn(&str) -> Answer + Send + Sync + 'static,
        stream: impl Fn(usize, &Value) -> Vec<Do> + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (rest, stream): (Arc<Rest>, Arc<Handler>) =
            (Arc::new(Box::new(rest)), Arc::new(Box::new(stream)));
        let fake = Self {
            client: Client::with_url("enum_test_secret", &url).unwrap(),
            seen: Arc::default(),
            live: Arc::default(),
        };
        let (seen, live) = (fake.seen.clone(), fake.live.clone());
        let count = Arc::new(AtomicUsize::new(0));
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let (rest, stream) = (rest.clone(), stream.clone());
                let (seen, live, count) = (seen.clone(), live.clone(), count.clone());
                tokio::spawn(serve(socket, rest, stream, seen, live, count));
            }
        });
        fake
    }

    /// A stream that nothing refuses, for an API with no servers.
    pub async fn stream(stream: impl Fn(usize, &Value) -> Vec<Do> + Send + Sync + 'static) -> Self {
        Self::new(nothing, stream).await
    }

    /// Sends to the newest connection.
    pub fn send(&self, message: Do) {
        let live = self.live.lock().unwrap();
        live.as_ref().unwrap().send(message).unwrap();
    }

    pub fn connections(&self) -> usize {
        self.seen.lock().unwrap().connections.len()
    }

    pub fn calls(&self) -> Vec<String> {
        self.seen.lock().unwrap().calls.clone()
    }

    /// What each connection asked to resume after.
    pub fn afters(&self) -> Vec<Value> {
        let seen = self.seen.lock().unwrap();
        let mut last = 0;
        let mut first = seen.subscribed.clone();
        first.retain(|(connection, _)| std::mem::replace(&mut last, *connection) != *connection);
        first.iter().map(|(_, m)| m["after"].clone()).collect()
    }

    pub fn asked(&self) -> Value {
        self.seen.lock().unwrap().subscribed[0].1["events"].clone()
    }
}

pub fn nothing(path: &str) -> Answer {
    match path {
        "GET /v1/stream" => answer(101, ""),
        _ => answer(200, json!({ "servers": [], "nextCursor": null })),
    }
}

async fn serve(
    mut socket: TcpStream,
    rest: Arc<Rest>,
    stream: Arc<Handler>,
    seen: Arc<Mutex<Seen>>,
    live: Arc<Mutex<Option<mpsc::UnboundedSender<Do>>>>,
    count: Arc<AtomicUsize>,
) {
    // Looks without taking it, because the handshake wants to read it again.
    let mut buf = vec![0; 16 << 10];
    let (head, length) = loop {
        let n = socket.peek(&mut buf).await.unwrap_or(0);
        if n == 0 {
            return;
        }
        let text = String::from_utf8_lossy(&buf[..n]).into_owned();
        if let Some((head, _)) = text.split_once("\r\n\r\n") {
            break (head.to_owned(), head.len() + 4);
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    };
    let path = head.split(" HTTP/").next().unwrap().to_owned();
    let answer = rest(&path);
    seen.lock().unwrap().headers = head.to_lowercase();

    if path == "GET /v1/stream" {
        seen.lock().unwrap().connections.push(Instant::now());
        if answer.status == 101 {
            let connection = count.fetch_add(1, Ordering::SeqCst) + 1;
            let ws = accept_async(socket).await.unwrap();
            return talk(ws, connection, stream, seen, live).await;
        }
    }
    let mut taken = vec![0; length];
    socket.read_exact(&mut taken).await.unwrap();
    if path != "GET /v1/stream" {
        let size = head
            .to_lowercase()
            .lines()
            .find_map(|line| line.strip_prefix("content-length: ")?.parse().ok());
        let mut body = vec![0; size.unwrap_or(0)];
        socket.read_exact(&mut body).await.unwrap();
        let mut seen = seen.lock().unwrap();
        seen.calls.push(path);
        seen.bodies.push(String::from_utf8(body).unwrap());
    }
    let text = format!(
        "HTTP/1.1 {} X\r\nContent-Type: application/json\r\nRetry-After: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        answer.status,
        answer.retry_after,
        answer.body.len(),
        answer.body
    );
    let _ = socket.write_all(text.as_bytes()).await;
    let _ = socket.shutdown().await;
}

async fn talk(
    mut ws: tokio_tungstenite::WebSocketStream<TcpStream>,
    connection: usize,
    stream: Arc<Handler>,
    seen: Arc<Mutex<Seen>>,
    live: Arc<Mutex<Option<mpsc::UnboundedSender<Do>>>>,
) {
    let (tx, mut pushed) = mpsc::unbounded_channel();
    *live.lock().unwrap() = Some(tx);
    loop {
        let todo = tokio::select! {
            frame = ws.next() => match frame {
                Some(Ok(Frame::Text(text))) => {
                    let message: Value = serde_json::from_str(&text).unwrap();
                    seen.lock().unwrap().subscribed.push((connection, message.clone()));
                    stream(connection, &message)
                }
                Some(Ok(_)) => continue,
                _ => return,
            },
            message = pushed.recv() => match message {
                Some(message) => vec![message],
                None => std::future::pending().await, // a newer connection took over
            },
        };
        for one in todo {
            let sent = match one {
                Do::Send(value) => ws.send(Frame::text(value.to_string())).await,
                Do::Text(text) => ws.send(Frame::text(text)).await,
                Do::Close(code) => {
                    let reason = "test".into();
                    let _ = ws
                        .close(Some(CloseFrame {
                            code: code.into(),
                            reason,
                        }))
                        .await;
                    while let Some(Ok(_)) = ws.next().await {}
                    return;
                }
            };
            if sent.is_err() {
                return;
            }
        }
    }
}

pub fn id(n: u32) -> String {
    format!("evt_{n:0>13}")
}

pub fn at(seconds: u32) -> String {
    format!("2026-01-01T00:{:02}:{:02}Z", seconds / 60, seconds % 60)
}

/// An event of server "s", that happened and was recorded `seconds` in.
pub fn event(n: u32, seconds: u32, kind: &str, data: Value) -> Do {
    event_on("s", n, seconds, kind, data)
}

pub fn event_on(server: &str, n: u32, seconds: u32, kind: &str, data: Value) -> Do {
    Do::Send(json!({ "type": "event", "event": {
        "id": id(n), "type": kind, "occurredAt": at(seconds), "recordedAt": at(seconds),
        "projectId": "prj_1", "server": { "id": server, "label": null, "name": "S" }, "data": data,
    }}))
}

/// An event with a time more exact than a second.
pub fn event_at(n: u32, at: &str, kind: &str, data: Value) -> Do {
    let Do::Send(mut message) = event(n, 0, kind, data) else {
        unreachable!();
    };
    message["event"]["occurredAt"] = at.into();
    message["event"]["recordedAt"] = at.into();
    Do::Send(message)
}

/// An event whose map says which one it is.
pub fn map(n: u32) -> Do {
    let data = json!({ "previous": null, "current": format!("m{n}") });
    event(n, 1, "server.map_changed", data)
}

/// Where the client wants to carry on, or the start.
pub fn subscribed(message: &Value) -> Do {
    let cursor = message["after"].as_str().map_or(id(0), str::to_owned);
    Do::Send(json!({ "type": "subscribed", "cursor": cursor }))
}

pub fn resync(cursor: u32) -> Do {
    Do::Send(json!({ "type": "resync_required", "cursor": id(cursor) }))
}

/// A server, with some fields changed.
pub fn server(change: Value) -> Value {
    let mut server = json!({
        "id": "s", "label": null, "address": "a2s://198.51.100.1:1", "addedAt": at(0), "name": "S",
        "url": "https://enum.gg/server/s", "join": { "url": null, "launchUrl": null, "address": null },
        "game": null, "protocol": "a2s", "status": "online", "players": { "current": 2, "max": 10 },
        "password": null, "map": "now", "mode": null, "version": "1", "country": null,
        "lastCheckedAt": at(10), "lastOnlineAt": at(10), "capabilities": [],
        "chartUrl": "https://api.enum.gg/v1/charts/abc.png",
    });
    for (field, value) in change.as_object().unwrap() {
        server[field] = value.clone();
    }
    server
}

pub fn page(servers: &[Value]) -> Answer {
    answer(200, json!({ "servers": servers, "nextCursor": null }))
}

/// A stream that does not make a test wait.
pub fn quick(mut stream: StreamBuilder) -> StreamBuilder {
    stream.timing.first_wait = Duration::from_millis(20);
    stream.timing.too_early = Duration::from_millis(5);
    stream
}

pub async fn next(stream: &mut EventStream) -> Result<Update, Error> {
    let update = timeout(Duration::from_secs(8), stream.next()).await;
    update.expect("nothing came")
}

/// The next event, past everything else.
pub async fn next_event(stream: &mut EventStream) -> Event {
    loop {
        if let Update::Event(event) = next(stream).await.unwrap() {
            return event;
        }
    }
}

pub async fn connected(stream: &mut EventStream) {
    while !matches!(next(stream).await.unwrap(), Update::Connected) {}
}

/// Nothing comes for a little while.
pub async fn quiet(stream: &mut EventStream) {
    let more = timeout(Duration::from_millis(60), stream.next()).await;
    assert!(more.is_err(), "{more:?}");
}

/// A path for a file that is there for this test only.
pub fn temp(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("enum-gg-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("cursor.txt")
}
