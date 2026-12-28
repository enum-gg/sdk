//! Says in a Discord channel when one of your game servers goes down or comes
//! back. After a restart it carries on where it stopped.
use std::{env, error::Error, fs, process, time::Duration};

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{self, Message, client::IntoClientRequest},
};

const CURSOR_FILE: &str = "cursor.txt"; // the last event we handled

#[derive(Deserialize)]
struct Server {
    id: String,
    label: Option<String>,
    name: Option<String>,
}

/// `previous` and `current` are for map, mode, version and name changes.
#[derive(Deserialize)]
struct Data {
    reason: Option<String>,
    #[allow(dead_code)]
    previous: Option<String>,
    #[allow(dead_code)]
    current: Option<String>,
    /// For `server.players_changed`, with `players` for the count now.
    #[serde(rename = "previousPlayers")]
    previous_players: Option<u32>,
}

#[derive(Deserialize)]
struct Event {
    id: String,
    r#type: String,
    server: Server,
    data: Data,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Incoming {
    Subscribed {
        cursor: String,
    },
    Event {
        event: Event,
    },
    ResyncRequired {
        cursor: String,
    },
    Error {
        message: String,
    },
    #[serde(other)]
    Unknown,
}

enum Stopped {
    /// Trying again will not help.
    Refused(String),
    /// Enum asks for at least ten seconds.
    Busy,
    Dropped(String),
}

impl<E: Error> From<E> for Stopped {
    fn from(err: E) -> Self {
        Stopped::Dropped(err.to_string())
    }
}

async fn handle(event: &Event) {
    let server = &event.server;
    let name = server
        .label
        .as_ref()
        .or(server.name.as_ref())
        .unwrap_or(&server.id);
    let name = plain(name);
    match event.r#type.as_str() {
        "server.offline" if event.data.reason.as_deref() != Some("sleeping") => {
            announce(&format!("{name} went offline")).await
        }
        "server.online" => announce(&format!("{name} is online")).await,
        "server.players_changed" if event.data.previous_players == Some(0) => {
            announce(&format!("Someone is playing on {name}")).await
        }
        _ => {}
    }
}

/// Strangers write server names, so they must not format text or make links.
fn plain(name: &str) -> String {
    let mut out = String::new();
    for c in name.chars() {
        if r"\*_~`|<>[]()#:".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// Posts to the channel webhook in DISCORD_WEBHOOK, or prints.
async fn announce(text: &str) {
    println!("{text}");
    let Ok(url) = env::var("DISCORD_WEBHOOK") else {
        return;
    };
    // Nothing in a name may ping anybody either.
    let body = json!({ "content": text, "allowed_mentions": { "parse": [] } });
    for _ in 0..3 {
        // A slow answer must not hold up the events for long.
        let post = reqwest::Client::new()
            .post(&url)
            .timeout(Duration::from_secs(10))
            .json(&body);
        let res = match post.send().await {
            Ok(res) if res.status().is_success() => return,
            Ok(res) => res,
            Err(err) => return eprintln!("Discord did not answer: {}", err.without_url()),
        };
        eprintln!("Discord refused the message: {}", res.status());
        if res.status() != 429 {
            return;
        }
        // Too many messages at once. Discord says how long to wait.
        let wait = res.headers().get("retry-after");
        let wait = wait.and_then(|v| v.to_str().ok()?.parse::<f32>().ok());
        sleep(Duration::from_secs_f32(
            wait.unwrap_or(1.0).clamp(0.0, 30.0),
        ))
        .await;
    }
}

/// Replaces the file in one step, so a crash never leaves half an id.
fn save(cursor: &str) -> std::io::Result<()> {
    fs::write("cursor.new", cursor)?;
    fs::rename("cursor.new", CURSOR_FILE)
}

async fn listen(url: &str, key: &str) -> Result<(), Stopped> {
    let mut request = url.into_client_request()?;
    request
        .headers_mut()
        .insert("Authorization", format!("Bearer {key}").parse()?);
    let (mut socket, _) = connect_async(request).await.map_err(|err| match err {
        tungstenite::Error::Http(res) if [401, 403].contains(&res.status().as_u16()) => {
            Stopped::Refused("Check ENUM_KEY, and that the key can receive events.".into())
        }
        err => Stopped::Dropped(err.to_string()),
    })?;
    let after = fs::read_to_string(CURSOR_FILE).ok();
    let subscribe = json!({ "type": "subscribe", "after": after });
    socket.send(Message::text(subscribe.to_string())).await?;

    // Enum pings every 30 seconds, so a minute of silence means it is gone.
    while let Some(message) = timeout(Duration::from_secs(60), socket.next()).await? {
        let text = match message? {
            Message::Text(text) => text,
            Message::Close(Some(frame)) if u16::from(frame.code) == 4001 => {
                return Err(Stopped::Refused(
                    "The key was revoked or has expired.".into(),
                ));
            }
            Message::Close(Some(frame)) if u16::from(frame.code) == 1013 => {
                return Err(Stopped::Busy);
            }
            _ => continue,
        };
        match serde_json::from_str(&text)? {
            Incoming::Subscribed { cursor } => {
                println!("Connected. Waiting for something to change.");
                save(&cursor)?;
            }
            Incoming::Event { event } => {
                handle(&event).await;
                save(&event.id)?;
            }
            Incoming::ResyncRequired { cursor } => {
                println!("Away for over 7 days. Read /v1/servers to see how things are now.");
                save(&cursor)?;
            }
            Incoming::Error { message } => return Err(Stopped::Refused(message)),
            Incoming::Unknown => {}
        }
    }
    Err(Stopped::Dropped("closed".into()))
}

#[tokio::main]
async fn main() {
    let key = env::var("ENUM_KEY").expect("set ENUM_KEY");
    let api = env::var("ENUM_URL").unwrap_or("https://api.enum.gg".into());
    let url = format!("{}/v1/stream", api.replacen("http", "ws", 1));
    let mut wait = Duration::from_secs(1);
    loop {
        let started = Instant::now();
        let mut least = Duration::ZERO;
        match listen(&url, &key).await {
            Err(Stopped::Refused(why)) => {
                eprintln!("{why}");
                process::exit(1);
            }
            Err(Stopped::Busy) => {
                eprintln!("Enum is busy, trying again");
                least = Duration::from_secs(10);
            }
            Err(Stopped::Dropped(why)) => eprintln!("Disconnected, trying again: {why}"),
            Ok(()) => {}
        }
        if started.elapsed() > Duration::from_secs(60) {
            wait = Duration::from_secs(1);
        }
        sleep(wait.max(least)).await;
        wait = (wait * 2).min(Duration::from_secs(30));
    }
}
