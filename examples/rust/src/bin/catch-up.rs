//! Gets the events it missed while it was off, up to 7 days back. Stop it, let
//! something happen, and start it again.
use std::{env, error::Error, fs, io, process, time::Duration};

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{self, Message, client::IntoClientRequest},
};

// The cursor is the id of the last event you handled. Here it lives in a file, so
// a restart carries on from it.
const CURSOR_FILE: &str = "cursor.txt";

fn save(cursor: &str) -> io::Result<()> {
    // Replace the file in one step, so a crash never leaves half an id in it.
    fs::write("cursor.new", cursor)?;
    fs::rename("cursor.new", CURSOR_FILE)
}

#[derive(Deserialize)]
struct Server {
    id: String,
    label: Option<String>,
    name: Option<String>,
}

#[derive(Deserialize)]
struct Event {
    id: String,
    r#type: String,
    server: Server,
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

// A wrong key stays wrong, so stop. Anything else may pass, so try again.
enum Stopped {
    Refused(String),
    Busy,
    Dropped,
}

impl<E: Error> From<E> for Stopped {
    fn from(_: E) -> Self {
        Stopped::Dropped
    }
}

async fn handle(event: &Event) {
    let server = &event.server;
    let name = server.label.as_ref().or(server.name.as_ref());
    println!("{}: {}", event.r#type, name.unwrap_or(&server.id));
}

async fn listen(url: &str, key: &str) -> Result<(), Stopped> {
    let mut request = url.into_client_request()?;
    let bearer = format!("Bearer {key}").parse()?;
    request.headers_mut().insert("Authorization", bearer);
    let (mut socket, _) = connect_async(request).await.map_err(|err| match err {
        tungstenite::Error::Http(res) if [401, 403].contains(&res.status().as_u16()) => {
            Stopped::Refused("Check ENUM_KEY, and that the key can receive events.".into())
        }
        _ => Stopped::Dropped,
    })?;

    // Missed events come first, in order, and then live ones. Player counts are the
    // exception: an old count is of no use, so they are never late.
    let after = fs::read_to_string(CURSOR_FILE).ok();
    let subscribe = json!({ "type": "subscribe", "after": after });
    socket.send(Message::text(subscribe.to_string())).await?;

    // Enum pings every 30 seconds, so a minute of silence means it is gone.
    while let Some(message) = timeout(Duration::from_secs(60), socket.next()).await? {
        let text = match message? {
            Message::Text(text) => text,
            Message::Close(Some(frame)) => {
                return Err(match u16::from(frame.code) {
                    4001 => Stopped::Refused("The key was revoked or has expired.".into()),
                    1013 => Stopped::Busy,
                    _ => Stopped::Dropped,
                });
            }
            _ => continue,
        };
        match serde_json::from_str(&text)? {
            Incoming::Subscribed { cursor } => {
                println!("Connected.");
                save(&cursor)?;
            }
            // Save after the work, not before. If your program crashes halfway, you
            // get the same event again instead of losing it.
            Incoming::Event { event } => {
                handle(&event).await;
                save(&event.id)?;
            }
            // Away for more than 7 days, so the events are gone. Read /v1/servers to
            // see how things are now.
            Incoming::ResyncRequired { cursor } => {
                println!("Away too long. Starting again from now.");
                save(&cursor)?;
            }
            Incoming::Error { message } => return Err(Stopped::Refused(message)),
            Incoming::Unknown => {}
        }
    }
    Err(Stopped::Dropped)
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
            Err(Stopped::Busy) => least = Duration::from_secs(10),
            _ => {}
        }
        println!("Disconnected, trying again.");
        // Wait longer each time, but start over after a connection that held.
        if started.elapsed() > Duration::from_secs(60) {
            wait = Duration::from_secs(1);
        }
        sleep(wait.max(least)).await;
        wait = (wait * 2).min(Duration::from_secs(30));
    }
}
