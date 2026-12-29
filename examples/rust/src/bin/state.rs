//! Always knows how your servers are, without asking again and again. Use it
//! under a status message, a website or a bot command.
use std::{collections::HashMap, env, error::Error, time::Duration};

use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

#[derive(Deserialize)]
struct Players {
    current: u64,
    max: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Server {
    id: String,
    label: Option<String>,
    name: Option<String>,
    status: String,           // online, offline, sleeping or unknown
    players: Option<Players>, // None unless it is online
    map: Option<String>,
    last_checked_at: Option<DateTime<Utc>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    servers: Vec<Server>,
    next_cursor: Option<String>,
}

#[derive(Deserialize)]
struct ServerId {
    id: String,
}

// What is in data depends on the type of event, so it stays JSON here.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Event {
    r#type: String,
    recorded_at: DateTime<Utc>,
    server: ServerId,
    data: Value,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Incoming {
    Subscribed,
    Event {
        event: Event,
    },
    Error {
        message: String,
    },
    #[serde(other)]
    Unknown,
}

fn show(server: &Server) {
    let name = server.label.as_ref().or(server.name.as_ref());
    let count = match &server.players {
        Some(p) => format!("{} of {} players", p.current, p.max),
        None => server.status.clone(),
    };
    let map = server.map.as_deref().unwrap_or("no map");
    println!("{}: {count}, {map}", name.unwrap_or(&server.id));
}

struct State {
    http: Client,
    api: String,
    key: String,
    // Every server as it is now, by id. This is what the rest of your program reads.
    servers: HashMap<String, Server>,
}

impl State {
    async fn get<T: DeserializeOwned>(&self, path: &str) -> reqwest::Result<T> {
        let request = self.http.get(format!("{}{path}", self.api));
        let answer = request.bearer_auth(&self.key).send().await?;
        answer.error_for_status()?.json().await
    }

    // Read them once, after connecting. Reading first would miss a change that
    // happens in between.
    async fn read_all(&mut self) -> reqwest::Result<()> {
        let mut path = "/v1/servers".to_string();
        loop {
            let page: Page = self.get(&path).await?;
            for server in page.servers {
                show(&server);
                self.servers.insert(server.id.clone(), server);
            }
            let Some(cursor) = page.next_cursor else {
                return Ok(());
            };
            path = format!("/v1/servers?cursor={cursor}");
        }
    }

    async fn apply(&mut self, event: Event) -> reqwest::Result<()> {
        let (id, data) = (event.server.id, event.data);
        let known = self.servers.get_mut(&id);
        // An event can be older than what you just read. Then you already have it.
        let read = known.as_ref().and_then(|server| server.last_checked_at);
        if read > Some(event.recorded_at) {
            return Ok(());
        }
        match (event.r#type.as_str(), known) {
            ("server.players_changed", Some(server)) => {
                if let (Some(p), Some(now)) = (&mut server.players, data["players"].as_u64()) {
                    p.current = now;
                }
            }
            ("server.map_changed", Some(server)) => {
                server.map = data["current"].as_str().map(String::from);
            }
            ("server.offline", Some(server)) => {
                let sleeping = data["reason"] == "sleeping";
                server.status = if sleeping { "sleeping" } else { "offline" }.into();
                server.players = None;
            }
            // Nothing to change: the count comes with server.players_changed.
            ("server.first_player", Some(_)) => {}
            // Back online, renamed, or new to you: read that one server again.
            _ => {
                sleep(Duration::from_secs(2)).await; // it is there a moment after
                let server = self.get(&format!("/v1/servers/{id}")).await?;
                self.servers.insert(id.clone(), server);
            }
        }
        show(&self.servers[&id]);
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut state = State {
        http: Client::builder().timeout(Duration::from_secs(30)).build()?,
        api: env::var("ENUM_URL").unwrap_or("https://api.enum.gg".into()),
        key: env::var("ENUM_KEY")?,
        servers: HashMap::new(),
    };
    let url = format!("{}/v1/stream", state.api.replacen("http", "ws", 1));
    let mut request = url.into_client_request()?;
    let bearer = format!("Bearer {}", state.key).parse()?;
    request.headers_mut().insert("Authorization", bearer);
    let (mut socket, _) = connect_async(request)
        .await
        .map_err(|err| err.to_string())?;
    socket
        .send(Message::text(r#"{"type":"subscribe"}"#))
        .await?;

    // Enum pings every 30 seconds, so a minute of silence means it is gone. The
    // example "Catch up after a restart" shows how to connect again.
    while let Some(message) = timeout(Duration::from_secs(60), socket.next()).await? {
        let text = match message? {
            Message::Text(text) => text,
            Message::Close(Some(frame)) => return Err(frame.reason.to_string().into()),
            _ => continue,
        };
        match serde_json::from_str(&text)? {
            Incoming::Subscribed => state.read_all().await?,
            Incoming::Event { event } => state.apply(event).await?,
            Incoming::Error { message } => return Err(message.into()),
            Incoming::Unknown => {}
        }
    }
    Err("The connection closed.".into())
}
