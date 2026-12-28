//! A live scoreboard, for every server that sends scores. The server says whether it
//! does, so there is no list of games here.
use std::{
    cmp::Reverse,
    collections::HashMap,
    env,
    error::Error,
    time::{Duration, Instant},
};

use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::json;
use tokio::time::timeout;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

#[derive(Deserialize)]
struct Server {
    id: String,
    label: Option<String>,
    name: Option<String>,
    capabilities: Vec<String>,
}

#[derive(Deserialize)]
struct Page {
    servers: Vec<Server>,
}

/// A score is what the game calls it: kills in one, points in another. None means it
/// did not say, which is not 0.
#[derive(Deserialize)]
struct Player {
    name: String,
    score: Option<i64>,
    bot: Option<bool>,
}

#[derive(Deserialize)]
struct List {
    players: Vec<Player>,
}

#[derive(Deserialize)]
struct Id {
    id: String,
}

/// `rows` is None when there are too many players for one message.
#[derive(Deserialize)]
struct Data {
    rows: Option<Vec<Player>>,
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

#[derive(Deserialize)]
struct Event {
    server: Id,
    data: Data,
}

impl Server {
    fn name(&self) -> &str {
        let name = self.label.as_ref().or(self.name.as_ref());
        name.unwrap_or(&self.id)
    }

    // capabilities is what this server can give, also while it is off or empty.
    fn has_scores(&self) -> bool {
        self.capabilities.iter().any(|c| c == "player_score")
    }
}

// The five best, without bots. Players choose their names: before you put one in a
// Discord message, escape it and turn mentions off.
fn show(server: &Server, mut players: Vec<Player>) -> String {
    players.retain(|p| p.bot != Some(true));
    players.sort_by_key(|p| Reverse(p.score.unwrap_or(0)));
    players.truncate(5);
    let rows = players.into_iter().map(|p| match p.score {
        Some(score) => format!("{} {score}", p.name),
        None => p.name,
    });
    format!("{}: {}", server.name(), rows.collect::<Vec<_>>().join(", "))
}

struct State {
    http: Client,
    api: String,
    key: String,
    servers: HashMap<String, Server>,
    // When a list that was too long to send was last read.
    read_at: HashMap<String, Instant>,
}

impl State {
    async fn get<T: DeserializeOwned>(&self, path: &str) -> reqwest::Result<T> {
        let request = self.http.get(format!("{}{path}", self.api));
        let answer = request.bearer_auth(&self.key).send().await?;
        answer.error_for_status()?.json().await
    }

    async fn read(&self, id: &str) -> reqwest::Result<Vec<Player>> {
        let list: List = self.get(&format!("/v1/servers/{id}/players")).await?;
        Ok(list.players)
    }

    // Once, after connecting. A project has at most 50 servers, so one page has them all.
    async fn read_all(&mut self) -> reqwest::Result<()> {
        let page: Page = self.get("/v1/servers").await?;
        for server in page.servers {
            if server.has_scores() {
                println!("{}", show(&server, self.read(&server.id).await?));
            } else {
                println!("{}: sends no scores", server.name());
            }
            self.servers.insert(server.id.clone(), server);
        }
        Ok(())
    }

    async fn scored(&mut self, event: Event) -> reqwest::Result<()> {
        let id = event.server.id;
        if !self.servers.contains_key(&id) {
            let added = self.get(&format!("/v1/servers/{id}")).await?;
            self.servers.insert(id.clone(), added);
        }
        if !self.servers[&id].has_scores() {
            return Ok(()); // a ping or a team changed
        }
        let rows = match event.data.rows {
            Some(rows) => rows,
            None => {
                // Too many players for one message. Read the list, at most once a minute.
                let last = self.read_at.get(&id);
                if last.is_some_and(|at| at.elapsed() < Duration::from_secs(60)) {
                    return Ok(());
                }
                self.read_at.insert(id.clone(), Instant::now());
                self.read(&id).await?
            }
        };
        println!("{}", show(&self.servers[&id], rows)); // here a bot edits its message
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
        read_at: HashMap::new(),
    };
    let url = format!("{}/v1/stream", state.api.replacen("http", "ws", 1));
    let mut request = url.into_client_request()?;
    let bearer = format!("Bearer {}", state.key).parse()?;
    request.headers_mut().insert("Authorization", bearer);
    let (mut socket, _) = connect_async(request)
        .await
        .map_err(|err| err.to_string())?;
    // Scores come only when you ask for them by name.
    let subscribe = json!({ "type": "subscribe", "events": ["server.scoreboard_changed"] });
    socket.send(Message::text(subscribe.to_string())).await?;

    // Enum pings every 30 seconds, so a minute of silence means it is gone. The
    // example "Catch up after a restart" shows how to connect again: read every list
    // again when you do.
    while let Some(message) = timeout(Duration::from_secs(60), socket.next()).await? {
        let text = match message? {
            Message::Text(text) => text,
            Message::Close(Some(frame)) => return Err(frame.reason.to_string().into()),
            _ => continue,
        };
        match serde_json::from_str(&text)? {
            Incoming::Subscribed => state.read_all().await?,
            Incoming::Event { event } => state.scored(event).await?,
            Incoming::Error { message } => return Err(message.into()),
            Incoming::Unknown => {}
        }
    }
    Err("The connection closed.".into())
}
