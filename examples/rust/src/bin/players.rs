//! Always knows who is on your servers. It reads the names once, and events say
//! who joined and who left.
use std::{collections::HashMap, env, error::Error, time::Duration};

use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::json;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

#[derive(Deserialize)]
struct Server {
    id: String,
    label: Option<String>,
    name: Option<String>,
}

#[derive(Deserialize)]
struct Page {
    servers: Vec<Server>,
}

#[derive(Deserialize)]
struct Player {
    name: String,
    bot: Option<bool>, // None when the game does not say
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct List {
    state: String, // known, empty, count_only, hidden, offline or unknown
    count: Option<u64>,
    players: Vec<Player>,
    as_of: Option<DateTime<Utc>>,
}

/// `names` is None when we do not know them, or when more than 20 moved at once.
#[derive(Default, Deserialize)]
#[serde(default)]
struct Data {
    names: Option<Vec<String>>,
    count: u64,
    players: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Event {
    r#type: String,
    occurred_at: DateTime<Utc>,
    server: Server,
    data: Data,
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

struct State {
    http: Client,
    api: String,
    key: String,
    // Who is on each server now, by server id. The rest of your program reads this.
    lists: HashMap<String, List>,
}

impl State {
    // Not every game sends names, and an owner can have them hidden. Then state says
    // so and there is only a count. Players choose their names: before you put one in
    // a Discord message, escape it and turn mentions off.
    fn show(&self, server: &Server) -> String {
        let name = server.label.as_ref().or(server.name.as_ref());
        let name = name.unwrap_or(&server.id);
        let list = &self.lists[&server.id];
        if list.state != "known" {
            return format!("{name}: {} players", list.count.unwrap_or(0));
        }
        let names: Vec<_> = list.players.iter().map(|p| p.name.as_str()).collect();
        format!("{name}: {}", names.join(", "))
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> reqwest::Result<T> {
        let request = self.http.get(format!("{}{path}", self.api));
        let answer = request.bearer_auth(&self.key).send().await?;
        answer.error_for_status()?.json().await
    }

    async fn read(&mut self, id: &str) -> reqwest::Result<()> {
        let mut list: List = self.get(&format!("/v1/servers/{id}/players")).await?;
        // Bots are in the list too, and no event says when one comes or goes.
        list.players.retain(|player| player.bot != Some(true));
        self.lists.insert(id.into(), list);
        Ok(())
    }

    // Once, after connecting. Reading first would miss who joins in between. A
    // project has at most 50 servers, so one page has them all.
    async fn read_all(&mut self) -> reqwest::Result<()> {
        let page: Page = self.get("/v1/servers").await?;
        for server in page.servers {
            self.read(&server.id).await?;
            println!("{}", self.show(&server));
        }
        Ok(())
    }

    async fn apply(&mut self, event: Event) -> reqwest::Result<()> {
        let (id, data) = (&event.server.id, event.data);
        let joined = match event.r#type.as_str() {
            "server.players_joined" => true,
            "server.players_left" => false,
            "server.offline" => {
                self.lists.insert(id.clone(), List::default());
                return Ok(());
            }
            _ => {
                sleep(Duration::from_secs(2)).await; // the list is there a moment after
                return self.read(id).await;
            }
        };
        let list = self.lists.entry(id.clone()).or_default();
        // An event can be older than the list you just read. Then it is in there already.
        if list.as_of >= Some(event.occurred_at) {
            return Ok(());
        }
        let who = match &data.names {
            Some(names) => names.join(", "),
            None => format!("{} players", data.count),
        };
        match data.names {
            Some(names) if ["known", "empty"].contains(&list.state.as_str()) => {
                for name in names {
                    if joined {
                        list.players.push(Player { name, bot: None });
                    } else if let Some(at) = list.players.iter().position(|p| p.name == name) {
                        list.players.remove(at);
                    }
                }
                list.count = Some(data.players);
                list.state = if data.players > 0 { "known" } else { "empty" }.into();
            }
            // No names is the one time to read the list again.
            _ => self.read(id).await?,
        }
        let did = if joined { "joined" } else { "left" };
        println!("{who} {did}. {}", self.show(&event.server));
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut state = State {
        http: Client::builder().timeout(Duration::from_secs(30)).build()?,
        api: env::var("ENUM_URL").unwrap_or("https://api.enum.gg".into()),
        key: env::var("ENUM_KEY")?,
        lists: HashMap::new(),
    };
    let url = format!("{}/v1/stream", state.api.replacen("http", "ws", 1));
    let mut request = url.into_client_request()?;
    let bearer = format!("Bearer {}", state.key).parse()?;
    request.headers_mut().insert("Authorization", bearer);
    let (mut socket, _) = connect_async(request)
        .await
        .map_err(|err| err.to_string())?;
    // Joins and leaves come only when you ask for them by name.
    let subscribe = json!({ "type": "subscribe", "events": [
        "server.players_joined", "server.players_left", "server.online", "server.offline",
    ]});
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
            Incoming::Event { event } => state.apply(event).await?,
            Incoming::Error { message } => return Err(message.into()),
            Incoming::Unknown => {}
        }
    }
    Err("The connection closed.".into())
}
