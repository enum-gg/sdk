//! Puts a chart of the last day's players in a Discord channel, and keeps it up to
//! date. Enum draws the picture and hosts it.
use std::{
    collections::HashMap,
    env,
    error::Error,
    time::{Duration, Instant},
};

use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use reqwest::{Client, Method};
use serde::Deserialize;
use serde_json::json;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Server {
    id: String,
    label: Option<String>,
    name: Option<String>,
    chart_url: String,
}

impl Server {
    fn name(&self) -> &str {
        let name = self.label.as_ref().or(self.name.as_ref());
        name.unwrap_or(&self.id)
    }

    // The address works without your key, so Discord can load it. Discord keeps a
    // picture for as long as its address stays the same, so each new chart needs a new
    // v. The id of an event is one.
    fn chart(&self, version: &str) -> String {
        let options = "size=medium&background=dark&color=57f287&hours=24";
        format!("{}?{options}&v={version}", self.chart_url)
    }
}

#[derive(Deserialize)]
struct Page {
    servers: Vec<Server>,
}

#[derive(Deserialize)]
struct Sent {
    id: String,
}

#[derive(Deserialize)]
struct Players {
    players: u64,
}

#[derive(Deserialize)]
struct Event {
    id: String,
    server: Sent,
    data: Players,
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

/// The message of one server.
struct Posted {
    server: Server,
    message: String,
    changed: Option<Instant>,
}

struct Charts {
    http: Client,
    webhook: String,
    posted: HashMap<String, Posted>,
}

impl Charts {
    async fn send(
        &self,
        method: Method,
        path: &str,
        server: &Server,
        version: &str,
    ) -> reqwest::Result<Sent> {
        let embed = json!({ "title": server.name(), "image": { "url": server.chart(version) } });
        let body = json!({ "embeds": [embed], "allowed_mentions": { "parse": [] } });
        let url = format!("{}{path}", self.webhook);
        loop {
            let request = self.http.request(method.clone(), &url).json(&body);
            let answer = request.send().await?;
            if answer.status() != 429 {
                return answer.error_for_status()?.json().await;
            }
            // Too many messages at once. Discord says how long to wait.
            let wait = answer.headers().get("retry-after");
            let wait = wait.and_then(|v| v.to_str().ok()?.parse::<f32>().ok());
            sleep(Duration::from_secs_f32(
                wait.unwrap_or(1.0).clamp(0.0, 600.0),
            ))
            .await;
        }
    }

    // One message for each server.
    async fn post_all(&mut self, servers: Vec<Server>) -> reqwest::Result<()> {
        let now = Utc::now().timestamp().to_string();
        for server in servers {
            let sent = self.send(Method::POST, "?wait=true", &server, &now).await?;
            println!("Posted the chart of {}", server.name());
            let posted = Posted {
                message: sent.id,
                changed: None,
                server,
            };
            self.posted.insert(posted.server.id.clone(), posted);
        }
        Ok(())
    }

    // Editing the message is enough for Discord to load the new picture. Once a minute
    // is plenty for a chart, and keeps you far from Discord's limits.
    async fn update(&mut self, event: Event) -> reqwest::Result<()> {
        let Some(last) = self.posted.get(&event.server.id) else {
            return Ok(());
        };
        if last.changed.is_some_and(|at| at.elapsed().as_secs() < 60) {
            return Ok(());
        }
        let path = format!("/messages/{}", last.message);
        self.send(Method::PATCH, &path, &last.server, &event.id)
            .await?;
        println!(
            "{} players now, new chart for {}",
            event.data.players,
            last.server.name()
        );
        if let Some(last) = self.posted.get_mut(&event.server.id) {
            last.changed = Some(Instant::now());
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let key = env::var("ENUM_KEY")?;
    let api = env::var("ENUM_URL").unwrap_or("https://api.enum.gg".into());
    let http = Client::builder().timeout(Duration::from_secs(30)).build()?;

    let url = format!("{}/v1/stream", api.replacen("http", "ws", 1));
    let mut request = url.into_client_request()?;
    let bearer = format!("Bearer {key}").parse()?;
    request.headers_mut().insert("Authorization", bearer);
    let (mut socket, _) = connect_async(request)
        .await
        .map_err(|err| err.to_string())?;
    let subscribe = json!({ "type": "subscribe", "events": ["server.players_changed"] });
    socket.send(Message::text(subscribe.to_string())).await?;

    // A project has at most 50 servers, so one page has them all.
    let answer = http.get(format!("{api}/v1/servers")).bearer_auth(&key);
    let answer = answer.send().await?.error_for_status()?;
    let page: Page = answer.json().await?;
    // Without a webhook you get the addresses, to open in a browser.
    let Ok(webhook) = env::var("DISCORD_WEBHOOK") else {
        for server in page.servers {
            println!("{}: {}", server.name(), server.chart("1"));
        }
        return Ok(());
    };
    let mut charts = Charts {
        http,
        webhook,
        posted: HashMap::new(),
    };

    // Enum pings every 30 seconds, so a minute of silence means it is gone. The
    // example "Catch up after a restart" shows how to connect again.
    let mut servers = Some(page.servers);
    while let Some(message) = timeout(Duration::from_secs(60), socket.next()).await? {
        let text = match message? {
            Message::Text(text) => text,
            Message::Close(Some(frame)) => return Err(frame.reason.to_string().into()),
            _ => continue,
        };
        match serde_json::from_str(&text)? {
            Incoming::Subscribed => {
                if let Some(servers) = servers.take() {
                    charts.post_all(servers).await?;
                }
            }
            Incoming::Event { event } => charts.update(event).await?,
            Incoming::Error { message } => return Err(message.into()),
            Incoming::Unknown => {}
        }
    }
    Err("The connection closed.".into())
}
