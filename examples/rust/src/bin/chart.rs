//! Puts a chart of the last day's players in a Discord channel, and keeps it up to
//! date. Enum draws the picture and hosts it.
use std::{
    collections::HashMap,
    env,
    error::Error,
    time::{Duration, Instant},
};

use enum_gg::{Chart, ChartSize, Client, EventData, Server, Track, Update};
use reqwest::{Method, Response};
use serde_json::json;
use tokio::time::sleep;

// The address works without your key, so Discord can load it. Discord keeps a picture
// for as long as its address stays the same, so each new chart needs a new version:
// the current minute, or one you choose.
fn chart(server: &Server) -> Chart {
    let chart = server.chart().size(ChartSize::Medium).hours(24);
    chart.background("dark").color("57f287")
}

async fn send(
    method: Method,
    url: &str,
    server: &Server,
    picture: Chart,
) -> reqwest::Result<Response> {
    let embed = json!({ "title": server.display_name(), "image": { "url": picture.url() } });
    let body = json!({ "embeds": [embed], "allowed_mentions": { "parse": [] } });
    let http = reqwest::Client::new();
    loop {
        let answer = http.request(method.clone(), url).json(&body).send().await;
        // Errors go without the address: whoever has it can post in your channel.
        let answer = answer.map_err(reqwest::Error::without_url)?;
        if answer.status() != 429 {
            return answer.error_for_status().map_err(|err| err.without_url());
        }
        // Too many messages at once. Discord says how long to wait.
        let wait = answer.headers().get("retry-after");
        let wait = wait.and_then(|wait| wait.to_str().ok()?.parse().ok());
        let seconds: f32 = wait.unwrap_or(1.0);
        sleep(Duration::from_secs_f32(seconds.clamp(0.0, 600.0))).await;
    }
}

/// The message of one server.
struct Posted {
    id: String,
    changed: Option<Instant>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let client = Client::from_env()?; // reads ENUM_KEY

    // Without a webhook you get the addresses, to open in a browser.
    let Ok(webhook) = env::var("DISCORD_WEBHOOK") else {
        for server in client.list_servers().await? {
            println!("{}: {}", server.display_name(), chart(&server).url());
        }
        return Ok(());
    };

    let mut posted: HashMap<String, Posted> = HashMap::new();
    let mut stream = client.stream().track(Track::Servers).start();
    loop {
        match stream.next().await? {
            // One message for each server, also for one you add later.
            Update::Connected | Update::ServersRead => {
                for (id, server) in stream.servers() {
                    if posted.contains_key(id) {
                        continue;
                    }
                    let url = format!("{webhook}?wait=true");
                    let sent = send(Method::POST, &url, server, chart(server)).await?;
                    let sent: serde_json::Value = sent.json().await?;
                    let message = Posted {
                        id: sent["id"].as_str().unwrap_or_default().into(),
                        changed: None,
                    };
                    posted.insert(id.clone(), message);
                    println!("Posted the chart of {}", server.display_name());
                }
            }
            // Editing the message is enough for Discord to load the new picture. Once a
            // minute is plenty for a chart, and keeps you far from Discord's limits.
            Update::Event(event) => {
                let EventData::PlayersChanged(now) = &event.data else {
                    continue;
                };
                let id = &event.server.id;
                let (Some(server), Some(last)) = (stream.servers().get(id), posted.get_mut(id))
                else {
                    continue;
                };
                if last.changed.is_some_and(|at| at.elapsed().as_secs() < 60) {
                    continue;
                }
                last.changed = Some(Instant::now());
                let url = format!("{webhook}/messages/{}", last.id);
                let picture = chart(server).version(&event.id);
                send(Method::PATCH, &url, server, picture).await?;
                let name = server.display_name();
                println!("{} players now, new chart for {name}", now.players);
            }
            _ => {}
        }
    }
}
