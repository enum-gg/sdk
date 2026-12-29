//! Says in a Discord channel when one of your game servers goes down, comes
//! back or gets its first player. After a restart it carries on where it stopped.
use std::{env, time::Duration};

use enum_gg::{Client, Error, Event, EventData, OfflineReason, Update};
use serde_json::json;
use tokio::time::sleep;

fn news(event: &Event) -> Option<String> {
    let name = plain(event.server.display_name());
    match &event.data {
        // A free host putting an empty server to sleep is not an outage.
        EventData::Offline(offline) if offline.reason == OfflineReason::Sleeping => None,
        EventData::Offline(_) => Some(format!("{name} went offline")),
        EventData::Online => Some(format!("{name} is online")),
        // Comes when somebody joins a server that was empty for 10 minutes.
        EventData::FirstPlayer(_) => Some(format!("Someone is playing on {name}")),
        _ => None,
    }
}

// Strangers write server names, so they must not format text or make links.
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

// Posts to the channel webhook in DISCORD_WEBHOOK, or only prints.
async fn announce(http: &reqwest::Client, text: &str) {
    println!("{text}");
    let Ok(url) = env::var("DISCORD_WEBHOOK") else {
        return;
    };
    // Nothing in a name may ping anybody either.
    let body = json!({ "content": text, "allowed_mentions": { "parse": [] } });
    for _ in 0..3 {
        // A slow answer must not hold up the events for long.
        let post = http.post(&url).timeout(Duration::from_secs(10)).json(&body);
        let res = match post.send().await {
            Ok(res) if res.status().is_success() => return,
            Ok(res) => res,
            // Without the address, because whoever has it can post in your channel.
            Err(err) => return eprintln!("Discord did not answer: {}", err.without_url()),
        };
        eprintln!("Discord refused the message: {}", res.status());
        if res.status() != 429 {
            return;
        }
        // Too many messages at once. Discord says how long to wait.
        let wait = res.headers().get("retry-after");
        let wait = wait.and_then(|wait| wait.to_str().ok()?.parse().ok());
        let seconds: f32 = wait.unwrap_or(1.0);
        sleep(Duration::from_secs_f32(seconds.clamp(0.0, 30.0))).await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let client = Client::from_env()?; // reads ENUM_KEY
    let http = reqwest::Client::new();

    // The file lets it catch up on what it missed while it was off.
    let mut stream = client.stream().cursor_file("cursor.txt").start();
    loop {
        // A dropped connection comes back on its own. A revoked key does not, and ends
        // the program.
        match stream.next().await? {
            Update::Connected => println!("Connected. Waiting for something to change."),
            Update::Disconnected(why) => eprintln!("Disconnected, trying again: {why}"),
            Update::Event(event) => {
                if let Some(text) = news(&event) {
                    announce(&http, &text).await;
                }
            }
            Update::Problem(err) => eprintln!("{err}"),
            _ => {}
        }
    }
}
