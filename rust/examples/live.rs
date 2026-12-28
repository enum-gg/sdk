//! Run by internal/devapi/sdk_rust_test.go against the real API process.
use std::io::{BufRead, stdin};

use enum_gg::{Client, EventData, Track, Update, verify_webhook};
use serde_json::{Value, json};
use tokio::sync::mpsc;

fn say(kind: &str, value: Value) {
    println!("{}", json!({ "kind": kind, "value": value }));
}

/// A webhook the test got, handed over on standard input. "stop" ends this.
fn lines() -> mpsc::Receiver<String> {
    let (send, lines) = mpsc::channel(1);
    std::thread::spawn(move || {
        for line in stdin().lock().lines().map_while(Result::ok) {
            if send.blocking_send(line).is_err() {
                break;
            }
        }
    });
    lines
}

fn verified(secret: &str, line: &str) -> Value {
    let Ok(sent) = serde_json::from_str::<Value>(line) else {
        return Value::Null;
    };
    let header = |name: &str| sent.get(name)?.as_str();
    let body = header("body").unwrap_or_default();
    match verify_webhook(secret, header, body.as_bytes()) {
        Ok(enum_gg::Webhook::Event(event)) => json!(event.event_type()),
        Ok(enum_gg::Webhook::Test(_)) => json!("webhook.test"),
        Ok(_) => json!("other"),
        Err(err) => json!(err.to_string()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let secret = std::env::var("ENUM_WEBHOOK_SECRET")?;
    let client = Client::from_env()?;
    let servers = client.list_servers().await?;
    let id = servers.first().ok_or("no servers")?.id.clone();
    let server = client.get_server(&id).await?;
    say("server", json!(server.address));
    say("chart", json!(server.chart().url()));
    client.get_uptime(&id).await?;
    if let Err(err) = client.get_server("nope").await {
        say("refused", json!(err.code()));
    }

    let mut lines = lines();
    let mut stream = client.stream().track(Track::Scoreboards).start();
    loop {
        let update = tokio::select! {
            update = stream.next() => update?,
            line = lines.recv() => match line.as_deref() {
                None | Some("stop") => break,
                Some(line) => {
                    say("webhook", verified(&secret, line));
                    continue;
                }
            },
        };
        let on = stream.players().get(&id).map(|list| &list.players[..]);
        let names = json!(on.map(|on| on.iter().map(|p| &p.name).collect::<Vec<_>>()));
        let scores = json!(on.map(|on| on.iter().map(|p| p.score).collect::<Vec<_>>()));
        match update {
            Update::Connected => say("connected", names),
            Update::Disconnected(_) => say("disconnected", Value::Null),
            Update::Event(event) => match event.data {
                EventData::MapChanged(_) => {
                    say("map", json!(stream.servers().get(&id).map(|s| &s.map)))
                }
                EventData::PlayersChanged(now) => say("players", json!(now.players)),
                EventData::PlayersJoined(_) => say("on", names),
                EventData::ScoreboardChanged(_) => say("scores", scores),
                _ => {}
            },
            _ => {}
        }
    }
    let page = client.list_events(stream.cursor(), None).await?;
    say("left", json!(page.events.len()));
    stream.close().await?;
    Ok(())
}
