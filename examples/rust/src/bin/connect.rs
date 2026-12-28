//! Prints a line every time something happens on one of your game servers.
use std::{env, error::Error};

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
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
struct Event {
    r#type: String,
    server: Server,
}

// The messages Enum sends. We may add new kinds, so skip the ones you do not
// know.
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let api = env::var("ENUM_URL").unwrap_or("https://api.enum.gg".into());
    let url = format!("{}/v1/stream", api.replacen("http", "ws", 1));

    // A key belongs to one project, so there is no project id to fill in.
    let bearer = format!(
        "Bearer {}",
        env::var("ENUM_KEY").map_err(|_| "Set ENUM_KEY first")?
    );
    let mut request = url.into_client_request()?;
    request
        .headers_mut()
        .insert("Authorization", bearer.parse()?);
    let (mut socket, _) = connect_async(request)
        .await
        .map_err(|err| format!("Could not connect. Check ENUM_KEY. {err}"))?;

    // Nothing arrives before you subscribe. This asks for every event of every
    // server in the project.
    socket
        .send(Message::text(r#"{"type":"subscribe"}"#))
        .await?;

    // From here on Enum sends a message whenever something changes. This loop ends
    // when the connection drops: "Catch up after a restart" stays on.
    while let Some(message) = socket.next().await {
        let text = match message? {
            Message::Text(text) => text,
            Message::Close(Some(frame)) => return Err(frame.reason.to_string().into()),
            _ => continue,
        };
        match serde_json::from_str(&text)? {
            Incoming::Subscribed => println!("Connected. Waiting for something to change."),
            Incoming::Event { event } => {
                let server = event.server;
                let name = server.label.or(server.name).unwrap_or(server.id);
                println!("{}: {name}", event.r#type);
            }
            Incoming::Error { message } => return Err(message.into()),
            Incoming::Unknown => {}
        }
    }
    Err("The connection closed.".into())
}
