//! Lists your servers. With an address it adds that server first:
//! `cargo run --bin servers your.server.address:27015`
use std::{env, error::Error, time::Duration};

use reqwest::{Client, RequestBuilder};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::json;

#[derive(Deserialize)]
struct Players {
    current: u32,
    max: u32,
}

#[derive(Deserialize)]
struct Server {
    id: String,
    label: Option<String>,
    name: Option<String>,
    status: String,           // online, offline, sleeping or unknown
    players: Option<Players>, // None unless it is online
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    servers: Vec<Server>,
    next_cursor: Option<String>,
}

/// Every answer that is not a 2xx. `error` is for your program, such as
/// `no_answer`, and `message` is for you.
#[derive(Deserialize)]
struct Problem {
    error: String,
    message: String,
}

async fn call<T: DeserializeOwned>(request: RequestBuilder) -> Result<T, Box<dyn Error>> {
    let res = request.bearer_auth(env::var("ENUM_KEY")?).send().await?;
    if res.status().is_success() {
        return Ok(res.json().await?);
    }
    let problem: Problem = res.json().await?;
    Err(format!("{} ({})", problem.message, problem.error).into())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let api = env::var("ENUM_URL").unwrap_or("https://api.enum.gg".into());
    let url = format!("{api}/v1/servers");
    // Adding a server waits for it to answer, which can take half a minute.
    let client = Client::builder().timeout(Duration::from_secs(60)).build()?;

    if let Some(address) = env::args().nth(1) {
        let added: Server = call(client.post(&url).json(&json!({ "address": address }))).await?;
        println!("Added {}", added.id);
    }

    let mut cursor: Option<String> = None;
    loop {
        let page: Page = call(client.get(&url).query(&[("cursor", &cursor)])).await?;
        for server in page.servers {
            let name = server.label.or(server.name).unwrap_or(server.id);
            print!("{name}: {}", server.status);
            match server.players {
                Some(p) => println!(", {} of {} players", p.current, p.max),
                None => println!(),
            }
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            return Ok(());
        }
    }
}
