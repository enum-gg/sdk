//! Shows how much of the time each of your servers was online.
use std::{env, error::Error, time::Duration};

use reqwest::{Client, RequestBuilder};
use serde::{Deserialize, de::DeserializeOwned};

#[derive(Deserialize)]
struct Server {
    id: String,
    label: Option<String>,
    name: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    servers: Vec<Server>,
    next_cursor: Option<String>,
}

#[derive(Deserialize)]
struct Uptime {
    percent24h: Option<f64>,
    percent7d: Option<f64>,
    percent30d: Option<f64>,
}

// Every answer that is not a 2xx. error is for your program, message is for you.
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

// A figure is None until Enum has watched the server for that whole period. Say
// so, because 0% would be wrong.
fn percent(number: Option<f64>) -> String {
    match number {
        Some(n) => format!("{n}%"),
        None => "not known yet".into(),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let api = env::var("ENUM_URL").unwrap_or("https://api.enum.gg".into());
    let url = format!("{api}/v1/servers");
    let client = Client::builder().timeout(Duration::from_secs(30)).build()?;

    // One page has up to 100 servers. nextCursor is None on the last one.
    let mut cursor: Option<String> = None;
    loop {
        let page: Page = call(client.get(&url).query(&[("cursor", &cursor)])).await?;
        for server in page.servers {
            let up: Uptime = call(client.get(format!("{url}/{}/uptime", server.id))).await?;
            println!(
                "{}: 24 hours {}, 7 days {}, 30 days {}",
                server.label.or(server.name).unwrap_or(server.id),
                percent(up.percent24h),
                percent(up.percent7d),
                percent(up.percent30d),
            );
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            return Ok(());
        }
    }
}
