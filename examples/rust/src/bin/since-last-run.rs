//! Prints what happened since the last time you ran it, and stops. For a daily
//! report, or for code that a schedule starts, such as cron or GitHub Actions.
use std::{env, error::Error, fs, time::Duration};

use chrono::{DateTime, Utc};
use reqwest::{Client, StatusCode};
use serde::Deserialize;

const LAST_RUN: &str = "last-run.txt";

#[derive(Deserialize)]
struct Server {
    id: String,
    label: Option<String>,
    name: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Event {
    r#type: String,
    occurred_at: DateTime<Utc>,
    server: Server,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    events: Vec<Event>,
    cursor: String,
    has_more: bool,
}

// Every answer that is not a 2xx. error is for your program, message is for you.
#[derive(Deserialize)]
struct Problem {
    error: String,
    message: String,
}

// The next page of events, or None when `after` is too old.
async fn events(client: &Client, after: Option<&str>) -> Result<Option<Page>, Box<dyn Error>> {
    let api = env::var("ENUM_URL").unwrap_or("https://api.enum.gg".into());
    let request = client
        .get(format!("{api}/v1/events"))
        .query(&[("after", after)]);
    let res = request.bearer_auth(env::var("ENUM_KEY")?).send().await?;
    if res.status().is_success() {
        return Ok(Some(res.json().await?));
    }
    if res.status() == StatusCode::GONE {
        return Ok(None);
    }
    let problem: Problem = res.json().await?;
    Err(format!("{} ({})", problem.message, problem.error).into())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let client = Client::builder().timeout(Duration::from_secs(30)).build()?;

    // Where the last run stopped. The first run has none, so it only learns where
    // now is.
    let mut after = fs::read_to_string(LAST_RUN).ok();
    if after.is_none() {
        println!("First run. The next one shows what happened in between.");
    }

    let cursor = loop {
        // We keep 7 days. After a longer break, start again from now.
        let Some(page) = events(&client, after.as_deref()).await? else {
            println!("The last run was over 7 days ago. Starting again from now.");
            after = None;
            continue;
        };
        for event in page.events {
            let when = event.occurred_at.format("%Y-%m-%d %H:%M");
            let server = event.server;
            let name = server.label.or(server.name).unwrap_or(server.id);
            println!("{when} {}: {name}", event.r#type);
        }
        // One page has up to 100 events. hasMore says whether to ask again.
        if !page.has_more {
            break page.cursor;
        }
        after = Some(page.cursor);
    };

    // Save it last, and replace the file in one step, so a crash never loses events.
    fs::write("last-run.new", cursor)?;
    fs::rename("last-run.new", LAST_RUN)?;
    Ok(())
}
