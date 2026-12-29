//! Prints what happened since the last time you ran it, and stops. For a daily
//! report, or for code that a schedule starts, such as cron or GitHub Actions.
use std::{error::Error, fs};

use enum_gg::{Client, ErrorCode};

const LAST_RUN: &str = "last-run.txt";

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let client = Client::from_env()?; // reads ENUM_KEY

    // Where the last run stopped. The first run has none, so it only learns where now
    // is.
    let mut after = fs::read_to_string(LAST_RUN).ok();
    if after.is_none() {
        println!("First run. The next one shows what happened in between.");
    }

    let cursor = loop {
        let page = match client.list_events(after.as_deref(), None).await {
            // We keep 7 days. After a longer break, start again from now.
            Err(err) if *err.code() == ErrorCode::CursorExpired => {
                println!("The last run was over 7 days ago. Starting again from now.");
                after = None;
                continue;
            }
            page => page?,
        };
        for event in page.events {
            let when = event.occurred_at.format("%Y-%m-%d %H:%M");
            let name = event.server.display_name();
            println!("{when} {}: {name}", event.event_type());
        }
        // One page has up to 100 events. has_more says whether to ask again.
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
