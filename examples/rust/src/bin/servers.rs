//! Lists your servers, with their status and players.
use std::env;

use enum_gg::{Client, Error};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let client = Client::from_env()?; // reads ENUM_KEY

    // With an address it adds that server first, once it has answered:
    //   cargo run --bin servers your.server.address:27015
    if let Some(address) = env::args().nth(1) {
        let added = client.add_server(&address, None).await?;
        println!("Added {}", added.id);
    }

    for server in client.list_servers().await? {
        // players is None unless the server is online.
        let count = match server.players {
            Some(on) => format!(", {} of {} players", on.current, on.max),
            None => String::new(),
        };
        println!("{}: {}{count}", server.display_name(), server.status);
    }
    Ok(())
}
