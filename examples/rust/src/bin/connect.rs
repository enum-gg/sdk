//! Prints a line every time something happens on one of your game servers.
use enum_gg::{Client, Error, Update};

#[tokio::main]
async fn main() -> Result<(), Error> {
    // Reads your API key from ENUM_KEY. A key belongs to one project, so there is no
    // project id to fill in.
    let mut stream = Client::from_env()?.stream().start();

    // next() waits until Enum has something to say. If the connection drops, it
    // connects again by itself.
    loop {
        match stream.next().await? {
            Update::Connected => println!("Connected. Waiting for something to change."),
            Update::Event(event) => {
                println!("{}: {}", event.event_type(), event.server.display_name());
            }
            _ => {}
        }
    }
}
