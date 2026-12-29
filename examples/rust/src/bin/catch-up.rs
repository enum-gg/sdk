//! Gets the events it missed while it was off, up to 7 days back. Stop it, let
//! something happen, and start it again.
use enum_gg::{Client, Error, Update};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let client = Client::from_env()?; // reads ENUM_KEY

    // The cursor is the id of the last event you handled. Here it lives in a file, so
    // a restart carries on from it.
    let mut stream = client.stream().cursor_file("cursor.txt").start();

    loop {
        // Asking for the next event saves that you finished the one before. If your
        // program crashes halfway, you get the same event again instead of losing it.
        // A dropped connection comes back. A revoked key does not, and ends this.
        match stream.next().await? {
            Update::Connected => println!("Connected."),
            Update::Disconnected(_) => println!("Disconnected, trying again."),
            // Missed events come first, in order, and then live ones. Player counts are
            // the exception: an old count is of no use, so they are never sent late.
            Update::Event(event) => {
                println!("{}: {}", event.event_type(), event.server.display_name());
            }
            // Away for more than 7 days: the events are gone, so you get every server
            // as it is now.
            Update::Resync(servers) => {
                println!("Away too long. You have {} servers.", servers.len());
            }
            // Such as a cursor file that cannot be written.
            Update::Problem(err) => eprintln!("{err}"),
            _ => {}
        }
    }
}
