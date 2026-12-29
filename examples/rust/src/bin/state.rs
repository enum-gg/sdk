//! Always knows how your servers are, without asking again and again. Use it
//! under a status message, a website or a bot command.
use enum_gg::{Client, Error, Server, Track, Update};

fn show(server: &Server) {
    // players is None unless the server is online.
    let now = match server.players {
        Some(on) => format!("{} of {} players", on.current, on.max),
        None => server.status.to_string(),
    };
    let map = server.map.as_deref().unwrap_or("no map");
    println!("{}: {now}, {map}", server.display_name());
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let client = Client::from_env()?; // reads ENUM_KEY

    // With track, the SDK reads your servers once when it connects. After that the
    // events change them, and stream.servers() is always how things are now.
    let mut stream = client.stream().track(Track::Servers).start();

    let mut known = 0;
    loop {
        match stream.next().await? {
            // They were read. That happens again every 10 minutes, to notice servers
            // you added or removed.
            Update::Connected | Update::ServersRead => {
                if stream.servers().len() != known {
                    stream.servers().values().for_each(show);
                }
                known = stream.servers().len();
            }
            // By the time you get an event, stream.servers() has the change in it.
            Update::Event(event) => {
                if let Some(server) = stream.servers().get(&event.server.id) {
                    show(server);
                }
            }
            _ => {}
        }
    }
}
