//! Always knows who is on your servers. It reads the names once, and events say
//! who joined and who left.
use enum_gg::{Client, Error, EventData, ListState, PlayerList, Track, Update};

// Not every game sends names, and an owner can have them hidden. Then state says so
// and there is only a count. Players choose their names: before you put one in a
// Discord message, escape it and turn mentions off.
fn show(name: &str, list: Option<&PlayerList>) -> String {
    if let Some(list) = list
        && list.state == ListState::Known
    {
        let names: Vec<_> = list.players.iter().map(|p| p.name.as_str()).collect();
        return format!("{name}: {}", names.join(", "));
    }
    let count = list.and_then(|list| list.count).unwrap_or(0);
    format!("{name}: {count} players")
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let client = Client::from_env()?; // reads ENUM_KEY

    // The SDK reads who is on when it connects. After that the events change it, and
    // stream.players() is always who is on now.
    let mut stream = client.stream().track(Track::Players).start();

    loop {
        let event = match stream.next().await? {
            Update::Event(event) => event,
            Update::Connected => {
                for (id, server) in stream.servers() {
                    let list = stream.players().get(id);
                    println!("{}", show(server.display_name(), list));
                }
                continue;
            }
            _ => continue,
        };
        let (moved, did) = match &event.data {
            EventData::PlayersJoined(moved) => (moved, "joined"),
            EventData::PlayersLeft(moved) => (moved, "left"),
            _ => continue,
        };
        // names is None when we do not know them, or when more than 20 moved at once.
        let who = match &moved.names {
            Some(names) => names.join(", "),
            None => format!("{} players", moved.count),
        };
        let list = stream.players().get(&event.server.id);
        println!("{who} {did}. {}", show(event.server.display_name(), list));
    }
}
