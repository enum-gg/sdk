//! A live scoreboard, for every server that sends scores. The server says whether
//! it does, so there is no list of games here.
use std::cmp::Reverse;

use enum_gg::{Capability, Client, Error, EventData, Player, PlayerList, Server, Track, Update};

// A score is what the game calls it: kills in one, points in another. None means it
// did not say, which is not 0.
fn row(player: &Player) -> String {
    match player.score {
        Some(score) => format!("{} {score}", player.name),
        None => player.name.clone(),
    }
}

// The five best, without bots. Players choose their names: before you put one in a
// Discord message, escape it and turn mentions off.
fn show(server: &Server, list: Option<&PlayerList>) {
    let everybody = list.map(|list| &list.players[..]).unwrap_or_default();
    let mut people: Vec<_> = everybody.iter().filter(|p| p.bot != Some(true)).collect();
    people.sort_by_key(|player| Reverse(player.score));
    let best: Vec<_> = people.into_iter().take(5).map(row).collect();
    println!("{}: {}", server.display_name(), best.join(", "));
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let client = Client::from_env()?; // reads ENUM_KEY

    // With scoreboards, stream.players() always holds the names and scores of now. It
    // is a message per server about every 30 seconds, so only ask for it to draw scores.
    let mut stream = client.stream().track(Track::Scoreboards).start();

    loop {
        match stream.next().await? {
            Update::Connected => {
                let mut servers: Vec<_> = stream.servers().values().collect();
                servers.sort_by_key(|server| server.added_at);
                for server in servers {
                    // What this server can give, also while it is off or empty.
                    if server.can(Capability::PlayerScore) {
                        show(server, stream.players().get(&server.id));
                    } else {
                        println!("{}: sends no scores", server.display_name());
                    }
                }
            }
            Update::Event(event) => {
                // Sent after a check that found a score, a ping or a team changed. Here a
                // bot edits its message.
                if let EventData::ScoreboardChanged(_) = event.data
                    && let Some(server) = stream.servers().get(&event.server.id)
                    && server.can(Capability::PlayerScore)
                {
                    show(server, stream.players().get(&server.id));
                }
            }
            _ => {}
        }
    }
}
