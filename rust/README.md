# enum-gg

Live game server events and status for your own Discord bot, dashboard or program.
Enum checks your servers about every 30 seconds and tells your code when one goes
offline, comes back, changes map or gets a player.

Works with Steam games such as Rust, Counter-Strike 2, Garry's Mod, ARK and Valheim,
and with FiveM, RedM, Minecraft Java and Bedrock, Palworld, SCUM, Assetto Corsa and
more. The API is free.

For Tokio. Uses rustls with aws-lc-rs, so there is no OpenSSL to install. Needs Rust 1.88
or newer.

It is not on crates.io yet, so do not install it by name. This gets it from here:

```sh
cargo add enum-gg --git https://github.com/enum-gg/sdk --tag go/v0.7.0
cargo add tokio --features macros,rt-multi-thread
```

Create a project and a key at [enum.gg/console/developers](https://enum.gg/console/developers).

Put this in `src/main.rs` and run `ENUM_KEY=... cargo run`. In PowerShell, set the key
first with `$env:ENUM_KEY="..."`.

```rust,no_run
use enum_gg::{Client, EventData, OfflineReason, Update};

#[tokio::main]
async fn main() -> Result<(), enum_gg::Error> {
    let mut stream = Client::from_env()?.stream().cursor_file("cursor.txt").start();
    loop {
        match stream.next().await? {
            Update::Connected => println!("Connected. Waiting for something to change."),
            Update::Disconnected(why) => println!("Trying again: {why}"),
            Update::Event(event) => {
                let name = event.server.display_name();
                match &event.data {
                    // Its host stopped it, not an outage.
                    EventData::Offline(offline) if offline.reason == OfflineReason::Sleeping => {}
                    EventData::Offline(_) => println!("{name} went offline"),
                    EventData::MapChanged(map) => println!("{name} is now on {:?}", map.current),
                    _ => {}
                }
            }
            _ => {}
        }
    }
}
```

| `EventData` | When | What is in it |
|---|---|---|
| `Online` | It answers again | |
| `Offline` | No answer for at least 3 minutes, or its host stopped it | `reason`: `Unreachable` or `Sleeping` |
| `MapChanged` | The map changed | `previous`, `current` |
| `ModeChanged` | The game mode changed | `previous`, `current` |
| `VersionChanged` | The server was updated | `previous`, `current` |
| `Renamed` | The server changed its name | `previous`, `current` |
| `FirstPlayer` | Somebody joined after nobody had been on for 10 minutes | `players`, `empty_since` |
| `PlayersChanged` | The number of players changed | `previous_players`, `players` |
| `PlayersJoined` | Somebody joined | `names`, `count`, `players` |
| `PlayersLeft` | Somebody left | `names`, `count`, `players` |
| `ScoreboardChanged` | A score, ping or team changed | `rows`, `players` |

The last four are live only: they are not sent again after your program was away. The last
three come only when you name them in `.events()` or track them, as below.

## Show the current state without asking for it

With `track` the stream keeps `stream.servers()` up to date for you. It reads your
servers once when it connects, then changes them as events arrive. There is nothing to
poll. Every 10 minutes it reads them again, only to notice servers you added or
removed.

```rust,no_run
use enum_gg::{Client, Error, Track, Update};

async fn watch(client: Client) -> Result<(), Error> {
    let mut stream = client.stream().track(Track::Servers).start();
    loop {
        match stream.next().await? {
            Update::Connected => println!("Watching {} servers.", stream.servers().len()),
            Update::Event(event) => {
                if let Some(server) = stream.servers().get(&event.server.id) {
                    let on = server.players.map_or(0, |players| players.current);
                    println!("{} {} {:?} {on}", server.display_name(), server.status, server.map);
                }
            }
            _ => {}
        }
    }
}
```

The key must be allowed to receive events and read servers. If another task needs the
servers, such as one that answers a Discord command, send it a copy after each update,
for example over a `tokio::sync::watch` channel.

## Who is on

With `Track::Players` the stream also keeps `stream.players()`: the names of who is on
each server. They are read once and then changed by events.

```rust,no_run
use enum_gg::{Client, Error, EventData, ListState, Track, Update};

async fn names(client: Client) -> Result<(), Error> {
    let mut stream = client.stream().track(Track::Players).start();
    loop {
        let Update::Event(event) = stream.next().await? else {
            continue;
        };
        let EventData::PlayersJoined(joined) = &event.data else {
            continue;
        };
        println!("{} joined {}", joined.count, event.server.display_name());
        if let Some(list) = stream.players().get(&event.server.id)
            && list.state == ListState::Known
        {
            for player in &list.players {
                println!("- {}", player.name);
            }
        }
    }
}
```

`state` says why a list has no names: `Empty`, `CountOnly` (the game does not send them),
`Hidden`, `Offline` or `Unknown`. `names` in an event is `None` when it cannot
name everybody it counts, and `stream.players()` is right even then. Players with the same
name are one row, so there can be fewer rows than `count`. Players choose their names, so
escape them and turn mentions off before they go in a Discord message. For a single look,
use `client.get_players(id)`.

For scores, pings and teams, use `Track::Scoreboards`. `server.can(Capability::PlayerScore)`
says whether a server has scores, so you need no list of games. `None` means the game does
not say, and never 0.

## A player chart for Discord

`server.chart()` gives the address of a picture of the last 24 hours. Enum draws and
hosts it, and it needs no key.

```rust
use enum_gg::{ChartSize, Event, Server};

fn picture(server: &Server, event: &Event) -> String {
    server.chart().size(ChartSize::Large).color("57f287").version(&event.id).url()
}
```

Discord keeps a picture for as long as its address is the same. `version` changes the
address. Left out, it is the current minute.

## What the stream does for you

- **Reconnects** by itself, and notices a connection that died without a word.
- **Catches up.** With a cursor, events from the last 7 days that your program missed
  arrive first, in order, except the ones about players.
- **Loses nothing.** The cursor moves when you ask for the next update. If your program
  crashes while it handles one, that one event comes again, with the same `id`.
- **Tells you when it could not.** If you were away longer than 7 days,
  `Update::Resync` hands you every server as it is now.
- **Stops when it should.** `next()` fails only when trying again will not help, such as
  for a revoked key.

`next()` is cancel safe, so you can use it in `tokio::select!`. To stop, call
`stream.close().await`, which saves that you finished the last event. To keep the cursor
in a database, save `stream.cursor()` and pass it to `.after()`.

## Read and change servers

Adding and removing needs a key that can add and remove servers.

```rust,no_run
use enum_gg::{Client, Error, ErrorCode};

async fn add(client: Client) -> Result<(), Error> {
    for server in client.list_servers().await? {
        println!("{} {}", server.display_name(), server.status);
    }
    match client.add_server("your.server.address:27015", Some("EU 1")).await {
        Ok(server) => println!("{:?}", client.get_uptime(&server.id).await?.percent7d),
        Err(err) if *err.code() == ErrorCode::NoAnswer => println!("Is it running?"),
        Err(err) => return Err(err),
    }
    Ok(())
}
```

`ErrorCode` lists what can go wrong and what to do. The client already waits and tries a
few times where that helps.

## Webhooks

Check the signature on the raw body before you trust it. This is for axum, and
`verify_webhook` works with any framework.

```rust,no_run
use axum::{body::Bytes, http::{HeaderMap, StatusCode}};
use enum_gg::{EventData, Webhook, verify_webhook};

async fn receive(headers: HeaderMap, body: Bytes) -> StatusCode {
    let secret = std::env::var("ENUM_WEBHOOK_SECRET").unwrap_or_default();
    let header = |name: &str| headers.get(name)?.to_str().ok();
    let webhook = match verify_webhook(&secret, header, &body) {
        Ok(webhook) => webhook,
        Err(err) => {
            eprintln!("{err}");
            return StatusCode::BAD_REQUEST;
        }
    };
    // Answer first, then do the slow part.
    tokio::spawn(async move {
        if let Webhook::Event(event) = webhook
            && let EventData::Offline(_) = event.data
        {
            println!("{} went offline", event.server.display_name());
        }
    });
    StatusCode::NO_CONTENT
}
```

## More

Full guide: [enum.gg/docs/developers](https://enum.gg/docs/developers), also as
[Markdown](https://enum.gg/docs/developers.md) for coding assistants.

This crate is MIT licensed. The Enum API is free. In return, if other people see the
data, show "Powered by enum.gg" in one place they can find: the status message, the bot's
profile or the channel's topic. On a website, make it a link. The
[terms](https://enum.gg/terms) have the details.
