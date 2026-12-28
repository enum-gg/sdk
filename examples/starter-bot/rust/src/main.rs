//! A status board for your game servers: one message that keeps itself up to
//! date, and a line in the channel when a server goes down or comes back.
//!
//! It does not keep asking Enum how the servers are doing. It reads them when it
//! connects, and after that Enum says what changed.
//!
//! One bot covers all your servers. To split them over channels, see "More than
//! one channel" in README.md.
use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    env,
    error::Error,
    fs, io,
    path::{Path, PathBuf},
    process,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt, future::join_all};
use reqwest::StatusCode;
use serde::de::DeserializeOwned;
use serde_json::json;
use serenity::all::{
    Channel, ChannelId, ClientBuilder, CreateActionRow, CreateAllowedMentions, CreateEmbed,
    CreateEmbedFooter, CreateMessage, EditMessage, GatewayError, GatewayIntents, Http, HttpBuilder,
    MessageId, Timestamp,
};
use tokio::{
    sync::Notify,
    time::{Instant, sleep, timeout},
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{self, Message, client::IntoClientRequest},
};

mod server;
use server::{Event, Incoming, Named, Page, Server, plain};

const CURSOR_FILE: &str = "data/cursor.txt"; // the last event we handled

enum Stopped {
    /// Trying again will not help.
    Refused(String),
    /// Try again, after at least this long.
    Dropped(String, Duration),
}

impl<E: Error> From<E> for Stopped {
    fn from(err: E) -> Self {
        dropped(err.to_string())
    }
}

fn dropped(why: String) -> Stopped {
    Stopped::Dropped(why, Duration::ZERO)
}

/// The status message in one channel.
struct Board {
    channel: ChannelId,
    name: String,
    file: PathBuf, // which message it is, for after a restart
    changed: Notify,
}

struct Bot {
    api: String,
    key: String,
    http: reqwest::Client,
    discord: Arc<Http>,
    home: ChannelId,                          // CHANNEL_ID
    groups: BTreeMap<ChannelId, Vec<String>>, // channels.json
    boards: BTreeMap<ChannelId, Board>,       // one for each channel above
    servers: Mutex<Vec<Server>>,              // every server as it is now
}

impl Bot {
    /// Asks Enum for something. None means that it does not exist.
    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<Option<T>, Stopped> {
        let request = self.http.get(format!("{}{path}", self.api));
        let answer = request.bearer_auth(&self.key).send().await?;
        match answer.status() {
            StatusCode::NOT_FOUND => Ok(None),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Err(Stopped::Refused(
                "The key must be allowed to read servers".into(),
            )),
            status if status.is_success() => Ok(Some(answer.json().await?)),
            status => Err(dropped(format!("Enum answered {status}"))),
        }
    }

    async fn read_all(&self) -> Result<(), Stopped> {
        let mut found = Vec::new();
        let mut path = "/v1/servers".to_string();
        while let Some(page) = self.get::<Page>(&path).await? {
            found.extend(page.servers);
            let Some(cursor) = page.next_cursor else {
                break;
            };
            path = format!("/v1/servers?cursor={cursor}");
        }
        for name in self.groups.values().flatten().collect::<BTreeSet<_>>() {
            if !found.iter().any(|server| server.who.is(name)) {
                println!(
                    "channels.json has \"{name}\", but no server in your project has that \
                     name or id."
                );
            }
        }

        let mut servers = self.servers.lock().unwrap();
        for server in &mut found {
            // An event can overtake the answer. Keep whichever is newer.
            let held = servers.iter().find(|held| held.who.id == server.who.id);
            if let Some(held) = held.filter(|held| held.last_checked_at > server.last_checked_at) {
                *server = held.clone();
            }
        }
        *servers = found;
        for board in self.boards.values() {
            board.changed.notify_one();
        }
        Ok(())
    }

    /// No event says that you added or removed a server, so look now and then.
    async fn read_again(&self) {
        loop {
            sleep(Duration::from_secs(10 * 60)).await;
            if let Err(Stopped::Refused(why) | Stopped::Dropped(why, _)) = self.read_all().await {
                println!("Could not read the servers: {why}");
            }
        }
    }

    async fn apply(&self, event: &Event) -> Result<(), Stopped> {
        if !self.change_held(event) {
            self.read_one(event).await?;
        }
        for id in self.channels_of(&event.server) {
            self.boards[&id].changed.notify_one();
        }
        Ok(())
    }

    /// False when the event does not say enough, so the server must be read.
    fn change_held(&self, event: &Event) -> bool {
        let mut servers = self.servers.lock().unwrap();
        let Some(server) = servers.iter_mut().find(|s| s.who.id == event.server.id) else {
            return false;
        };
        if server.last_checked_at > Some(event.recorded_at) {
            return true; // we already read something newer
        }
        if event.r#type == "server.online" {
            return false;
        }
        server.change(event);
        true
    }

    async fn read_one(&self, event: &Event) -> Result<(), Stopped> {
        let id = &event.server.id;
        let mut server: Option<Server> = None;
        // The event can come a moment before the new state is saved, so look again if
        // the answer is too old.
        for wait in [0, 1, 1] {
            sleep(Duration::from_secs(wait)).await;
            server = self.get(&format!("/v1/servers/{id}")).await?;
            let read = server.as_ref().and_then(|server| server.last_checked_at);
            if read.is_none_or(|read| read >= event.occurred_at) {
                break;
            }
        }
        let mut servers = self.servers.lock().unwrap();
        let held = servers.iter().position(|server| server.who.id == *id);
        match (held, server) {
            (Some(i), Some(server)) => servers[i] = server,
            (None, Some(server)) => servers.push(server),
            (Some(i), None) => drop(servers.remove(i)), // you removed it
            (None, None) => {}
        }
        Ok(())
    }

    async fn listen(&self) -> Result<Infallible, Stopped> {
        let url = format!("{}/v1/stream", self.api.replacen("http", "ws", 1));
        let mut request = url.into_client_request()?;
        let bearer = format!("Bearer {}", self.key).parse()?;
        request.headers_mut().insert("Authorization", bearer);
        let (mut socket, _) = connect_async(request).await.map_err(|err| match err {
            tungstenite::Error::Http(res) => match res.status().as_u16() {
                401 | 403 => {
                    Stopped::Refused("Check ENUM_KEY, and that the key can receive events".into())
                }
                429 => Stopped::Dropped("Enum answered 429".into(), Duration::from_secs(60)),
                status => dropped(format!("Enum answered {status}")),
            },
            err => err.into(),
        })?;
        let after = fs::read_to_string(CURSOR_FILE).ok();
        let subscribe = json!({ "type": "subscribe", "after": after });
        socket.send(Message::text(subscribe.to_string())).await?;

        // Enum pings every 30 seconds, so a minute of silence means it is gone.
        while let Some(message) = timeout(Duration::from_secs(60), socket.next()).await? {
            let text = match message? {
                Message::Text(text) => text,
                Message::Close(Some(frame)) => {
                    return Err(match u16::from(frame.code) {
                        4001 => Stopped::Refused("The key was revoked or has expired".into()),
                        1013 => Stopped::Dropped("Enum is busy".into(), Duration::from_secs(10)),
                        _ => dropped(frame.reason.to_string()),
                    });
                }
                _ => continue,
            };
            match serde_json::from_str(&text)? {
                Incoming::Subscribed { cursor } | Incoming::ResyncRequired { cursor } => {
                    self.read_all().await?;
                    let names = self.boards.values().map(|board| format!("#{}", board.name));
                    let names = names.collect::<Vec<_>>().join(", ");
                    let count = self.servers.lock().unwrap().len();
                    println!("Watching {count} servers in {names}.");
                    save(CURSOR_FILE.as_ref(), &cursor)?;
                }
                Incoming::Event { event } => {
                    self.apply(&event).await?;
                    self.alert(&event).await;
                    save(CURSOR_FILE.as_ref(), &event.id)?;
                }
                Incoming::Error { message } => return Err(Stopped::Refused(message)),
                Incoming::Unknown => {}
            }
        }
        Err(dropped("the connection closed".into()))
    }

    /// Listens until trying again will not help, and returns why.
    async fn stay_connected(&self) -> String {
        let mut wait = Duration::from_secs(1);
        loop {
            let started = Instant::now();
            let Err(stopped) = self.listen().await;
            let (why, least) = match stopped {
                Stopped::Refused(why) => return why,
                Stopped::Dropped(why, least) => (why, least),
            };
            println!("Disconnected, trying again: {why}");
            if started.elapsed() > Duration::from_secs(60) {
                wait = Duration::from_secs(1);
            }
            // Spread out, so everybody does not come back at once.
            sleep(least.max(wait / 2) + (wait / 2).mul_f32(rand::random())).await;
            wait = (wait * 2).min(Duration::from_secs(30));
        }
    }

    /// Where a server shows. One that channels.json leaves out goes to CHANNEL_ID.
    fn channels_of(&self, who: &Named) -> Vec<ChannelId> {
        let shows = |names: &Vec<String>| names.iter().any(|name| who.is(name));
        let groups = self.groups.iter().filter(|(_, names)| shows(names));
        let ids: Vec<ChannelId> = groups.map(|(id, _)| *id).collect();
        if ids.is_empty() { vec![self.home] } else { ids }
    }

    async fn alert(&self, event: &Event) {
        let name = plain(event.server.name());
        let text = match event.r#type.as_str() {
            // A free host putting an empty server to sleep is not an outage.
            "server.offline" if event.data["reason"] != "sleeping" => {
                format!("🔴 **{name}** went offline")
            }
            "server.online" => format!("🟢 **{name}** is online"),
            _ => return,
        };
        // Discord shows this as "3 minutes ago". After a restart it can be days.
        let text = format!("{text} <t:{}:R>", event.occurred_at.unix_timestamp());
        for channel in self.channels_of(&event.server) {
            if let Err(err) = channel.say(&self.discord, &text).await {
                println!("Alert not posted: {err}");
            }
        }
    }

    /// What the message shows: cards with buttons to join, or a list.
    fn content(&self, channel: ChannelId) -> (Vec<CreateEmbed>, Vec<CreateActionRow>) {
        let servers = self.servers.lock().unwrap();
        let mine = servers
            .iter()
            .filter(|server| self.channels_of(&server.who).contains(&channel));
        let mine: Vec<&Server> = mine.collect();
        let mut embeds = Vec::new();
        let mut buttons = Vec::new();
        // Discord allows 10 cards in a message.
        if (1..=10).contains(&mine.len()) {
            let alone = mine.len() == 1;
            embeds.extend(mine.iter().map(|server| server.card()));
            buttons.extend(mine.iter().filter_map(|server| server.join_button(alone)));
        } else {
            embeds.push(list(&mine, servers.is_empty()));
        }
        if let Some(last) = embeds.pop() {
            // The API is free and asks for this credit.
            let credit = CreateEmbedFooter::new("Powered by enum.gg");
            embeds.push(last.footer(credit).timestamp(Timestamp::now()));
        }
        let rows = buttons.chunks(5); // which is what Discord allows
        let rows = rows.map(|row| CreateActionRow::Buttons(row.to_vec()));
        (embeds, rows.collect())
    }

    /// Edits the message when something changed, at most every 10 seconds.
    async fn keep_board(&self, board: &Board) {
        let saved = fs::read_to_string(&board.file).ok();
        let mut message: Option<MessageId> = saved.and_then(|id| id.trim().parse().ok());
        loop {
            board.changed.notified().await;
            if message.is_none() && self.has_no_use(board) {
                continue;
            }
            if let Err(err) = self.show(board, &mut message).await {
                println!("Board in #{} not updated, trying again: {err}", board.name);
                board.changed.notify_one();
            }
            // Discord limits how often a message may change. What happens meanwhile
            // becomes one edit.
            sleep(Duration::from_secs(10)).await;
        }
    }

    /// Whether every server has a channel of its own, so CHANNEL_ID needs no board.
    fn has_no_use(&self, board: &Board) -> bool {
        let servers = self.servers.lock().unwrap();
        let mut channels = servers
            .iter()
            .flat_map(|server| self.channels_of(&server.who));
        !servers.is_empty() && !channels.any(|id| id == board.channel)
    }

    async fn show(
        &self,
        board: &Board,
        message: &mut Option<MessageId>,
    ) -> Result<(), Box<dyn Error>> {
        let (embeds, rows) = self.content(board.channel);
        if let Some(id) = *message {
            let edit = EditMessage::new()
                .embeds(embeds.clone())
                .components(rows.clone());
            match board.channel.edit_message(&self.discord, id, edit).await {
                // Somebody deleted it, so post a new one.
                Err(err) if status_of(&err) == Some(StatusCode::NOT_FOUND) => *message = None,
                Err(err) => return Err(err.into()),
                Ok(_) => return Ok(()),
            }
        }
        let new = CreateMessage::new().embeds(embeds).components(rows);
        let id = board.channel.send_message(&self.discord, new).await?.id;
        *message = Some(id);
        save(&board.file, &id.to_string())?;
        Ok(())
    }
}

fn list(mine: &[&Server], none_at_all: bool) -> CreateEmbed {
    let mut lines: Vec<String> = mine.iter().map(|server| server.line()).collect();
    if lines.is_empty() {
        lines.push(if none_at_all {
            "No servers yet. Add one at https://enum.gg/console/developers".into()
        } else {
            "No servers in this channel.".into()
        });
    }
    // Discord allows 4096 characters, and counts an emoji as two.
    let mut used = 0;
    let fits = lines.iter().take_while(|line| {
        used += line.encode_utf16().count() + 1;
        used <= 4000
    });
    let fits = fits.count();
    if fits < lines.len() {
        let more = format!("and {} more", lines.len() - fits);
        lines.truncate(fits);
        lines.push(more);
    }
    CreateEmbed::new()
        .title("Servers")
        .description(lines.join("\n"))
}

/// The HTTP status, when that is what went wrong.
fn status_of(err: &serenity::Error) -> Option<StatusCode> {
    match err {
        serenity::Error::Http(err) => err.status_code(),
        _ => None,
    }
}

/// Replaces the file in one step, so a crash never leaves half of it.
fn save(file: &Path, text: &str) -> io::Result<()> {
    let new = file.with_extension("new");
    fs::write(&new, text)?;
    fs::rename(new, file)
}

async fn run() -> Result<Infallible, Box<dyn Error>> {
    // Settings from .env. A host can also set them another way.
    match dotenvy::from_path(".env") {
        // The error itself has the line in it, which can be the key.
        Err(err) if !err.not_found() => {
            return Err(".env is not right: write NAME=value on each line".into());
        }
        _ => {}
    }
    let setting = |name: &str| env::var(name).unwrap_or_default();
    let mut missing = vec!["ENUM_KEY", "DISCORD_TOKEN", "CHANNEL_ID"];
    missing.retain(|name| setting(name).is_empty());
    if !missing.is_empty() {
        let names = missing.join(", ");
        return Err(format!(
            "{names} not set. Copy .env.example to .env in this folder and fill it in."
        )
        .into());
    }
    let groups: BTreeMap<ChannelId, Vec<String>> = match fs::read("channels.json") {
        Ok(text) => serde_json::from_slice(&text)
            .map_err(|err| format!("channels.json is not right: {err}"))?,
        Err(err) if err.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
        Err(err) => return Err(format!("channels.json is not right: {err}").into()),
    };
    fs::create_dir_all("data")?;

    // Nothing the bot posts can ping anybody.
    let nobody = CreateAllowedMentions::new();
    let discord = HttpBuilder::new(setting("DISCORD_TOKEN"))
        .default_allowed_mentions(nobody)
        .build();
    discord
        .get_current_user()
        .await
        .map_err(|err| match status_of(&err) {
            Some(StatusCode::UNAUTHORIZED) => {
                "Discord refused DISCORD_TOKEN. In the developer portal choose Bot, then Reset \
             Token, and put the new one in .env."
                    .into()
            }
            _ => format!("Could not sign in to Discord: {err}"),
        })?;

    let home = setting("CHANNEL_ID");
    let home = home
        .parse()
        .map_err(|_| format!("CHANNEL_ID is not a channel id: {home}"))?;
    let mut boards = BTreeMap::new();
    for channel in groups.keys().copied().chain([home]) {
        let Some(found) = discord
            .get_channel(channel)
            .await
            .ok()
            .and_then(Channel::guild)
        else {
            return Err(format!(
                "Can't open channel {channel}. Is your bot in that Discord, and can it see \
                 the channel?"
            )
            .into());
        };
        let board = Board {
            channel,
            name: found.name,
            file: format!("data/message-{channel}.txt").into(),
            changed: Notify::new(),
        };
        boards.insert(channel, board);
    }

    let mut online = ClientBuilder::new_with_http(discord, GatewayIntents::empty()).await?;
    let bot = Bot {
        api: env::var("ENUM_URL").unwrap_or("https://api.enum.gg".into()),
        key: setting("ENUM_KEY"),
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?,
        discord: online.http.clone(),
        home,
        groups,
        boards,
        servers: Mutex::default(),
    };

    // online.start() shows the bot as online. None of these ends unless something is
    // wrong. Stop then, and say why, rather than leave a message that no longer
    // changes.
    let boards = join_all(bot.boards.values().map(|board| bot.keep_board(board)));
    let why = tokio::select! {
        ended = online.start() => match ended {
            Err(serenity::Error::Gateway(GatewayError::InvalidAuthentication)) => {
                "Discord ended the connection: DISCORD_TOKEN is no longer valid".into()
            }
            Err(err) => format!("Discord ended the connection: {err}"),
            Ok(()) => "Discord ended the connection".into(),
        },
        why = bot.stay_connected() => why,
        _ = boards => "The boards stopped".into(),
        () = bot.read_again() => "Reading the servers stopped".into(),
    };
    Err(why.into())
}

#[tokio::main]
async fn main() {
    let Err(why) = run().await;
    eprintln!("{why}");
    process::exit(1);
}
