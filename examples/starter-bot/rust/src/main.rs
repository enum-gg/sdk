//! A status board for your game servers: one message that keeps itself up to
//! date, and a line in the channel when a server goes down or comes back.
//!
//! It does not keep asking Enum how the servers are doing. It reads them when it
//! connects, and after that Enum says what changed.
//!
//! One bot covers all your servers. To split them over channels, see "More than
//! one channel" in README.md.
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    convert::Infallible,
    env, fs, io, process,
    sync::Arc,
    time::Duration,
};

use enum_gg::{
    Client, Event, EventData, EventStream, OfflineReason, Server, Status, Track, Update,
};
use serenity::{
    all::{
        Channel, ChannelId, ClientBuilder, CreateActionRow, CreateAllowedMentions, CreateButton,
        CreateEmbed, CreateEmbedAuthor, CreateEmbedFooter, CreateMessage, EditMessage,
        GatewayError, GatewayIntents, Http, HttpBuilder, MessageId, Timestamp,
    },
    http::StatusCode,
};
use tokio::{sync::watch, time::sleep};

type Failure = Box<dyn std::error::Error + Send + Sync>;

fn name_of(server: &Server) -> &str {
    let given = server.label.as_ref().or(server.name.as_ref());
    given.or(server.join.address.as_ref()).unwrap_or(&server.id)
}

/// Whether channels.json means this server.
fn is_server(wanted: &str, server: &Server) -> bool {
    let tidy = |name: &str| name.trim().to_lowercase();
    let mut given = server.label.iter().chain(&server.name);
    server.id == wanted || given.any(|name| tidy(name) == tidy(wanted))
}

/// Strangers write server names, so nothing in them may format text or make links.
fn plain(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if r"\*_~`|<>[]()#:".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn clip(text: &str, most: usize) -> String {
    text.chars().take(most).collect()
}

fn boxed(text: &str) -> String {
    format!("```{}```", clip(&text.replace('`', "'"), 60))
}

/// "DE" becomes its flag.
fn flag(country: &str) -> String {
    let letters = country.chars().map(|letter| 0x1f1a5 + letter as u32);
    letters.filter_map(char::from_u32).chain([' ']).collect()
}

fn look(server: &Server) -> (&str, &str, u32) {
    match server.status {
        Status::Online => ("🟢", "Online", 0x57f287),
        Status::Offline => ("🔴", "Offline", 0xff4d4d),
        Status::Sleeping => ("🌙", "Sleeping", 0x99aab5),
        _ => ("⚪", "Not checked yet", 0x99aab5),
    }
}

/// A web link that starts the game. Discord takes no steam:// links.
fn join_url(server: &Server) -> Option<&String> {
    let online = server.status == Status::Online;
    server.join.url.as_ref().filter(|_| online)
}

/// One server as a card. Change this to change how the bot looks.
fn card(server: &Server) -> CreateEmbed {
    let (mark, word, color) = look(server);
    let game = server.game.as_ref().and_then(|game| game.name.as_deref());
    let status = format!("{} {mark} {word}", game.unwrap_or_default());
    let flag = server.country.as_deref().map(flag).unwrap_or_default();
    // The last 24 hours. A new version makes Discord load a new picture.
    let ten_minutes = Timestamp::now().unix_timestamp() / 600;
    let chart = server.chart().color("57f287").title(false);
    let mut card = CreateEmbed::new()
        .color(color)
        .author(CreateEmbedAuthor::new(status.trim()))
        .title(flag + &clip(name_of(server), 120))
        .url(&server.url)
        .image(chart.version(&ten_minutes.to_string()).url());
    if let Some(url) = &server.image_url {
        card = card.thumbnail(url);
    }
    if let (Some(at), false) = (server.last_online_at, server.status == Status::Online) {
        card = card.description(format!("Last online <t:{}:R>", at.timestamp()));
    }
    let players = server
        .players
        .map(|on| format!("{} / {}", on.current, on.max));
    let locked = (server.password == Some(true)).then(|| boxed("yes"));
    let address = server.join.address.as_ref();
    let fields = [
        ("Map", server.map.as_deref().map(boxed)),
        ("Players", players.as_deref().map(boxed)),
        ("Mode", server.mode.as_deref().map(boxed)),
        ("Locked", locked),
        ("Address", address.map(|address| format!("`{address}`"))),
    ];
    let known = fields
        .into_iter()
        .filter_map(|(name, value)| Some((name, value?, true)));
    card.fields(known)
}

fn join_button(server: &Server, alone: bool) -> Option<CreateButton> {
    let label = match alone {
        true => "Join".into(),
        false => format!("Join {}", clip(name_of(server), 30)),
    };
    let button = CreateButton::new_link(join_url(server)?);
    Some(button.label(label).emoji('🚀'))
}

/// A server as one line, for a channel with too many of them for cards.
fn line(server: &Server) -> String {
    let count = match server.players {
        Some(on) => format!("{}/{}", on.current, on.max),
        None => server.status.to_string(),
    };
    let mut line = format!("{} **{}** {count}", look(server).0, plain(name_of(server)));
    if let Some(map) = &server.map {
        line += &format!(" on {}", plain(map));
    }
    if server.password == Some(true) {
        line += " 🔒";
    }
    line + &match join_url(server) {
        Some(url) => format!(" [Join]({url})"),
        None => format!(" [Details]({})", server.url),
    }
}

fn list(shown: &Shown) -> CreateEmbed {
    let mut lines: Vec<String> = shown.servers.iter().map(line).collect();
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
    let text = match (lines.is_empty(), shown.elsewhere) {
        (false, _) => lines.join("\n"),
        (true, true) => "No servers in this channel.".into(),
        (true, false) => "No servers yet. Add one at https://enum.gg/console/developers".into(),
    };
    CreateEmbed::new().title("Servers").description(text)
}

/// What the status message shows: cards with a button to join, or a list.
fn content(shown: &Shown) -> (Vec<CreateEmbed>, Vec<CreateActionRow>) {
    let servers = &shown.servers;
    let (mut embeds, mut buttons) = (Vec::new(), Vec::new());
    // Discord allows 10 cards in a message.
    if (1..=10).contains(&servers.len()) {
        let alone = servers.len() == 1;
        embeds.extend(servers.iter().map(card));
        buttons.extend(
            servers
                .iter()
                .filter_map(|server| join_button(server, alone)),
        );
    } else {
        embeds.push(list(shown));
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

/// What one channel shows.
#[derive(Clone, PartialEq)]
struct Shown {
    servers: Vec<Server>,
    elsewhere: bool, // other channels show servers
}

/// The status message in one channel.
struct Board {
    discord: Arc<Http>,
    channel: ChannelId,
    name: String,
    file: String, // which message it is, for after a restart
    message: Option<MessageId>,
}

impl Board {
    /// One edit at a time, with a pause after each: Discord limits how often a message
    /// may change. Everything that happens meanwhile becomes a single edit.
    async fn keep(mut self, mut changes: watch::Receiver<Option<Shown>>) {
        while changes.changed().await.is_ok() {
            let Some(shown) = changes.borrow_and_update().clone() else {
                continue;
            };
            if let Err(err) = self.update(&shown).await {
                println!("Board in #{} not updated, trying again: {err}", self.name);
                changes.mark_changed();
            }
            sleep(Duration::from_secs(10)).await;
        }
    }

    async fn update(&mut self, shown: &Shown) -> Result<(), Failure> {
        let (embeds, rows) = content(shown);
        if let Some(id) = self.message {
            let edit = EditMessage::new()
                .embeds(embeds.clone())
                .components(rows.clone());
            match self.channel.edit_message(&self.discord, id, edit).await {
                // Somebody deleted it, so post a new one.
                Err(err) if status_of(&err) == Some(StatusCode::NOT_FOUND) => self.message = None,
                edited => return Ok(edited.map(drop)?),
            }
        } else if shown.servers.is_empty() && shown.elsewhere {
            return Ok(()); // every server has a channel of its own, so this one needs no board
        }
        let new = CreateMessage::new().embeds(embeds).components(rows);
        let id = self.channel.send_message(&self.discord, new).await?.id;
        self.message = Some(id);
        Ok(fs::write(&self.file, id.to_string())?)
    }
}

/// The HTTP status, when that is what went wrong.
fn status_of(err: &serenity::Error) -> Option<StatusCode> {
    match err {
        serenity::Error::Http(err) => err.status_code(),
        _ => None,
    }
}

struct Bot {
    discord: Arc<Http>,
    home: ChannelId,                          // CHANNEL_ID
    groups: BTreeMap<ChannelId, Vec<String>>, // channels.json
    boards: BTreeMap<ChannelId, watch::Sender<Option<Shown>>>,
    place: String, // the names of the channels
}

impl Bot {
    /// Handles what Enum says, until trying again will not help. A dropped connection
    /// comes back on its own. A revoked key does not.
    async fn follow(&self, mut stream: EventStream) -> Result<Infallible, enum_gg::Error> {
        loop {
            match stream.next().await? {
                Update::Event(event) => {
                    self.refresh(stream.servers());
                    if let Some(server) = stream.servers().get(&event.server.id) {
                        self.alert(&event, server).await;
                    }
                }
                Update::Connected => {
                    println!(
                        "Watching {} servers in {}.",
                        stream.servers().len(),
                        self.place
                    );
                    self.check_names(stream.servers());
                    self.refresh(stream.servers());
                }
                // Every 10 minutes, to notice servers you added or removed.
                Update::ServersRead => self.refresh(stream.servers()),
                Update::Disconnected(why) => println!("Disconnected, trying again: {why}"),
                Update::Problem(err) => println!("{err}"),
                _ => {}
            }
        }
    }

    async fn alert(&self, event: &Event, server: &Server) {
        let name = plain(name_of(server));
        let text = match &event.data {
            // A free host putting an empty server to sleep is not an outage.
            EventData::Offline(offline) if offline.reason == OfflineReason::Sleeping => return,
            EventData::Offline(_) => format!("🔴 **{name}** went offline"),
            EventData::Online => format!("🟢 **{name}** is online"),
            _ => return,
        };
        // Discord shows this as "3 minutes ago". After a restart it can be days.
        let text = format!("{text} <t:{}:R>", event.occurred_at.timestamp());
        for channel in self.channels_of(server) {
            if let Err(err) = channel.say(&self.discord, &text).await {
                println!("Alert not posted: {err}");
            }
        }
    }

    /// Where a server shows. One that channels.json leaves out goes to CHANNEL_ID.
    fn channels_of(&self, server: &Server) -> Vec<ChannelId> {
        let shows = |names: &[String]| names.iter().any(|name| is_server(name, server));
        let groups = self.groups.iter().filter(|(_, names)| shows(names));
        let ids: Vec<ChannelId> = groups.map(|(id, _)| *id).collect();
        if ids.is_empty() { vec![self.home] } else { ids }
    }

    /// Hands every board its servers. Only one that shows something else now is edited.
    fn refresh(&self, servers: &HashMap<String, Server>) {
        for (channel, board) in &self.boards {
            let here = |server: &&Server| self.channels_of(server).contains(channel);
            let mut mine: Vec<Server> = servers.values().filter(here).cloned().collect();
            mine.sort_by_key(|server| server.added_at);
            let shown = Some(Shown {
                elsewhere: servers.len() > mine.len(),
                servers: mine,
            });
            board.send_if_modified(|held| {
                let modified = *held != shown;
                *held = shown;
                modified
            });
        }
    }

    fn check_names(&self, servers: &HashMap<String, Server>) {
        for name in self.groups.values().flatten() {
            if !servers.values().any(|server| is_server(name, server)) {
                println!("channels.json has \"{name}\", but no server has that name or id.");
            }
        }
    }
}

async fn run() -> Result<Infallible, Failure> {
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
        let missing = missing.join(", ");
        let help = "Copy .env.example to .env in this folder and fill it in.";
        return Err(format!("{missing} not set. {help}").into());
    }
    // channels.json: { "channel id": ["server name or id", ...] }
    let groups: BTreeMap<ChannelId, Vec<String>> = match fs::read("channels.json") {
        Err(err) if err.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
        read => read
            .map_err(Failure::from)
            .and_then(|text| Ok(serde_json::from_slice(&text)?))
            .map_err(|err| format!("channels.json is not right: {err}"))?,
    };
    let home = setting("CHANNEL_ID");
    let home: ChannelId = home
        .parse()
        .map_err(|_| format!("CHANNEL_ID is not a channel id: {home}"))?;
    fs::create_dir_all("data")?;

    // Nothing the bot posts can ping anybody.
    let discord = HttpBuilder::new(setting("DISCORD_TOKEN"))
        .default_allowed_mentions(CreateAllowedMentions::new())
        .build();
    if let Err(err) = discord.get_current_user().await {
        return Err(match status_of(&err) {
            Some(StatusCode::UNAUTHORIZED) => "Discord refused DISCORD_TOKEN. In the developer \
                portal choose Bot, then Reset Token, and put the new one in .env."
                .into(),
            _ => format!("Could not sign in to Discord: {err}").into(),
        });
    }
    let mut online = ClientBuilder::new_with_http(discord, GatewayIntents::empty()).await?;
    let discord = online.http.clone();

    let (mut boards, mut names) = (BTreeMap::new(), Vec::new());
    let channels: BTreeSet<ChannelId> = groups.keys().copied().chain([home]).collect();
    for channel in channels {
        let found = discord.get_channel(channel).await.ok();
        let Some(found) = found.and_then(Channel::guild) else {
            let help = "Is your bot in that Discord, and can it see the channel?";
            return Err(format!("Can't open channel {channel}. {help}").into());
        };
        names.push(format!("#{}", found.name));
        let file = format!("data/message-{channel}.txt");
        let saved = fs::read_to_string(&file).ok();
        let board = Board {
            discord: discord.clone(),
            channel,
            name: found.name,
            message: saved.and_then(|id| id.trim().parse().ok()),
            file,
        };
        let (changes, changed) = watch::channel(None);
        boards.insert(channel, changes);
        tokio::spawn(board.keep(changed));
    }

    // Track::Servers keeps stream.servers() up to date from the events. The file is the
    // last event we handled, so after a restart it carries on from there.
    let api = Client::from_env()?;
    let stream = api.stream().track(Track::Servers);
    let stream = stream.cursor_file("data/cursor.txt").start();
    let place = names.join(", ");
    let bot = Bot {
        discord,
        home,
        groups,
        boards,
        place,
    };

    // online.start() shows the bot as online. Neither ends unless something is wrong.
    // Stop then, and say why, rather than leave a message that no longer changes.
    let why = tokio::select! {
        ended = online.start() => match ended {
            Err(serenity::Error::Gateway(GatewayError::InvalidAuthentication)) => {
                "Discord ended the connection: DISCORD_TOKEN is no longer valid".into()
            }
            Err(err) => format!("Discord ended the connection: {err}").into(),
            Ok(()) => "Discord ended the connection".into(),
        },
        Err(err) = bot.follow(stream) => err.into(),
    };
    Err(why)
}

#[tokio::main]
async fn main() {
    let Err(why) = run().await;
    eprintln!("{why}");
    process::exit(1);
}
