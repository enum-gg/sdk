//! What Enum sends, and what the bot makes of it: a server, how it looks in
//! Discord, and how an event changes it.
use serde::Deserialize;
use serde_json::Value;
use serenity::all::{CreateButton, CreateEmbed, CreateEmbedAuthor, Timestamp};

/// Which server it is. An event says no more than this.
#[derive(Clone, Deserialize)]
pub struct Named {
    pub id: String,
    pub label: Option<String>,
    pub name: Option<String>,
}

#[derive(Clone, Deserialize)]
pub struct Players {
    pub current: u64,
    pub max: u64,
}

#[derive(Clone, Deserialize)]
pub struct Join {
    pub url: Option<String>,     // starts the game
    pub address: Option<String>, // what players type
}

#[derive(Clone, Deserialize)]
pub struct Game {
    pub name: Option<String>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Server {
    #[serde(flatten)]
    pub who: Named,
    pub url: String,
    pub join: Join,
    pub status: String,           // online, offline, sleeping or unknown
    pub players: Option<Players>, // None unless it is online
    pub password: Option<bool>,   // None when the game does not say
    pub map: Option<String>,
    pub mode: Option<String>,
    pub game: Option<Game>,
    pub country: Option<String>,   // two letters
    pub chart_url: String,         // the players of the last day, as a picture
    pub image_url: Option<String>, // the server's icon, or the cover of its game
    pub last_checked_at: Option<Timestamp>,
    pub last_online_at: Option<Timestamp>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page {
    pub servers: Vec<Server>,
    pub next_cursor: Option<String>,
}

/// What is in `data` depends on the type, so it stays JSON.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    pub id: String,
    pub r#type: String,
    pub occurred_at: Timestamp,
    pub recorded_at: Timestamp,
    pub server: Named,
    pub data: Value,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Incoming {
    Subscribed {
        cursor: String,
    },
    Event {
        event: Event,
    },
    ResyncRequired {
        cursor: String,
    },
    Error {
        message: String,
    },
    #[serde(other)]
    Unknown,
}

impl Named {
    pub fn name(&self) -> &str {
        let given = self.label.as_ref().or(self.name.as_ref());
        given.unwrap_or(&self.id)
    }

    /// Whether channels.json means this server.
    pub fn is(&self, wanted: &str) -> bool {
        let tidy = |name: &str| name.trim().to_lowercase();
        let mut given = self.label.iter().chain(&self.name);
        self.id == wanted || given.any(|name| tidy(name) == tidy(wanted))
    }
}

impl Server {
    /// Changes what we hold the way an event says.
    pub fn change(&mut self, event: &Event) {
        let text = || event.data["current"].as_str().map(String::from);
        match event.r#type.as_str() {
            "server.offline" => {
                let sleeping = event.data["reason"] == "sleeping";
                self.status = if sleeping { "sleeping" } else { "offline" }.into();
                self.players = None;
                self.last_online_at = Some(event.occurred_at);
            }
            "server.players_changed" => {
                if let (Some(p), Some(now)) = (&mut self.players, event.data["players"].as_u64()) {
                    p.current = now;
                }
            }
            "server.map_changed" => self.map = text(),
            "server.mode_changed" => self.mode = text(),
            "server.renamed" => self.who.name = text(),
            _ => {}
        }
        self.last_checked_at = Some(event.recorded_at);
    }

    fn look(&self) -> (&str, &str, u32) {
        match self.status.as_str() {
            "online" => ("🟢", "Online", 0x57f287),
            "offline" => ("🔴", "Offline", 0xff4d4d),
            "sleeping" => ("🌙", "Sleeping", 0x99aab5),
            _ => ("⚪", "Not checked yet", 0x99aab5),
        }
    }

    /// A web link that starts the game. Discord takes no steam:// links.
    fn join_url(&self) -> Option<&String> {
        self.join.url.as_ref().filter(|_| self.status == "online")
    }

    /// The server as a card. Change this to change how the bot looks.
    pub fn card(&self) -> CreateEmbed {
        let (mark, word, color) = self.look();
        let game = self.game.as_ref().and_then(|game| game.name.as_deref());
        let status = format!("{} {mark} {word}", game.unwrap_or_default());
        let title = format!("{}{}", self.flag(), clip(self.who.name(), 120));
        // The last 24 hours. A new v makes Discord load a new picture.
        let v = Timestamp::now().unix_timestamp() / 600;
        let chart = format!("{}?color=57f287&title=off&v={v}", self.chart_url);
        let mut card = CreateEmbed::new()
            .author(CreateEmbedAuthor::new(status.trim()))
            .title(title)
            .url(&self.url)
            .color(color)
            .image(chart);
        if let Some(url) = &self.image_url {
            card = card.thumbnail(url);
        }
        if let (Some(at), false) = (self.last_online_at, self.status == "online") {
            card = card.description(format!("Last online <t:{}:R>", at.unix_timestamp()));
        }
        if let Some(map) = &self.map {
            card = card.field("Map", boxed(map), true);
        }
        if let Some(p) = &self.players {
            card = card.field(
                "Players",
                boxed(&format!("{} / {}", p.current, p.max)),
                true,
            );
        }
        if let Some(mode) = &self.mode {
            card = card.field("Mode", boxed(mode), true);
        }
        if self.password == Some(true) {
            card = card.field("Locked", boxed("yes"), true);
        }
        if let Some(address) = &self.join.address {
            card = card.field("Address", format!("`{address}`"), true);
        }
        card
    }

    pub fn join_button(&self, alone: bool) -> Option<CreateButton> {
        let label = match alone {
            true => "Join".into(),
            false => format!("Join {}", clip(self.who.name(), 30)),
        };
        let button = CreateButton::new_link(self.join_url()?);
        Some(button.label(label).emoji('🚀'))
    }

    /// "DE" becomes its flag.
    fn flag(&self) -> String {
        let letters = self.country.iter().flat_map(|country| country.chars());
        let flag: String = letters
            .filter_map(|letter| char::from_u32(0x1f1a5 + letter as u32))
            .collect();
        if flag.is_empty() { flag } else { flag + " " }
    }

    /// The server in one line, for a channel with too many of them for cards.
    pub fn line(&self) -> String {
        let mark = self.look().0;
        let mut line = format!("{mark} **{}** ", plain(self.who.name()));
        match &self.players {
            Some(p) => line += &format!("{}/{}", p.current, p.max),
            None => line += &self.status,
        }
        if let Some(map) = &self.map {
            line += &format!(" on {}", plain(map));
        }
        if self.password == Some(true) {
            line += " 🔒";
        }
        line + &match self.join_url() {
            Some(url) => format!(" [Join]({url})"),
            None => format!(" [Details]({})", self.url),
        }
    }
}

fn clip(text: &str, most: usize) -> String {
    text.chars().take(most).collect()
}

fn boxed(text: &str) -> String {
    format!("```{}```", clip(&text.replace('`', "'"), 60))
}

/// Strangers write server names, so nothing in them may format text or make
/// links.
pub fn plain(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if r"\*_~`|<>[]()#:".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}
