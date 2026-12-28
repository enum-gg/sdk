//! What Enum sends, and what the bot makes of it: a server, its line on the
//! board, and how an event changes it.
use serde::Deserialize;
use serde_json::Value;
use serenity::all::Timestamp;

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
    pub url: Option<String>,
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
    pub last_checked_at: Option<Timestamp>,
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
            }
            "server.players_changed" => {
                if let (Some(p), Some(now)) = (&mut self.players, event.data["players"].as_u64()) {
                    p.current = now;
                }
            }
            "server.map_changed" => self.map = text(),
            "server.renamed" => self.who.name = text(),
            _ => {}
        }
        self.last_checked_at = Some(event.recorded_at);
    }

    /// Its line on the board.
    pub fn line(&self) -> String {
        let mark = match self.status.as_str() {
            "online" => "🟢",
            "offline" => "🔴",
            "sleeping" => "🌙",
            _ => "⚪",
        };
        let name = plain(&self.who.name().replace(['[', ']'], "")); // they would end the link
        let mut line = format!("{mark} [{name}]({}) ", self.url);
        match &self.players {
            Some(p) => line += &format!("{}/{}", p.current, p.max),
            None => line += &self.status,
        }
        if let Some(map) = &self.map {
            line += &format!(", {}", plain(map));
        }
        if self.password == Some(true) {
            line += " 🔒";
        }
        // This is a web link that starts the game. Discord takes no steam:// links.
        if let (Some(url), "online") = (&self.join.url, self.status.as_str()) {
            line += &format!(" [Join]({url})");
        }
        line
    }
}

/// Strangers write server names, so nothing in them may format text or link.
pub fn plain(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if r"\*_~`|<>[]()#".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}
