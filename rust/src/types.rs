use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

words! {
    /// Whether a server is up.
    Status {
        /// It answers.
        Online = "online",
        /// Its host stopped it, as free Minecraft hosts do when nobody is on.
        Sleeping = "sleeping",
        /// It does not answer.
        Offline = "offline",
        /// Not checked yet.
        Unknown = "unknown",
    }
}

words! {
    /// Something a server can tell you.
    Capability {
        /// [`Server::players`].
        PlayerCount = "player_count",
        /// Everybody by name.
        PlayerList = "player_list",
        /// [`Player::score`].
        PlayerScore = "player_score",
        /// [`Player::ping_ms`].
        PlayerPing = "player_ping",
        /// [`Player::team`].
        PlayerTeam = "player_team",
        /// [`Player::bot`].
        PlayerBot = "player_bot",
        /// [`Server::map`].
        CurrentMap = "current_map",
        /// [`Server::mode`].
        GameMode = "game_mode",
        /// [`Server::version`].
        Version = "version",
        /// [`Server::password`].
        Password = "password",
    }
}

words! {
    /// Whether it is known who is on a server.
    ListState {
        /// [`PlayerList::players`] is everybody.
        Known = "known",
        /// Nobody is on.
        Empty = "empty",
        /// The game or the server sends no names, only a count.
        CountOnly = "count_only",
        /// Enum does not show the names of this server, only the count.
        Hidden = "hidden",
        /// The server is off or asleep.
        Offline = "offline",
        /// Not known right now.
        Unknown = "unknown",
    }
}

/// A server of your project, as it was at its last check.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Server {
    /// The same id as in the address of its page on Enum.
    pub id: String,
    /// The name you gave it.
    pub label: Option<String>,
    /// What Enum checks. Show players [`Join::address`] instead: many games
    /// use another port to join.
    pub address: String,
    /// When you added it.
    pub added_at: DateTime<Utc>,
    /// The name it reports. Whoever runs it writes this, so escape it.
    pub name: Option<String>,
    /// Its page on Enum.
    pub url: String,
    /// How players get on. A server that is off keeps this, so look at
    /// `status` too.
    pub join: Join,
    /// The game, when it is known.
    pub game: Option<Game>,
    /// How Enum asks it, such as `a2s` or `mc`.
    pub protocol: String,
    /// Whether it is up.
    pub status: Status,
    /// None unless it is online and publishes a count.
    pub players: Option<PlayerCount>,
    /// Whether players need a password. None when the game does not say.
    pub password: Option<bool>,
    /// The map. Escape it, like `name`.
    pub map: Option<String>,
    /// The game mode. Escape it, like `name`.
    pub mode: Option<String>,
    /// The version. Escape it, like `name`.
    pub version: Option<String>,
    /// Two letters, such as `DE`.
    pub country: Option<String>,
    /// The last check.
    pub last_checked_at: Option<DateTime<Utc>>,
    /// The last check that it answered.
    pub last_online_at: Option<DateTime<Utc>>,
    /// What it can tell you, so that you need no list of games. It stays while
    /// the server is off or empty.
    pub capabilities: Vec<Capability>,
    /// A picture of the last day's players, which needs no key. See
    /// [`chart`](Self::chart).
    pub chart_url: String,
    /// A picture for a card: the server's own icon where Enum has one, else the
    /// cover of its game.
    pub image_url: Option<String>,
}

impl Server {
    /// Your name for it, or else its own, or else its id.
    pub fn display_name(&self) -> &str {
        display_name(&self.label, &self.name, &self.id)
    }

    /// Whether it can tell you this.
    pub fn can(&self, capability: Capability) -> bool {
        self.capabilities.contains(&capability)
    }
}

pub(crate) fn display_name<'a>(
    label: &'a Option<String>,
    name: &'a Option<String>,
    id: &'a str,
) -> &'a str {
    label.as_deref().or(name.as_deref()).unwrap_or(id)
}

/// How players get on a server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Join {
    /// A web link for a Join button. It opens the server's page on Enum, which
    /// starts the game or shows the steps. Use it in Discord, whose buttons
    /// take only web links.
    pub url: Option<String>,
    /// Starts the game, such as `steam://`. For your own website: Discord
    /// refuses it.
    pub launch_url: Option<String>,
    /// What a player types in the game.
    pub address: Option<String>,
}

/// A game.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Game {
    /// Its name.
    pub name: Option<String>,
    /// Its name in web addresses on Enum.
    pub slug: Option<String>,
}

/// The players on a server, in the server's own numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PlayerCount {
    /// Players now. It can be more than `max`, and some games count bots.
    pub current: u32,
    /// Slots.
    pub max: u32,
}

/// Who is on a server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PlayerList {
    /// Whether that is known, and if not, why.
    pub state: ListState,
    /// People now, without bots where the game tells them apart. None when
    /// offline or unknown.
    pub count: Option<u32>,
    /// Slots.
    pub max: Option<u32>,
    /// Longest on first, then bots. Empty unless `state` is known.
    pub players: Vec<Player>,
    /// The check this comes from.
    pub as_of: Option<DateTime<Utc>>,
}

/// A player. None means that the game or the server does not say. It never
/// means 0.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Player {
    /// Players choose this, so escape it. Those with the same name are one row,
    /// which has no score, ping, team or bot.
    pub name: String,
    /// When they were first seen. None when they were on before Enum looked.
    pub joined_at: Option<DateTime<Utc>>,
    /// What the game puts on its scoreboard: kills in one, points in another.
    /// It can be negative.
    pub score: Option<i64>,
    /// Ping in milliseconds, as the server measures it.
    pub ping_ms: Option<u32>,
    /// The team, in the server's words. Escape it, like `name`.
    pub team: Option<String>,
    /// True for a bot, which `count` leaves out.
    pub bot: Option<bool>,
}

/// Uptime in percent. None until Enum has watched the server for all of that time.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Uptime {
    /// Over the last 24 hours.
    pub percent24h: Option<f64>,
    /// Over the last 7 days.
    pub percent7d: Option<f64>,
    /// Over the last 30 days.
    pub percent30d: Option<f64>,
}
