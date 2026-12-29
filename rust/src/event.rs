use chrono::{DateTime, Utc};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;

use crate::types::{Player, display_name};

words! {
    /// The kinds of events, to choose from with
    /// [`StreamBuilder::events`](crate::StreamBuilder::events).
    EventType {
        /// See [`EventData::Online`].
        Online = "server.online",
        /// See [`EventData::Offline`].
        Offline = "server.offline",
        /// See [`EventData::MapChanged`].
        MapChanged = "server.map_changed",
        /// See [`EventData::ModeChanged`].
        ModeChanged = "server.mode_changed",
        /// See [`EventData::VersionChanged`].
        VersionChanged = "server.version_changed",
        /// See [`EventData::Renamed`].
        Renamed = "server.renamed",
        /// See [`EventData::FirstPlayer`].
        FirstPlayer = "server.first_player",
        /// See [`EventData::PlayersChanged`].
        PlayersChanged = "server.players_changed",
        /// See [`EventData::PlayersJoined`].
        PlayersJoined = "server.players_joined",
        /// See [`EventData::PlayersLeft`].
        PlayersLeft = "server.players_left",
        /// See [`EventData::ScoreboardChanged`].
        ScoreboardChanged = "server.scoreboard_changed",
    }
}

words! {
    /// Why a server is offline.
    OfflineReason {
        /// It stopped answering.
        Unreachable = "unreachable",
        /// Its host stopped it, which most bots should not call an outage.
        Sleeping = "sleeping",
    }
}

/// One change of one server.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(from = "Wire")]
#[non_exhaustive]
pub struct Event {
    /// Unique, and the same if the event is ever sent twice.
    pub id: String,
    /// When it happened. For [`EventData::Offline`], the first failed check.
    pub occurred_at: DateTime<Utc>,
    /// When Enum was sure.
    pub recorded_at: DateTime<Utc>,
    /// Your project.
    pub project_id: String,
    /// Which server.
    pub server: EventServer,
    /// What happened.
    pub data: EventData,
}

impl Event {
    /// The kind of event.
    pub fn event_type(&self) -> EventType {
        match &self.data {
            EventData::Online => EventType::Online,
            EventData::Offline(_) => EventType::Offline,
            EventData::MapChanged(_) => EventType::MapChanged,
            EventData::ModeChanged(_) => EventType::ModeChanged,
            EventData::VersionChanged(_) => EventType::VersionChanged,
            EventData::Renamed(_) => EventType::Renamed,
            EventData::FirstPlayer(_) => EventType::FirstPlayer,
            EventData::PlayersChanged(_) => EventType::PlayersChanged,
            EventData::PlayersJoined(_) => EventType::PlayersJoined,
            EventData::PlayersLeft(_) => EventType::PlayersLeft,
            EventData::ScoreboardChanged(_) => EventType::ScoreboardChanged,
            EventData::Other(other) => other.event_type.as_str().into(),
        }
    }
}

/// Which server an event is about.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct EventServer {
    /// Its id.
    pub id: String,
    /// The name you gave it.
    pub label: Option<String>,
    /// The name it reports. Whoever runs it writes this, so escape it.
    pub name: Option<String>,
}

impl EventServer {
    /// Your name for it, or else its own, or else its id.
    pub fn display_name(&self) -> &str {
        display_name(&self.label, &self.name, &self.id)
    }
}

/// What happened. `PlayersChanged` and the three after it are live only: they are
/// not sent again after your program was away.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum EventData {
    /// It answers again.
    Online,
    /// No answer for at least 3 minutes, or its host stopped it.
    Offline(Offline),
    /// The map changed.
    MapChanged(Change),
    /// The game mode changed.
    ModeChanged(Change),
    /// The server was updated.
    VersionChanged(Change),
    /// The server changed its name.
    Renamed(Change),
    /// Somebody joined after nobody had been on for at least 10 minutes. Sent once
    /// each time. It never says who joined: `PlayersJoined` does.
    FirstPlayer(FirstPlayer),
    /// The number of players changed.
    PlayersChanged(PlayersChanged),
    /// Players joined. Sent only when you ask for it: by name, or with
    /// [`Track::Players`](crate::Track::Players).
    PlayersJoined(Moved),
    /// Players left. Sent only when you ask for it, like `PlayersJoined`.
    PlayersLeft(Moved),
    /// A score, ping or team changed, or somebody came or went. Sent only when
    /// you ask for it: by name, or with
    /// [`Track::Scoreboards`](crate::Track::Scoreboards).
    ScoreboardChanged(Scoreboard),
    /// Something this version of the crate does not know. Ignore it.
    Other(OtherEvent),
}

/// Why a server went offline.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Offline {
    /// Whether it failed or was stopped.
    pub reason: OfflineReason,
}

/// A text that changed. Whoever runs the server writes it, so escape it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Change {
    /// Before.
    pub previous: Option<String>,
    /// Now.
    pub current: Option<String>,
}

/// Somebody on a server that had been empty for a while.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct FirstPlayer {
    /// How many are on now.
    pub players: u32,
    /// When Enum first saw nobody on.
    pub empty_since: DateTime<Utc>,
}

/// A new number of players, as the game reports it. Some games count bots.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PlayersChanged {
    /// Before.
    pub previous_players: u32,
    /// Now.
    pub players: u32,
}

/// Players who joined or left between two checks.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Moved {
    /// Everybody `count` counts, or None: when somebody is not known by name, the
    /// names are hidden, or too many moved at once. Players choose their names,
    /// so escape them.
    pub names: Option<Vec<String>>,
    /// How many.
    pub count: u32,
    /// How many are on after it.
    pub players: u32,
}

/// Everybody who is on, not only who changed.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Scoreboard {
    /// None when the list is too long to send.
    pub rows: Option<Vec<Player>>,
    /// How many people are on.
    pub players: u32,
}

/// An event this version of the crate does not know.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OtherEvent {
    /// Its type, as it was sent.
    pub event_type: String,
    /// Its data, as it was sent.
    pub data: Value,
}

/// Past events, from [`Client::list_events`](crate::Client::list_events).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct EventPage {
    /// Oldest first.
    pub events: Vec<Event>,
    /// Pass this as `after` next time. Set even when there are no events.
    pub cursor: String,
    /// There are more already.
    pub has_more: bool,
}

/// An event as it is sent. What is in `data` depends on `type`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Wire {
    id: String,
    r#type: String,
    occurred_at: DateTime<Utc>,
    recorded_at: DateTime<Utc>,
    project_id: String,
    server: EventServer,
    #[serde(default)]
    data: Value,
}

impl From<Wire> for Event {
    fn from(wire: Wire) -> Self {
        Self {
            data: EventData::read(wire.r#type, wire.data),
            id: wire.id,
            occurred_at: wire.occurred_at,
            recorded_at: wire.recorded_at,
            project_id: wire.project_id,
            server: wire.server,
        }
    }
}

impl EventData {
    fn read(event_type: String, data: Value) -> Self {
        fn known<T: DeserializeOwned>(data: &Value, kind: fn(T) -> EventData) -> Option<EventData> {
            T::deserialize(data).ok().map(kind)
        }
        let read = match EventType::from(event_type.as_str()) {
            EventType::Online => Some(Self::Online),
            EventType::Offline => known(&data, Self::Offline),
            EventType::MapChanged => known(&data, Self::MapChanged),
            EventType::ModeChanged => known(&data, Self::ModeChanged),
            EventType::VersionChanged => known(&data, Self::VersionChanged),
            EventType::Renamed => known(&data, Self::Renamed),
            EventType::FirstPlayer => known(&data, Self::FirstPlayer),
            EventType::PlayersChanged => known(&data, Self::PlayersChanged),
            EventType::PlayersJoined => known(&data, Self::PlayersJoined),
            EventType::PlayersLeft => known(&data, Self::PlayersLeft),
            EventType::ScoreboardChanged => known(&data, Self::ScoreboardChanged),
            EventType::Other(_) => None,
        };
        // Better an event nobody handles than a stream that stops.
        read.unwrap_or(Self::Other(OtherEvent { event_type, data }))
    }
}
