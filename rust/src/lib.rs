#![doc = include_str!("../README.md")]
#![cfg_attr(
    test,
    allow(
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic,
        clippy::unwrap_used
    )
)]

#[macro_use]
mod words;

mod chart;
mod client;
mod cursor;
mod error;
mod event;
mod rosters;
mod session;
mod stream;
mod track;
mod types;
mod webhook;

#[cfg(test)]
mod tests;

pub use chart::{Chart, ChartSize};
pub use client::Client;
pub use error::{Error, ErrorCode};
pub use event::{
    Change, Event, EventData, EventPage, EventServer, EventType, FirstPlayer, Moved, Offline,
    OfflineReason, OtherEvent, PlayersChanged, Scoreboard,
};
pub use stream::{EventStream, StreamBuilder, Track, Update};
pub use types::{
    Capability, Game, Join, ListState, Player, PlayerCount, PlayerList, Server, Status, Uptime,
};
pub use webhook::{Webhook, WebhookError, WebhookTest, verify_webhook};
