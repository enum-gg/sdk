use std::collections::HashMap;

use tokio::time::{Instant, sleep};

use crate::{
    Client, Error, Event, EventData, EventType, OfflineReason, PlayerList, Server, Status, Track,
    rosters::Rosters, stream::Timing,
};

/// Sent only to a stream that names them.
const BY_NAME: [EventType; 3] = [
    EventType::PlayersJoined,
    EventType::PlayersLeft,
    EventType::ScoreboardChanged,
];

/// A change to what the stream holds, sent along with the event it comes from so
/// that both are seen at once.
#[derive(Debug)]
pub(crate) enum Patch {
    All(HashMap<String, Server>, HashMap<String, PlayerList>),
    Server(String, Option<Box<Server>>),
    Players(String, Option<PlayerList>),
}

/// The servers as they are now: read once, then changed by events.
pub(crate) struct Tracker {
    client: Client,
    only: Option<Vec<String>>,
    timing: Timing,
    servers: HashMap<String, Server>,
    rosters: Option<Rosters>,
    problems: Vec<Error>,
    read_at: Option<Instant>,
}

impl Tracker {
    pub fn new(client: Client, track: Track, only: Option<Vec<String>>, timing: Timing) -> Self {
        let scores = track == Track::Scoreboards;
        let rosters =
            (track != Track::Servers).then(|| Rosters::new(client.clone(), scores, timing.clone()));
        Self {
            client,
            only,
            timing,
            servers: HashMap::new(),
            rosters,
            problems: Vec::new(),
            read_at: None,
        }
    }

    /// The types it needs, or none when those are the ones everybody gets.
    pub fn needs(track: Track) -> Vec<EventType> {
        let names = match track {
            Track::Servers => return Vec::new(),
            Track::Players => 2,
            Track::Scoreboards => 3,
        };
        BY_NAME.into_iter().take(names).collect()
    }

    /// No event says that a server was added or removed.
    pub fn is_due(&self) -> bool {
        let read_at = self.read_at;
        read_at.is_none_or(|read_at| read_at.elapsed() > self.timing.read_again)
    }

    pub async fn read_all(&mut self) -> Result<(), Error> {
        let mut servers = self.client.list_servers().await?;
        if let Some(only) = &self.only {
            servers.retain(|server| only.contains(&server.id));
        }
        self.read_at = Some(Instant::now());
        // The API can be a moment behind the events we have handled.
        let mut held = std::mem::take(&mut self.servers);
        for server in servers {
            let newest = match held.remove(&server.id) {
                // Your own name for it comes with no event.
                Some(held) if held.last_checked_at > server.last_checked_at => Server {
                    label: server.label,
                    ..held
                },
                _ => server,
            };
            self.servers.insert(newest.id.clone(), newest);
        }
        if let Some(rosters) = &mut self.rosters {
            rosters.read_all(&self.servers).await;
        }
        Ok(())
    }

    pub fn servers(&self) -> Vec<Server> {
        self.servers.values().cloned().collect()
    }

    pub fn everything(&self) -> Patch {
        let lists = self.rosters.as_ref().map(|rosters| rosters.lists.clone());
        Patch::All(self.servers.clone(), lists.unwrap_or_default())
    }

    /// Changes what we hold the way an event says.
    pub async fn apply(&mut self, event: &Event) -> Vec<Patch> {
        let old = self.is_old(event);
        if !old {
            self.apply_to_server(event).await;
        }
        let id = &event.server.id;
        let server = self.servers.get(id);
        let mut patches = vec![Patch::Server(id.clone(), server.cloned().map(Box::new))];
        if let Some(rosters) = &mut self.rosters {
            rosters.apply(event, server, old).await;
            let list = rosters.lists.get(id).cloned();
            patches.push(Patch::Players(id.clone(), list));
        }
        patches
    }

    /// What went wrong since the last time you asked.
    pub fn take_problems(&mut self) -> Vec<Error> {
        let mut problems = std::mem::take(&mut self.problems);
        if let Some(rosters) = &mut self.rosters {
            problems.append(&mut rosters.problems);
        }
        problems
    }

    /// Caught up on after a read that already had something newer. A server that
    /// is up now may have been down for a while in between.
    fn is_old(&self, event: &Event) -> bool {
        let server = self.servers.get(&event.server.id);
        let read = server.and_then(|server| server.last_checked_at);
        read.is_some_and(|read| event.recorded_at < read)
    }

    async fn apply_to_server(&mut self, event: &Event) {
        let id = &event.server.id;
        if let Some(server) = self.servers.get_mut(id) {
            let kind = event.event_type();
            if kind == EventType::FirstPlayer || BY_NAME.contains(&kind) {
                return; // a changed count has its own event
            }
            if change(server, event) {
                server.last_checked_at = Some(event.recorded_at);
                return;
            }
        }
        // Back online, or new to us: the event does not say the rest.
        match self.read_after(event).await {
            Ok(server) => {
                let held = self.servers.get(id);
                if held.is_none_or(|held| held.last_checked_at <= server.last_checked_at) {
                    self.servers.insert(id.clone(), server);
                }
            }
            Err(err) if err.status() == Some(404) => {
                self.servers.remove(id);
            }
            Err(err) => {
                self.problems.push(err);
                if let (EventData::Online, Some(server)) = (&event.data, self.servers.get_mut(id)) {
                    server.status = Status::Online;
                    server.last_checked_at = Some(event.recorded_at);
                }
            }
        }
    }

    /// The server of an event, no older than the event. An event is sent a moment
    /// before the state it describes is saved, so the first read can be too early.
    async fn read_after(&self, event: &Event) -> Result<Server, Error> {
        let mut wait = self.timing.too_early;
        loop {
            let mut server = self.client.get_server(&event.server.id).await?;
            let read = server.last_checked_at;
            if read.is_none_or(|read| read >= event.occurred_at) {
                return Ok(server);
            }
            if wait > self.timing.too_early * 4 {
                if event.data == EventData::Online {
                    server.status = Status::Online;
                    server.last_checked_at = Some(event.recorded_at);
                }
                return Ok(server);
            }
            sleep(wait).await;
            wait *= 2;
        }
    }
}

/// False when the event does not say enough, so the server must be read.
fn change(server: &mut Server, event: &Event) -> bool {
    match &event.data {
        EventData::Offline(offline) => {
            server.players = None;
            server.last_online_at = Some(event.occurred_at);
            server.status = match offline.reason {
                OfflineReason::Sleeping => Status::Sleeping,
                _ => Status::Offline,
            };
        }
        EventData::MapChanged(to) => server.map.clone_from(&to.current),
        EventData::ModeChanged(to) => server.mode.clone_from(&to.current),
        EventData::VersionChanged(to) => server.version.clone_from(&to.current),
        EventData::Renamed(to) => server.name.clone_from(&to.current),
        EventData::PlayersChanged(now) => match &mut server.players {
            Some(players) => players.current = now.players,
            None => return false,
        },
        _ => return false,
    }
    true
}
