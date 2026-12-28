use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use chrono::{DateTime, SubsecRound, Utc};
use futures_util::{StreamExt, stream};
use tokio::time::{Instant, sleep};

use crate::{
    Client, Error, Event, EventData, ListState, Moved, Player, PlayerList, Scoreboard, Server,
    Status, stream::Timing,
};

/// How many lists are read at once after connecting.
const TOGETHER: usize = 5;

/// Who is on each server: read once, then changed by events. An event that has
/// no names (more than 20 moved at once, or they were hidden) is the one time a
/// list is read again.
///
/// Nothing here fails. What went wrong is left in `problems`, and the list says
/// that it is not known.
pub(crate) struct Rosters {
    pub lists: HashMap<String, PlayerList>,
    pub problems: Vec<Error>,
    /// When each list we read was from. An event from before that is in it already.
    read_from: HashMap<String, DateTime<Utc>>,
    /// When a list that is too long to be sent was last read.
    long_read_at: HashMap<String, Instant>,
    client: Client,
    scores: bool,
    timing: Timing,
}

impl Rosters {
    pub fn new(client: Client, scores: bool, timing: Timing) -> Self {
        Self {
            lists: HashMap::new(),
            problems: Vec::new(),
            read_from: HashMap::new(),
            long_read_at: HashMap::new(),
            client,
            scores,
            timing,
        }
    }

    /// Every list, for the servers there are now. Only a server with somebody on
    /// it is asked about.
    pub async fn read_all(&mut self, servers: &HashMap<String, Server>) {
        let gone: HashSet<String> = self.lists.keys().cloned().collect();
        for id in gone.iter().filter(|id| !servers.contains_key(*id)) {
            self.forget(id);
        }
        let mut ask = Vec::new();
        for (id, server) in servers {
            let state = match &server.status {
                Status::Online => match server.players {
                    Some(players) if players.current == 0 => ListState::Empty,
                    _ => {
                        ask.push(id.clone());
                        continue;
                    }
                },
                Status::Offline | Status::Sleeping => ListState::Offline,
                _ => ListState::Unknown,
            };
            self.keep(id, blank(state, server));
        }
        let client = self.client.clone();
        let mut reads = stream::iter(ask)
            .map(|id| async {
                let list = client.get_players(&id).await;
                (id, list)
            })
            .buffer_unordered(TOGETHER);
        while let Some((id, list)) = reads.next().await {
            self.take(&id, list);
        }
    }

    /// `old`: the server was read after this event.
    pub async fn apply(&mut self, event: &Event, server: Option<&Server>, old: bool) {
        let (id, at) = (event.server.id.as_str(), event.occurred_at);
        let Some(server) = server else {
            return self.forget(id); // no longer in the project
        };
        match &event.data {
            EventData::Online | EventData::Offline(_) if old => return,
            EventData::Offline(_) => {
                let list = blank(ListState::Offline, server);
                self.lists.insert(id.to_owned(), list);
                return;
            }
            EventData::Online => return self.read_after(id, at).await,
            _ => {}
        }
        let Some(list) = self.lists.get_mut(id) else {
            return self.read_after(id, at).await;
        };
        match &event.data {
            EventData::PlayersChanged(now) if list.state == ListState::CountOnly => {
                list.count = Some(now.players);
            }
            EventData::PlayersChanged(_) if list.state == ListState::Unknown => {
                self.read(id).await;
            }
            EventData::PlayersJoined(moved) => self.moved(event, moved, true).await,
            EventData::PlayersLeft(moved) => self.moved(event, moved, false).await,
            EventData::ScoreboardChanged(board) if self.scores => self.scored(event, board).await,
            _ => {}
        }
    }

    async fn moved(&mut self, event: &Event, moved: &Moved, joined: bool) {
        let (id, at) = (event.server.id.as_str(), event.occurred_at);
        if self.has_from(id, at) {
            return;
        }
        let Some(list) = self.lists.get_mut(id) else {
            return;
        };
        let nameless = matches!(list.state, ListState::CountOnly | ListState::Hidden);
        let named = matches!(list.state, ListState::Known | ListState::Empty);
        match &moved.names {
            None if nameless => {}
            Some(names) if named => {
                for name in names {
                    let row = list.players.iter_mut().find(|p| p.name == *name);
                    match row {
                        // Players with the same name are one row, which says
                        // nothing else about them. So there can be fewer rows
                        // than players.
                        Some(row) if joined => forget_details(row),
                        Some(_) => list.players.retain(|p| p.name != *name),
                        None if joined => list.players.push(just_joined(name, at)),
                        None => {}
                    }
                }
                settle(list, moved.players);
            }
            _ => return self.read_after(id, at).await,
        }
        list.count = Some(moved.players);
        list.as_of = Some(at);
    }

    /// A scoreboard is the whole list. Without rows it was too long to send.
    async fn scored(&mut self, event: &Event, board: &Scoreboard) {
        let (id, at) = (event.server.id.as_str(), event.occurred_at);
        if self.has_from(id, at) {
            return;
        }
        if let Some(rows) = &board.rows {
            if let Some(list) = self.lists.get_mut(id) {
                list.players.clone_from(rows);
                settle(list, board.players);
                list.count = Some(board.players);
                list.as_of = Some(at);
                self.read_from.insert(id.to_owned(), at);
            }
            return;
        }
        let last = self.long_read_at.get(id);
        if last.is_some_and(|last| last.elapsed() < self.timing.long_list) {
            return;
        }
        self.long_read_at.insert(id.to_owned(), Instant::now());
        self.read(id).await;
    }

    /// The list of a server, no older than an event: the API can be a moment
    /// behind. When it stays behind, the list is not known, rather than wrong, and
    /// the next event reads it again.
    async fn read_after(&mut self, id: &str, occurred_at: DateTime<Utc>) {
        let mut wait = self.timing.too_early;
        loop {
            match self.client.get_players(id).await {
                Ok(list) if list.as_of.is_some_and(|at| at >= whole(occurred_at)) => {
                    return self.keep(id, list);
                }
                Ok(_) if wait <= self.timing.too_early * 4 => {}
                Ok(_) => break,
                Err(err) => {
                    self.problems.push(err);
                    break;
                }
            }
            sleep(wait).await;
            wait *= 2;
        }
        self.lists.insert(id.to_owned(), unknown());
    }

    async fn read(&mut self, id: &str) {
        let list = self.client.get_players(id).await;
        self.take(id, list);
    }

    fn take(&mut self, id: &str, list: Result<PlayerList, Error>) {
        match list {
            Ok(list) => self.keep(id, list),
            Err(err) => {
                self.lists.entry(id.to_owned()).or_insert_with(unknown);
                self.problems.push(err);
            }
        }
    }

    /// Keeps a list we read, unless events have taken ours further already.
    fn keep(&mut self, id: &str, mut list: PlayerList) {
        let held = self.lists.get(id).and_then(|held| held.as_of).map(whole);
        if list.as_of.is_some() && list.as_of < held {
            return;
        }
        // Joins and leaves keep the names right and say nothing about the rest, so
        // without scoreboards the rest would be old.
        if !self.scores {
            list.players.retain(|player| player.bot != Some(true));
            for player in &mut list.players {
                forget_details(player);
            }
        }
        match list.as_of {
            Some(at) => self.read_from.insert(id.to_owned(), at),
            None => self.read_from.remove(id),
        };
        self.lists.insert(id.to_owned(), list);
    }

    fn has_from(&self, id: &str, at: DateTime<Utc>) -> bool {
        self.read_from
            .get(id)
            .is_some_and(|from| whole(at) <= *from)
    }

    fn forget(&mut self, id: &str) {
        self.lists.remove(id);
        self.read_from.remove(id);
        self.long_read_at.remove(id);
    }
}

/// Least time between two reads of a list that is too long to be sent.
pub(crate) const LONG_LIST: Duration = Duration::from_secs(60);

/// A list says when it is from in whole seconds, and an event more exactly.
fn whole(at: DateTime<Utc>) -> DateTime<Utc> {
    at.trunc_subsecs(0)
}

fn settle(list: &mut PlayerList, count: u32) {
    if count == 0 {
        list.state = ListState::Empty;
        list.players.clear();
    } else {
        list.state = ListState::Known;
    }
}

fn forget_details(player: &mut Player) {
    (player.score, player.ping_ms) = (None, None);
    (player.team, player.bot) = (None, None);
}

fn just_joined(name: &str, at: DateTime<Utc>) -> Player {
    Player {
        name: name.to_owned(),
        joined_at: Some(at),
        score: None,
        ping_ms: None,
        team: None,
        bot: None,
    }
}

fn blank(state: ListState, server: &Server) -> PlayerList {
    PlayerList {
        count: (state == ListState::Empty).then_some(0),
        state,
        max: server.players.map(|players| players.max),
        players: Vec::new(),
        as_of: server.last_checked_at,
    }
}

fn unknown() -> PlayerList {
    PlayerList {
        state: ListState::Unknown,
        count: None,
        max: None,
        players: Vec::new(),
        as_of: None,
    }
}
