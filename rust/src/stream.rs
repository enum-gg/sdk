use std::{
    collections::{HashMap, VecDeque},
    io,
    path::Path,
    time::Duration,
};

use tokio::{
    runtime::Handle,
    sync::mpsc,
    task::{AbortHandle, JoinHandle},
};

use crate::{
    Client, Error, ErrorCode, Event, EventType, PlayerList, Server,
    cursor::CursorFile,
    rosters::LONG_LIST,
    session::{Delivery, Session},
    track::{Patch, Tracker},
};

/// What a stream keeps up to date for you. Each includes the ones before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Track {
    /// [`EventStream::servers`].
    Servers,
    /// Also [`EventStream::players`]: who is on each server, by name.
    Players,
    /// Also each player's score, ping, team and whether it is a bot, as far as
    /// the game says. Without this those are None. It is a message for each
    /// server and check, so leave it out if you only show names.
    Scoreboards,
}

/// What happened, from [`EventStream::next`].
#[derive(Debug, Clone)]
#[non_exhaustive]
#[allow(clippy::large_enum_variant)] // nearly always the large one
pub enum Update {
    /// Something changed on a server. What you [`track`](StreamBuilder::track)
    /// has this change in it already.
    Event(Event),
    /// Connected, or connected again. What you track was just read. Events that
    /// you missed follow.
    Connected,
    /// The connection was lost, or could not be made. It is tried again.
    Disconnected(Error),
    /// You were away for longer than the 7 days of events Enum keeps. Here is
    /// every server as it is now, so that you can correct what you show.
    Resync(Vec<Server>),
    /// The servers you track were read again, which happens every 10 minutes to
    /// notice ones you added or removed.
    ServersRead,
    /// Something went wrong that does not stop the stream, such as reading a
    /// server or writing the cursor file.
    Problem(Error),
}

#[derive(Debug, Clone)]
pub(crate) struct Timing {
    pub connect: Duration,
    pub heartbeat: Duration,
    /// Enum pings every 30 seconds.
    pub silence: Duration,
    /// The first wait before connecting again. It doubles from there.
    pub first_wait: Duration,
    /// How long to wait at least when the API says it is busy.
    pub try_later: Duration,
    /// How often to look for servers that were added or removed.
    pub read_again: Duration,
    /// The first wait before reading something again that is older than its event.
    pub too_early: Duration,
    pub long_list: Duration,
    /// How many messages may wait for you.
    pub max_waiting: usize,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(20),
            heartbeat: Duration::from_secs(60),
            silence: Duration::from_secs(75),
            first_wait: Duration::from_secs(1),
            try_later: Duration::from_secs(10),
            read_again: Duration::from_secs(10 * 60),
            too_early: Duration::from_millis(250),
            long_list: LONG_LIST,
            max_waiting: 10_000,
        }
    }
}

/// Options for a stream, from [`Client::stream`]. End with
/// [`start`](Self::start).
#[derive(Debug, Clone)]
#[must_use = "call .start() to connect"]
pub struct StreamBuilder {
    client: Client,
    servers: Option<Vec<String>>,
    events: Option<Vec<EventType>>,
    track: Option<Track>,
    after: Option<String>,
    file: Option<CursorFile>,
    pub(crate) timing: Timing,
}

impl StreamBuilder {
    pub(crate) fn new(client: Client) -> Self {
        Self {
            client,
            servers: None,
            events: None,
            track: None,
            after: None,
            file: None,
            timing: Timing::default(),
        }
    }

    /// Only these servers, by id. Leave it out for every server in the project,
    /// including ones added later.
    pub fn servers<I: Into<String>>(mut self, ids: impl IntoIterator<Item = I>) -> Self {
        self.servers = Some(ids.into_iter().map(Into::into).collect());
        self
    }

    /// Only these events. Leave it out for every type but
    /// [`PlayersJoined`](EventType::PlayersJoined),
    /// [`PlayersLeft`](EventType::PlayersLeft) and
    /// [`ScoreboardChanged`](EventType::ScoreboardChanged), which come when you
    /// name them here or [`track`](Self::track) them. This only chooses what you
    /// see: what you track stays right.
    pub fn events(mut self, types: impl IntoIterator<Item = EventType>) -> Self {
        self.events = Some(types.into_iter().collect());
        self
    }

    /// Keeps the servers, and if you want the players, up to date for you. They
    /// are read once on connecting and then changed by events, so there is
    /// nothing to poll. The key must be allowed to read servers.
    pub fn track(mut self, what: Track) -> Self {
        self.track = Some(what);
        self
    }

    /// Remembers the last event you finished in this file, so that a restart
    /// misses nothing. Put it on a disk that survives a redeploy.
    pub fn cursor_file(mut self, path: impl AsRef<Path>) -> Self {
        self.file = Some(CursorFile::new(path.as_ref()));
        self
    }

    /// Starts after this event or cursor instead of now. To keep it in a database,
    /// save [`EventStream::cursor`] after each event and pass it here. A
    /// [`cursor_file`](Self::cursor_file) that exists wins.
    pub fn after(mut self, cursor: impl Into<String>) -> Self {
        self.after = Some(cursor.into());
        self
    }

    /// Starts connecting in the background and returns at once. Whether it worked
    /// is the first thing [`EventStream::next`] says.
    ///
    /// It needs a Tokio runtime with time and IO enabled, as `#[tokio::main]`
    /// gives.
    pub fn start(self) -> EventStream {
        let needs = self.track.map(Tracker::needs).unwrap_or_default();
        let (asked, shown) = wanted(self.events, needs, self.track.is_some());
        let (out, deliveries) = mpsc::channel(1);
        let tracker = self.track.map(|track| {
            let (client, only) = (self.client.clone(), self.servers.clone());
            Tracker::new(client, track, only, self.timing.clone())
        });
        let session = Session {
            client: self.client,
            out,
            timing: self.timing,
            servers: self.servers,
            events: asked,
            shown,
            tracker,
            file: self.file.clone(),
            cursor: self.after.clone(),
            handled: VecDeque::new(),
        };
        let (task, ended) = match Handle::try_current() {
            Ok(runtime) => (Some(runtime.spawn(session.run()).abort_handle()), None),
            Err(err) => {
                let message = "The event stream needs a Tokio runtime.";
                let err = Error::new(ErrorCode::InvalidOptions, message).because(err);
                (None, Some(err))
            }
        };
        EventStream {
            deliveries,
            task,
            ended,
            servers: HashMap::new(),
            players: HashMap::new(),
            file: self.file,
            cursor: self.after,
            unsaved: false,
            saving: None,
        }
    }
}

/// What to ask for, and what of that to show when it is less.
fn wanted(
    chosen: Option<Vec<EventType>>,
    needs: Vec<EventType>,
    track: bool,
) -> (Option<Vec<EventType>>, Option<Vec<EventType>>) {
    // To get one of the types that must be named, you name the rest too.
    let mut all = vec![
        EventType::Online,
        EventType::Offline,
        EventType::MapChanged,
        EventType::ModeChanged,
        EventType::VersionChanged,
        EventType::Renamed,
        EventType::FirstPlayer,
        EventType::PlayersChanged,
    ];
    if !track {
        return (chosen, None);
    }
    let extra = needs.iter().chain(chosen.iter().flatten());
    let extra: Vec<EventType> = extra.filter(|t| !all.contains(t)).cloned().collect();
    if extra.is_empty() {
        return (None, chosen);
    }
    for event_type in extra {
        if !all.contains(&event_type) {
            all.push(event_type);
        }
    }
    (Some(all), chosen)
}

/// One live connection that looks after itself. It connects again when it is
/// lost, carries on where it was, and skips an event that is sent twice.
///
/// Dropping it closes the connection.
#[derive(Debug)]
#[must_use = "nothing happens until you call .next()"]
pub struct EventStream {
    deliveries: mpsc::Receiver<Result<Delivery, Error>>,
    task: Option<AbortHandle>,
    ended: Option<Error>,
    servers: HashMap<String, Server>,
    players: HashMap<String, PlayerList>,
    file: Option<CursorFile>,
    cursor: Option<String>,
    unsaved: bool,
    saving: Option<JoinHandle<io::Result<()>>>,
}

impl EventStream {
    /// Waits for the next update. Asking for it says that you have finished the
    /// one before: only then does the cursor move, so a crash repeats the last
    /// event rather than losing it. That is why this is not a
    /// `futures::Stream`, whose adapters read ahead.
    ///
    /// An error is final: the key or the options were refused, and trying again
    /// will not help. Everything else is an [`Update`], and the stream goes on.
    ///
    /// It is cancel safe, so you can use it in `tokio::select!`.
    pub async fn next(&mut self) -> Result<Update, Error> {
        loop {
            if let Err(err) = self.save().await {
                return Ok(Update::Problem(err));
            }
            if let Some(err) = &self.ended {
                return Err(err.clone());
            }
            let delivery = match self.deliveries.recv().await {
                Some(Ok(delivery)) => delivery,
                Some(Err(err)) => {
                    self.ended = Some(err);
                    continue;
                }
                None => {
                    let message = "The event stream was stopped with its runtime.";
                    self.ended = Some(Error::new(ErrorCode::Internal, message));
                    continue;
                }
            };
            for patch in delivery.patches {
                self.apply(patch);
            }
            if delivery.cursor.is_some() && delivery.cursor != self.cursor {
                self.cursor = delivery.cursor;
                self.unsaved = true;
            }
            if let Some(update) = delivery.update {
                return Ok(update);
            }
        }
    }

    /// Your servers as they are now, by id. Filled when you get
    /// [`Update::Connected`], and changed just before you get an event. Empty
    /// unless you [`track`](StreamBuilder::track) them.
    pub fn servers(&self) -> &HashMap<String, Server> {
        &self.servers
    }

    /// Who is on each server now, by server id. Kept like
    /// [`servers`](Self::servers), with [`Track::Players`].
    pub fn players(&self) -> &HashMap<String, PlayerList> {
        &self.players
    }

    /// Where to carry on after what [`next`](Self::next) last gave you. To keep
    /// it somewhere else than in a file, save it when you have handled that, and
    /// pass it to [`after`](StreamBuilder::after) next time.
    pub fn cursor(&self) -> Option<&str> {
        self.cursor.as_deref()
    }

    /// Closes the connection and saves the cursor. Call it when you have handled
    /// what [`next`](Self::next) last gave you, or that comes again next time.
    pub async fn close(mut self) -> Result<(), Error> {
        self.save().await
    }

    async fn save(&mut self) -> Result<(), Error> {
        let Some(file) = &self.file else {
            return Ok(());
        };
        loop {
            if let Some(saving) = &mut self.saving {
                let saved = saving.await;
                self.saving = None;
                let saved = saved.unwrap_or_else(|err| Err(io::Error::other(err)));
                saved.map_err(|err| file.failed("write", err))?;
            }
            let Some(cursor) = self.cursor.clone().filter(|_| self.unsaved) else {
                return Ok(());
            };
            self.unsaved = false;
            self.saving = Some(file.save(cursor));
        }
    }

    fn apply(&mut self, patch: Patch) {
        match patch {
            Patch::All(servers, players) => (self.servers, self.players) = (servers, players),
            Patch::Server(id, Some(server)) => {
                self.servers.insert(id, *server);
            }
            Patch::Server(id, None) => {
                self.servers.remove(&id);
            }
            Patch::Players(id, Some(list)) => {
                self.players.insert(id, list);
            }
            Patch::Players(id, None) => {
                self.players.remove(&id);
            }
        }
    }
}

impl Drop for EventStream {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
