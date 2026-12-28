//! What runs in the background while you handle events: the connection, and
//! reading what `track` needs. It is never more than an event or two ahead of
//! you, apart from the messages that wait.
use std::{collections::VecDeque, pin::pin, time::Duration};

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::mpsc,
    time::{Instant, sleep, sleep_until, timeout},
};
use tokio_tungstenite::tungstenite::Message as Frame;

use crate::{
    Client, Error, ErrorCode, Event, EventType, Server, Update,
    client::{Socket, jitter},
    cursor::CursorFile,
    stream::Timing,
    track::{Patch, Tracker},
};

const KEY_REVOKED: u16 = 4001;
const TRY_LATER: u16 = 1013;
const LONGEST_WAIT: Duration = Duration::from_secs(30);
/// How many ids are remembered, to skip an event that is sent twice.
const REMEMBERED: usize = 1_000;

/// What the background hands to `EventStream::next`.
#[derive(Debug, Default)]
pub(crate) struct Delivery {
    pub update: Option<Update>,
    pub patches: Vec<Patch>,
    /// Finished once the update has been handled.
    pub cursor: Option<String>,
}

impl From<Update> for Delivery {
    fn from(update: Update) -> Self {
        Self {
            update: Some(update),
            ..Self::default()
        }
    }
}

#[derive(Serialize)]
struct Subscribe<'a> {
    r#type: &'static str,
    servers: Option<&'a [String]>,
    events: Option<&'a [EventType]>,
    after: Option<&'a str>,
}

/// What the stream sends.
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Message {
    Subscribed {
        cursor: String,
    },
    Event {
        event: Box<Event>,
    },
    ResyncRequired {
        cursor: String,
    },
    Error {
        error: String,
        message: String,
    },
    /// Not from the API: a message we could not read.
    #[serde(skip)]
    Unreadable(Error),
    #[serde(other)]
    Unknown,
}

pub(crate) struct Session {
    pub client: Client,
    pub out: mpsc::Sender<Result<Delivery, Error>>,
    pub timing: Timing,
    pub servers: Option<Vec<String>>,
    /// What we ask for. None is every type but those that must be named.
    pub events: Option<Vec<EventType>>,
    /// What you see, when that is less than what we ask for.
    pub shown: Option<Vec<EventType>>,
    pub tracker: Option<Tracker>,
    pub file: Option<CursorFile>,
    pub cursor: Option<String>,
    pub handled: VecDeque<String>,
}

/// How a connection ended.
struct Ended {
    /// It was subscribed, and what `track` needs was read.
    live: bool,
    /// We gave up on it, rather than lost it.
    refused: bool,
    code: Option<u16>,
    why: Error,
}

struct Closed {
    code: Option<u16>,
    why: Error,
}

impl Session {
    /// Runs until trying again will not help.
    pub async fn run(mut self) {
        let err = self.stay_connected().await;
        let _ = self.out.send(Err(err)).await;
    }

    async fn stay_connected(&mut self) -> Error {
        if let Some(file) = &self.file {
            match file.load().await {
                Ok(None) => {}
                Ok(saved) => self.cursor = saved,
                Err(err) => return err,
            }
        }
        let mut wait = self.timing.first_wait;
        let mut ever_live = false;
        loop {
            let ended = self.connect_once().await;
            ever_live |= ended.live;
            if ended.code == Some(KEY_REVOKED) {
                let message = "The Enum API key was revoked or has expired.";
                return Error::new(ErrorCode::InvalidKey, message).with_status(401);
            }
            let busy = ended.code == Some(TRY_LATER);
            if ended.live && !busy && !ended.refused {
                wait = self.timing.first_wait;
            }
            let hopeless = match ended.why.status() {
                Some(401 | 403) => true,
                Some(400) => ended.refused && !ever_live, // these options never worked
                _ => false,
            };
            if hopeless && !ended.live {
                return ended.why;
            }
            let told = ended.why.retry_after();
            let (least, spread) = pause(wait, told, busy.then_some(self.timing.try_later));
            self.send(Update::Disconnected(ended.why)).await;
            sleep(least + jitter(spread)).await;
            wait = (wait * 2).min(LONGEST_WAIT);
        }
    }

    /// One connection, from open to closed.
    async fn connect_once(&mut self) -> Ended {
        let mut live = false;
        let opened = timeout(self.timing.connect, self.client.open_socket()).await;
        let socket = match opened.unwrap_or_else(|_| Err(silent())) {
            Ok(socket) => socket,
            Err(why) => {
                return Ended {
                    live,
                    refused: false,
                    code: None,
                    why,
                };
            }
        };
        let (queue, waiting) = mpsc::channel(self.timing.max_waiting);
        let first = self.subscribe(self.cursor.as_deref());
        let again = self.subscribe(None);
        let mut reading = pin!(read(socket, first, again, queue, self.timing.clone()));
        let mut closed = None;
        let refused = {
            let mut handling = pin!(self.handle_all(waiting, &mut live));
            loop {
                tokio::select! {
                    end = &mut reading, if closed.is_none() => closed = Some(end),
                    // What waited is handled first, so the next connection
                    // carries on from there.
                    done = &mut handling => break done.err(),
                }
            }
        };
        let (code, lost) = closed.map_or((None, None), |end| (end.code, Some(end.why)));
        Ended {
            live,
            refused: refused.is_some(),
            code,
            why: refused.or(lost).unwrap_or_else(silent),
        }
    }

    fn subscribe(&self, after: Option<&str>) -> String {
        let message = Subscribe {
            r#type: "subscribe",
            servers: self.servers.as_deref(),
            events: self.events.as_deref(),
            after,
        };
        serde_json::to_string(&message).unwrap_or_default() // text always serializes
    }

    /// An error means that this connection is of no use.
    async fn handle_all(
        &mut self,
        mut waiting: mpsc::Receiver<Message>,
        live: &mut bool,
    ) -> Result<(), Error> {
        while let Some(message) = waiting.recv().await {
            if *live {
                self.handle(message, false).await?;
                continue;
            }
            match message {
                Message::Error { error, message } => return Err(refusal(&error, message)),
                Message::Subscribed { .. } | Message::ResyncRequired { .. } => {}
                _ => continue,
            }
            let mut connected = Delivery::from(Update::Connected);
            if let Some(tracker) = &mut self.tracker {
                tracker.read_all().await?;
                connected.patches.push(tracker.everything());
                self.report().await;
            }
            *live = true;
            self.deliver(connected).await;
            self.handle(message, true).await?;
        }
        Ok(())
    }

    /// `just_read`: what we track was read a moment ago.
    async fn handle(&mut self, message: Message, just_read: bool) -> Result<(), Error> {
        match message {
            Message::Subscribed { cursor } => {
                self.read_again().await;
                self.finished(cursor, Delivery::default()).await;
            }
            Message::ResyncRequired { cursor } => {
                let delivery = match self.resync(just_read).await {
                    Ok(delivery) => delivery,
                    // A key that may not read servers never can, so go on.
                    Err(err) if err.status() == Some(403) => Update::Problem(err).into(),
                    // Moving on would leave the gap for good, so ask again.
                    Err(err) => return Err(err),
                };
                self.finished(cursor, delivery).await;
            }
            Message::Event { event } => self.event(*event).await,
            Message::Error { error, message } => {
                self.send(Update::Problem(refusal(&error, message))).await;
            }
            Message::Unreadable(err) => self.send(Update::Problem(err)).await,
            Message::Unknown => {}
        }
        Ok(())
    }

    async fn event(&mut self, event: Event) {
        if self.handled.contains(&event.id) {
            return;
        }
        if self.handled.len() >= REMEMBERED {
            self.handled.pop_front();
        }
        self.handled.push_back(event.id.clone());

        let mut delivery = Delivery::default();
        if let Some(tracker) = &mut self.tracker {
            delivery.patches = tracker.apply(&event).await;
            self.report().await;
        }
        let id = event.id.clone();
        let shown = self.shown.as_ref();
        if shown.is_none_or(|shown| shown.contains(&event.event_type())) {
            delivery.update = Some(Update::Event(event));
        }
        self.finished(id, delivery).await;
    }

    async fn read_again(&mut self) {
        let Some(tracker) = self.tracker.as_mut().filter(|tracker| tracker.is_due()) else {
            return;
        };
        let read = tracker.read_all().await;
        let patches = vec![tracker.everything()];
        self.report().await;
        match read {
            Ok(()) => {
                let update = Some(Update::ServersRead);
                let cursor = None;
                self.deliver(Delivery {
                    update,
                    patches,
                    cursor,
                })
                .await;
            }
            Err(err) => self.send(Update::Problem(err)).await,
        }
    }

    async fn resync(&mut self, just_read: bool) -> Result<Delivery, Error> {
        let Some(tracker) = &mut self.tracker else {
            let mut servers: Vec<Server> = self.client.list_servers().await?;
            if let Some(only) = &self.servers {
                servers.retain(|server| only.contains(&server.id));
            }
            return Ok(Update::Resync(servers).into());
        };
        if !just_read {
            tracker.read_all().await?;
        }
        let mut delivery = Delivery::from(Update::Resync(tracker.servers()));
        delivery.patches.push(tracker.everything());
        self.report().await;
        Ok(delivery)
    }

    async fn finished(&mut self, cursor: String, mut delivery: Delivery) {
        delivery.cursor = Some(cursor.clone());
        self.cursor = Some(cursor);
        self.deliver(delivery).await;
    }

    /// Passes on what the tracker could not read.
    async fn report(&mut self) {
        let problems = self.tracker.as_mut().map(Tracker::take_problems);
        for problem in problems.unwrap_or_default() {
            self.send(Update::Problem(problem)).await;
        }
    }

    async fn send(&self, update: Update) {
        self.deliver(update.into()).await;
    }

    /// Nobody listens once the stream was dropped, and then this task is stopped too.
    async fn deliver(&self, delivery: Delivery) {
        let _ = self.out.send(Ok(delivery)).await;
    }
}

/// The least to wait before connecting again, and how much more at random. That
/// is so a restart on our side does not bring everybody back at once.
pub(crate) fn pause(
    wait: Duration,
    told: Option<Duration>,
    busy: Option<Duration>,
) -> (Duration, Duration) {
    let least = (wait / 2).max(told.unwrap_or_default());
    match busy {
        Some(busy) => (least.max(busy), (wait / 2).max(busy / 2)),
        None => (least, wait / 2),
    }
}

/// Reads one connection until it ends. It keeps answering pings while your
/// program is busy, because it only puts messages in a queue.
async fn read(
    mut socket: Socket,
    first: String,
    again: String,
    queue: mpsc::Sender<Message>,
    timing: Timing,
) -> Closed {
    let lost = |why: Error| Closed { code: None, why };
    let send = async |socket: &mut Socket, text: String| {
        let sent = timeout(timing.connect, socket.send(Frame::text(text))).await;
        match sent {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => Err(closed("").because(err)),
            Err(_) => Err(silent()),
        }
    };
    if let Err(why) = send(&mut socket, first).await {
        return lost(why);
    }
    let mut answered = false;
    let mut subscribed = false;
    let mut heartbeat = Instant::now() + timing.heartbeat;
    let mut deadline = Instant::now() + timing.connect;
    loop {
        let frame = tokio::select! {
            frame = socket.next() => frame,
            () = sleep_until(deadline) => return lost(silent()),
            // Subscribing again changes nothing. It moves the cursor of a quiet
            // project along, so that it does not get too old to resume from.
            () = sleep_until(heartbeat), if answered => {
                if let Err(why) = send(&mut socket, again.clone()).await {
                    return lost(why);
                }
                answered = false;
                heartbeat = Instant::now() + timing.heartbeat;
                continue;
            }
        };
        if subscribed {
            deadline = Instant::now() + timing.silence;
        }
        let text = match frame {
            Some(Ok(Frame::Text(text))) => text,
            Some(Ok(Frame::Close(frame))) => {
                // Lets the answer to it go out.
                let _ = timeout(Duration::from_secs(1), socket.flush()).await;
                let code = frame.as_ref().map(|frame| u16::from(frame.code));
                let reason = frame.as_ref().map_or("", |frame| frame.reason.as_str());
                return Closed {
                    code,
                    why: closed(reason),
                };
            }
            Some(Ok(_)) => continue,
            Some(Err(err)) => return lost(closed("").because(err)),
            None => return lost(closed("")),
        };
        let message = serde_json::from_str(&text).unwrap_or_else(|err| {
            let message = "Enum sent an event that could not be read. It is skipped.";
            Message::Unreadable(Error::new(ErrorCode::Internal, message).because(err))
        });
        if !matches!(message, Message::Event { .. } | Message::Unreadable(_)) {
            answered = true;
            if !subscribed {
                subscribed = true;
                deadline = Instant::now() + timing.silence;
            }
        }
        if queue.try_send(message).is_err() {
            let message = "Your program is slower than the events. Connecting again after the \
                           ones that wait. Changes in players sent meanwhile are lost.";
            return lost(Error::new(ErrorCode::Unreachable, message));
        }
    }
}

fn refusal(code: &str, message: String) -> Error {
    Error::new(code.into(), message).with_status(400)
}

fn silent() -> Error {
    let message = "The event stream does not answer.";
    Error::new(ErrorCode::Unreachable, message)
}

fn closed(reason: &str) -> Error {
    let message = match reason {
        "" => "The event stream was closed.".to_owned(),
        reason => format!("The event stream was closed: {reason}."),
    };
    Error::new(ErrorCode::Unreachable, message)
}
