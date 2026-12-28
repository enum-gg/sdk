use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use serde_json::{Value, json};

use super::fake::*;
use crate::{EventStream, ListState, PlayerList, Track};

type Lists = Arc<Mutex<HashMap<String, Value>>>;

fn row(name: &str, change: Value) -> Value {
    let mut row = json!({
        "name": name, "joinedAt": null, "score": null, "pingMs": null, "team": null, "bot": null,
    });
    for (field, value) in change.as_object().unwrap() {
        row[field] = value.clone();
    }
    row
}

fn list(names: &[&str], seconds: u32) -> Value {
    let rows: Vec<_> = names.iter().map(|name| row(name, json!({}))).collect();
    known(rows, names.len(), seconds)
}

fn known(rows: Vec<Value>, count: usize, seconds: u32) -> Value {
    json!({ "state": "known", "count": count, "max": 10, "players": rows, "asOf": at(seconds) })
}

/// An API with one server and more, whose events and lists you change.
struct World {
    fake: Fake,
    lists: Lists,
    stream: EventStream,
    n: u32,
}

impl World {
    async fn new(servers: Vec<Value>, first: Value, track: Track) -> Self {
        let lists: Lists = Arc::default();
        lists.lock().unwrap().insert("s".into(), first);
        let held = lists.clone();
        let fake = Fake::new(
            move |path| {
                if path == "GET /v1/stream" {
                    return answer(101, "");
                }
                if let Some(rest) = path.strip_suffix("/players") {
                    let id = rest.rsplit('/').next().unwrap();
                    return answer(200, held.lock().unwrap()[id].clone());
                }
                match path {
                    "GET /v1/servers?limit=200" => page(&servers),
                    _ => answer(200, server(json!({ "lastCheckedAt": at(3000) }))),
                }
            },
            |_, m| vec![subscribed(m)],
        )
        .await;
        let mut stream = quick(fake.client.stream()).track(track).start();
        connected(&mut stream).await;
        Self {
            fake,
            lists,
            stream,
            n: 0,
        }
    }

    fn set(&self, list: Value) {
        self.lists.lock().unwrap().insert("s".into(), list);
    }

    async fn event(&mut self, seconds: u32, kind: &str, data: Value) {
        self.n += 1;
        let kind = format!("server.{kind}");
        self.fake.send(event(self.n, seconds, &kind, data));
        next_event(&mut self.stream).await;
    }

    fn held(&self) -> &PlayerList {
        &self.stream.players()["s"]
    }

    fn names(&self) -> Vec<&str> {
        self.held().players.iter().map(|p| &*p.name).collect()
    }

    fn reads(&self) -> usize {
        let calls = self.fake.calls();
        calls
            .iter()
            .filter(|call| call.ends_with("/players"))
            .count()
    }
}

fn moved(names: &[&str], players: u32) -> Value {
    json!({ "names": names, "count": names.len(), "players": players })
}

fn nameless(count: u32, players: u32) -> Value {
    json!({ "names": null, "count": count, "players": players })
}

#[tokio::test]
async fn read_once_and_then_changed_by_events() {
    let servers = vec![
        server(json!({})),
        server(json!({ "id": "empty", "players": { "current": 0, "max": 10 } })),
        server(json!({ "id": "off", "status": "offline", "players": null })),
        server(json!({ "id": "new", "status": "dreaming", "players": null })),
    ];
    let mut w = World::new(servers, list(&["ann", "bob"], 10), Track::Players).await;
    assert_eq!(w.names(), ["ann", "bob"]);
    assert_eq!(w.stream.players()["empty"].state, ListState::Empty);
    assert_eq!(w.stream.players()["empty"].count, Some(0));
    assert_eq!(w.stream.players()["off"].state, ListState::Offline);
    assert_eq!(w.stream.players()["off"].count, None);
    assert_eq!(w.stream.players()["new"].state, ListState::Unknown);
    assert_eq!(w.reads(), 1, "nothing to ask about the others");

    w.event(10, "players_joined", moved(&["bob"], 2)).await; // in the list already
    assert_eq!(w.names(), ["ann", "bob"]);
    // One check, two events.
    w.event(20, "players_joined", moved(&["cid"], 3)).await;
    w.event(30, "players_left", moved(&["ann"], 3)).await;
    w.event(30, "players_joined", moved(&["dan"], 3)).await;
    assert_eq!(w.names(), ["bob", "cid", "dan"]);
    assert_eq!(w.held().count, Some(3));
    let joined = w.held().players[2].joined_at.unwrap();
    assert_eq!(joined.timestamp() % 60, 30);
    // Players with the same name are one row.
    w.event(35, "players_joined", moved(&["bob"], 4)).await;
    assert_eq!(w.names(), ["bob", "cid", "dan"]);
    assert_eq!(w.held().count, Some(4));
    w.event(40, "players_left", moved(&["bob", "cid", "dan"], 0))
        .await;
    assert_eq!(
        (&w.held().state, w.held().count),
        (&ListState::Empty, Some(0))
    );
    assert_eq!(w.reads(), 1, "no reads for any of that");
}

#[tokio::test]
async fn an_event_without_names_reads_the_list_again() {
    let mut w = World::new(vec![server(json!({}))], list(&["ann"], 10), Track::Players).await;
    let many: Vec<String> = (0..30).map(|i| format!("p{i}")).collect();
    w.set(list(&many.iter().map(|p| &**p).collect::<Vec<_>>(), 20));
    w.event(20, "players_left", nameless(25, 30)).await;
    w.event(20, "players_joined", nameless(30, 30)).await;
    assert_eq!(w.names().len(), 30);
    assert_eq!(w.reads(), 2, "once for both");

    for state in ["hidden", "count_only"] {
        let reads = w.reads();
        w.set(json!({ "state": state, "count": 31, "max": 40, "players": [], "asOf": at(30) }));
        w.n += 10;
        w.stream = {
            let mut again = quick(w.fake.client.stream()).track(Track::Players).start();
            connected(&mut again).await;
            again
        };
        w.event(40, "players_joined", nameless(1, 32)).await;
        assert_eq!((w.held().state.as_str(), w.held().count), (state, Some(32)));
        assert!(w.names().is_empty());
        assert_eq!(w.reads(), reads + 1, "not asked for with every event");
    }
    // Only a count, so the count event is the news.
    w.event(
        50,
        "players_changed",
        json!({ "previousPlayers": 32, "players": 0 }),
    )
    .await;
    assert_eq!(w.held().count, Some(0));
}

#[tokio::test]
async fn a_list_says_when_it_is_from_in_whole_seconds() {
    let mut w = World::new(vec![server(json!({}))], list(&["ann"], 10), Track::Players).await;
    let precise = async |w: &mut World, n, at: &str, kind, data| {
        w.fake.send(event_at(n, at, kind, data));
        next_event(&mut w.stream).await;
    };
    // The list is from this check, so ann has left already.
    let at = "2026-01-01T00:00:10.9Z";
    precise(&mut w, 1, at, "server.players_left", moved(&["ann"], 0)).await;
    assert_eq!(w.names(), ["ann"]);

    // The list lags its event, and then it is from the same second.
    let lists = w.lists.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(12)).await;
        lists
            .lock()
            .unwrap()
            .insert("s".into(), list(&["ann", "bob", "cid"], 20));
    });
    let at = "2026-01-01T00:00:20.7Z";
    precise(&mut w, 2, at, "server.players_joined", nameless(2, 3)).await;
    assert_eq!(w.names(), ["ann", "bob", "cid"]);
    precise(&mut w, 3, at, "server.players_joined", moved(&["cid"], 3)).await;
    assert_eq!(w.names().len(), 3, "it was in there");

    // It never catches up: unknown is right, and the next event asks again.
    precise(
        &mut w,
        4,
        "2026-01-01T00:00:30Z",
        "server.players_left",
        nameless(1, 2),
    )
    .await;
    assert_eq!(w.held().state, ListState::Unknown);
    w.set(list(&["ann", "bob"], 40));
    let count = json!({ "previousPlayers": 3, "players": 2 });
    precise(
        &mut w,
        5,
        "2026-01-01T00:00:40Z",
        "server.players_changed",
        count,
    )
    .await;
    assert_eq!(w.names(), ["ann", "bob"]);
}

#[tokio::test]
async fn hidden_names_disappear() {
    let mut w = World::new(vec![server(json!({}))], list(&["ann"], 10), Track::Players).await;
    w.set(json!({ "state": "hidden", "count": 2, "max": 10, "players": [], "asOf": at(20) }));
    w.event(20, "players_joined", nameless(1, 2)).await;
    assert_eq!(
        (&w.held().state, w.held().count),
        (&ListState::Hidden, Some(2))
    );
    assert!(w.names().is_empty());
}

#[tokio::test]
async fn a_server_that_comes_back_has_its_new_list() {
    let mut w = World::new(vec![server(json!({}))], list(&["ann"], 10), Track::Players).await;
    w.event(20, "offline", json!({ "reason": "unreachable" }))
        .await;
    assert_eq!(
        (&w.held().state, w.held().count),
        (&ListState::Offline, None)
    );
    assert!(w.names().is_empty());

    let lists = w.lists.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(12)).await; // a moment after the event
        lists.lock().unwrap().insert("s".into(), list(&["bob"], 60));
    });
    w.event(60, "online", json!({})).await;
    assert_eq!(w.names(), ["bob"]);

    // It never comes: unknown, not whoever was on before.
    w.event(3100, "offline", json!({ "reason": "unreachable" }))
        .await;
    w.event(3200, "online", json!({})).await;
    assert_eq!(w.held().state, ListState::Unknown);
    assert!(w.names().is_empty());
}

#[tokio::test]
async fn scoreboards_are_kept_when_you_ask_for_them() {
    let rows = vec![
        row("ann", json!({ "score": 3 })),
        row("Sarge", json!({ "bot": true })),
    ];
    let servers = vec![server(json!({}))];
    let mut w = World::new(servers, known(rows, 1, 10), Track::Scoreboards).await;
    let scores = |w: &World| {
        let rows = w.held().players.iter();
        rows.map(|p| (p.name.clone(), p.score)).collect::<Vec<_>>()
    };
    assert_eq!(
        scores(&w),
        [("ann".into(), Some(3)), ("Sarge".into(), None)]
    );

    // Everything of one check, in the order it is sent.
    w.event(20, "players_joined", moved(&["bob"], 2)).await;
    let rows = vec![
        row("bob", json!({ "score": 0, "pingMs": 0 })),
        row("ann", json!({ "score": -9 })),
    ];
    w.event(
        20,
        "scoreboard_changed",
        json!({ "rows": rows, "players": 2 }),
    )
    .await;
    // Older than what we hold.
    let old = vec![row("ann", json!({ "score": 4 }))];
    w.event(
        15,
        "scoreboard_changed",
        json!({ "rows": old, "players": 1 }),
    )
    .await;
    assert_eq!(
        scores(&w),
        [("bob".into(), Some(0)), ("ann".into(), Some(-9))]
    );
    let pings: Vec<_> = w.held().players.iter().map(|p| p.ping_ms).collect();
    assert_eq!(pings, [Some(0), None], "0 and None stay different");
    assert_eq!(w.held().count, Some(2));
    assert_eq!(w.reads(), 1, "no reads for any of that");

    // A second ann. Whose score it was cannot be told.
    w.event(25, "players_joined", moved(&["ann"], 3)).await;
    assert_eq!(scores(&w), [("bob".into(), Some(0)), ("ann".into(), None)]);

    // Too long to send: read, but not with every check.
    let many: Vec<String> = (0..120).map(|i| format!("p{i}")).collect();
    w.set(list(&many.iter().map(|p| &**p).collect::<Vec<_>>(), 30));
    w.event(
        30,
        "scoreboard_changed",
        json!({ "rows": null, "players": 120 }),
    )
    .await;
    w.event(
        40,
        "scoreboard_changed",
        json!({ "rows": null, "players": 120 }),
    )
    .await;
    assert_eq!(w.names().len(), 120);
    assert_eq!(w.reads(), 2);

    w.event(
        50,
        "scoreboard_changed",
        json!({ "rows": [], "players": 0 }),
    )
    .await;
    assert_eq!(w.held().state, ListState::Empty);
    assert!(w.names().is_empty());
}

#[tokio::test]
async fn without_scoreboards_there_are_names_only_and_never_old_scores() {
    let rows = vec![
        row(
            "ann",
            json!({ "score": 3, "pingMs": 20, "team": "red", "bot": false }),
        ),
        row("Sarge", json!({ "bot": true })),
    ];
    let w = World::new(vec![server(json!({}))], known(rows, 1, 10), Track::Players).await;
    let expected: PlayerList = serde_json::from_value(list(&["ann"], 10)).unwrap();
    assert_eq!(w.held(), &expected);
}
