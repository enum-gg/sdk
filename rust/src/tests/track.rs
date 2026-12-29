use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use serde_json::{Value, json};

use super::fake::*;
use crate::{ErrorCode, EventType, ListState, Status, Track, Update};

#[tokio::test]
async fn servers_are_read_once_and_then_changed_by_events() {
    let fake = Fake::new(
        |path| match path {
            "GET /v1/stream" => answer(101, ""),
            "GET /v1/servers?limit=200" => page(&[server(json!({}))]),
            path => answer(
                200,
                server(json!({
                    "id": path.rsplit('/').next(), "players": { "current": 5, "max": 10 },
                    "lastCheckedAt": at(30),
                })),
            ),
        },
        // Older than the read: it must not put the old map back.
        |_, m| {
            vec![
                subscribed(m),
                event(
                    1,
                    5,
                    "server.map_changed",
                    json!({ "previous": null, "current": "old" }),
                ),
            ]
        },
    )
    .await;
    let mut stream = fake.client.stream().track(Track::Servers).start();
    connected(&mut stream).await;
    assert_eq!(stream.servers()["s"].map.as_deref(), Some("now"));
    assert!(stream.players().is_empty());
    next_event(&mut stream).await;
    assert_eq!(stream.servers()["s"].map.as_deref(), Some("now"));

    let to = |to: &str| json!({ "previous": null, "current": to });
    fake.send(event(
        2,
        11,
        "server.players_changed",
        json!({ "previousPlayers": 1, "players": 0 }),
    ));
    fake.send(event(3, 12, "server.map_changed", to("next")));
    fake.send(event(4, 12, "server.mode_changed", to("ctf")));
    fake.send(event(5, 12, "server.version_changed", to("2")));
    fake.send(event(
        6,
        12,
        "server.renamed",
        json!({ "previous": "S", "current": null }),
    ));
    next_event(&mut stream).await;
    let held = &stream.servers()["s"];
    assert_eq!(held.players.unwrap().current, 0, "0 is not None");
    assert_eq!(
        held.map.as_deref(),
        Some("now"),
        "no further than the event you have"
    );
    for _ in 0..4 {
        next_event(&mut stream).await;
    }
    let held = &stream.servers()["s"];
    assert_eq!(held.map.as_deref(), Some("next"));
    assert_eq!(held.mode.as_deref(), Some("ctf"));
    assert_eq!(held.version.as_deref(), Some("2"));
    assert_eq!((&held.name, held.display_name()), (&None, "s"));

    let first = json!({ "players": 1, "emptySince": at(1) });
    fake.send(event(7, 12, "server.first_player", first));
    next_event(&mut stream).await;

    fake.send(event(
        8,
        13,
        "server.offline",
        json!({ "reason": "sleeping" }),
    ));
    next_event(&mut stream).await;
    let held = &stream.servers()["s"];
    assert_eq!((&held.status, held.players), (&Status::Sleeping, None));
    assert_eq!(fake.calls().len(), 1, "no reads for any of that");

    // Back online, and a server added since: the event does not say the rest.
    fake.send(event(9, 20, "server.online", json!({})));
    fake.send(event_on("new", 10, 21, "server.map_changed", to("x")));
    next_event(&mut stream).await;
    assert_eq!(stream.servers()["s"].players.unwrap().current, 5);
    next_event(&mut stream).await;
    assert!(stream.servers().contains_key("new"));
    assert_eq!(
        fake.calls()[1..],
        ["GET /v1/servers/s", "GET /v1/servers/new"]
    );
}

#[tokio::test]
async fn you_can_see_less_than_what_is_tracked() {
    let fake = Fake::new(
        |path| match path {
            "GET /v1/stream" => answer(101, ""),
            _ => page(&[server(json!({}))]),
        },
        |_, m| {
            vec![
                subscribed(m),
                event(
                    1,
                    11,
                    "server.map_changed",
                    json!({ "previous": null, "current": "x" }),
                ),
                event(2, 12, "server.offline", json!({ "reason": "unreachable" })),
                event(
                    3,
                    13,
                    "server.map_changed",
                    json!({ "previous": null, "current": "y" }),
                ),
            ]
        },
    )
    .await;
    let stream = fake.client.stream().track(Track::Servers);
    let mut stream = stream.events([EventType::Offline]).start();
    assert_eq!(next_event(&mut stream).await.id, id(2));
    assert_eq!(stream.servers()["s"].map.as_deref(), Some("x"));
    quiet(&mut stream).await;
    assert_eq!(
        stream.cursor(),
        Some(&*id(3)),
        "what you do not see is finished too"
    );
    assert_eq!(stream.servers()["s"].map.as_deref(), Some("y"));
}

#[tokio::test]
async fn a_key_that_may_not_read_servers_cannot_track() {
    let fake = Fake::new(
        |path| match path {
            "GET /v1/stream" => answer(101, ""),
            _ => problem(403, "missing_scope"),
        },
        |_, m| vec![subscribed(m), map(1)],
    )
    .await;
    let mut stream = quick(fake.client.stream()).track(Track::Servers).start();
    let err = next(&mut stream).await.unwrap_err();
    assert_eq!(err.code(), &ErrorCode::MissingScope);
    assert_eq!(stream.cursor(), None);
}

#[tokio::test]
async fn does_not_keep_a_state_read_too_soon_after_coming_online() {
    for never in [false, true] {
        let reads = Arc::new(AtomicU32::new(0));
        let count = reads.clone();
        let of = move |online: bool| {
            server(json!({
                "status": if online { "online" } else { "offline" },
                "players": online.then(|| json!({ "current": 0, "max": 10 })),
                "lastCheckedAt": at(if online { 20 } else { 10 }),
            }))
        };
        let fake = Fake::new(
            move |path| match path {
                "GET /v1/stream" => answer(101, ""),
                "GET /v1/servers?limit=200" => page(&[of(false)]),
                _ => answer(200, of(count.fetch_add(1, Ordering::SeqCst) > 0 && !never)),
            },
            |_, m| vec![subscribed(m), event(1, 20, "server.online", json!({}))],
        )
        .await;
        let mut stream = quick(fake.client.stream()).track(Track::Servers).start();
        next_event(&mut stream).await;
        let held = &stream.servers()["s"];
        assert_eq!(held.status, Status::Online);
        assert_eq!(held.players.is_some(), !never);
        assert_eq!(reads.load(Ordering::SeqCst), if never { 4 } else { 2 });
    }
}

#[tokio::test]
async fn notices_servers_added_or_removed_and_survives_a_failed_read() {
    let ids = Arc::new(Mutex::new(vec!["s"]));
    let now = ids.clone();
    let fake = Fake::new(
        move |path| match path {
            "GET /v1/stream" => answer(101, ""),
            "GET /v1/servers?limit=200" => {
                let off = |id: &&str| {
                    server(json!({
                        "id": id, "status": "offline", "players": null, "lastCheckedAt": null,
                    }))
                };
                page(&now.lock().unwrap().iter().map(off).collect::<Vec<Value>>())
            }
            "GET /v1/servers/gone" => problem(404, "not_found"),
            _ => answer(200, "not json"),
        },
        |_, m| vec![subscribed(m)],
    )
    .await;
    let mut builder = quick(fake.client.stream()).track(Track::Servers);
    builder.timing.heartbeat = Duration::from_millis(30);
    builder.timing.read_again = Duration::from_millis(50);
    let mut stream = builder.start();
    connected(&mut stream).await;
    assert_eq!(stream.servers().len(), 1);
    *ids.lock().unwrap() = vec!["s", "gone"];
    while stream.servers().len() < 2 {
        assert!(matches!(next(&mut stream).await, Ok(Update::ServersRead)));
    }

    fake.send(event(1, 20, "server.online", json!({})));
    let mut problems = 0;
    loop {
        match next(&mut stream).await.unwrap() {
            Update::Problem(_) => problems += 1,
            Update::Event(_) => break,
            _ => {}
        }
    }
    assert_eq!(problems, 1);
    assert_eq!(stream.servers()["s"].status, Status::Online);

    let data = json!({ "previousPlayers": 1, "players": 2 });
    fake.send(event_on("gone", 2, 21, "server.players_changed", data));
    next_event(&mut stream).await;
    assert!(!stream.servers().contains_key("gone"));
}

/// Reads that are older than the events we have handled, and events that are
/// older than what we have read.
#[tokio::test]
async fn whatever_is_newer_stays() {
    let naming = Arc::new(Mutex::new(json!({
        "state": "known", "count": 1, "max": 10, "asOf": at(10), "players": [{
            "name": "ann", "joinedAt": null, "score": null, "pingMs": null, "team": null, "bot": null,
        }],
    })));
    let list = naming.clone();
    let fake = Fake::new(
        move |path| match path {
            "GET /v1/stream" => answer(101, ""),
            "GET /v1/servers/s/players" => answer(200, &*list.lock().unwrap()),
            _ => page(&[server(json!({}))]),
        },
        // It was down for a while before we connected.
        |_, m| match &m["after"] {
            Value::Null => vec![subscribed(m)],
            _ => vec![
                subscribed(m),
                event(1, 5, "server.offline", json!({ "reason": "unreachable" })),
                event(2, 8, "server.online", json!({})),
            ],
        },
    )
    .await;
    let mut builder = quick(fake.client.stream()).track(Track::Players);
    builder.timing.heartbeat = Duration::from_millis(30);
    builder.timing.read_again = Duration::from_millis(100);
    let mut stream = builder.after(id(0)).start();
    for _ in 0..2 {
        next_event(&mut stream).await;
        assert_eq!(stream.servers()["s"].status, Status::Online);
        assert_eq!(stream.players()["s"].players.len(), 1);
    }

    let joined = json!({ "names": ["bob"], "count": 1, "players": 2 });
    fake.send(event(
        3,
        20,
        "server.map_changed",
        json!({ "previous": null, "current": "new" }),
    ));
    fake.send(event(4, 20, "server.players_joined", joined));
    while next_event(&mut stream).await.id != id(4) {}
    for _ in 0..2 {
        while !matches!(next(&mut stream).await, Ok(Update::ServersRead)) {}
        assert_eq!(stream.servers()["s"].map.as_deref(), Some("new"));
        assert_eq!(stream.players()["s"].players.len(), 2);
    }

    // It stops naming people. Nobody moved, so there is no event.
    *naming.lock().unwrap() = json!({
        "state": "count_only", "count": 2, "max": 10, "asOf": at(30), "players": [],
    });
    while stream.players()["s"].state != ListState::CountOnly {
        next(&mut stream).await.unwrap();
    }
}
