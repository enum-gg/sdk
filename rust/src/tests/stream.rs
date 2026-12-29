use std::{
    fs,
    sync::atomic::{AtomicBool, AtomicU32, Ordering},
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

use super::fake::*;
use crate::{ErrorCode, EventData, EventType, Track, Update, client::jitter, session::pause};

fn map_of(data: &EventData) -> &str {
    match data {
        EventData::MapChanged(change) => change.current.as_deref().unwrap(),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn resumes_from_the_last_finished_event_across_a_drop_and_a_restart() {
    let fake = Fake::stream(|connection, m| match connection {
        1 => vec![subscribed(m), map(1), map(2), Do::Close(1001)],
        2 => vec![subscribed(m), map(3), map(4)],
        _ => vec![subscribed(m), map(4)],
    })
    .await;
    let path = temp("resumes");
    let mut stream = quick(fake.client.stream()).cursor_file(&path).start();
    let mut got = Vec::new();
    while got.len() < 4 {
        let event = next_event(&mut stream).await;
        got.push(map_of(&event.data).to_owned());
        let saved = fs::read_to_string(&path).unwrap();
        assert_ne!(saved, event.id, "not finished yet, so not saved");
        sleep(Duration::from_millis(30)).await; // slower than the drop
    }
    assert_eq!(got, ["m1", "m2", "m3", "m4"]);
    assert_eq!(stream.cursor(), Some(&*id(4)));
    drop(stream); // a crash while handling the last one

    assert_eq!(fs::read_to_string(&path).unwrap(), id(3));
    let mut stream = quick(fake.client.stream()).cursor_file(&path).start();
    assert_eq!(next_event(&mut stream).await.id, id(4), "so it comes again");
    stream.close().await.unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), id(4));
    assert_eq!(fake.afters(), [Value::Null, json!(id(2)), json!(id(3))]);
    let headers = fake.seen.lock().unwrap().headers.clone();
    assert!(
        headers.contains("authorization: bearer enum_test_secret"),
        "{headers}"
    );
    assert!(headers.contains("user-agent: enum-sdk-rust/"), "{headers}");
}

#[tokio::test]
async fn a_cursor_of_your_own() {
    let fake = Fake::stream(|_, m| vec![subscribed(m), map(8)]).await;
    let mut stream = fake.client.stream().after(id(7)).start();
    connected(&mut stream).await;
    next_event(&mut stream).await;
    assert_eq!(stream.cursor(), Some(&*id(8)));
    assert_eq!(fake.afters(), [json!(id(7))]);
}

#[tokio::test]
async fn a_cursor_file_that_cannot_be_used() {
    let fake = Fake::stream(|_, m| vec![subscribed(m), map(1)]).await;
    let path = temp("unusable");
    fs::create_dir(&path).unwrap();
    let mut stream = fake.client.stream().cursor_file(&path).start();
    let err = next(&mut stream).await.unwrap_err();
    assert_eq!(err.code(), &ErrorCode::CursorFile);
    assert_eq!(fake.connections(), 0, "starting from now would skip events");

    let path = path.join("no/such/folder.txt");
    let mut stream = fake.client.stream().cursor_file(&path).start();
    connected(&mut stream).await;
    let Update::Problem(err) = next(&mut stream).await.unwrap() else {
        panic!("not told");
    };
    assert_eq!(err.code(), &ErrorCode::CursorFile);
    next_event(&mut stream).await;
}

#[tokio::test]
async fn hands_over_every_server_when_the_cursor_is_too_old() {
    let fake = Fake::new(
        |path| match path {
            "GET /v1/stream" => answer(101, ""),
            _ => page(&[server(json!({})), server(json!({ "id": "other" }))]),
        },
        |_, _| vec![resync(9)],
    )
    .await;
    for track in [None, Some(Track::Servers)] {
        let mut stream = fake.client.stream().servers(["s"]);
        if let Some(track) = track {
            stream = stream.track(track);
        }
        let mut stream = stream.start();
        connected(&mut stream).await;
        let Update::Resync(servers) = next(&mut stream).await.unwrap() else {
            panic!("no resync");
        };
        let ids: Vec<_> = servers.iter().map(|server| &*server.id).collect();
        assert_eq!(ids, ["s"]);
        assert_eq!(stream.cursor(), Some(&*id(9)));
    }
    assert_eq!(fake.calls().len(), 2, "one read each");
}

#[tokio::test]
async fn a_cursor_can_get_too_old_in_the_middle_of_catching_up() {
    let reads = AtomicU32::new(0);
    let fake = Fake::new(
        move |path| match path {
            "GET /v1/stream" => answer(101, ""),
            _ => match reads.fetch_add(1, Ordering::SeqCst) {
                0 => page(&[server(json!({}))]),
                _ => page(&[server(json!({ "map": "later", "lastCheckedAt": at(40) }))]),
            },
        },
        |_, m| vec![subscribed(m), map(4), resync(9), map(10)],
    )
    .await;
    let stream = fake.client.stream().after(id(3)).track(Track::Servers);
    let mut stream = stream.start();
    assert_eq!(next_event(&mut stream).await.id, id(4));
    assert_eq!(stream.servers()["s"].map.as_deref(), Some("now"));
    let Update::Resync(servers) = next(&mut stream).await.unwrap() else {
        panic!("no resync");
    };
    assert_eq!(servers[0].map.as_deref(), Some("later"));
    assert_eq!(stream.servers()["s"].map.as_deref(), Some("later"));
    assert_eq!(stream.cursor(), Some(&*id(9)));
    assert_eq!(next_event(&mut stream).await.id, id(10));
    assert_eq!(fake.connections(), 1);
}

#[tokio::test]
async fn keeps_its_place_until_the_servers_were_read_after_a_gap() {
    let ready = AtomicBool::new(false);
    let fake = Fake::new(
        move |path| match path {
            "GET /v1/stream" => answer(101, ""),
            // One call tries three times.
            _ if ready.swap(true, Ordering::SeqCst) => page(&[server(json!({}))]),
            _ => Answer {
                retry_after: 60,
                ..problem(503, "unavailable")
            },
        },
        |_, _| vec![resync(9)],
    )
    .await;
    let path = temp("place");
    fs::write(&path, id(3)).unwrap();
    let mut builder = quick(fake.client.stream()).cursor_file(&path);
    builder.timing.first_wait = Duration::from_millis(5);
    let mut stream = builder.start();
    connected(&mut stream).await;
    let Update::Disconnected(why) = next(&mut stream).await.unwrap() else {
        panic!("went on without the servers");
    };
    assert_eq!(why.status(), Some(503));
    assert_eq!(why.retry_after(), Some(Duration::from_secs(60)));
    assert_eq!(fs::read_to_string(&path).unwrap(), id(3));
}

#[tokio::test]
async fn a_key_that_may_not_read_servers_does_not_reconnect_for_ever_after_a_gap() {
    let fake = Fake::new(
        |path| match path {
            "GET /v1/stream" => answer(101, ""),
            _ => problem(403, "missing_scope"),
        },
        |_, _| vec![resync(9), map(10)],
    )
    .await;
    let mut stream = quick(fake.client.stream()).start();
    connected(&mut stream).await;
    let Update::Problem(err) = next(&mut stream).await.unwrap() else {
        panic!("not told");
    };
    assert_eq!(err.code(), &ErrorCode::MissingScope);
    assert_eq!(stream.cursor(), Some(&*id(9)));
    next_event(&mut stream).await;
    assert_eq!(fake.connections(), 1);
}

#[tokio::test]
async fn skips_duplicates_and_passes_on_what_it_does_not_know() {
    let fake = Fake::stream(|_, m| {
        vec![
            Do::Send(json!({ "type": "hello" })),
            subscribed(m),
            map(1),
            map(1),
            Do::Send(json!({ "type": "weather", "sky": "blue" })),
            event(2, 1, "server.repainted", json!({ "color": "red" })),
            event(
                3,
                1,
                "server.offline",
                json!({ "reason": "raptured", "by": 1 }),
            ),
            event(4, 1, "server.players_changed", json!({ "players": "many" })),
            Do::Text("not json"),
            map(5),
        ]
    })
    .await;
    let mut stream = fake.client.stream().start();
    connected(&mut stream).await;
    assert_eq!(next_event(&mut stream).await.id, id(1));

    let event = next_event(&mut stream).await;
    assert_eq!(
        event.event_type(),
        EventType::Other("server.repainted".into())
    );
    let EventData::Other(other) = event.data else {
        panic!("{event:?}");
    };
    assert_eq!(other.data["color"], "red");

    let event = next_event(&mut stream).await;
    let EventData::Offline(offline) = event.data else {
        panic!("{event:?}");
    };
    assert_eq!(offline.reason.as_str(), "raptured");

    let event = next_event(&mut stream).await;
    assert!(matches!(event.data, EventData::Other(_)), "{event:?}");
    assert_eq!(event.event_type(), EventType::PlayersChanged);

    assert!(matches!(next(&mut stream).await, Ok(Update::Problem(_))));
    assert_eq!(next_event(&mut stream).await.id, id(5));
    assert_eq!(fake.connections(), 1);
}

#[tokio::test]
async fn notices_a_connection_that_died_in_silence() {
    let once = AtomicBool::new(false);
    // The first connection answers once and then never again.
    let fake = Fake::stream(move |connection, m| {
        if connection == 1 && once.swap(true, Ordering::SeqCst) {
            return vec![];
        }
        vec![subscribed(m)]
    })
    .await;
    let mut builder = quick(fake.client.stream());
    builder.timing.heartbeat = Duration::from_millis(40);
    builder.timing.silence = Duration::from_millis(120);
    let mut stream = builder.start();
    connected(&mut stream).await;
    assert!(matches!(
        next(&mut stream).await,
        Ok(Update::Disconnected(_))
    ));
    connected(&mut stream).await;
    // Answered heartbeats keep it.
    assert!(
        timeout(Duration::from_millis(400), stream.next())
            .await
            .is_err()
    );
    assert_eq!(fake.connections(), 2);
}

#[tokio::test]
async fn an_api_that_never_answers() {
    let fake = Fake::stream(|_, _| vec![]).await;
    let mut builder = quick(fake.client.stream());
    builder.timing.connect = Duration::from_millis(50);
    let mut stream = builder.start();
    for _ in 0..2 {
        assert!(matches!(
            next(&mut stream).await,
            Ok(Update::Disconnected(_))
        ));
    }
    stream.close().await.unwrap();
}

#[tokio::test]
async fn a_refused_key_is_an_error_and_not_an_endless_retry() {
    for (status, code) in [(401, ErrorCode::InvalidKey), (403, ErrorCode::MissingScope)] {
        let word = code.to_string();
        let fake = Fake::new(move |_| problem(status, &word), |_, _| vec![]).await;
        let mut stream = quick(fake.client.stream()).start();
        let err = next(&mut stream).await.unwrap_err();
        assert_eq!((err.code(), err.status()), (&code, Some(status)));
        assert_eq!(
            next(&mut stream).await.unwrap_err().code(),
            &code,
            "and again"
        );
        assert_eq!(fake.connections(), 1);
    }
}

#[tokio::test]
async fn a_revoked_key_ends_the_stream() {
    let fake = Fake::stream(|_, m| vec![subscribed(m), map(1), Do::Close(4001)]).await;
    let mut stream = quick(fake.client.stream()).start();
    connected(&mut stream).await;
    next_event(&mut stream).await;
    let err = next(&mut stream).await.unwrap_err();
    assert_eq!(
        (err.code(), err.status()),
        (&ErrorCode::InvalidKey, Some(401))
    );
    assert_eq!(fake.connections(), 1);
}

#[tokio::test]
async fn refused_options_end_it_only_when_they_never_worked() {
    let refused = || json!({ "type": "error", "error": "unknown_server", "message": "No x." });
    let fake = Fake::stream(move |_, _| vec![Do::Send(refused())]).await;
    let mut stream = quick(fake.client.stream()).servers(["x"]).start();
    let err = next(&mut stream).await.unwrap_err();
    assert_eq!(
        (err.code(), err.message()),
        (&ErrorCode::UnknownServer, "No x.")
    );
    assert_eq!(fake.connections(), 1);

    // The server was taken out of the project and put back.
    let fake = Fake::stream(move |connection, m| match connection {
        1 => vec![subscribed(m), Do::Close(1001)],
        2 => vec![Do::Send(refused())],
        _ => vec![subscribed(m)],
    })
    .await;
    let mut stream = quick(fake.client.stream()).servers(["x"]).start();
    connected(&mut stream).await;
    assert!(matches!(
        next(&mut stream).await,
        Ok(Update::Disconnected(_))
    ));
    let Update::Disconnected(why) = next(&mut stream).await.unwrap() else {
        panic!("not told");
    };
    assert_eq!(why.code(), &ErrorCode::UnknownServer);
    connected(&mut stream).await;
}

#[tokio::test]
async fn says_why_it_cannot_connect_and_waits_as_long_as_it_is_told() {
    let first = AtomicBool::new(true);
    let fake = Fake::new(
        move |_| match first.swap(false, Ordering::SeqCst) {
            true => Answer {
                retry_after: 1,
                ..problem(429, "rate_limited")
            },
            false => answer(101, ""),
        },
        |connection, m| match connection {
            1 => vec![subscribed(m), Do::Close(1013)],
            _ => vec![subscribed(m)],
        },
    )
    .await;
    let mut builder = quick(fake.client.stream());
    assert_eq!(
        builder.timing.try_later,
        Duration::from_secs(10),
        "the contract"
    );
    builder.timing.try_later = Duration::from_millis(700);
    let mut stream = builder.start();
    let Update::Disconnected(why) = next(&mut stream).await.unwrap() else {
        panic!("not told");
    };
    assert_eq!(
        (why.code(), why.message()),
        (&ErrorCode::RateLimited, "No.")
    );
    connected(&mut stream).await;
    connected(&mut stream).await;
    let at = fake.seen.lock().unwrap().connections.clone();
    assert!(at[1] - at[0] >= Duration::from_secs(1));
    assert!(at[2] - at[1] >= Duration::from_millis(700));
}

#[test]
fn how_long_to_wait() {
    let s = Duration::from_secs;
    assert_eq!(pause(s(2), None, None), (s(1), s(1)));
    assert_eq!(pause(s(2), Some(s(60)), None), (s(60), s(1)));
    assert_eq!(pause(s(2), None, Some(s(10))), (s(10), s(5)));
    assert!((0..100).all(|_| jitter(s(5)) <= s(5)));
    assert!((0..100).any(|_| jitter(s(5)) > s(1)));
}

#[tokio::test]
async fn a_slow_program_loses_nothing() {
    let fake = Fake::stream(|_, m| {
        let after: u32 = m["after"].as_str().map_or(0, |id| id[4..].parse().unwrap());
        let mut all = vec![subscribed(m)];
        all.extend((after + 1..=40).map(map));
        all
    })
    .await;
    let mut builder = quick(fake.client.stream());
    builder.timing.max_waiting = 5;
    let mut stream = builder.start();
    let mut got = Vec::new();
    let mut lost = 0;
    while got.len() < 40 {
        match next(&mut stream).await.unwrap() {
            Update::Event(event) => {
                if got.len() < 2 {
                    sleep(Duration::from_millis(60)).await;
                }
                got.push(event.id);
            }
            Update::Disconnected(why) => {
                assert!(why.message().contains("slower"), "{why}");
                lost += 1;
            }
            _ => {}
        }
    }
    assert_eq!(got, (1..=40).map(id).collect::<Vec<_>>());
    assert!(lost > 0);
}

#[tokio::test]
async fn next_can_be_cancelled() {
    let fake = Fake::stream(|_, m| {
        let mut all = vec![subscribed(m)];
        all.extend((1..=200).map(map));
        all
    })
    .await;
    let path = temp("cancelled");
    let mut stream = fake.client.stream().cursor_file(&path).start();
    let mut got = Vec::new();
    let end = Instant::now() + Duration::from_secs(8);
    while got.len() < 200 && Instant::now() < end {
        let soon = Duration::from_micros(got.len() as u64 % 7 * 30);
        if let Ok(Ok(Update::Event(event))) = timeout(soon, stream.next()).await {
            got.push(event.id);
        }
    }
    assert_eq!(got, (1..=200).map(id).collect::<Vec<_>>());
    stream.close().await.unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), id(200));
}

#[tokio::test]
async fn asks_for_names_only_when_you_want_them() {
    let asked = async |events: Option<Vec<EventType>>, track: Option<Track>| {
        let fake = Fake::stream(|_, m| vec![subscribed(m)]).await;
        let mut stream = fake.client.stream();
        if let Some(events) = events {
            stream = stream.events(events);
        }
        if let Some(track) = track {
            stream = stream.track(track);
        }
        connected(&mut stream.start()).await;
        fake.asked()
    };
    let has = |asked: &Value, word: &str| asked.as_array().unwrap().contains(&json!(word));

    assert_eq!(asked(None, None).await, Value::Null);
    assert_eq!(asked(None, Some(Track::Servers)).await, Value::Null);
    let offline = vec![EventType::Offline];
    assert_eq!(
        asked(Some(offline.clone()), None).await,
        json!(["server.offline"])
    );
    assert_eq!(
        asked(Some(offline.clone()), Some(Track::Servers)).await,
        Value::Null
    );
    let players = asked(Some(offline), Some(Track::Players)).await;
    assert!(has(&players, "server.players_left") && has(&players, "server.map_changed"));
    assert!(!has(&players, "server.scoreboard_changed"));
    let left = asked(Some(vec![EventType::PlayersLeft]), Some(Track::Servers)).await;
    assert!(has(&left, "server.players_left") && has(&left, "server.online"));
    let scores = asked(None, Some(Track::Scoreboards)).await;
    assert_eq!(scores.as_array().unwrap().len(), 11);
}

#[test]
fn without_a_runtime_it_says_so() {
    let client = crate::Client::new("k").unwrap();
    let mut stream = client.stream().start();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let err = runtime.block_on(stream.next()).unwrap_err();
    assert_eq!(err.code(), &ErrorCode::InvalidOptions);
}
