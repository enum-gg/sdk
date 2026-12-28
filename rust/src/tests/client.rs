use std::sync::atomic::{AtomicU32, Ordering};

use serde_json::json;

use super::fake::*;
use crate::{ChartSize, Client, ErrorCode, Server};

#[tokio::test]
async fn reads_every_page() {
    let fake = Fake::new(
        |path| match path {
            "GET /v1/servers?limit=200" => answer(
                200,
                json!({ "servers": [server(json!({}))], "nextCursor": "a b&c" }),
            ),
            "GET /v1/servers?limit=200&cursor=a+b%26c" => page(&[server(json!({ "id": "t" }))]),
            other => panic!("{other}"),
        },
        |_, _| vec![],
    )
    .await;
    let servers = fake.client.list_servers().await.unwrap();
    let ids: Vec<_> = servers.iter().map(|server| &*server.id).collect();
    assert_eq!(ids, ["s", "t"]);
}

#[tokio::test]
async fn every_call_goes_where_it_should() {
    let fake = Fake::new(
        |path| match path {
            "POST /v1/servers" => answer(201, server(json!({}))),
            "DELETE /v1/servers/s" => answer(204, ""),
            "GET /v1/servers/a%2Fb%3Fc" => answer(200, server(json!({ "new": 1 }))),
            "GET /v1/servers/s/uptime" => answer(
                200,
                json!({ "percent24h": 100, "percent7d": 0, "percent30d": null }),
            ),
            "GET /v1/servers/s/players" => answer(
                200,
                json!({ "state": "busy", "count": null, "max": 0, "players": [], "asOf": null }),
            ),
            "GET /v1/events?after=evt_1&limit=5" | "GET /v1/events" => answer(
                200,
                json!({ "events": [], "cursor": id(1), "hasMore": false }),
            ),
            other => panic!("{other}"),
        },
        |_, _| vec![],
    )
    .await;
    let api = &fake.client;
    api.add_server("a:1", Some("EU")).await.unwrap();
    api.remove_server("s").await.unwrap();
    api.get_server("a/b?c").await.unwrap();
    let uptime = api.get_uptime("s").await.unwrap();
    assert_eq!(
        (uptime.percent24h, uptime.percent7d, uptime.percent30d),
        (Some(100.0), Some(0.0), None)
    );
    let list = api.get_players("s").await.unwrap();
    assert_eq!((list.count, list.max), (None, Some(0)));
    assert_eq!(list.state.as_str(), "busy");
    api.list_events(Some("evt_1"), Some(5)).await.unwrap();
    assert_eq!(api.list_events(None, None).await.unwrap().cursor, id(1));
    let body = fake.seen.lock().unwrap().bodies[0].clone();
    assert_eq!(body, r#"{"address":"a:1","label":"EU"}"#);
}

#[tokio::test]
async fn a_write_is_tried_again_only_when_it_was_refused_for_being_too_soon() {
    let calls = AtomicU32::new(0);
    let fake = Fake::new(
        move |_| match calls.fetch_add(1, Ordering::SeqCst) {
            0 => problem(429, "rate_limited"),
            1 => answer(201, server(json!({}))),
            2 => problem(503, "unavailable"),
            3 => problem(500, "internal"),
            _ => page(&[]),
        },
        |_, _| vec![],
    )
    .await;
    fake.client.add_server("a:1", None).await.unwrap();
    assert_eq!(fake.calls().len(), 2);
    let err = fake.client.add_server("a:1", None).await.unwrap_err();
    assert_eq!(
        (err.code(), err.status()),
        (&ErrorCode::Unavailable, Some(503))
    );
    assert_eq!(fake.calls().len(), 3);
    fake.client.list_servers().await.unwrap();
    assert_eq!(fake.calls().len(), 5, "a read is");
}

#[tokio::test]
async fn errors_say_what_went_wrong() {
    let fake = Fake::new(
        |path| match path {
            "GET /v1/servers/html" => answer(200, "<html>"),
            "GET /v1/servers/moved" => answer(302, ""),
            "GET /v1/servers/wait" => Answer {
                retry_after: 31,
                ..problem(429, "rate_limited")
            },
            _ => problem(422, "too_shy"),
        },
        |_, _| vec![],
    )
    .await;
    let get = async |id| fake.client.get_server(id).await.unwrap_err();
    assert_eq!(get("html").await.code(), &ErrorCode::Internal);
    assert_eq!(
        get("moved").await.status(),
        Some(302),
        "the key goes nowhere else"
    );
    assert_eq!(get("wait").await.retry_after().unwrap().as_secs(), 31);
    assert_eq!(get("new").await.code(), &ErrorCode::Other("too_shy".into()));
    assert_eq!(fake.calls().len(), 4, "none of them again");

    let gone = Client::with_url("k", "http://127.0.0.1:1").unwrap();
    let err = gone.remove_server("s").await.unwrap_err();
    assert_eq!((err.code(), err.status()), (&ErrorCode::Unreachable, None));
}

#[test]
fn the_key_stays_out_of_logs_and_off_plain_http() {
    let client = Client::new("enum_secret").unwrap();
    assert!(!format!("{client:?} {:?}", client.stream()).contains("secret"));
    for url in [
        "http://api.enum.gg",
        "http://localhost.evil.example",
        "ftp://localhost",
        "x",
    ] {
        let err = Client::with_url("k", url).unwrap_err();
        assert_eq!(err.code(), &ErrorCode::InvalidOptions, "{url}");
    }
    for url in [
        "https://api.enum.gg",
        "http://localhost:1",
        "http://[::1]:1",
    ] {
        Client::with_url("k", url).unwrap();
    }
    for key in ["", " ", "a\nb"] {
        assert!(Client::new(key).is_err());
    }
}

#[test]
fn chart_addresses() {
    let server: Server = serde_json::from_value(server(json!({}))).unwrap();
    let chart = server.chart().size(ChartSize::Small).background("#1a2b3c");
    let chart = chart.color("ff0000").hours(12).title(false);
    assert_eq!(
        chart.size(ChartSize::Large).version("evt_1").url(),
        "https://api.enum.gg/v1/charts/abc.png?background=1a2b3c&color=ff0000&hours=12&title=off&size=large&v=evt_1"
    );
    let plain = server.chart().url();
    let minute = plain.strip_prefix("https://api.enum.gg/v1/charts/abc.png?v=");
    minute.unwrap().parse::<u64>().unwrap();
}
