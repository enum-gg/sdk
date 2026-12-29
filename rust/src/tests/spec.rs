use std::{fs, path::Path};

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{
    Error, ErrorCode, Event, EventData, EventPage, EventType, PlayerList, Server, Uptime,
    WebhookTest, session::Message,
};

fn read<T: DeserializeOwned>(text: &str) -> T {
    serde_json::from_str(text).unwrap()
}

/// A field lost on the way would be missing from what we write.
fn same<T: DeserializeOwned + serde::Serialize>(text: &str) {
    let mut ours = serde_json::to_value(read::<T>(text)).unwrap();
    let mut theirs: Value = read(text);
    for value in [&mut ours, &mut theirs] {
        whole_numbers(value);
    }
    assert_eq!(ours, theirs);
}

/// 100 and 100.0 are the same number.
fn whole_numbers(value: &mut Value) {
    match value {
        Value::Number(n) => *value = n.as_f64().into(),
        Value::Array(all) => all.iter_mut().for_each(whole_numbers),
        Value::Object(all) => all.values_mut().for_each(whole_numbers),
        _ => {}
    }
}

fn event(text: &str) -> EventType {
    let event: Event = read(text);
    assert!(!matches!(event.data, EventData::Other(_)), "{event:?}");
    event.event_type()
}

#[test]
fn every_published_example_is_understood() {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../pkg/publicapi/spec/examples");
    let Ok(files) = fs::read_dir(folder) else {
        return; // outside Enum's own repository there are none
    };
    let mut seen = 0;
    for file in files {
        let path = file.unwrap().path();
        let text = fs::read_to_string(&path).unwrap();
        let text = text.as_str();
        let name = path.file_name().unwrap().to_str().unwrap();
        println!("{name}");
        match name {
            "ChangeEvent.json" => assert_eq!(event(text), EventType::MapChanged),
            "FirstPlayerEvent.json" => assert_eq!(event(text), EventType::FirstPlayer),
            "OfflineEvent.json" => assert_eq!(event(text), EventType::Offline),
            "OnlineEvent.json" => assert_eq!(event(text), EventType::Online),
            "PlayersEvent.json" => assert_eq!(event(text), EventType::PlayersChanged),
            "RosterEvent.json" => assert_eq!(event(text), EventType::PlayersJoined),
            "ScoreboardEvent.json" => {
                let EventData::ScoreboardChanged(board) = read::<Event>(text).data else {
                    panic!("not a scoreboard");
                };
                let last = board.rows.unwrap().pop().unwrap();
                assert_eq!((last.score, last.ping_ms), (Some(0), None), "0 is not null");
            }
            "EventList.json" => assert_eq!(read::<EventPage>(text).events.len(), 3),
            "PlayerList.json" => same::<PlayerList>(text),
            "Server.json" => same::<Server>(text),
            "Uptime.json" => same::<Uptime>(text),
            "ServerList.json" => {
                let page: Value = read(text);
                same::<Vec<Server>>(&page["servers"].to_string());
            }
            "WebhookTest.json" => assert_eq!(read::<WebhookTest>(text).id, "test_k3v9x2m7qhza"),
            "EventMessage.json" => assert!(matches!(read(text), Message::Event { .. })),
            "ResyncRequired.json" => assert!(matches!(read(text), Message::ResyncRequired { .. })),
            "StreamError.json" => assert!(matches!(read(text), Message::Error { .. })),
            "Subscribed.json" => assert!(matches!(read(text), Message::Subscribed { .. })),
            "Error.json" => {
                let err = Error::answered(422, None, text.as_bytes());
                assert_eq!(err.code(), &ErrorCode::NoAnswer);
            }
            // What we send. The fake API and the real one check that.
            "AddServer.json" | "Subscribe.json" => {}
            other => panic!("{other} is not read here yet"),
        }
        seen += 1;
    }
    assert!(seen >= 20);
}
