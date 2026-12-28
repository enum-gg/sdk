//! Receives events from an Enum webhook and checks that they are ours.
use std::{
    collections::HashSet,
    env,
    sync::{Arc, LazyLock, Mutex},
};

use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use serde_json::Value;
use standardwebhooks::Webhook;

/// Ids we have handled: the same event can come twice.
static SEEN: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);

async fn receive(
    State(webhook): State<Arc<Webhook>>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    // Checks the signature and that the request is not an old copy.
    if webhook.verify(&body, &headers).is_err() {
        return StatusCode::BAD_REQUEST;
    }
    let Ok(event) = serde_json::from_slice::<Value>(&body) else {
        return StatusCode::BAD_REQUEST;
    };
    // Answer first and do slow work in a task. Once answered it is not sent
    // again: if you must not lose one, save it first.
    tokio::spawn(async move {
        let id = event["id"].as_str().unwrap_or_default().to_owned();
        if !SEEN.lock().unwrap().insert(id) {
            return;
        }
        if event["type"] == "webhook.test" {
            println!("The test event arrived. It works.");
        }
        if event["type"] == "server.offline" && event["data"]["reason"] != "sleeping" {
            let server = &event["server"];
            let name = server["label"].as_str().or(server["name"].as_str());
            println!("{} went offline", name.unwrap_or("A server"));
        }
    });
    StatusCode::NO_CONTENT
}

#[tokio::main]
async fn main() {
    let secret = env::var("ENUM_WEBHOOK_SECRET").expect("set ENUM_WEBHOOK_SECRET");
    let webhook = Webhook::new(&secret).expect("the secret starts with whsec_");
    let app = Router::new()
        .route("/enum", post(receive))
        .with_state(Arc::new(webhook));
    let port = env::var("PORT").unwrap_or("3000".into());
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{port}"))
        .await
        .expect("port is free");
    println!("Waiting for events on port {port}, at /enum");
    axum::serve(listener, app).await.expect("server runs");
}
