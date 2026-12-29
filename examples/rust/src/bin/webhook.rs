//! Receives events from an Enum webhook and checks that they are ours.
use std::{
    collections::HashSet,
    env,
    error::Error,
    sync::{Arc, Mutex},
};

use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use enum_gg::{EventData, OfflineReason, Webhook, verify_webhook};
use tokio::net::TcpListener;

struct Receiver {
    secret: String,
    seen: Mutex<HashSet<String>>, // ids we have handled: the same event can come twice
}

// The signature covers the exact bytes, so take the body as it arrived. axum refuses
// one over 2 MB.
async fn receive(
    State(receiver): State<Arc<Receiver>>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let header = |name: &str| headers.get(name)?.to_str().ok();
    match verify_webhook(&receiver.secret, header, &body) {
        // Answer first, and do the slow part in a task. Once answered it is not sent
        // again: if you must not lose one, save it first.
        Ok(webhook) => {
            tokio::spawn(async move { receiver.handle(webhook) });
            StatusCode::NO_CONTENT
        }
        Err(err) => {
            eprintln!("{err}");
            StatusCode::BAD_REQUEST
        }
    }
}

impl Receiver {
    fn handle(&self, webhook: Webhook) {
        let event = match webhook {
            Webhook::Test(_) => return println!("The test event arrived. It works."),
            Webhook::Event(event) => event,
            _ => return,
        };
        let name = event.server.display_name();
        if !self.seen.lock().unwrap().insert(event.id.clone()) {
            return;
        }
        match &event.data {
            // A free host putting an empty server to sleep is not an outage.
            EventData::Offline(offline) if offline.reason == OfflineReason::Sleeping => {}
            EventData::Offline(_) => println!("{name} went offline"),
            _ => {}
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let secret = env::var("ENUM_WEBHOOK_SECRET").unwrap_or_default();
    if secret.is_empty() {
        return Err("Set ENUM_WEBHOOK_SECRET first".into());
    }
    let seen = Mutex::default();
    let app = Router::new()
        .route("/enum", post(receive))
        .with_state(Arc::new(Receiver { secret, seen }));

    let port = env::var("PORT").unwrap_or("3000".into());
    let listener = TcpListener::bind(format!("0.0.0.0:{port}")).await?;
    println!("Waiting for events on port {port}, at /enum");
    axum::serve(listener, app).await?;
    Ok(())
}
