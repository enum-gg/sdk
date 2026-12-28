use std::{env, fmt, sync::Arc, time::Duration};

use reqwest::{Method, header, redirect};
use rustls::{ClientConfig, RootCertStore, crypto::aws_lc_rs};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{net::TcpStream, time::sleep};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
    tungstenite::{self, client::IntoClientRequest, http::HeaderValue},
};
use url::{Host, Url};

use crate::{Error, ErrorCode, EventPage, PlayerList, Server, StreamBuilder, Uptime};

const API: &str = "https://api.enum.gg";
const USER_AGENT: &str = concat!("enum-sdk-rust/", env!("CARGO_PKG_VERSION"));
const TIMEOUT: Duration = Duration::from_secs(60); // adding a server waits for it to answer
const TRIES: u32 = 3;
const LONGEST_WAIT: Duration = Duration::from_secs(30);

pub(crate) type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// The API, with the key of one project. Cloning it is cheap.
///
/// A call waits and tries again, three times in all, where that helps: when you
/// were too fast, and for reads also when the API or the network failed.
#[derive(Clone)]
pub struct Client(Arc<Inner>);

struct Inner {
    http: reqwest::Client,
    tls: Arc<ClientConfig>,
    base: Url,
    bearer: HeaderValue,
}

// Without the key, so that logging a client does not print it.
impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut out = f.debug_struct("Client");
        out.field("url", &self.0.base.as_str())
            .finish_non_exhaustive()
    }
}

impl Client {
    /// Reads the key from `ENUM_KEY`, and the address of the API from `ENUM_URL`
    /// if that is set. Make a key at <https://enum.gg/console/developers>.
    pub fn from_env() -> Result<Self, Error> {
        let key = env::var("ENUM_KEY").unwrap_or_default();
        let url = env::var("ENUM_URL").unwrap_or_default();
        Self::with_url(&key, if url.is_empty() { API } else { &url })
    }

    /// Takes the key from you. Keep it on your server, never in a game client or
    /// a web page.
    pub fn new(key: &str) -> Result<Self, Error> {
        Self::with_url(key, API)
    }

    /// With another address for the API, for a test. It must be https, or your
    /// key would be sent in the clear, unless it is this machine.
    pub fn with_url(key: &str, url: &str) -> Result<Self, Error> {
        let wrong = |message: &str| Error::new(ErrorCode::InvalidOptions, message);
        if key.trim().is_empty() {
            return Err(wrong("No Enum API key. Set ENUM_KEY, or pass one."));
        }
        let mut bearer = HeaderValue::from_str(&format!("Bearer {}", key.trim()))
            .map_err(|_| wrong("The Enum API key has characters that no key has."))?;
        bearer.set_sensitive(true);

        let mut base = Url::parse(url)
            .map_err(|err| wrong("The address of the API is not a URL.").because(err))?;
        let here = match base.host() {
            Some(Host::Domain(name)) => name == "localhost",
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            None => false,
        };
        if base.scheme() != "https" && !(base.scheme() == "http" && here) {
            return Err(wrong(
                "The address of the API must be https, or your key would be sent in the clear.",
            ));
        }
        base.set_path("");
        base.set_query(None);
        base.set_fragment(None);

        let failed = |err| wrong("TLS could not be set up.").because(err);
        let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        // Names its provider, because rustls panics when it has to choose between two, and
        // another crate in the program may bring ring.
        let tls = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(failed)?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let http = reqwest::Client::builder()
            .use_preconfigured_tls(tls.clone())
            .user_agent(USER_AGENT)
            .timeout(TIMEOUT)
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|err| wrong("The HTTP client could not be set up.").because(err))?;
        Ok(Self(Arc::new(Inner {
            http,
            tls: Arc::new(tls),
            base,
            bearer,
        })))
    }

    /// Every server in the project, with its latest state.
    pub async fn list_servers(&self) -> Result<Vec<Server>, Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Page {
            servers: Vec<Server>,
            next_cursor: Option<String>,
        }
        let mut url = self.url(&["v1", "servers"]);
        url.query_pairs_mut().append_pair("limit", "200");
        let mut all = Vec::new();
        let mut next = url.clone();
        loop {
            let page: Page = self.read(next).await?;
            all.extend(page.servers);
            let Some(cursor) = page.next_cursor else {
                return Ok(all);
            };
            next = url.clone();
            next.query_pairs_mut().append_pair("cursor", &cursor);
        }
    }

    /// One server, with its latest state.
    pub async fn get_server(&self, id: &str) -> Result<Server, Error> {
        self.read(self.url(&["v1", "servers", id])).await
    }

    /// Adds a server by the address players join, or anything else the Enum bot
    /// takes. It waits for the server to answer, so this can take up to half a
    /// minute, and fails with [`ErrorCode::NoAnswer`] when nothing does. Adding
    /// one twice is safe, and `label` replaces the one it had.
    pub async fn add_server(&self, address: &str, label: Option<&str>) -> Result<Server, Error> {
        #[derive(Serialize)]
        struct AddServer<'a> {
            address: &'a str,
            label: Option<&'a str>,
        }
        let body = serde_json::to_vec(&AddServer { address, label })
            .map_err(|err| Error::new(ErrorCode::InvalidOptions, "Not text.").because(err))?;
        let url = self.url(&["v1", "servers"]);
        parse(&self.call(Method::POST, url, Some(body)).await?)
    }

    /// Takes a server out of the project. Its events stop at once.
    pub async fn remove_server(&self, id: &str) -> Result<(), Error> {
        let url = self.url(&["v1", "servers", id]);
        self.call(Method::DELETE, url, None).await?;
        Ok(())
    }

    /// Uptime in percent.
    pub async fn get_uptime(&self, id: &str) -> Result<Uptime, Error> {
        self.read(self.url(&["v1", "servers", id, "uptime"])).await
    }

    /// Who is on now. To follow it, use [`Track::Players`](crate::Track::Players),
    /// which reads this once and then changes with events.
    pub async fn get_players(&self, id: &str) -> Result<PlayerList, Error> {
        self.read(self.url(&["v1", "servers", id, "players"])).await
    }

    /// Events after an id or cursor you have, up to 7 days old. Without `after`
    /// you get only a cursor for now. `limit` is 100 unless you say otherwise,
    /// and at most 500. For live events use [`stream`](Self::stream).
    pub async fn list_events(
        &self,
        after: Option<&str>,
        limit: Option<u32>,
    ) -> Result<EventPage, Error> {
        let mut url = self.url(&["v1", "events"]);
        if let Some(after) = after {
            url.query_pairs_mut().append_pair("after", after);
        }
        if let Some(limit) = limit {
            url.query_pairs_mut()
                .append_pair("limit", &limit.to_string());
        }
        self.read(url).await
    }

    /// Live events. Choose what you want, then call
    /// [`start`](StreamBuilder::start).
    pub fn stream(&self) -> StreamBuilder {
        StreamBuilder::new(self.clone())
    }

    pub(crate) async fn open_socket(&self) -> Result<Socket, Error> {
        let mut url = self.url(&["v1", "stream"]);
        let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
        let failed = || Error::new(ErrorCode::Unreachable, "Could not open the event stream.");
        url.set_scheme(scheme).map_err(|()| failed())?;
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|err| failed().because(err))?;
        let headers = request.headers_mut();
        headers.insert(header::AUTHORIZATION, self.0.bearer.clone());
        headers.insert(header::USER_AGENT, HeaderValue::from_static(USER_AGENT));
        let tls = Connector::Rustls(self.0.tls.clone());
        match connect_async_tls_with_config(request, None, true, Some(tls)).await {
            Ok((socket, _)) => Ok(socket),
            Err(tungstenite::Error::Http(res)) => {
                let body = res.body().as_deref().unwrap_or_default();
                let wait = retry_after(res.headers());
                Err(Error::answered(res.status().as_u16(), wait, body))
            }
            Err(err) => Err(failed().because(err)),
        }
    }

    fn url(&self, path: &[&str]) -> Url {
        let mut url = self.0.base.clone();
        // An http address always has a path to change.
        if let Ok(mut segments) = url.path_segments_mut() {
            segments.clear().extend(path);
        }
        url
    }

    async fn read<T: DeserializeOwned>(&self, url: Url) -> Result<T, Error> {
        parse(&self.call(Method::GET, url, None).await?)
    }

    async fn call(
        &self,
        method: Method,
        url: Url,
        body: Option<Vec<u8>>,
    ) -> Result<Vec<u8>, Error> {
        let read = method == Method::GET;
        let mut attempt = 1;
        loop {
            let last = attempt == TRIES;
            let pause = Duration::from_millis(500) * attempt;
            attempt += 1;
            let (status, retry_after, answer) = match self.send(&method, &url, &body).await {
                Ok(answered) => answered,
                Err(err) => {
                    // A repeated write could do its work twice.
                    if last || !read {
                        let message = "Could not reach the Enum API.";
                        return Err(Error::new(ErrorCode::Unreachable, message).because(err));
                    }
                    sleep(pause).await;
                    continue;
                }
            };
            if (200..300).contains(&status) {
                return Ok(answer);
            }
            // A 429 did nothing, so even a write may be sent again.
            let again = status == 429 || (status >= 500 && read);
            let wait = retry_after.unwrap_or_default();
            if last || !again || wait > LONGEST_WAIT {
                return Err(Error::answered(status, retry_after, &answer));
            }
            // Spread out, so calls refused together do not come back together.
            sleep(wait.max(pause) + jitter(Duration::from_millis(500))).await;
        }
    }

    async fn send(
        &self,
        method: &Method,
        url: &Url,
        body: &Option<Vec<u8>>,
    ) -> reqwest::Result<(u16, Option<Duration>, Vec<u8>)> {
        let mut request = self.0.http.request(method.clone(), url.clone());
        request = request.header(header::AUTHORIZATION, self.0.bearer.clone());
        if let Some(body) = body {
            request = request
                .header(header::CONTENT_TYPE, "application/json")
                .body(body.clone());
        }
        let res = request.send().await?;
        let (status, wait) = (res.status().as_u16(), retry_after(res.headers()));
        Ok((status, wait, res.bytes().await?.to_vec()))
    }
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(body).map_err(|err| {
        let message = "The Enum API sent an answer that could not be read.";
        Error::new(ErrorCode::Internal, message).because(err)
    })
}

fn retry_after(headers: &header::HeaderMap) -> Option<Duration> {
    let seconds: u64 = headers
        .get(header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .parse()
        .ok()?;
    let day = 24 * 60 * 60;
    (seconds > 0).then(|| Duration::from_secs(seconds.min(day)))
}

/// A random part of `most`.
pub(crate) fn jitter(most: Duration) -> Duration {
    use std::hash::{BuildHasher, RandomState};
    // The standard library has no random numbers, but every one of these differs.
    let random = RandomState::new().hash_one(0) as u32;
    most.mul_f64(f64::from(random) / f64::from(u32::MAX))
}
