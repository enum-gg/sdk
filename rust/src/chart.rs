use std::time::{SystemTime, UNIX_EPOCH};

use url::form_urlencoded::Serializer;

use crate::Server;

/// How big a chart is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ChartSize {
    /// 400 by 150.
    Small,
    /// 600 by 200.
    Medium,
    /// 800 by 300.
    Large,
}

impl Server {
    /// The address of a picture of the last day's players, for an embed or a web
    /// page. Enum draws and hosts it, and it needs no key. It stops working when
    /// the server leaves your project.
    pub fn chart(&self) -> Chart {
        Chart {
            url: self.chart_url.clone(),
            options: Vec::new(),
            version: None,
        }
    }
}

/// Options for a chart. End with [`url`](Self::url).
#[derive(Debug, Clone)]
#[must_use = "call .url() for the address"]
pub struct Chart {
    url: String,
    options: Vec<(&'static str, String)>,
    version: Option<String>,
}

impl Chart {
    /// Medium unless you say otherwise.
    pub fn size(self, size: ChartSize) -> Self {
        let size = match size {
            ChartSize::Small => "small",
            ChartSize::Medium => "medium",
            ChartSize::Large => "large",
        };
        self.with("size", size)
    }

    /// `dark` unless you say otherwise, `light`, `transparent`, or six hex
    /// digits such as `1a2b3c`.
    pub fn background(self, background: &str) -> Self {
        self.with("background", background.trim_start_matches('#'))
    }

    /// The bars, as six hex digits such as `5865f2`.
    pub fn color(self, color: &str) -> Self {
        self.with("color", color.trim_start_matches('#'))
    }

    /// How far back to go: 6, 12 or 24, which is the default.
    pub fn hours(self, hours: u8) -> Self {
        self.with("hours", hours)
    }

    /// The line of text above the bars. On unless you turn it off.
    pub fn title(self, show: bool) -> Self {
        self.with("title", if show { "on" } else { "off" })
    }

    /// Discord keeps a picture for as long as its address is the same, so this
    /// changes the address. Left out, it is the current minute. Pass the id of
    /// an event to change it only when something happened.
    pub fn version(mut self, version: &str) -> Self {
        self.version = Some(version.to_owned());
        self
    }

    /// The address, with these options.
    pub fn url(self) -> String {
        let version = self.version.unwrap_or_else(|| {
            let now = SystemTime::now().duration_since(UNIX_EPOCH);
            (now.unwrap_or_default().as_secs() / 60).to_string()
        });
        let mut query = Serializer::new(String::new());
        query.extend_pairs(self.options).append_pair("v", &version);
        let joint = if self.url.contains('?') { '&' } else { '?' };
        format!("{}{joint}{}", self.url, query.finish())
    }

    fn with(mut self, name: &'static str, value: impl ToString) -> Self {
        self.options.retain(|(held, _)| *held != name);
        self.options.push((name, value.to_string()));
        self
    }
}
