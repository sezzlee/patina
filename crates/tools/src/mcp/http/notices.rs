use std::sync::{
    OnceLock,
    atomic::{AtomicU32, Ordering},
};

use serde_json::Value;
use tokio::sync::watch;
use zeroize::Zeroizing;

use super::Session;

/// A server's progress on the request in flight.
#[derive(Clone, Debug, PartialEq)]
pub struct Progress {
    pub progress: f64,
    pub total: Option<f64>,
    pub message: Option<String>,
}

pub(super) const PROGRESS_MESSAGE_CHARS: usize = 256;
pub(super) const LOG_LEVELS: [&str; 8] = [
    "debug",
    "info",
    "notice",
    "warning",
    "error",
    "critical",
    "alert",
    "emergency",
];

/// What a server says between a request and its response. Progress for this session's
/// token is kept for the caller; a log message is only counted by its level, never kept.
pub(super) struct Notices {
    pub(super) secrets: Vec<Zeroizing<String>>,
    tools_changed: OnceLock<Box<dyn Fn() + Send + Sync>>,
    pub(super) progress_token: String,
    pub(super) progress: watch::Sender<Option<Progress>>,
    pub(super) logs: [AtomicU32; LOG_LEVELS.len()],
}

impl Notices {
    pub(super) fn new(secrets: Vec<Zeroizing<String>>) -> Self {
        Self {
            secrets,
            tools_changed: OnceLock::new(),
            progress_token: uuid::Uuid::now_v7().to_string(),
            progress: watch::Sender::new(None),
            logs: Default::default(),
        }
    }

    pub(super) fn record(&self, notification: &Value) {
        let params = &notification["params"];
        match notification["method"].as_str() {
            Some("notifications/progress")
                if params["progressToken"].as_str() == Some(&self.progress_token) =>
            {
                if let Some(update) = progress_update(params, &self.secrets) {
                    self.progress.send_if_modified(|current| {
                        let advances = current
                            .as_ref()
                            .is_none_or(|current| update.progress > current.progress);
                        if advances {
                            *current = Some(update);
                        }
                        advances
                    });
                }
            }
            Some("notifications/tools/list_changed") => {
                if let Some(invalidate) = self.tools_changed.get() {
                    invalidate();
                }
            }
            Some("notifications/message") => {
                if let Some(level) = LOG_LEVELS
                    .iter()
                    .position(|level| params["level"].as_str() == Some(level))
                {
                    self.logs[level].fetch_add(1, Ordering::Relaxed);
                }
            }
            _ => {}
        }
    }
}

/// A valid progress report, with its message cut to a short line and dropped when it
/// carries any session secret.
fn progress_update(params: &Value, secrets: &[Zeroizing<String>]) -> Option<Progress> {
    let progress = params["progress"].as_f64().filter(|value| *value >= 0.0)?;
    let total = match params.get("total") {
        None | Some(Value::Null) => None,
        Some(total) => Some(total.as_f64().filter(|total| *total >= 0.0)?),
    };
    let message = params["message"]
        .as_str()
        .filter(|message| {
            !secrets
                .iter()
                .any(|secret| !secret.is_empty() && message.contains(secret.as_str()))
        })
        .and_then(short_progress_message);
    Some(Progress {
        progress,
        total,
        message,
    })
}

pub(in crate::mcp) fn short_progress_message(message: &str) -> Option<String> {
    let line = message
        .chars()
        .map(|c| if shown_as_text(c) { c } else { ' ' })
        .take(PROGRESS_MESSAGE_CHARS)
        .collect::<String>();
    let line = line.trim();
    (!line.is_empty()).then(|| line.to_owned())
}

/// Leaves out control, bidirectional-override, zero-width and line-separator characters,
/// which could reorder or hide what a UI shows beside the message.
fn shown_as_text(c: char) -> bool {
    !c.is_control()
        && !matches!(
            c,
            '\u{200B}'..='\u{200F}'
                | '\u{2028}'..='\u{202E}'
                | '\u{2060}'..='\u{206F}'
                | '\u{FEFF}'
                | '\u{FFF9}'..='\u{FFFB}'
        )
}

impl Session {
    /// The server's latest progress on this session's tool calls.
    #[must_use]
    pub fn progress(&self) -> watch::Receiver<Option<Progress>> {
        self.transport.notices.progress.subscribe()
    }

    pub fn on_tools_changed(&self, invalidate: impl Fn() + Send + Sync + 'static) {
        self.transport
            .notices
            .tools_changed
            .get_or_init(|| Box::new(invalidate));
    }

    pub(in crate::mcp) fn progress_token(&self) -> &str {
        &self.transport.notices.progress_token
    }

    /// How many log messages the server sent at each level; only the counts are kept.
    #[must_use]
    pub fn logged(&self) -> Vec<(&'static str, u32)> {
        LOG_LEVELS
            .iter()
            .zip(&self.transport.notices.logs)
            .map(|(level, count)| (*level, count.load(Ordering::Relaxed)))
            .filter(|(_, count)| *count > 0)
            .collect()
    }
}
