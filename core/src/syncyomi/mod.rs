pub mod body;
pub mod delta;
#[cfg(test)]
mod integration_tests;
pub mod kotlin;
pub mod merge;
pub mod protocol;
pub mod runtime;
pub mod state;
#[cfg(test)]
mod tests;
pub mod tombstones;

pub use runtime::SyncRuntime;
pub use state::SyncPrefsStore;

use std::fmt;

#[derive(Debug)]
pub enum Error {
    Backup(crate::backup::Error),
    Io(std::io::Error),
    Json(serde_json::Error),
    Header(String),
    EmptyBackup,
    Failed(String),
    Content(String),
    MissingCursor,
    MissingETag,
    NotModifiedWithoutETag,
    Probe(u16),
    Unauthorized(u16),
    HttpStatus { status: u16, body: String },
    Transport(String),
    Storage(String),
    RestoreFailed,
    Cancelled,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Backup(error) => write!(formatter, "{error}"),
            Self::Io(error) => write!(formatter, "{error}"),
            Self::Json(error) => write!(formatter, "{error}"),
            Self::Header(name) => write!(formatter, "invalid header {name}"),
            Self::EmptyBackup => formatter.write_str("Empty backup error"),
            Self::Failed(message) | Self::Content(message) => formatter.write_str(message),
            Self::MissingCursor => formatter.write_str("Missing X-Sync-Cursor"),
            Self::MissingETag => formatter.write_str("Missing ETag"),
            Self::NotModifiedWithoutETag => formatter.write_str("Failed requirement."),
            Self::Probe(code) => write!(formatter, "Failed to probe server capabilities: {code}"),
            Self::Unauthorized(code) => write!(formatter, "Invalid SyncYomi credentials ({code})"),
            Self::HttpStatus { status, body } => {
                write!(formatter, "Failed to sync: {status} {body}")
            }
            Self::Transport(message) => write!(formatter, "Network error: {message}"),
            Self::Storage(message) => write!(formatter, "Storage error: {message}"),
            Self::RestoreFailed => formatter.write_str("Failed to restore synced backup"),
            Self::Cancelled => formatter.write_str("Sync cancelled"),
        }
    }
}

impl std::error::Error for Error {}

impl From<crate::backup::Error> for Error {
    fn from(error: crate::backup::Error) -> Self {
        Self::Backup(error)
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}
