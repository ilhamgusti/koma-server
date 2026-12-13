mod filter;
pub mod model;
mod updater;

#[cfg(test)]
mod tests;

pub use filter::{
    ScheduleTiming, compute_schedule_timing, filter_mangas, merge_category_status_maps,
    partition_categories,
};
pub use model::{
    CategoryUpdateJob, CategoryUpdateStatus, DownloadAfterUpdateCallback, JobStatus,
    MemoryTimestampStore, SkipRules, TimestampStore, UpdateConfig, UpdateJob, UpdateStatus,
    UpdateUpdates,
};
pub use updater::{
    Updater, any_user_wants_manga_update, load_skip_rules, update_manga_and_chapters,
    update_manga_and_chapters_with_sync,
};

use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug)]
pub enum Error {
    Db(Box<turso::Error>),
    Manga(Box<crate::manga::Error>),
    Chapter(Box<crate::chapter::Error>),
    Library(crate::library::Error),
    User(Box<crate::user::Error>),
    Source(crate::source::SourceError),
    Invalid(String),
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Db(error) => write!(formatter, "{error}"),
            Self::Manga(error) => write!(formatter, "{error}"),
            Self::Chapter(error) => write!(formatter, "{error}"),
            Self::Library(error) => write!(formatter, "{error}"),
            Self::User(error) => write!(formatter, "{error}"),
            Self::Source(error) => write!(formatter, "{error}"),
            Self::Invalid(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Db(error) => Some(error.as_ref()),
            Self::Manga(error) => Some(error.as_ref()),
            Self::Chapter(error) => Some(error.as_ref()),
            Self::Library(error) => Some(error),
            Self::User(error) => Some(error.as_ref()),
            Self::Source(error) => Some(error),
            Self::Invalid(_) => None,
        }
    }
}

impl From<turso::Error> for Error {
    fn from(error: turso::Error) -> Self {
        Self::Db(Box::new(error))
    }
}

impl From<crate::manga::Error> for Error {
    fn from(error: crate::manga::Error) -> Self {
        Self::Manga(Box::new(error))
    }
}

impl From<crate::chapter::Error> for Error {
    fn from(error: crate::chapter::Error) -> Self {
        Self::Chapter(Box::new(error))
    }
}

impl From<crate::library::Error> for Error {
    fn from(error: crate::library::Error) -> Self {
        Self::Library(error)
    }
}

impl From<crate::user::Error> for Error {
    fn from(error: crate::user::Error) -> Self {
        Self::User(Box::new(error))
    }
}

impl From<crate::source::SourceError> for Error {
    fn from(error: crate::source::SourceError) -> Self {
        Self::Source(error)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn now_epoch_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
        })
}
