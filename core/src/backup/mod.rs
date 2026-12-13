pub(crate) mod automatic;
pub mod export;
pub mod flags;
pub mod handlers;
pub mod import;
#[cfg(test)]
mod logic_tests;
mod models;
#[cfg(test)]
mod parity_tests;
#[cfg(test)]
mod tests;
pub mod validator;

pub use export::{cleanup_automated_backups, create_backup, create_backup_bytes};
pub use flags::{BackupFlags, SyncRestoreMode};
pub use import::{BackupImporter, BackupRestoreState, clear_syncing_flags, perform_restore};
pub use models::*;
pub use validator::{ValidationResult, validate_backup, validate_bytes};

use std::collections::HashMap;
use std::fmt;
use std::io::{Read, Write};

use chrono::Local;
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use prost::Message;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(std::io::Error),
    Decode(prost::DecodeError),
    Invalid(String),
    Db(Box<turso::Error>),
    Library(Box<crate::library::Error>),
    User(Box<crate::user::Error>),
    Json(serde_json::Error),
    Cancelled,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "{error}"),
            Self::Decode(error) => write!(formatter, "{error}"),
            Self::Invalid(message) => write!(formatter, "{message}"),
            Self::Db(error) => write!(formatter, "{error}"),
            Self::Library(error) => write!(formatter, "{error}"),
            Self::User(error) => write!(formatter, "{error}"),
            Self::Json(error) => write!(formatter, "{error}"),
            Self::Cancelled => write!(formatter, "backup restore cancelled"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Decode(error) => Some(error),
            Self::Invalid(_) | Self::Cancelled => None,
            Self::Db(error) => Some(error.as_ref()),
            Self::Library(error) => Some(error.as_ref()),
            Self::User(error) => Some(error.as_ref()),
            Self::Json(error) => Some(error),
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<prost::DecodeError> for Error {
    fn from(error: prost::DecodeError) -> Self {
        Self::Decode(error)
    }
}

impl From<turso::Error> for Error {
    fn from(error: turso::Error) -> Self {
        Self::Db(Box::new(error))
    }
}

impl From<crate::library::Error> for Error {
    fn from(error: crate::library::Error) -> Self {
        Self::Library(Box::new(error))
    }
}

impl From<crate::user::Error> for Error {
    fn from(error: crate::user::Error) -> Self {
        Self::User(Box::new(error))
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

impl Backup {
    #[must_use]
    pub fn source_map(&self) -> HashMap<i64, String> {
        self.backup_sources
            .iter()
            .map(|source| {
                (
                    source.source_id.unwrap_or(0),
                    source.name.clone().unwrap_or_default(),
                )
            })
            .collect()
    }

    #[must_use]
    pub fn basename(name: &str) -> String {
        let prefix = "org.suwayomi.tachidesk";
        let sep = if name.is_empty() { "" } else { "." };
        format!("{prefix}{sep}{name}")
            .chars()
            .map(|c| match c {
                '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
                other => other,
            })
            .collect()
    }

    #[must_use]
    pub fn filename(name: &str) -> String {
        let date = Local::now().format("%Y-%m-%d_%H-%M");
        format!("{}.tachibk", Self::basename(&format!("{name}_{date}")))
    }
}

pub fn decode_raw(bytes: &[u8]) -> Result<Backup> {
    let backup = Backup::decode(bytes)?;
    backup.validate()?;
    Ok(backup)
}

pub fn encode_raw_owned(mut backup: Backup) -> Result<Vec<u8>> {
    backup.validate()?;
    normalize(&mut backup);
    Ok(backup.encode_to_vec())
}

pub fn encode_raw(backup: &Backup) -> Result<Vec<u8>> {
    encode_raw_owned(backup.clone())
}

pub fn decode(bytes: &[u8]) -> Result<Backup> {
    let mut raw = Vec::new();
    GzDecoder::new(bytes).read_to_end(&mut raw)?;
    decode_raw(&raw)
}

pub fn encode_owned(backup: Backup) -> Result<Vec<u8>> {
    let raw = encode_raw_owned(backup)?;
    let mut encoder = GzEncoder::new(Vec::with_capacity(raw.len() / 3), Compression::default());
    encoder.write_all(&raw)?;
    Ok(encoder.finish()?)
}

pub fn encode(backup: &Backup) -> Result<Vec<u8>> {
    encode_owned(backup.clone())
}

fn omit<T: Copy + PartialEq>(value: &mut Option<T>, default: T) {
    if value.as_ref() == Some(&default) {
        *value = None;
    }
}

fn omit_empty(value: &mut Option<String>) {
    if value.as_deref() == Some("") {
        *value = None;
    }
}

fn omit_float(value: &mut Option<f32>, default: f32) {
    if value.is_some_and(|number| number.to_bits() == default.to_bits()) {
        *value = None;
    }
}

fn require<T: Default>(value: &mut Option<T>) {
    value.get_or_insert_with(T::default);
}

fn normalize_meta(meta: &mut [StringEntry]) {
    for entry in meta {
        require(&mut entry.key);
        require(&mut entry.value);
    }
}

fn normalize_manga(manga: &mut BackupManga) {
    require(&mut manga.source);
    require(&mut manga.url);
    omit_empty(&mut manga.title);
    omit(&mut manga.favorite, true);
    for chapter in &mut manga.chapters {
        normalize_chapter(chapter);
    }
    for tracking in &mut manga.tracking {
        normalize_tracking(tracking);
    }
    for history in &mut manga.history {
        normalize_history(history);
    }
    normalize_meta(&mut manga.meta);
}

fn normalize_chapter(chapter: &mut BackupChapter) {
    require(&mut chapter.url);
    require(&mut chapter.name);
    omit_float(&mut chapter.chapter_number, 0.0);
    normalize_meta(&mut chapter.meta);
}

fn normalize_category(category: &mut BackupCategory) {
    require(&mut category.name);
    omit(&mut category.order, 0);
    omit(&mut category.flags, 0);
    omit(&mut category.version, 0);
    omit(&mut category.uid, 0);
    omit(&mut category.last_modified_at, 0);
    normalize_meta(&mut category.meta);
}

fn normalize_history(history: &mut BackupHistory) {
    require(&mut history.url);
    require(&mut history.last_read);
}

fn normalize_source(source: &mut BackupSource) {
    require(&mut source.source_id);
    omit_empty(&mut source.name);
    normalize_meta(&mut source.meta);
}

fn normalize_tracking(tracking: &mut BackupTracking) {
    require(&mut tracking.sync_id);
    require(&mut tracking.library_id);
    omit(&mut tracking.media_id_int, 0);
    omit_empty(&mut tracking.tracking_url);
    omit_empty(&mut tracking.title);
    omit_float(&mut tracking.last_chapter_read, 0.0);
    omit(&mut tracking.total_chapters, 0);
    omit_float(&mut tracking.score, 0.0);
    omit(&mut tracking.status, 0);
    omit(&mut tracking.started_reading_date, 0);
    omit(&mut tracking.finished_reading_date, 0);
    omit(&mut tracking.r#private, false);
    omit(&mut tracking.media_id, 0);
}

fn normalize_conversion(conversion: &mut BackupSettingsDownloadConversionType) {
    require(&mut conversion.mime_type);
    require(&mut conversion.target);
    for header in &mut conversion.headers {
        require(&mut header.name);
        require(&mut header.value);
    }
}

fn normalize_server_settings(settings: &mut BackupServerSettings) {
    for conversion in &mut settings.download_conversions {
        normalize_conversion(conversion);
    }
    for conversion in &mut settings.serve_conversions {
        normalize_conversion(conversion);
    }
}

fn normalize_user_settings(settings: &mut BackupUserSettings) {
    for conversion in &mut settings.serve_conversions {
        normalize_conversion(conversion);
    }
}

fn normalize(backup: &mut Backup) {
    for manga in &mut backup.backup_manga {
        normalize_manga(manga);
    }
    for category in &mut backup.backup_categories {
        normalize_category(category);
    }
    for source in &mut backup.backup_sources {
        normalize_source(source);
    }
    normalize_meta(&mut backup.meta);
    if let Some(settings) = &mut backup.server_settings {
        normalize_server_settings(settings);
    }
    if let Some(settings) = &mut backup.user_settings {
        normalize_user_settings(settings);
    }
}

fn invalid(field: &str, value: i32) -> Error {
    Error::Invalid(format!("invalid value {value} for {field}"))
}

fn missing(field: &str) -> Error {
    Error::Invalid(format!("missing field {field}"))
}

fn check_enum<E: TryFrom<i32>>(field: &str, value: Option<i32>) -> Result<()> {
    match value {
        Some(number) if E::try_from(number).is_err() => Err(invalid(field, number)),
        _ => Ok(()),
    }
}

fn check_present(field: &str, value: Option<&str>) -> Result<()> {
    match value {
        Some(_) => Ok(()),
        None => Err(missing(field)),
    }
}

trait Validate {
    fn validate(&self) -> Result<()>;
}

impl Validate for StringEntry {
    fn validate(&self) -> Result<()> {
        check_present("meta.key", self.key.as_deref())?;
        check_present("meta.value", self.value.as_deref())
    }
}

impl Validate for Backup {
    fn validate(&self) -> Result<()> {
        for manga in &self.backup_manga {
            manga.validate()?;
        }
        for category in &self.backup_categories {
            category.validate()?;
        }
        for source in &self.backup_sources {
            source.validate()?;
        }
        for entry in &self.meta {
            entry.validate()?;
        }
        if let Some(settings) = &self.server_settings {
            settings.validate()?;
        }
        if let Some(settings) = &self.user_settings {
            settings.validate()?;
        }
        Ok(())
    }
}

impl Validate for BackupManga {
    fn validate(&self) -> Result<()> {
        check_enum::<UpdateStrategy>("updateStrategy", Some(self.update_strategy))?;
        for chapter in &self.chapters {
            chapter.validate()?;
        }
        for tracking in &self.tracking {
            tracking.validate()?;
        }
        for history in &self.history {
            history.validate()?;
        }
        for entry in &self.meta {
            entry.validate()?;
        }
        Ok(())
    }
}

impl Validate for BackupChapter {
    fn validate(&self) -> Result<()> {
        for entry in &self.meta {
            entry.validate()?;
        }
        Ok(())
    }
}

impl Validate for BackupCategory {
    fn validate(&self) -> Result<()> {
        for entry in &self.meta {
            entry.validate()?;
        }
        Ok(())
    }
}

impl Validate for BackupSource {
    fn validate(&self) -> Result<()> {
        for entry in &self.meta {
            entry.validate()?;
        }
        Ok(())
    }
}

impl Validate for BackupHistory {
    fn validate(&self) -> Result<()> {
        Ok(())
    }
}

impl Validate for BackupTracking {
    fn validate(&self) -> Result<()> {
        Ok(())
    }
}

impl Validate for BackupSettingsDownloadConversionHeaderType {
    fn validate(&self) -> Result<()> {
        check_present("headers.name", self.name.as_deref())?;
        check_present("headers.value", self.value.as_deref())
    }
}

impl Validate for BackupSettingsDownloadConversionType {
    fn validate(&self) -> Result<()> {
        check_present("mimeType", self.mime_type.as_deref())?;
        check_present("target", self.target.as_deref())?;
        for header in &self.headers {
            header.validate()?;
        }
        Ok(())
    }
}

impl Validate for BackupServerSettings {
    fn validate(&self) -> Result<()> {
        check_enum::<WebUiFlavor>("webUIFlavor", self.web_ui_flavor)?;
        check_enum::<WebUiInterface>("webUIInterface", self.web_ui_interface)?;
        check_enum::<WebUiChannel>("webUIChannel", self.web_ui_channel)?;
        check_enum::<SortOrder>("opdsChapterSortOrder", self.opds_chapter_sort_order)?;
        check_enum::<AuthMode>("authMode", self.auth_mode)?;
        check_enum::<KoreaderSyncChecksumMethod>(
            "koreaderSyncChecksumMethod",
            self.koreader_sync_checksum_method,
        )?;
        check_enum::<KoreaderSyncLegacyStrategy>(
            "koreaderSyncStrategy",
            self.koreader_sync_strategy,
        )?;
        check_enum::<DatabaseType>("databaseType", self.database_type)?;
        check_enum::<KoreaderSyncConflictStrategy>(
            "koreaderSyncStrategyForward",
            self.koreader_sync_strategy_forward,
        )?;
        check_enum::<KoreaderSyncConflictStrategy>(
            "koreaderSyncStrategyBackward",
            self.koreader_sync_strategy_backward,
        )?;
        check_enum::<CbzMediaType>("opdsCbzMimetype", self.opds_cbz_mimetype)?;
        for conversion in &self.download_conversions {
            conversion.validate()?;
        }
        for conversion in &self.serve_conversions {
            conversion.validate()?;
        }
        Ok(())
    }
}

impl Validate for BackupUserSettings {
    fn validate(&self) -> Result<()> {
        check_enum::<SortOrder>("opdsChapterSortOrder", self.opds_chapter_sort_order)?;
        check_enum::<CbzMediaType>("opdsCbzMimetype", self.opds_cbz_mimetype)?;
        check_enum::<KoreaderSyncChecksumMethod>(
            "koreaderSyncChecksumMethod",
            self.koreader_sync_checksum_method,
        )?;
        check_enum::<KoreaderSyncConflictStrategy>(
            "koreaderSyncStrategyForward",
            self.koreader_sync_strategy_forward,
        )?;
        check_enum::<KoreaderSyncConflictStrategy>(
            "koreaderSyncStrategyBackward",
            self.koreader_sync_strategy_backward,
        )?;
        for conversion in &self.serve_conversions {
            conversion.validate()?;
        }
        Ok(())
    }
}
