use std::fs;
use std::path::Path;
use std::time::UNIX_EPOCH;

use crate::db::Connection;

use super::handlers::{category, global_meta, manga, source};
use super::{Backup, BackupFlags, Error, Result, encode_owned};

const AUTO_BACKUP_FILENAME: &str = "auto";
const MILLIS_PER_DAY: i64 = 86_400_000;

pub async fn create_backup(conn: &Connection, user_id: i32, flags: BackupFlags) -> Result<Backup> {
    let backup_manga = manga::backup(conn, user_id, flags, None, None).await?;
    let backup_categories = category::backup(conn, user_id, flags).await?;
    let backup_sources = source::backup(conn, user_id, &backup_manga, flags).await?;
    let meta = global_meta::backup(conn, user_id, flags).await?;

    Ok(Backup {
        backup_manga,
        backup_categories,
        backup_sources,
        meta,
        server_settings: None,
        user_settings: if flags.include_user_settings {
            Some(Box::new(
                super::handlers::user_settings::backup(conn, user_id).await?,
            ))
        } else {
            None
        },
        deletions: Vec::new(),
    })
}

pub async fn create_backup_bytes(
    conn: &Connection,
    user_id: i32,
    flags: BackupFlags,
) -> Result<Vec<u8>> {
    export_bytes(conn, user_id, flags, None).await
}

pub(crate) async fn export_bytes(
    conn: &Connection,
    user_id: i32,
    flags: BackupFlags,
    config: Option<&crate::config::ServerConfig>,
) -> Result<Vec<u8>> {
    let mut backup = create_backup(conn, user_id, flags).await?;
    if flags.include_server_settings {
        backup.server_settings = config.map(super::handlers::settings::backup).map(Box::new);
    }
    tokio::task::spawn_blocking(move || encode_owned(backup))
        .await
        .map_err(|err| Error::Invalid(format!("backup encode task failed: {err}")))?
}

pub fn cleanup_automated_backups(backup_dir: &Path, ttl_days: i32, now_ms: i64) -> Result<usize> {
    if ttl_days == 0 || !backup_dir.is_dir() {
        return Ok(0);
    }
    let prefix = Backup::basename(AUTO_BACKUP_FILENAME);
    let ttl_ms = i64::from(ttl_days.max(1)).saturating_mul(MILLIS_PER_DAY);
    let mut deleted = 0usize;

    for entry in fs::read_dir(backup_dir)? {
        let Ok(entry) = entry else {
            continue;
        };
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.ends_with(".tachibk")
            || !name
                .strip_prefix(&prefix)
                .is_some_and(|rest| rest.starts_with(['.', '_']))
        {
            continue;
        }
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        let Ok(duration) = modified.duration_since(UNIX_EPOCH) else {
            continue;
        };
        let last_modified_ms = i64::try_from(duration.as_millis()).unwrap_or(i64::MAX);
        if now_ms.saturating_sub(last_modified_ms) >= ttl_ms && fs::remove_file(&path).is_ok() {
            deleted += 1;
        }
    }
    Ok(deleted)
}
