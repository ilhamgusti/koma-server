use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use super::export::{cleanup_automated_backups, export_bytes};
use super::{Backup, BackupFlags, Error, Result};
use crate::config::ServerConfig;
use crate::db::{Connection, Database};
use crate::lifecycle::TaskScope;
use crate::user::role::{UserPermission, has_permission_for_user};
use chrono::{Local, NaiveDate, NaiveDateTime, NaiveTime};

pub(crate) fn schedule(scope: &TaskScope, db: Arc<Database>, config: Arc<ServerConfig>) {
    let token = scope.token().clone();
    scope.spawn(async move {
        let mut timer = tokio::time::interval(Duration::from_secs(60));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut completed = None;
        loop {
            tokio::select! {
                ()=token.cancelled()=>break,
                _=timer.tick()=>{}
            }
            let now = Local::now().naive_local();
            if completed == Some(now.date()) {
                continue;
            }
            match run_due(&db.connection(), &config, now).await {
                Ok(true) => completed = Some(now.date()),
                Ok(false) => {}
                Err(error) => eprintln!("Automatic backup failed: {error}"),
            }
        }
    });
}

fn backup_dir(config: &ServerConfig) -> PathBuf {
    config
        .string_value("backupPath")
        .filter(|p| !p.trim().is_empty())
        .map_or_else(
            || {
                config
                    .file()
                    .parent()
                    .unwrap_or_else(|| Path::new("."))
                    .join("backups")
            },
            PathBuf::from,
        )
}

fn backup_flags(config: &ServerConfig) -> BackupFlags {
    let include = |key| config.bool_value(key).unwrap_or(true);
    BackupFlags {
        include_manga: include("autoBackupIncludeManga"),
        include_categories: include("autoBackupIncludeCategories"),
        include_chapters: include("autoBackupIncludeChapters"),
        include_tracking: include("autoBackupIncludeTracking"),
        include_history: include("autoBackupIncludeHistory"),
        include_client_data: include("autoBackupIncludeClientData"),
        include_server_settings: include("autoBackupIncludeServerSettings"),
        include_user_settings: include("autoBackupIncludeUserSettings"),
    }
}

async fn run_due(conn: &Connection, config: &ServerConfig, now: NaiveDateTime) -> Result<bool> {
    let interval = config.i64_value("backupInterval").unwrap_or(1);
    if interval <= 0 {
        return Ok(false);
    }
    let time = config
        .string_value("backupTime")
        .unwrap_or_else(|| "00:00".to_owned());
    let at =
        NaiveTime::parse_from_str(&time, "%H:%M").map_err(|e| Error::Invalid(e.to_string()))?;
    if now.time() < at {
        return Ok(false);
    }
    let dir = backup_dir(config);
    let marker = dir.join(".last-backup");
    match tokio::fs::read_to_string(&marker).await {
        Ok(text) => {
            if let Ok(day) = text.parse::<NaiveDate>()
                && (now.date() - day).num_days() < interval
            {
                return Ok(true);
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }
    let mut users = conn
        .query("SELECT id FROM useraccount ORDER BY id", ())
        .await?;
    let mut ids = Vec::new();
    while let Some(row) = users.next().await? {
        ids.push(i32::try_from(row.get::<i64>(0)?).map_err(|e| Error::Invalid(e.to_string()))?);
    }
    drop(users);
    if ids.is_empty() {
        return Ok(false);
    }
    let flags = backup_flags(config);
    for id in ids {
        let mut flags = flags;
        flags.include_server_settings &=
            has_permission_for_user(conn, i64::from(id), UserPermission::ManageSettings).await?;
        let bytes = export_bytes(conn, id, flags, Some(config)).await?;
        let name = format!(
            "{}_{}.tachibk",
            Backup::basename(&format!("auto.{id}")),
            now.date().and_time(at).format("%Y-%m-%d_%H-%M")
        );
        crate::util::fs::write_atomic_async(dir.join(name), bytes).await?;
    }
    crate::util::fs::write_atomic_async(marker, now.date().to_string().into_bytes()).await?;
    let ttl = i32::try_from(config.i64_value("backupTTL").unwrap_or(14)).unwrap_or(0);
    if ttl > 0 {
        tokio::task::spawn_blocking(move || {
            cleanup_automated_backups(&dir, ttl, Local::now().timestamp_millis())
        })
        .await
        .map_err(|e| Error::Invalid(e.to_string()))??;
    }
    Ok(true)
}

#[tokio::test]
async fn backup_respects_time_interval_flags_and_restart() {
    use serde_json::json;
    let root = tempfile::tempdir().unwrap();
    let config = ServerConfig::open(root.path(), std::collections::HashMap::new()).unwrap();
    let db = crate::db::open(":memory:").await.unwrap();
    let conn = db.connection();
    config.set("backupTime", &json!("10:15")).unwrap();
    config.set("backupInterval", &json!(2)).unwrap();
    config
        .set("autoBackupIncludeUserSettings", &json!(false))
        .unwrap();
    let day = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    let due = day.and_hms_opt(10, 15, 0).unwrap();
    assert!(
        !run_due(&conn, &config, due - Duration::from_secs(1))
            .await
            .unwrap()
    );
    assert!(run_due(&conn, &config, due).await.unwrap());
    let dir = backup_dir(&config);
    let bytes =
        std::fs::read(dir.join("org.suwayomi.tachidesk.auto.1_2026-01-01_10-15.tachibk")).unwrap();
    let backup = super::decode(&bytes).unwrap();
    assert!(backup.user_settings.is_none());
    assert!(backup.server_settings.is_some());
    let reopened = ServerConfig::open(root.path(), std::collections::HashMap::new()).unwrap();
    run_due(&conn, &reopened, due + Duration::from_hours(24))
        .await
        .unwrap();
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 2);
    run_due(&conn, &reopened, due + Duration::from_hours(48))
        .await
        .unwrap();
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 3);
    reopened.set("backupInterval", &json!(0)).unwrap();
    assert!(
        !run_due(&conn, &reopened, due + Duration::from_hours(96))
            .await
            .unwrap()
    );
}
