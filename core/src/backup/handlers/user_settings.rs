use std::collections::BTreeMap;

use crate::db::Connection;
use serde_json::Value;

use crate::backup::Result;
use crate::backup::models::{
    BackupServerSettings, BackupUserSettings, CbzMediaType, KoreaderSyncChecksumMethod,
    KoreaderSyncConflictStrategy, SortOrder,
};
use crate::user::settings as user_settings_store;

use super::settings::{conversions_to_json, parse_backup_duration};

pub async fn restore(
    conn: &Connection,
    user_id: i32,
    user: Option<&BackupUserSettings>,
    legacy: Option<&BackupServerSettings>,
) -> Result<()> {
    if user.is_none() && legacy.is_none() {
        return Ok(());
    }
    let mut values = BTreeMap::new();
    collect_part_a(&mut values, user, legacy);
    collect_part_b(&mut values, user, legacy);
    for (key, value) in values {
        let Some(setting) = user_settings_store::get(&key) else {
            continue;
        };
        if let Err(crate::user::Error::Database(err)) =
            user_settings_store::set(conn, i64::from(user_id), setting, &value).await
        {
            return Err(crate::backup::Error::Db(err));
        }
    }
    Ok(())
}

fn pick<T: Copy>(
    user: Option<&BackupUserSettings>,
    legacy: Option<&BackupServerSettings>,
    from_user: impl FnOnce(&BackupUserSettings) -> Option<T>,
    from_legacy: impl FnOnce(&BackupServerSettings) -> Option<T>,
) -> Option<T> {
    user.and_then(from_user)
        .or_else(|| legacy.and_then(from_legacy))
}

fn pick_str<'a>(
    user: Option<&'a BackupUserSettings>,
    legacy: Option<&'a BackupServerSettings>,
    from_user: impl FnOnce(&'a BackupUserSettings) -> Option<&'a str>,
    from_legacy: impl FnOnce(&'a BackupServerSettings) -> Option<&'a str>,
) -> Option<&'a str> {
    user.and_then(from_user)
        .or_else(|| legacy.and_then(from_legacy))
}

fn insert_opt<T>(
    map: &mut BTreeMap<String, Value>,
    key: &str,
    opt: Option<T>,
    convert: impl FnOnce(T) -> Value,
) {
    if let Some(value) = opt {
        map.insert(key.to_owned(), convert(value));
    }
}

fn sort_order_str(raw: i32) -> Option<&'static str> {
    match SortOrder::try_from(raw).ok()? {
        SortOrder::Asc => Some("ASC"),
        SortOrder::Desc => Some("DESC"),
        SortOrder::AscNullsFirst => Some("ASC_NULLS_FIRST"),
        SortOrder::DescNullsFirst => Some("DESC_NULLS_FIRST"),
        SortOrder::AscNullsLast => Some("ASC_NULLS_LAST"),
        SortOrder::DescNullsLast => Some("DESC_NULLS_LAST"),
    }
}

fn cbz_media_type_str(raw: i32) -> Option<&'static str> {
    match CbzMediaType::try_from(raw).ok()? {
        CbzMediaType::Modern => Some("MODERN"),
        CbzMediaType::Legacy => Some("LEGACY"),
        CbzMediaType::Compatible => Some("COMPATIBLE"),
    }
}

fn checksum_method_str(raw: i32) -> Option<&'static str> {
    match KoreaderSyncChecksumMethod::try_from(raw).ok()? {
        KoreaderSyncChecksumMethod::Binary => Some("BINARY"),
        KoreaderSyncChecksumMethod::Filename => Some("FILENAME"),
    }
}

fn conflict_strategy_str(raw: i32) -> Option<&'static str> {
    match KoreaderSyncConflictStrategy::try_from(raw).ok()? {
        KoreaderSyncConflictStrategy::Prompt => Some("PROMPT"),
        KoreaderSyncConflictStrategy::KeepLocal => Some("KEEP_LOCAL"),
        KoreaderSyncConflictStrategy::KeepRemote => Some("KEEP_REMOTE"),
        KoreaderSyncConflictStrategy::Disabled => Some("DISABLED"),
    }
}

fn collect_part_a(
    map: &mut BTreeMap<String, Value>,
    user: Option<&BackupUserSettings>,
    legacy: Option<&BackupServerSettings>,
) {
    insert_opt(
        map,
        "excludeUnreadChapters",
        pick(
            user,
            legacy,
            |u| u.exclude_unread_chapters,
            |s| s.exclude_unread_chapters,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "excludeNotStarted",
        pick(
            user,
            legacy,
            |u| u.exclude_not_started,
            |s| s.exclude_not_started,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "excludeCompleted",
        pick(
            user,
            legacy,
            |u| u.exclude_completed,
            |s| s.exclude_completed,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "updateMangas",
        pick(user, legacy, |u| u.update_mangas, |s| s.update_mangas),
        Value::Bool,
    );
    insert_opt(
        map,
        "autoDownloadNewChapters",
        pick(
            user,
            legacy,
            |u| u.auto_download_new_chapters,
            |s| s.auto_download_new_chapters,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "excludeEntryWithUnreadChapters",
        pick(
            user,
            legacy,
            |u| u.exclude_entry_with_unread_chapters,
            |s| s.exclude_entry_with_unread_chapters,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "autoDownloadNewChaptersLimit",
        pick(
            user,
            legacy,
            |u| u.auto_download_new_chapters_limit,
            |s| s.auto_download_new_chapters_limit,
        ),
        Value::from,
    );
    insert_opt(
        map,
        "autoDownloadIgnoreReUploads",
        pick(
            user,
            legacy,
            |u| u.auto_download_ignore_re_uploads,
            |s| s.auto_download_ignore_re_uploads,
        ),
        Value::Bool,
    );
    collect_opds_fields(map, user, legacy);
}

fn collect_opds_fields(
    map: &mut BTreeMap<String, Value>,
    user: Option<&BackupUserSettings>,
    legacy: Option<&BackupServerSettings>,
) {
    insert_opt(
        map,
        "opdsItemsPerPage",
        pick(
            user,
            legacy,
            |u| u.opds_items_per_page,
            |s| s.opds_items_per_page,
        ),
        Value::from,
    );
    insert_opt(
        map,
        "opdsShowOnlyUnreadChapters",
        pick(
            user,
            legacy,
            |u| u.opds_show_only_unread_chapters,
            |s| s.opds_show_only_unread_chapters,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "opdsShowOnlyDownloadedChapters",
        pick(
            user,
            legacy,
            |u| u.opds_show_only_downloaded_chapters,
            |s| s.opds_show_only_downloaded_chapters,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "opdsChapterSortOrder",
        pick(
            user,
            legacy,
            |u| u.opds_chapter_sort_order,
            |s| s.opds_chapter_sort_order,
        )
        .and_then(sort_order_str),
        |v| Value::String(v.to_owned()),
    );
    insert_opt(
        map,
        "opdsMarkAsReadOnDownload",
        pick(
            user,
            legacy,
            |u| u.opds_mark_as_read_on_download,
            |s| s.opds_mark_as_read_on_download,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "opdsEnablePageReadProgress",
        pick(
            user,
            legacy,
            |u| u.opds_enable_page_read_progress,
            |s| s.opds_enable_page_read_progress,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "opdsUseBinaryFileSizes",
        pick(
            user,
            legacy,
            |u| u.opds_use_binary_file_sizes,
            |s| s.opds_use_binary_file_sizes,
        ),
        Value::Bool,
    );
}

fn collect_part_b(
    map: &mut BTreeMap<String, Value>,
    user: Option<&BackupUserSettings>,
    legacy: Option<&BackupServerSettings>,
) {
    insert_opt(
        map,
        "opdsCbzMimetype",
        pick(
            user,
            legacy,
            |u| u.opds_cbz_mimetype,
            |s| s.opds_cbz_mimetype,
        )
        .and_then(cbz_media_type_str),
        |v| Value::String(v.to_owned()),
    );
    insert_opt(
        map,
        "opdsSkipChapterMetadataFeed",
        pick(
            user,
            legacy,
            |u| u.opds_skip_chapter_metadata_feed,
            |s| s.opds_skip_chapter_metadata_feed,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "koreaderSyncChecksumMethod",
        pick(
            user,
            legacy,
            |u| u.koreader_sync_checksum_method,
            |s| s.koreader_sync_checksum_method,
        )
        .and_then(checksum_method_str),
        |v| Value::String(v.to_owned()),
    );
    insert_opt(
        map,
        "koreaderSyncStrategyForward",
        pick(
            user,
            legacy,
            |u| u.koreader_sync_strategy_forward,
            |s| s.koreader_sync_strategy_forward,
        )
        .and_then(conflict_strategy_str),
        |v| Value::String(v.to_owned()),
    );
    insert_opt(
        map,
        "koreaderSyncStrategyBackward",
        pick(
            user,
            legacy,
            |u| u.koreader_sync_strategy_backward,
            |s| s.koreader_sync_strategy_backward,
        )
        .and_then(conflict_strategy_str),
        |v| Value::String(v.to_owned()),
    );
    insert_opt(
        map,
        "koreaderSyncPercentageTolerance",
        pick(
            user,
            legacy,
            |u| u.koreader_sync_percentage_tolerance,
            |s| s.koreader_sync_percentage_tolerance,
        )
        .filter(|v| v.is_finite()),
        Value::from,
    );
    if let Some(conversions) = user
        .filter(|u| !u.serve_conversions.is_empty())
        .map(|u| u.serve_conversions.as_slice())
        .or_else(|| {
            legacy
                .filter(|s| !s.serve_conversions.is_empty())
                .map(|s| s.serve_conversions.as_slice())
        })
    {
        map.insert(
            "serveConversions".to_owned(),
            conversions_to_json(conversions),
        );
    }
    collect_sync_fields(map, user, legacy);
}

fn collect_sync_fields(
    map: &mut BTreeMap<String, Value>,
    user: Option<&BackupUserSettings>,
    legacy: Option<&BackupServerSettings>,
) {
    let imported_enabled = pick(
        user,
        legacy,
        |u| u.sync_yomi_enabled,
        |s| s.sync_yomi_enabled,
    );
    let imported_host = pick_str(
        user,
        legacy,
        |u| u.sync_yomi_host.as_deref(),
        |s| s.sync_yomi_host.as_deref(),
    );
    let imported_api_key = pick_str(
        user,
        legacy,
        |u| u.sync_yomi_api_key.as_deref(),
        |s| s.sync_yomi_api_key.as_deref(),
    );
    if imported_enabled.is_some() || imported_host.is_some() || imported_api_key.is_some() {
        map.insert("syncYomiEnabled".to_owned(), Value::Bool(false));
    }
    insert_opt(
        map,
        "syncInterval",
        pick_str(
            user,
            legacy,
            |u| u.sync_interval.as_deref(),
            |s| s.sync_interval.as_deref(),
        )
        .and_then(parse_backup_duration),
        Value::String,
    );
    insert_opt(map, "syncYomiHost", imported_host, |v| {
        Value::String(v.to_owned())
    });
    insert_opt(map, "syncYomiApiKey", imported_api_key, |v| {
        Value::String(v.to_owned())
    });
    insert_opt(
        map,
        "syncDataManga",
        pick(user, legacy, |u| u.sync_data_manga, |s| s.sync_data_manga),
        Value::Bool,
    );
    insert_opt(
        map,
        "syncDataChapters",
        pick(
            user,
            legacy,
            |u| u.sync_data_chapters,
            |s| s.sync_data_chapters,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "syncDataTracking",
        pick(
            user,
            legacy,
            |u| u.sync_data_tracking,
            |s| s.sync_data_tracking,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "syncDataHistory",
        pick(
            user,
            legacy,
            |u| u.sync_data_history,
            |s| s.sync_data_history,
        ),
        Value::Bool,
    );
    insert_opt(
        map,
        "syncDataCategories",
        pick(
            user,
            legacy,
            |u| u.sync_data_categories,
            |s| s.sync_data_categories,
        ),
        Value::Bool,
    );
}

pub(crate) async fn backup(conn: &Connection, user_id: i32) -> Result<BackupUserSettings> {
    use super::settings::{conversions_from_json, setting_code};
    let raw = user_settings_store::load_all_raw(conn, i64::from(user_id)).await?;
    let value = |key: &str| -> Result<Value> {
        let Some(setting) = user_settings_store::get(key) else {
            return Err(crate::backup::Error::Invalid(key.to_owned()));
        };
        Ok(user_settings_store::value_from_raw(&raw, setting)?)
    };
    Ok(BackupUserSettings {
        exclude_unread_chapters: value("excludeUnreadChapters")?.as_bool(),
        exclude_not_started: value("excludeNotStarted")?.as_bool(),
        exclude_completed: value("excludeCompleted")?.as_bool(),
        update_mangas: value("updateMangas")?.as_bool(),
        auto_download_new_chapters: value("autoDownloadNewChapters")?.as_bool(),
        exclude_entry_with_unread_chapters: value("excludeEntryWithUnreadChapters")?.as_bool(),
        auto_download_new_chapters_limit: value("autoDownloadNewChaptersLimit")?
            .as_i64()
            .and_then(|n| i32::try_from(n).ok()),
        auto_download_ignore_re_uploads: value("autoDownloadIgnoreReUploads")?.as_bool(),
        opds_items_per_page: value("opdsItemsPerPage")?
            .as_i64()
            .and_then(|n| i32::try_from(n).ok()),
        opds_show_only_unread_chapters: value("opdsShowOnlyUnreadChapters")?.as_bool(),
        opds_show_only_downloaded_chapters: value("opdsShowOnlyDownloadedChapters")?.as_bool(),
        opds_chapter_sort_order: setting_code(
            value("opdsChapterSortOrder")?.as_str(),
            sort_order_str,
        ),
        opds_mark_as_read_on_download: value("opdsMarkAsReadOnDownload")?.as_bool(),
        opds_enable_page_read_progress: value("opdsEnablePageReadProgress")?.as_bool(),
        opds_use_binary_file_sizes: value("opdsUseBinaryFileSizes")?.as_bool(),
        opds_cbz_mimetype: setting_code(value("opdsCbzMimetype")?.as_str(), cbz_media_type_str),
        opds_skip_chapter_metadata_feed: value("opdsSkipChapterMetadataFeed")?.as_bool(),
        koreader_sync_checksum_method: setting_code(
            value("koreaderSyncChecksumMethod")?.as_str(),
            checksum_method_str,
        ),
        koreader_sync_strategy_forward: setting_code(
            value("koreaderSyncStrategyForward")?.as_str(),
            conflict_strategy_str,
        ),
        koreader_sync_strategy_backward: setting_code(
            value("koreaderSyncStrategyBackward")?.as_str(),
            conflict_strategy_str,
        ),
        koreader_sync_percentage_tolerance: value("koreaderSyncPercentageTolerance")?.as_f64(),
        serve_conversions: conversions_from_json(&value("serveConversions")?),
        sync_yomi_enabled: value("syncYomiEnabled")?.as_bool(),
        sync_interval: value("syncInterval")?.as_str().map(str::to_owned),
        sync_yomi_host: value("syncYomiHost")?.as_str().map(str::to_owned),
        sync_yomi_api_key: value("syncYomiApiKey")?.as_str().map(str::to_owned),
        sync_data_manga: value("syncDataManga")?.as_bool(),
        sync_data_chapters: value("syncDataChapters")?.as_bool(),
        sync_data_tracking: value("syncDataTracking")?.as_bool(),
        sync_data_history: value("syncDataHistory")?.as_bool(),
        sync_data_categories: value("syncDataCategories")?.as_bool(),
    })
}
