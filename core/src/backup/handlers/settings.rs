use std::collections::{BTreeMap, HashSet};

use serde_json::{Map, Value};

use crate::backup::models::{
    BackupServerSettings, BackupSettingsDownloadConversionType, WebUiChannel, WebUiFlavor,
    WebUiInterface,
};
use crate::config::ServerConfig;
use crate::graphql::api_user::settings_types::duration_to_kotlin_str;
use crate::graphql::duration::Duration;
use crate::user::settings::settings_update_all;

pub fn restore(
    config: &ServerConfig,
    backup: Option<&BackupServerSettings>,
) -> Result<(), crate::config::Error> {
    let Some(backup) = backup else {
        return Ok(());
    };
    let mut values = BTreeMap::new();
    collect_part_a(&mut values, backup);
    collect_part_b(&mut values, backup);
    collect_legacy(config, &mut values, backup);
    settings_update_all(config, &values)
}

pub(crate) fn parse_backup_duration(raw: &str) -> Option<String> {
    Duration::parse(raw).ok().map(duration_to_kotlin_str)
}

pub(crate) fn conversions_to_json(conversions: &[BackupSettingsDownloadConversionType]) -> Value {
    let mut out = Map::new();
    for item in conversions {
        let mut entry = Map::new();
        entry.insert(
            "target".to_owned(),
            Value::String(item.target.clone().unwrap_or_default()),
        );
        if let Some(level) = item.compression_level
            && level.is_finite()
        {
            entry.insert("compressionLevel".to_owned(), Value::from(level));
        }
        if let Some(timeout) = item.call_timeout.as_deref().and_then(parse_backup_duration) {
            entry.insert("callTimeout".to_owned(), Value::String(timeout));
        }
        if let Some(timeout) = item
            .connect_timeout
            .as_deref()
            .and_then(parse_backup_duration)
        {
            entry.insert("connectTimeout".to_owned(), Value::String(timeout));
        }
        if !item.headers.is_empty() {
            let mut headers = Map::new();
            for header in &item.headers {
                headers.insert(
                    header.name.clone().unwrap_or_default(),
                    Value::String(header.value.clone().unwrap_or_default()),
                );
            }
            entry.insert("headers".to_owned(), Value::Object(headers));
        }
        out.insert(
            item.mime_type.clone().unwrap_or_default(),
            Value::Object(entry),
        );
    }
    Value::Object(out)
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

fn insert_str(map: &mut BTreeMap<String, Value>, key: &str, opt: Option<&str>) {
    if let Some(value) = opt {
        map.insert(key.to_owned(), Value::String(value.to_owned()));
    }
}

fn web_ui_flavor_str(raw: i32) -> Option<&'static str> {
    match WebUiFlavor::try_from(raw).ok()? {
        WebUiFlavor::Webui => Some("WEBUI"),
        WebUiFlavor::Vui => Some("VUI"),
        WebUiFlavor::Custom => Some("CUSTOM"),
    }
}

fn web_ui_interface_str(raw: i32) -> Option<&'static str> {
    match WebUiInterface::try_from(raw).ok()? {
        WebUiInterface::Browser => Some("BROWSER"),
        WebUiInterface::Electron => Some("ELECTRON"),
    }
}

fn web_ui_channel_str(raw: i32) -> Option<&'static str> {
    match WebUiChannel::try_from(raw).ok()? {
        WebUiChannel::Bundled => Some("BUNDLED"),
        WebUiChannel::Stable => Some("STABLE"),
        WebUiChannel::Preview => Some("PREVIEW"),
    }
}

fn collect_part_a(map: &mut BTreeMap<String, Value>, backup: &BackupServerSettings) {
    insert_opt(
        map,
        "socksProxyEnabled",
        backup.socks_proxy_enabled,
        Value::Bool,
    );
    insert_opt(
        map,
        "socksProxyVersion",
        backup.socks_proxy_version,
        Value::from,
    );
    insert_str(map, "socksProxyHost", backup.socks_proxy_host.as_deref());
    insert_str(map, "socksProxyPort", backup.socks_proxy_port.as_deref());
    insert_str(
        map,
        "webUIFlavor",
        backup.web_ui_flavor.and_then(web_ui_flavor_str),
    );
    insert_opt(
        map,
        "initialOpenInBrowserEnabled",
        backup.initial_open_in_browser_enabled,
        Value::Bool,
    );
    insert_str(
        map,
        "webUIInterface",
        backup.web_ui_interface.and_then(web_ui_interface_str),
    );
    insert_str(
        map,
        "webUIChannel",
        backup.web_ui_channel.and_then(web_ui_channel_str),
    );
    insert_opt(
        map,
        "webUIUpdateCheckInterval",
        backup
            .web_ui_update_check_interval
            .filter(|v| v.is_finite()),
        Value::from,
    );
    insert_opt(map, "downloadAsCbz", backup.download_as_cbz, Value::Bool);
    if !backup.download_conversions.is_empty() {
        map.insert(
            "downloadConversions".to_owned(),
            conversions_to_json(&backup.download_conversions),
        );
    }
    insert_opt(
        map,
        "maxSourcesInParallel",
        backup.max_sources_in_parallel,
        Value::from,
    );
    if !backup.extension_stores.is_empty() {
        map.insert(
            "extensionStores".to_owned(),
            Value::Array(
                backup
                    .extension_stores
                    .iter()
                    .cloned()
                    .map(Value::String)
                    .collect(),
            ),
        );
    }
    insert_opt(
        map,
        "globalUpdateInterval",
        backup.global_update_interval.filter(|v| v.is_finite()),
        Value::from,
    );
    insert_str(map, "jwtAudience", backup.jwt_audience.as_deref());
    insert_str(
        map,
        "jwtTokenExpiry",
        backup
            .jwt_token_expiry
            .as_deref()
            .and_then(parse_backup_duration)
            .as_deref(),
    );
    insert_str(
        map,
        "jwtRefreshExpiry",
        backup
            .jwt_refresh_expiry
            .as_deref()
            .and_then(parse_backup_duration)
            .as_deref(),
    );
    insert_opt(map, "webUIEnabled", backup.web_ui_enabled, Value::Bool);
}

fn collect_part_b(map: &mut BTreeMap<String, Value>, backup: &BackupServerSettings) {
    insert_opt(
        map,
        "debugLogsEnabled",
        backup.debug_logs_enabled,
        Value::Bool,
    );
    insert_opt(
        map,
        "systemTrayEnabled",
        backup.system_tray_enabled,
        Value::Bool,
    );
    insert_opt(map, "maxLogFiles", backup.max_log_files, Value::from);
    insert_str(map, "maxLogFileSize", backup.max_log_file_size.as_deref());
    insert_str(
        map,
        "maxLogFolderSize",
        backup.max_log_folder_size.as_deref(),
    );
    insert_str(map, "backupTime", backup.backup_time.as_deref());
    insert_opt(map, "backupInterval", backup.backup_interval, Value::from);
    insert_opt(map, "backupTTL", backup.backup_ttl, Value::from);
    insert_opt(
        map,
        "autoBackupIncludeManga",
        backup.auto_backup_include_manga,
        Value::Bool,
    );
    insert_opt(
        map,
        "autoBackupIncludeCategories",
        backup.auto_backup_include_categories,
        Value::Bool,
    );
    insert_opt(
        map,
        "autoBackupIncludeChapters",
        backup.auto_backup_include_chapters,
        Value::Bool,
    );
    insert_opt(
        map,
        "autoBackupIncludeTracking",
        backup.auto_backup_include_tracking,
        Value::Bool,
    );
    insert_opt(
        map,
        "autoBackupIncludeHistory",
        backup.auto_backup_include_history,
        Value::Bool,
    );
    insert_opt(
        map,
        "autoBackupIncludeClientData",
        backup.auto_backup_include_client_data,
        Value::Bool,
    );
    insert_opt(
        map,
        "autoBackupIncludeServerSettings",
        backup.auto_backup_include_server_settings,
        Value::Bool,
    );
    insert_opt(
        map,
        "autoBackupIncludeUserSettings",
        backup.auto_backup_include_user_settings,
        Value::Bool,
    );
    collect_part_c(map, backup);
}

fn collect_part_c(map: &mut BTreeMap<String, Value>, backup: &BackupServerSettings) {
    insert_str(map, "flareSolverrUrl", backup.flare_solverr_url.as_deref());
    insert_opt(
        map,
        "flareSolverrTimeout",
        backup.flare_solverr_timeout,
        Value::from,
    );
    insert_str(
        map,
        "flareSolverrSessionName",
        backup.flare_solverr_session_name.as_deref(),
    );
    insert_opt(
        map,
        "flareSolverrSessionTtl",
        backup.flare_solverr_session_ttl,
        Value::from,
    );
    insert_opt(
        map,
        "flareSolverrAsResponseFallback",
        backup.flare_solverr_as_response_fallback,
        Value::Bool,
    );
    insert_opt(
        map,
        "hikariMaxPoolSize",
        backup.hikari_max_pool_size,
        Value::from,
    );
    insert_str(map, "databaseSchema", backup.database_schema.as_deref());
    insert_opt(map, "kcefEnabled", backup.kcef_enabled, Value::Bool);
}

fn collect_legacy(
    config: &ServerConfig,
    map: &mut BTreeMap<String, Value>,
    backup: &BackupServerSettings,
) {
    if let Some(enabled) = backup.basic_auth_enabled {
        let current_is_none = config
            .get_json("authMode")
            .and_then(|v| v.as_str().map(str::to_owned))
            .is_none_or(|mode| mode == "NONE");
        if current_is_none {
            let mode = if enabled { "BASIC_AUTH" } else { "NONE" };
            map.insert("authMode".to_owned(), Value::String(mode.to_owned()));
        }
    }
    insert_str(map, "authUsername", backup.basic_auth_username.as_deref());
    insert_str(map, "authPassword", backup.basic_auth_password.as_deref());
    if backup.extension_stores.is_empty() && !backup.extension_repos.is_empty() {
        let mut seen = HashSet::new();
        let deduped: Vec<Value> = backup
            .extension_repos
            .iter()
            .filter(|repo| seen.insert((*repo).clone()))
            .cloned()
            .map(Value::String)
            .collect();
        map.insert("extensionStores".to_owned(), Value::Array(deduped));
    }
}

pub(crate) fn conversions_from_json(value: &Value) -> Vec<BackupSettingsDownloadConversionType> {
    value
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(mime, item)| {
            let text = |key: &str| item.get(key)?.as_str().map(str::to_owned);
            Some(BackupSettingsDownloadConversionType {
                mime_type: Some(mime.clone()),
                target: Some(text("target")?),
                compression_level: item.get("compressionLevel").and_then(Value::as_f64),
                call_timeout: text("callTimeout"),
                connect_timeout: text("connectTimeout"),
                headers: item
                    .get("headers")
                    .and_then(Value::as_object)
                    .into_iter()
                    .flatten()
                    .filter_map(|(name, v)| {
                        Some(crate::backup::BackupSettingsDownloadConversionHeaderType {
                            name: Some(name.clone()),
                            value: Some(v.as_str()?.to_owned()),
                        })
                    })
                    .collect(),
            })
        })
        .collect()
}

pub(crate) fn setting_code(
    value: Option<&str>,
    name: fn(i32) -> Option<&'static str>,
) -> Option<i32> {
    let expected = value?;
    (0..)
        .map_while(|n| name(n).map(|key| (n, key)))
        .find(|(_, key)| *key == expected)
        .map(|(n, _)| n)
}

pub(crate) fn backup(config: &ServerConfig) -> BackupServerSettings {
    let int = |key| config.i64_value(key).and_then(|n| i32::try_from(n).ok());
    BackupServerSettings {
        ip: config.string_value("ip"),
        port: int("port"),
        socks_proxy_enabled: config.bool_value("socksProxyEnabled"),
        socks_proxy_version: int("socksProxyVersion"),
        socks_proxy_host: config.string_value("socksProxyHost"),
        socks_proxy_port: config.string_value("socksProxyPort"),
        web_ui_flavor: setting_code(
            config.string_value("webUIFlavor").as_deref(),
            web_ui_flavor_str,
        ),
        initial_open_in_browser_enabled: config.bool_value("initialOpenInBrowserEnabled"),
        web_ui_interface: setting_code(
            config.string_value("webUIInterface").as_deref(),
            web_ui_interface_str,
        ),
        electron_path: config.string_value("electronPath"),
        web_ui_channel: setting_code(
            config.string_value("webUIChannel").as_deref(),
            web_ui_channel_str,
        ),
        web_ui_update_check_interval: config
            .get_json("webUIUpdateCheckInterval")
            .and_then(|v| v.as_f64()),
        download_as_cbz: config.bool_value("downloadAsCbz"),
        downloads_path: config.string_value("downloadsPath"),
        max_sources_in_parallel: int("maxSourcesInParallel"),
        global_update_interval: config
            .get_json("globalUpdateInterval")
            .and_then(|v| v.as_f64()),
        debug_logs_enabled: config.bool_value("debugLogsEnabled"),
        system_tray_enabled: config.bool_value("systemTrayEnabled"),
        max_log_files: int("maxLogFiles"),
        max_log_file_size: config.string_value("maxLogFileSize"),
        max_log_folder_size: config.string_value("maxLogFolderSize"),
        backup_path: config.string_value("backupPath"),
        backup_time: config.string_value("backupTime"),
        backup_interval: int("backupInterval"),
        backup_ttl: int("backupTTL"),
        local_source_path: config.string_value("localSourcePath"),
        flare_solverr_enabled: config.bool_value("flareSolverrEnabled"),
        flare_solverr_url: config.string_value("flareSolverrUrl"),
        flare_solverr_timeout: int("flareSolverrTimeout"),
        flare_solverr_session_name: config.string_value("flareSolverrSessionName"),
        flare_solverr_session_ttl: int("flareSolverrSessionTtl"),
        flare_solverr_as_response_fallback: config.bool_value("flareSolverrAsResponseFallback"),
        download_conversions: config
            .get_json("downloadConversions")
            .as_ref()
            .map_or_default(conversions_from_json),
        jwt_audience: config.string_value("jwtAudience"),
        jwt_token_expiry: config.string_value("jwtTokenExpiry"),
        jwt_refresh_expiry: config.string_value("jwtRefreshExpiry"),
        web_ui_enabled: config.bool_value("webUIEnabled"),
        web_ui_subpath: config.string_value("webUISubpath"),
        auto_backup_include_manga: config.bool_value("autoBackupIncludeManga"),
        auto_backup_include_categories: config.bool_value("autoBackupIncludeCategories"),
        auto_backup_include_chapters: config.bool_value("autoBackupIncludeChapters"),
        auto_backup_include_tracking: config.bool_value("autoBackupIncludeTracking"),
        auto_backup_include_history: config.bool_value("autoBackupIncludeHistory"),
        auto_backup_include_client_data: config.bool_value("autoBackupIncludeClientData"),
        auto_backup_include_server_settings: config.bool_value("autoBackupIncludeServerSettings"),
        use_hikari_connection_pool: config.bool_value("useHikariConnectionPool"),
        kcef_enabled: config.bool_value("kcefEnabled"),
        extension_stores: config
            .get_json("extensionStores")
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default(),
        auto_backup_include_user_settings: config.bool_value("autoBackupIncludeUserSettings"),
        hikari_max_pool_size: int("hikariMaxPoolSize"),
        database_schema: config.string_value("databaseSchema"),
        ..Default::default()
    }
}
