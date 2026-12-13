#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum UpdateStrategy {
    AlwaysUpdate = 0,
    OnlyFetchOnce = 1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum WebUiFlavor {
    Webui = 0,
    Vui = 1,
    Custom = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum WebUiInterface {
    Browser = 0,
    Electron = 1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum WebUiChannel {
    Bundled = 0,
    Stable = 1,
    Preview = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum SortOrder {
    Asc = 0,
    Desc = 1,
    AscNullsFirst = 2,
    DescNullsFirst = 3,
    AscNullsLast = 4,
    DescNullsLast = 5,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum AuthMode {
    None = 0,
    BasicAuth = 1,
    SimpleLogin = 2,
    UiLogin = 3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum KoreaderSyncChecksumMethod {
    Binary = 0,
    Filename = 1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum KoreaderSyncLegacyStrategy {
    Prompt = 0,
    Silent = 1,
    Send = 2,
    Receive = 3,
    Disabled = 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum DatabaseType {
    H2 = 0,
    Postgresql = 1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum KoreaderSyncConflictStrategy {
    Prompt = 0,
    KeepLocal = 1,
    KeepRemote = 2,
    Disabled = 3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum CbzMediaType {
    Modern = 0,
    Legacy = 1,
    Compatible = 2,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct StringEntry {
    #[prost(string, optional, tag = "1")]
    pub key: Option<String>,
    #[prost(string, optional, tag = "2")]
    pub value: Option<String>,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BackupDeletedItem {
    #[prost(string, tag = "1")]
    pub kind: String,
    #[prost(string, tag = "2")]
    pub key: String,
    #[prost(int64, tag = "3")]
    pub seq: i64,
    #[prost(int64, tag = "4")]
    pub at: i64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct Backup {
    #[prost(message, repeated, tag = "1")]
    pub backup_manga: Vec<BackupManga>,
    #[prost(message, repeated, tag = "2")]
    pub backup_categories: Vec<BackupCategory>,
    #[prost(message, repeated, tag = "101")]
    pub backup_sources: Vec<BackupSource>,
    #[prost(message, repeated, tag = "9000")]
    pub meta: Vec<StringEntry>,
    #[prost(message, optional, boxed, tag = "9001")]
    pub server_settings: Option<Box<BackupServerSettings>>,
    #[prost(message, optional, boxed, tag = "9002")]
    pub user_settings: Option<Box<BackupUserSettings>>,
    #[prost(message, repeated, tag = "11000")]
    pub deletions: Vec<BackupDeletedItem>,
}

const _: () = assert!(std::mem::size_of::<Backup>() <= 160);

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct BackupManga {
    #[prost(int64, optional, tag = "1")]
    pub source: Option<i64>,
    #[prost(string, optional, tag = "2")]
    pub url: Option<String>,
    #[prost(string, optional, tag = "3")]
    pub title: Option<String>,
    #[prost(string, optional, tag = "4")]
    pub artist: Option<String>,
    #[prost(string, optional, tag = "5")]
    pub author: Option<String>,
    #[prost(string, optional, tag = "6")]
    pub description: Option<String>,
    #[prost(string, repeated, tag = "7")]
    pub genre: Vec<String>,
    #[prost(int32, tag = "8")]
    pub status: i32,
    #[prost(string, optional, tag = "9")]
    pub thumbnail_url: Option<String>,
    #[prost(int64, tag = "13")]
    pub date_added: i64,
    #[prost(int32, tag = "14")]
    pub viewer: i32,
    #[prost(message, repeated, tag = "16")]
    pub chapters: Vec<BackupChapter>,
    #[prost(int32, repeated, packed = "false", tag = "17")]
    pub categories: Vec<i32>,
    #[prost(message, repeated, tag = "18")]
    pub tracking: Vec<BackupTracking>,
    #[prost(bool, optional, tag = "100")]
    pub favorite: Option<bool>,
    #[prost(int32, tag = "101")]
    pub chapter_flags: i32,
    #[prost(int32, optional, tag = "103")]
    pub viewer_flags: Option<i32>,
    #[prost(message, repeated, tag = "104")]
    pub history: Vec<BackupHistory>,
    #[prost(enumeration = "UpdateStrategy", tag = "105")]
    pub update_strategy: i32,
    #[prost(int64, tag = "106")]
    pub last_modified_at: i64,
    #[prost(int64, tag = "109")]
    pub version: i64,
    #[prost(bool, tag = "111")]
    pub initialized: bool,
    #[prost(bytes = "bytes", optional, tag = "112")]
    pub memo: Option<::prost::bytes::Bytes>,
    #[prost(message, repeated, tag = "9000")]
    pub meta: Vec<StringEntry>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct BackupChapter {
    #[prost(string, optional, tag = "1")]
    pub url: Option<String>,
    #[prost(string, optional, tag = "2")]
    pub name: Option<String>,
    #[prost(string, optional, tag = "3")]
    pub scanlator: Option<String>,
    #[prost(bool, tag = "4")]
    pub read: bool,
    #[prost(bool, tag = "5")]
    pub bookmark: bool,
    #[prost(int32, tag = "6")]
    pub last_page_read: i32,
    #[prost(int64, tag = "7")]
    pub date_fetch: i64,
    #[prost(int64, tag = "8")]
    pub date_upload: i64,
    #[prost(float, optional, tag = "9")]
    pub chapter_number: Option<f32>,
    #[prost(int32, tag = "10")]
    pub source_order: i32,
    #[prost(int64, tag = "11")]
    pub last_modified_at: i64,
    #[prost(int64, tag = "12")]
    pub version: i64,
    #[prost(bytes = "bytes", optional, tag = "13")]
    pub memo: Option<::prost::bytes::Bytes>,
    #[prost(message, repeated, tag = "9000")]
    pub meta: Vec<StringEntry>,
}

const _: () = assert!(std::mem::size_of::<BackupChapter>() <= 184);

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BackupCategory {
    #[prost(string, optional, tag = "1")]
    pub name: Option<String>,
    #[prost(int32, optional, tag = "2")]
    pub order: Option<i32>,
    #[prost(int32, optional, tag = "100")]
    pub flags: Option<i32>,
    #[prost(int64, optional, tag = "601")]
    pub version: Option<i64>,
    #[prost(int64, optional, tag = "602")]
    pub uid: Option<i64>,
    #[prost(int64, optional, tag = "603")]
    pub last_modified_at: Option<i64>,
    #[prost(message, repeated, tag = "9000")]
    pub meta: Vec<StringEntry>,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BackupHistory {
    #[prost(string, optional, tag = "1")]
    pub url: Option<String>,
    #[prost(int64, optional, tag = "2")]
    pub last_read: Option<i64>,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BackupSource {
    #[prost(string, optional, tag = "1")]
    pub name: Option<String>,
    #[prost(int64, optional, tag = "2")]
    pub source_id: Option<i64>,
    #[prost(message, repeated, tag = "9000")]
    pub meta: Vec<StringEntry>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct BackupTracking {
    #[prost(int32, optional, tag = "1")]
    pub sync_id: Option<i32>,
    #[prost(int64, optional, tag = "2")]
    pub library_id: Option<i64>,
    #[prost(int32, optional, tag = "3")]
    pub media_id_int: Option<i32>,
    #[prost(string, optional, tag = "4")]
    pub tracking_url: Option<String>,
    #[prost(string, optional, tag = "5")]
    pub title: Option<String>,
    #[prost(float, optional, tag = "6")]
    pub last_chapter_read: Option<f32>,
    #[prost(int32, optional, tag = "7")]
    pub total_chapters: Option<i32>,
    #[prost(float, optional, tag = "8")]
    pub score: Option<f32>,
    #[prost(int32, optional, tag = "9")]
    pub status: Option<i32>,
    #[prost(int64, optional, tag = "10")]
    pub started_reading_date: Option<i64>,
    #[prost(int64, optional, tag = "11")]
    pub finished_reading_date: Option<i64>,
    #[prost(bool, optional, tag = "12")]
    pub r#private: Option<bool>,
    #[prost(int64, optional, tag = "100")]
    pub media_id: Option<i64>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct BackupSettingsDownloadConversionType {
    #[prost(string, optional, tag = "1")]
    pub mime_type: Option<String>,
    #[prost(string, optional, tag = "2")]
    pub target: Option<String>,
    #[prost(double, optional, tag = "3")]
    pub compression_level: Option<f64>,
    #[prost(string, optional, tag = "4")]
    pub call_timeout: Option<String>,
    #[prost(string, optional, tag = "5")]
    pub connect_timeout: Option<String>,
    #[prost(message, repeated, tag = "6")]
    pub headers: Vec<BackupSettingsDownloadConversionHeaderType>,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BackupSettingsDownloadConversionHeaderType {
    #[prost(string, optional, tag = "1")]
    pub name: Option<String>,
    #[prost(string, optional, tag = "2")]
    pub value: Option<String>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct BackupServerSettings {
    #[prost(string, optional, tag = "1")]
    pub ip: Option<String>,
    #[prost(int32, optional, tag = "2")]
    pub port: Option<i32>,
    #[prost(bool, optional, tag = "3")]
    pub socks_proxy_enabled: Option<bool>,
    #[prost(int32, optional, tag = "4")]
    pub socks_proxy_version: Option<i32>,
    #[prost(string, optional, tag = "5")]
    pub socks_proxy_host: Option<String>,
    #[prost(string, optional, tag = "6")]
    pub socks_proxy_port: Option<String>,
    #[prost(string, optional, tag = "7")]
    pub socks_proxy_username: Option<String>,
    #[prost(string, optional, tag = "8")]
    pub socks_proxy_password: Option<String>,
    #[prost(int32, optional, tag = "9")]
    pub web_ui_flavor: Option<i32>,
    #[prost(bool, optional, tag = "10")]
    pub initial_open_in_browser_enabled: Option<bool>,
    #[prost(int32, optional, tag = "11")]
    pub web_ui_interface: Option<i32>,
    #[prost(string, optional, tag = "12")]
    pub electron_path: Option<String>,
    #[prost(int32, optional, tag = "13")]
    pub web_ui_channel: Option<i32>,
    #[prost(double, optional, tag = "14")]
    pub web_ui_update_check_interval: Option<f64>,
    #[prost(bool, optional, tag = "15")]
    pub download_as_cbz: Option<bool>,
    #[prost(string, optional, tag = "16")]
    pub downloads_path: Option<String>,
    #[prost(bool, optional, tag = "17")]
    pub auto_download_new_chapters: Option<bool>,
    #[prost(bool, optional, tag = "18")]
    pub exclude_entry_with_unread_chapters: Option<bool>,
    #[prost(int32, optional, tag = "19")]
    pub auto_download_ahead_limit: Option<i32>,
    #[prost(int32, optional, tag = "20")]
    pub auto_download_new_chapters_limit: Option<i32>,
    #[prost(bool, optional, tag = "21")]
    pub auto_download_ignore_re_uploads: Option<bool>,
    #[prost(string, repeated, tag = "22")]
    pub extension_repos: Vec<String>,
    #[prost(int32, optional, tag = "23")]
    pub max_sources_in_parallel: Option<i32>,
    #[prost(bool, optional, tag = "24")]
    pub exclude_unread_chapters: Option<bool>,
    #[prost(bool, optional, tag = "25")]
    pub exclude_not_started: Option<bool>,
    #[prost(bool, optional, tag = "26")]
    pub exclude_completed: Option<bool>,
    #[prost(double, optional, tag = "27")]
    pub global_update_interval: Option<f64>,
    #[prost(bool, optional, tag = "28")]
    pub update_mangas: Option<bool>,
    #[prost(bool, optional, tag = "29")]
    pub basic_auth_enabled: Option<bool>,
    #[prost(string, optional, tag = "30")]
    pub auth_username: Option<String>,
    #[prost(string, optional, tag = "31")]
    pub auth_password: Option<String>,
    #[prost(bool, optional, tag = "32")]
    pub debug_logs_enabled: Option<bool>,
    #[prost(bool, optional, tag = "33")]
    pub gql_debug_logs_enabled: Option<bool>,
    #[prost(bool, optional, tag = "34")]
    pub system_tray_enabled: Option<bool>,
    #[prost(int32, optional, tag = "35")]
    pub max_log_files: Option<i32>,
    #[prost(string, optional, tag = "36")]
    pub max_log_file_size: Option<String>,
    #[prost(string, optional, tag = "37")]
    pub max_log_folder_size: Option<String>,
    #[prost(string, optional, tag = "38")]
    pub backup_path: Option<String>,
    #[prost(string, optional, tag = "39")]
    pub backup_time: Option<String>,
    #[prost(int32, optional, tag = "40")]
    pub backup_interval: Option<i32>,
    #[prost(int32, optional, tag = "41")]
    pub backup_ttl: Option<i32>,
    #[prost(string, optional, tag = "42")]
    pub local_source_path: Option<String>,
    #[prost(bool, optional, tag = "43")]
    pub flare_solverr_enabled: Option<bool>,
    #[prost(string, optional, tag = "44")]
    pub flare_solverr_url: Option<String>,
    #[prost(int32, optional, tag = "45")]
    pub flare_solverr_timeout: Option<i32>,
    #[prost(string, optional, tag = "46")]
    pub flare_solverr_session_name: Option<String>,
    #[prost(int32, optional, tag = "47")]
    pub flare_solverr_session_ttl: Option<i32>,
    #[prost(bool, optional, tag = "48")]
    pub flare_solverr_as_response_fallback: Option<bool>,
    #[prost(bool, optional, tag = "49")]
    pub opds_use_binary_file_sizes: Option<bool>,
    #[prost(int32, optional, tag = "50")]
    pub opds_items_per_page: Option<i32>,
    #[prost(bool, optional, tag = "51")]
    pub opds_enable_page_read_progress: Option<bool>,
    #[prost(bool, optional, tag = "52")]
    pub opds_mark_as_read_on_download: Option<bool>,
    #[prost(bool, optional, tag = "53")]
    pub opds_show_only_unread_chapters: Option<bool>,
    #[prost(bool, optional, tag = "54")]
    pub opds_show_only_downloaded_chapters: Option<bool>,
    #[prost(int32, optional, tag = "55")]
    pub opds_chapter_sort_order: Option<i32>,
    #[prost(int32, optional, tag = "56")]
    pub auth_mode: Option<i32>,
    #[prost(message, repeated, tag = "57")]
    pub download_conversions: Vec<BackupSettingsDownloadConversionType>,
    #[prost(string, optional, tag = "58")]
    pub jwt_audience: Option<String>,
    #[prost(string, optional, tag = "59")]
    pub koreader_sync_server_url: Option<String>,
    #[prost(string, optional, tag = "60")]
    pub koreader_sync_username: Option<String>,
    #[prost(string, optional, tag = "61")]
    pub koreader_sync_userkey: Option<String>,
    #[prost(string, optional, tag = "62")]
    pub koreader_sync_device_id: Option<String>,
    #[prost(int32, optional, tag = "63")]
    pub koreader_sync_checksum_method: Option<i32>,
    #[prost(int32, optional, tag = "64")]
    pub koreader_sync_strategy: Option<i32>,
    #[prost(double, optional, tag = "65")]
    pub koreader_sync_percentage_tolerance: Option<f64>,
    #[prost(string, optional, tag = "66")]
    pub jwt_token_expiry: Option<String>,
    #[prost(string, optional, tag = "67")]
    pub jwt_refresh_expiry: Option<String>,
    #[prost(bool, optional, tag = "68")]
    pub web_ui_enabled: Option<bool>,
    #[prost(int32, optional, tag = "69")]
    pub database_type: Option<i32>,
    #[prost(string, optional, tag = "70")]
    pub database_url: Option<String>,
    #[prost(string, optional, tag = "71")]
    pub database_username: Option<String>,
    #[prost(string, optional, tag = "72")]
    pub database_password: Option<String>,
    #[prost(int32, optional, tag = "73")]
    pub koreader_sync_strategy_forward: Option<i32>,
    #[prost(int32, optional, tag = "74")]
    pub koreader_sync_strategy_backward: Option<i32>,
    #[prost(string, optional, tag = "75")]
    pub web_ui_subpath: Option<String>,
    #[prost(bool, optional, tag = "76")]
    pub auto_backup_include_manga: Option<bool>,
    #[prost(bool, optional, tag = "77")]
    pub auto_backup_include_categories: Option<bool>,
    #[prost(bool, optional, tag = "78")]
    pub auto_backup_include_chapters: Option<bool>,
    #[prost(bool, optional, tag = "79")]
    pub auto_backup_include_tracking: Option<bool>,
    #[prost(bool, optional, tag = "80")]
    pub auto_backup_include_history: Option<bool>,
    #[prost(bool, optional, tag = "81")]
    pub auto_backup_include_client_data: Option<bool>,
    #[prost(bool, optional, tag = "82")]
    pub auto_backup_include_server_settings: Option<bool>,
    #[prost(int32, optional, tag = "83")]
    pub opds_cbz_mimetype: Option<i32>,
    #[prost(message, repeated, tag = "84")]
    pub serve_conversions: Vec<BackupSettingsDownloadConversionType>,
    #[prost(bool, optional, tag = "85")]
    pub use_hikari_connection_pool: Option<bool>,
    #[prost(bool, optional, tag = "86")]
    pub kcef_enabled: Option<bool>,
    #[prost(bool, optional, tag = "87")]
    pub sync_yomi_enabled: Option<bool>,
    #[prost(string, optional, tag = "88")]
    pub sync_yomi_host: Option<String>,
    #[prost(string, optional, tag = "89")]
    pub sync_yomi_api_key: Option<String>,
    #[prost(bool, optional, tag = "90")]
    pub sync_data_manga: Option<bool>,
    #[prost(bool, optional, tag = "91")]
    pub sync_data_chapters: Option<bool>,
    #[prost(bool, optional, tag = "92")]
    pub sync_data_tracking: Option<bool>,
    #[prost(bool, optional, tag = "93")]
    pub sync_data_history: Option<bool>,
    #[prost(bool, optional, tag = "94")]
    pub sync_data_categories: Option<bool>,
    #[prost(string, optional, tag = "95")]
    pub sync_interval: Option<String>,
    #[prost(bool, optional, tag = "96")]
    pub opds_skip_chapter_metadata_feed: Option<bool>,
    #[prost(string, repeated, tag = "97")]
    pub extension_stores: Vec<String>,
    #[prost(bool, optional, tag = "98")]
    pub auto_backup_include_user_settings: Option<bool>,
    #[prost(int32, optional, tag = "99")]
    pub hikari_max_pool_size: Option<i32>,
    #[prost(string, optional, tag = "100")]
    pub database_schema: Option<String>,
    #[prost(string, optional, tag = "99991")]
    pub basic_auth_username: Option<String>,
    #[prost(string, optional, tag = "99992")]
    pub basic_auth_password: Option<String>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct BackupUserSettings {
    #[prost(bool, optional, tag = "1")]
    pub exclude_unread_chapters: Option<bool>,
    #[prost(bool, optional, tag = "2")]
    pub exclude_not_started: Option<bool>,
    #[prost(bool, optional, tag = "3")]
    pub exclude_completed: Option<bool>,
    #[prost(bool, optional, tag = "4")]
    pub update_mangas: Option<bool>,
    #[prost(bool, optional, tag = "5")]
    pub auto_download_new_chapters: Option<bool>,
    #[prost(bool, optional, tag = "6")]
    pub exclude_entry_with_unread_chapters: Option<bool>,
    #[prost(int32, optional, tag = "7")]
    pub auto_download_new_chapters_limit: Option<i32>,
    #[prost(bool, optional, tag = "8")]
    pub auto_download_ignore_re_uploads: Option<bool>,
    #[prost(int32, optional, tag = "9")]
    pub opds_items_per_page: Option<i32>,
    #[prost(bool, optional, tag = "10")]
    pub opds_show_only_unread_chapters: Option<bool>,
    #[prost(bool, optional, tag = "11")]
    pub opds_show_only_downloaded_chapters: Option<bool>,
    #[prost(int32, optional, tag = "12")]
    pub opds_chapter_sort_order: Option<i32>,
    #[prost(bool, optional, tag = "13")]
    pub opds_mark_as_read_on_download: Option<bool>,
    #[prost(bool, optional, tag = "14")]
    pub opds_enable_page_read_progress: Option<bool>,
    #[prost(bool, optional, tag = "15")]
    pub opds_use_binary_file_sizes: Option<bool>,
    #[prost(int32, optional, tag = "16")]
    pub opds_cbz_mimetype: Option<i32>,
    #[prost(bool, optional, tag = "17")]
    pub opds_skip_chapter_metadata_feed: Option<bool>,
    #[prost(int32, optional, tag = "18")]
    pub koreader_sync_checksum_method: Option<i32>,
    #[prost(int32, optional, tag = "19")]
    pub koreader_sync_strategy_forward: Option<i32>,
    #[prost(int32, optional, tag = "20")]
    pub koreader_sync_strategy_backward: Option<i32>,
    #[prost(double, optional, tag = "21")]
    pub koreader_sync_percentage_tolerance: Option<f64>,
    #[prost(message, repeated, tag = "22")]
    pub serve_conversions: Vec<BackupSettingsDownloadConversionType>,
    #[prost(bool, optional, tag = "23")]
    pub sync_yomi_enabled: Option<bool>,
    #[prost(string, optional, tag = "24")]
    pub sync_interval: Option<String>,
    #[prost(string, optional, tag = "25")]
    pub sync_yomi_host: Option<String>,
    #[prost(string, optional, tag = "26")]
    pub sync_yomi_api_key: Option<String>,
    #[prost(bool, optional, tag = "27")]
    pub sync_data_manga: Option<bool>,
    #[prost(bool, optional, tag = "28")]
    pub sync_data_chapters: Option<bool>,
    #[prost(bool, optional, tag = "29")]
    pub sync_data_tracking: Option<bool>,
    #[prost(bool, optional, tag = "30")]
    pub sync_data_history: Option<bool>,
    #[prost(bool, optional, tag = "31")]
    pub sync_data_categories: Option<bool>,
}
