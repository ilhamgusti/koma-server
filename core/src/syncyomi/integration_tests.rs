use std::collections::HashMap;
use std::fs;
use std::io::Read;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use prost::Message;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::Notify;

use crate::backup::handlers::user_settings as backup_user_settings;
use crate::backup::{
    Backup, BackupCategory, BackupChapter, BackupDeletedItem, BackupFlags, BackupHistory,
    BackupImporter, BackupManga, BackupSource, BackupTracking, BackupUserSettings, SyncRestoreMode,
    decode_raw, encode_raw,
};
use crate::chapter::modify_chapter;
use crate::db::{self, Connection, DbPool};
use crate::graphql::types::{StartSyncResult, SyncState};
use crate::library::{add_manga_to_library, get_category_list};
use crate::lifecycle::TaskScope;
use crate::source::SourceRegistry;
use crate::track::http::HttpClient;
use crate::track::manager::Trackers;
use crate::track::preferences::{FileStore, TrackerPreferences};
use crate::update::{UpdateConfig, Updater};
use crate::user::settings;

use super::delta::{chapter_tombstone_key, crc32_ieee, part_for_manga, tracker_unlink_key};
use super::protocol::{
    Capabilities, ClientIdentity, DeletionItem, FullSyncCapabilities, KOMA_APP_NAME,
    KOMA_APP_VERSION, KOMA_DEVICE_NAME, KnownFieldsCapabilities, format_id_ranges, probe_v2,
};
use super::runtime::SyncRuntime;
use super::state::SyncPrefsStore;
use super::tombstones::apply_deletions;

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "koma-syncyomi-test-{label}-{}",
        uuid::Uuid::new_v4()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

async fn setup_runtime(
    label: &str,
    retry_base: Duration,
    full_sync_interval: Duration,
) -> (
    PathBuf,
    DbPool,
    Arc<BackupImporter>,
    Arc<SyncRuntime>,
    TaskScope,
) {
    let dir = temp_dir(label);
    let db_path = dir.join("test.db");
    let db = db::open(db_path.to_str().unwrap()).await.unwrap();
    let scope = TaskScope::new();
    let backup = Arc::new(BackupImporter::with_scope(&scope));
    let tracker_store = Arc::new(FileStore::open(dir.join("tracker.xml")).unwrap());
    let trackers = Arc::new(Trackers::new(
        HttpClient::with_client(reqwest::Client::new()),
        TrackerPreferences::new(tracker_store),
    ));
    let prefs = Arc::new(SyncPrefsStore::open(dir.join("settings").join("sync.xml")).unwrap());
    let runtime = Arc::new(SyncRuntime::with_timing(
        db.clone(),
        reqwest::Client::new(),
        Arc::clone(&backup),
        trackers,
        prefs,
        &scope,
        retry_base,
        full_sync_interval,
    ));
    (dir, db, backup, runtime, scope)
}

async fn set_user_setting(db: &DbPool, user_id: i32, key: &str, value: serde_json::Value) {
    let conn = db.connection();
    let setting = settings::get(key).unwrap();
    settings::set(&conn, i64::from(user_id), setting, &value)
        .await
        .unwrap();
}

async fn configure_sync(db: &DbPool, user_id: i32, host: &str, api_key: &str) {
    set_user_setting(db, user_id, "syncYomiEnabled", json!(true)).await;
    set_user_setting(db, user_id, "syncYomiHost", json!(host)).await;
    set_user_setting(db, user_id, "syncYomiApiKey", json!(api_key)).await;
}

async fn wait_for_terminal(runtime: &SyncRuntime, user_id: i32) -> SyncState {
    let mut rx = runtime.sync_states().subscribe(user_id);
    tokio::time::timeout(Duration::from_secs(10), async move {
        loop {
            if let Some(status) = rx.borrow().clone()
                && matches!(status.state, SyncState::Success | SyncState::Error)
            {
                return status.state;
            }
            rx.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}

fn gunzip(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(bytes)
        .read_to_end(&mut out)
        .unwrap();
    out
}

async fn spawn_mock_server(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), handle)
}

#[test]
fn crc32_and_part_bucketing_match_spec_vectors() {
    assert_eq!(
        crc32_ieee(b"2499283573021220255|/manga/one-piece"),
        125_998_435
    );
    assert_eq!(
        part_for_manga(2_499_283_573_021_220_255, "/manga/one-piece", 4),
        3
    );
    assert_eq!(crc32_ieee(b"1|/m"), 354_940_004);
    assert_eq!(part_for_manga(1, "/m", 7), 6);
}

#[test]
fn identity_headers_and_capability_negotiation() {
    let identity = ClientIdentity::koma("http://sync.local", "secret", "dev-123");
    let req = probe_v2(&identity).unwrap();
    assert!(
        req.headers
            .iter()
            .any(|(k, v)| k == "X-Device-Name" && v == KOMA_DEVICE_NAME)
    );
    assert!(
        req.headers
            .iter()
            .any(|(k, v)| k == "X-App-Name" && v == KOMA_APP_NAME)
    );
    assert!(
        req.headers
            .iter()
            .any(|(k, v)| k == "X-App-Version" && v == KOMA_APP_VERSION)
    );

    assert_eq!(
        format_id_ranges(&[11, 1, 2, 3, 4, 5, 7, 0, -1]),
        Some("1-5,7,11".to_owned())
    );

    let full_caps = Capabilities {
        features: vec![
            "parts".to_owned(),
            "known-fields".to_owned(),
            "tracker-unlinks".to_owned(),
            "keeps-unstated-lists".to_owned(),
        ],
        full_sync: Some(FullSyncCapabilities { parts: 4 }),
        known_fields: Some(KnownFieldsCapabilities {
            kinds: vec![
                "manga".to_owned(),
                "chapter".to_owned(),
                "history".to_owned(),
            ],
        }),
    };
    let all_flags = BackupFlags {
        include_client_data: false,
        include_server_settings: false,
        include_user_settings: false,
        ..BackupFlags::default()
    };
    assert_eq!(full_caps.suggested_parts(), 4);
    assert_eq!(
        full_caps.known_fields_header(all_flags).as_deref(),
        Some("manga=1-9,13,14,16-18,100,101,103-106,109,111,112;chapter=1-13;history=1,2")
    );
    assert_eq!(
        full_caps
            .known_trackers_header(all_flags, &[1, 2, 3, 4, 5, 7, 11])
            .as_deref(),
        Some("1-5,7,11")
    );
    assert!(full_caps.should_upload_tracking(all_flags));

    let no_tracking_flags = BackupFlags {
        include_tracking: false,
        include_categories: false,
        ..all_flags
    };
    assert_eq!(
        full_caps.known_fields_header(no_tracking_flags).as_deref(),
        Some("manga=1-9,13,14,16,100,101,103-106,109,111,112;chapter=1-13;history=1,2")
    );
    assert_eq!(
        full_caps.known_trackers_header(no_tracking_flags, &[1, 2, 3]),
        None
    );

    let no_unlink_caps = Capabilities {
        features: vec!["known-fields".to_owned(), "keeps-unstated-lists".to_owned()],
        full_sync: None,
        known_fields: Some(KnownFieldsCapabilities {
            kinds: vec!["manga".to_owned()],
        }),
    };
    assert!(!no_unlink_caps.should_upload_tracking(all_flags));
    assert_eq!(
        no_unlink_caps.known_fields_header(all_flags).as_deref(),
        Some("manga=1-9,13,14,16,17,100,101,103-106,109,111,112")
    );
    assert_eq!(
        no_unlink_caps.known_trackers_header(all_flags, &[1, 2]),
        None
    );
}

#[test]
fn preserves_migrated_sync_xml_and_isolates_on_host_or_key_change() {
    let dir = temp_dir("sync-xml-migrate");
    let xml_path = dir.join("settings").join("sync.xml");
    fs::create_dir_all(xml_path.parent().unwrap()).unwrap();
    fs::write(
        &xml_path,
        concat!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"no\"?>\n",
            "<!DOCTYPE properties SYSTEM \"http://java.sun.com/dtd/properties.dtd\">\n",
            "<properties>\n",
            "<entry key=\"device_id_1\">11111111-2222-3333-4444-555555555555</entry>\n",
            "<entry key=\"sync_cursor_1\">42</entry>\n",
            "<entry key=\"last_sync_etag_1\">seq=42</entry>\n",
            "<entry key=\"v2_probed_host_1\">https://sync.example</entry>\n",
            "<entry key=\"server_supports_v2_1\">true</entry>\n",
            "<entry key=\"last_scheduled_sync_1\">1700000000000</entry>\n",
            "<entry key=\"pending_deleted_category_uids_1\">101,202</entry>\n",
            "<entry key=\"pending_deleted_chapter_keys_1\">1|/m\u{1f}/c1</entry>\n",
            "</properties>\n"
        ),
    )
    .unwrap();

    let store = SyncPrefsStore::open(xml_path).unwrap();
    assert_eq!(
        store.device_id(1).unwrap(),
        "11111111-2222-3333-4444-555555555555"
    );
    assert!(
        !store
            .ensure_endpoint(1, "https://sync.example", "key-a")
            .unwrap()
    );
    assert_eq!(store.sync_cursor(1), 42);
    assert_eq!(store.last_etag(1), "seq=42");
    assert_eq!(store.pending_deleted_categories(1), vec!["101", "202"]);
    assert_eq!(store.pending_deleted_chapters(1).len(), 1);

    assert!(
        store
            .ensure_endpoint(1, "https://sync.example", "key-b")
            .unwrap()
    );
    assert_eq!(store.sync_cursor(1), 0);
    assert_eq!(store.last_etag(1), "");
    assert_eq!(store.pending_deleted_categories(1), [] as [String; 0]);
    assert_eq!(store.pending_deleted_chapters(1), [] as [DeletionItem; 0]);
    assert_eq!(
        store.device_id(1).unwrap(),
        "11111111-2222-3333-4444-555555555555"
    );
    assert_eq!(store.last_scheduled_sync_ms(1), Some(1_700_000_000_000));

    store.remember_deleted_category(1, 999).unwrap();
    store
        .remember_tracker_unlink(1, "1|/m\u{1f}2".to_owned(), 100)
        .unwrap();
    assert!(
        store
            .ensure_endpoint(1, "https://other.example", "key-b")
            .unwrap()
    );
    assert_eq!(store.pending_deleted_categories(1), [] as [String; 0]);
    assert_eq!(store.pending_tracker_unlinks(1), [] as [DeletionItem; 0]);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn backup_imported_sync_config_requires_explicit_reenable() {
    let dir = temp_dir("backup-reenable");
    let db = db::open(dir.join("test.db").to_str().unwrap())
        .await
        .unwrap();
    let conn = db.connection();

    set_user_setting(&db, 1, "syncYomiEnabled", json!(true)).await;
    let unrelated = BackupUserSettings {
        update_mangas: Some(true),
        ..BackupUserSettings::default()
    };
    backup_user_settings::restore(&conn, 1, Some(&unrelated), None)
        .await
        .unwrap();
    let enabled_setting = settings::get("syncYomiEnabled").unwrap();
    assert_eq!(
        settings::value(&conn, 1, enabled_setting).await.unwrap(),
        json!(true)
    );

    let imported_sync = BackupUserSettings {
        sync_yomi_enabled: Some(true),
        sync_yomi_host: Some("https://imported.example".to_owned()),
        sync_yomi_api_key: Some("imported-key".to_owned()),
        ..BackupUserSettings::default()
    };
    backup_user_settings::restore(&conn, 1, Some(&imported_sync), None)
        .await
        .unwrap();
    assert_eq!(
        settings::value(&conn, 1, enabled_setting).await.unwrap(),
        json!(false)
    );
    let _ = fs::remove_dir_all(&dir);
}

async fn query_i64(conn: &Connection, sql: &str) -> i64 {
    conn.query(sql, ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<i64>(0)
        .unwrap()
}

async fn seed_tombstone_fixture(conn: &Connection) {
    conn.execute(
        "INSERT INTO useraccount (id, username, password) VALUES (2, 'bob', 'pw')",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO manga (id, url, title, source) VALUES (10, '/m1', 'Manga 1', 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO mangauser (manga, user_id, in_library, version, last_modified_at, is_syncing) \
         VALUES (10, 1, 1, 5, 1000, 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO mangauser (manga, user_id, in_library, version, last_modified_at, is_syncing) \
         VALUES (10, 2, 1, 2, 1000, 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO chapter (id, url, name, source_order, manga, is_downloaded) \
         VALUES (100, '/c-dl', 'Ch DL', 1, 10, 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO chapter (id, url, name, source_order, manga, is_downloaded) \
         VALUES (101, '/c-newer', 'Ch Newer', 2, 10, 0)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO chapter (id, url, name, source_order, manga, is_downloaded) \
         VALUES (102, '/c-shared', 'Ch Shared', 3, 10, 0)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO chapteruser (chapter, user_id, read, last_read_at, version, last_modified_at, is_downloaded, is_syncing) \
         VALUES (100, 1, 1, 900, 2, 900, 1, 1), (101, 1, 1, 1200, 3, 1200, 0, 1), (102, 1, 1, 900, 2, 900, 0, 1), (102, 2, 1, 900, 2, 900, 0, 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO trackrecord (manga_id, sync_id, remote_id, title, last_chapter_read, total_chapters, status, score, remote_url, start_date, finish_date, user_id) \
         VALUES (10, 2, 99, 'Manga 1', 1.0, 10, 1, 8.0, '', 0, 0, 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "UPDATE mangauser SET version = 5, last_modified_at = 1000, is_syncing = 0 WHERE manga = 10 AND user_id = 1",
        (),
    )
    .await
    .unwrap();
}

fn sample_tombstone_deletions() -> Vec<BackupDeletedItem> {
    vec![
        BackupDeletedItem {
            kind: "chapter".to_owned(),
            key: chapter_tombstone_key(1, "/m1", "/c-dl"),
            seq: 1,
            at: 1100,
        },
        BackupDeletedItem {
            kind: "chapter".to_owned(),
            key: chapter_tombstone_key(1, "/m1", "/c-newer"),
            seq: 2,
            at: 1100,
        },
        BackupDeletedItem {
            kind: "chapter".to_owned(),
            key: chapter_tombstone_key(1, "/m1", "/c-shared"),
            seq: 3,
            at: 1100,
        },
        BackupDeletedItem {
            kind: "tracking".to_owned(),
            key: tracker_unlink_key(1, "/m1", 2),
            seq: 4,
            at: 500,
        },
    ]
}

#[tokio::test]
async fn tombstones_preserve_newer_edits_downloads_and_shared_data() {
    let dir = temp_dir("tombstones");
    let db = db::open(dir.join("test.db").to_str().unwrap())
        .await
        .unwrap();
    let conn = db.connection();

    seed_tombstone_fixture(&conn).await;

    let deletions = sample_tombstone_deletions();
    let flags = BackupFlags {
        include_client_data: false,
        include_server_settings: false,
        include_user_settings: false,
        ..BackupFlags::default()
    };
    apply_deletions(&conn, 1, &deletions, flags).await.unwrap();

    assert_eq!(
        query_i64(
            &conn,
            "SELECT COUNT(*) FROM chapteruser WHERE chapter = 100 AND user_id = 1"
        )
        .await,
        1
    );
    assert_eq!(
        query_i64(
            &conn,
            "SELECT COUNT(*) FROM chapteruser WHERE chapter = 101 AND user_id = 1"
        )
        .await,
        1
    );
    assert_eq!(
        query_i64(
            &conn,
            "SELECT COUNT(*) FROM chapteruser WHERE chapter = 102 AND user_id = 1"
        )
        .await,
        0
    );
    assert_eq!(
        query_i64(
            &conn,
            "SELECT COUNT(*) FROM chapteruser WHERE chapter = 102 AND user_id = 2"
        )
        .await,
        1
    );
    assert_eq!(
        query_i64(&conn, "SELECT COUNT(*) FROM chapter WHERE id = 102").await,
        1
    );
    assert_eq!(
        query_i64(
            &conn,
            "SELECT COUNT(*) FROM trackrecord WHERE user_id = 1 AND manga_id = 10"
        )
        .await,
        0
    );
    assert_eq!(
        query_i64(
            &conn,
            "SELECT version FROM mangauser WHERE user_id = 1 AND manga = 10"
        )
        .await,
        5
    );
    let _ = fs::remove_dir_all(&dir);
}

#[derive(Default)]
struct V2MockState {
    deletions_received: Mutex<Vec<serde_json::Value>>,
    merge_headers: Mutex<Vec<HashMap<String, String>>>,
    merge_bodies: Mutex<Vec<Backup>>,
    probe_failures_left: AtomicUsize,
    part_cursors: Mutex<Vec<i64>>,
    response_backup: Mutex<Backup>,
}

fn sample_v2_remote_backup() -> Backup {
    Backup {
        backup_manga: vec![BackupManga {
            source: Some(0),
            url: Some("/remote-1".to_owned()),
            title: Some("Remote Title".to_owned()),
            favorite: Some(true),
            version: 3,
            last_modified_at: 1_700_000_000,
            chapters: vec![BackupChapter {
                url: Some("/remote-1/c1".to_owned()),
                name: Some("Ch 1".to_owned()),
                read: true,
                version: 2,
                last_modified_at: 1_700_000_000,
                ..BackupChapter::default()
            }],
            history: vec![BackupHistory {
                url: Some("/remote-1/c1".to_owned()),
                last_read: Some(1_700_000_000_000),
            }],
            tracking: vec![BackupTracking {
                sync_id: Some(2),
                media_id: Some(777),
                title: Some("Remote Title".to_owned()),
                status: Some(1),
                last_chapter_read: Some(1.0),
                score: Some(9.0),
                ..BackupTracking::default()
            }],
            ..BackupManga::default()
        }],
        backup_categories: vec![BackupCategory {
            name: Some("SyncedCat".to_owned()),
            order: Some(0),
            uid: Some(5001),
            version: Some(1),
            last_modified_at: Some(1_700_000_000),
            ..BackupCategory::default()
        }],
        backup_sources: vec![BackupSource {
            name: Some("Local source".to_owned()),
            source_id: Some(0),
            meta: Vec::new(),
        }],
        ..Backup::default()
    }
}

fn build_v2_mock_router(state: Arc<V2MockState>) -> Router {
    Router::new()
        .route(
            "/api/sync/v2/capabilities",
            get(|State(st): State<Arc<V2MockState>>| async move {
                if st.probe_failures_left.fetch_sub(1, Ordering::SeqCst) > 0 {
                    return (StatusCode::SERVICE_UNAVAILABLE, "retry").into_response();
                }
                Json(json!({
                    "features": ["parts", "deletions", "known-fields", "tracker-unlinks", "keeps-unstated-lists"],
                    "fullSync": { "parts": 3 },
                    "knownFields": { "kinds": ["manga", "chapter", "history"] }
                }))
                .into_response()
            }),
        )
        .route(
            "/api/sync/v2/deletions",
            post(|State(st): State<Arc<V2MockState>>, Json(body): Json<serde_json::Value>| async move {
                st.deletions_received.lock().unwrap().push(body);
                Json(json!({ "acknowledged": 2, "applied": 2 })).into_response()
            }),
        )
        .route(
            "/api/sync/v2/merge",
            post(|State(st): State<Arc<V2MockState>>, headers: HeaderMap, body: Bytes| async move {
                let mut hdr_map = HashMap::new();
                for (name, value) in &headers {
                    if let Ok(val) = value.to_str() {
                        hdr_map.insert(name.as_str().to_ascii_lowercase(), val.to_owned());
                    }
                }
                let part_hdr = hdr_map.get("x-sync-part").cloned();
                let decoded = decode_raw(&gunzip(&body)).unwrap();
                st.merge_headers.lock().unwrap().push(hdr_map);
                st.merge_bodies.lock().unwrap().push(decoded);

                let cursor = {
                    let mut cursors = st.part_cursors.lock().unwrap();
                    if cursors.is_empty() {
                        20
                    } else {
                        cursors.remove(0)
                    }
                };
                let reply_backup = if part_hdr.as_deref().is_none_or(|p| p.starts_with("0/")) {
                    st.response_backup.lock().unwrap().clone()
                } else {
                    Backup {
                        backup_categories: st.response_backup.lock().unwrap().backup_categories.clone(),
                        ..Backup::default()
                    }
                };
                let bytes = encode_raw(&reply_backup).unwrap();
                let mut resp_headers = HeaderMap::new();
                resp_headers.insert(
                    "X-Sync-Cursor",
                    HeaderValue::from_str(&cursor.to_string()).unwrap(),
                );
                resp_headers.insert("X-Sync-Changed", HeaderValue::from_static("true"));
                if let Some(part) = part_hdr {
                    resp_headers.insert("X-Sync-Part", HeaderValue::from_str(&part).unwrap());
                }
                (StatusCode::OK, resp_headers, bytes).into_response()
            }),
        )
        .route("/api/sync/event", post(|| async { StatusCode::OK }))
        .with_state(state)
}

fn assert_v2_full_sync_requests(state: &V2MockState) {
    let del_payloads = state.deletions_received.lock().unwrap();
    assert_eq!(del_payloads.len(), 1);
    let items = del_payloads[0]["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);

    let merge_hdrs = state.merge_headers.lock().unwrap();
    assert_eq!(merge_hdrs.len(), 3);
    assert_eq!(
        merge_hdrs[0].get("x-sync-part").map(String::as_str),
        Some("0/3")
    );
    assert_eq!(
        merge_hdrs[1].get("x-sync-part").map(String::as_str),
        Some("1/3")
    );
    assert_eq!(
        merge_hdrs[2].get("x-sync-part").map(String::as_str),
        Some("2/3")
    );
    assert_eq!(
        merge_hdrs[0]
            .get("x-sync-known-trackers")
            .map(String::as_str),
        Some("1-5,7,11")
    );
    assert!(merge_hdrs[0].contains_key("x-sync-known-fields"));
    assert_eq!(
        merge_hdrs[0]
            .get("x-sync-deleted-categories")
            .map(String::as_str),
        Some("888")
    );
}

fn assert_v2_delta_sync_headers(state: &V2MockState) {
    let delta_hdrs = state.merge_headers.lock().unwrap();
    assert_eq!(delta_hdrs.len(), 1);
    assert_eq!(
        delta_hdrs[0].get("x-sync-full").map(String::as_str),
        Some("false")
    );
    assert_eq!(
        delta_hdrs[0].get("x-sync-cursor").map(String::as_str),
        Some("10")
    );
    assert!(!delta_hdrs[0].contains_key("x-sync-part"));
}

#[tokio::test]
async fn v2_multipart_full_delta_deletions_and_retries() {
    let state = Arc::new(V2MockState::default());
    state.probe_failures_left.store(1, Ordering::SeqCst);
    *state.part_cursors.lock().unwrap() = vec![10, 12, 15];
    *state.response_backup.lock().unwrap() = sample_v2_remote_backup();

    let router = build_v2_mock_router(Arc::clone(&state));
    let (host, server_handle) = spawn_mock_server(router).await;
    let (dir, db, _backup, runtime, scope) = setup_runtime(
        "v2-full",
        Duration::from_millis(1),
        Duration::from_secs(3600),
    )
    .await;
    configure_sync(&db, 1, &host, "token-v2").await;

    runtime.record_category_deleted(1, 888).await;
    runtime
        .record_chapter_list_change(0, "/local", &["/c-drop".to_owned()], &[])
        .await;
    runtime.record_tracker_unlinked(1, 0, "/local", 1).await;

    assert_eq!(runtime.start_sync(1, false).await, StartSyncResult::Success);
    assert_eq!(wait_for_terminal(&runtime, 1).await, SyncState::Success);

    assert_eq!(runtime.prefs().sync_cursor(1), 10);
    assert_eq!(
        runtime.prefs().pending_deleted_categories(1),
        [] as [String; 0]
    );
    assert_eq!(
        runtime.prefs().pending_deleted_chapters(1),
        [] as [DeletionItem; 0]
    );
    assert_eq!(
        runtime.prefs().pending_tracker_unlinks(1),
        [] as [DeletionItem; 0]
    );
    assert_v2_full_sync_requests(&state);

    let conn = db.connection();
    let cats = get_category_list(&conn, 1, true).await.unwrap();
    assert!(cats.iter().any(|c| c.name == "SyncedCat" && c.uid == 5001));
    assert_eq!(
        query_i64(
            &conn,
            "SELECT remote_id FROM trackrecord WHERE user_id = 1 AND sync_id = 2"
        )
        .await,
        777
    );

    state.merge_headers.lock().unwrap().clear();
    assert_eq!(runtime.start_sync(1, false).await, StartSyncResult::Success);
    assert_eq!(wait_for_terminal(&runtime, 1).await, SyncState::Success);
    assert_v2_delta_sync_headers(&state);

    scope.cancel();
    server_handle.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn v1_etag_412_remerge_and_first_sync_parity() {
    let put_calls = Arc::new(AtomicUsize::new(0));
    let get_calls = Arc::new(AtomicUsize::new(0));
    let remote_backup = Backup {
        backup_manga: vec![BackupManga {
            source: Some(0),
            url: Some("/v1-remote".to_owned()),
            title: Some("V1 Remote".to_owned()),
            favorite: Some(true),
            version: 2,
            last_modified_at: 1_700_000_000,
            ..BackupManga::default()
        }],
        ..Backup::default()
    };
    let remote_bytes = encode_raw(&remote_backup).unwrap();

    let put_calls_c = Arc::clone(&put_calls);
    let get_calls_c = Arc::clone(&get_calls);
    let router = Router::new()
        .route(
            "/api/sync/v2/capabilities",
            get(|| async { StatusCode::NOT_FOUND }),
        )
        .route(
            "/api/sync/content",
            get(move || {
                let get_calls = Arc::clone(&get_calls_c);
                let bytes = remote_bytes.clone();
                async move {
                    let n = get_calls.fetch_add(1, Ordering::SeqCst);
                    let mut headers = HeaderMap::new();
                    let etag = if n == 0 { "\"e1\"" } else { "\"e2\"" };
                    headers.insert("ETag", HeaderValue::from_static(etag));
                    (StatusCode::OK, headers, bytes).into_response()
                }
            })
            .put(move |headers: HeaderMap| {
                let put_calls = Arc::clone(&put_calls_c);
                async move {
                    let n = put_calls.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        assert_eq!(
                            headers.get("If-Match").and_then(|v| v.to_str().ok()),
                            Some("\"e1\"")
                        );
                        return StatusCode::PRECONDITION_FAILED.into_response();
                    }
                    assert_eq!(
                        headers.get("If-Match").and_then(|v| v.to_str().ok()),
                        Some("\"e2\"")
                    );
                    let mut resp_headers = HeaderMap::new();
                    resp_headers.insert("ETag", HeaderValue::from_static("\"e3\""));
                    (StatusCode::OK, resp_headers).into_response()
                }
            }),
        )
        .route("/api/sync/event", post(|| async { StatusCode::OK }));

    let (host, server_handle) = spawn_mock_server(router).await;
    let (dir, db, _backup, runtime, scope) = setup_runtime(
        "v1-remerge",
        Duration::from_millis(1),
        Duration::from_secs(3600),
    )
    .await;
    configure_sync(&db, 1, &host, "token-v1").await;

    assert_eq!(runtime.start_sync(1, false).await, StartSyncResult::Success);
    assert_eq!(wait_for_terminal(&runtime, 1).await, SyncState::Success);
    assert_eq!(get_calls.load(Ordering::SeqCst), 2);
    assert_eq!(put_calls.load(Ordering::SeqCst), 2);
    assert_eq!(runtime.prefs().last_etag(1), "\"e3\"");

    let conn = db.connection();
    let count = conn
        .query("SELECT COUNT(*) FROM manga WHERE url = '/v1-remote'", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<i64>(0)
        .unwrap();
    assert_eq!(count, 1);

    scope.cancel();
    server_handle.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn invalid_credentials_fail_without_retry_and_updater_continues() {
    let probe_calls = Arc::new(AtomicUsize::new(0));
    let probe_calls_c = Arc::clone(&probe_calls);
    let router = Router::new()
        .route(
            "/api/sync/v2/capabilities",
            get(move || {
                let calls = Arc::clone(&probe_calls_c);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    StatusCode::UNAUTHORIZED
                }
            }),
        )
        .route(
            "/api/sync/event",
            post(|| async { StatusCode::UNAUTHORIZED }),
        );

    let (host, server_handle) = spawn_mock_server(router).await;
    let (dir, db, _backup, runtime, scope) = setup_runtime(
        "unauth",
        Duration::from_millis(1),
        Duration::from_secs(3600),
    )
    .await;
    configure_sync(&db, 1, &host, "bad-key").await;

    let updater = Updater::with_scope(
        db.clone(),
        Arc::new(SourceRegistry::new()),
        UpdateConfig::default(),
        &scope,
    );
    updater.attach_sync_runtime(Arc::clone(&runtime));

    let result = updater
        .add_categories_to_update_queue(1, Vec::new(), Some(true), false, false)
        .await;
    assert!(result.is_ok());
    assert_eq!(probe_calls.load(Ordering::SeqCst), 1);
    let status = runtime.sync_states().last_sync_state(1).unwrap();
    assert_eq!(status.state, SyncState::Error);
    assert!(
        status
            .error_message
            .as_deref()
            .unwrap_or("")
            .contains("401")
    );

    scope.cancel();
    server_handle.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn overlap_exclusion_and_cursor_not_advanced_on_restore_failure() {
    let gate = Arc::new(Notify::new());
    let entered = Arc::new(Notify::new());
    let gate_c = Arc::clone(&gate);
    let entered_c = Arc::clone(&entered);

    let router = Router::new()
        .route(
            "/api/sync/v2/capabilities",
            get(|| async { Json(json!({ "features": [] })) }),
        )
        .route(
            "/api/sync/v2/merge",
            post(move || {
                let gate = Arc::clone(&gate_c);
                let entered = Arc::clone(&entered_c);
                async move {
                    entered.notify_one();
                    gate.notified().await;
                    let backup = Backup {
                        backup_manga: vec![BackupManga {
                            source: Some(0),
                            url: Some("/m-restore-fail".to_owned()),
                            title: Some("Restore Fail".to_owned()),
                            favorite: Some(true),
                            version: 2,
                            ..BackupManga::default()
                        }],
                        ..Backup::default()
                    };
                    let mut headers = HeaderMap::new();
                    headers.insert("X-Sync-Cursor", HeaderValue::from_static("99"));
                    headers.insert("X-Sync-Changed", HeaderValue::from_static("true"));
                    (StatusCode::OK, headers, encode_raw(&backup).unwrap()).into_response()
                }
            }),
        )
        .route("/api/sync/event", post(|| async { StatusCode::OK }));

    let (host, server_handle) = spawn_mock_server(router).await;
    let (dir, db, backup, runtime, scope) = setup_runtime(
        "overlap-cursor",
        Duration::from_millis(1),
        Duration::from_secs(3600),
    )
    .await;
    configure_sync(&db, 1, &host, "key").await;

    assert_eq!(runtime.start_sync(1, false).await, StartSyncResult::Success);
    entered.notified().await;
    assert_eq!(
        runtime.start_sync(1, false).await,
        StartSyncResult::SyncInProgress
    );

    backup.cancel();
    gate.notify_one();
    assert_eq!(wait_for_terminal(&runtime, 1).await, SyncState::Error);
    assert_eq!(runtime.prefs().sync_cursor(1), 0);

    scope.cancel();
    server_handle.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn dirty_version_tracking_on_first_user_writes() {
    let dir = temp_dir("dirty-versions");
    let db = db::open(dir.join("test.db").to_str().unwrap())
        .await
        .unwrap();
    let conn = db.connection();

    conn.execute(
        "INSERT INTO manga (id, url, title, source) VALUES (1, '/m1', 'M1', 0)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO chapter (id, url, name, source_order, manga) VALUES (10, '/c1', 'C1', 1, 1)",
        (),
    )
    .await
    .unwrap();

    add_manga_to_library(&conn, 1, 1).await.unwrap();
    let manga_ver = conn
        .query(
            "SELECT version FROM mangauser WHERE user_id = 1 AND manga = 1",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<i64>(0)
        .unwrap();
    assert_eq!(manga_ver, 1);

    modify_chapter(&conn, 1, 1, 1, Some(true), None, None, None)
        .await
        .unwrap();
    let ch_ver = conn
        .query(
            "SELECT version FROM chapteruser WHERE user_id = 1 AND chapter = 10",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<i64>(0)
        .unwrap();
    assert_eq!(ch_ver, 1);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn periodic_scheduler_triggers_and_updates_on_settings_change() {
    let merge_hit = Arc::new(AtomicBool::new(false));
    let merge_hit_c = Arc::clone(&merge_hit);
    let router = Router::new()
        .route(
            "/api/sync/v2/capabilities",
            get(|| async { Json(json!({ "features": [] })) }),
        )
        .route(
            "/api/sync/v2/merge",
            post(move || {
                let hit = Arc::clone(&merge_hit_c);
                async move {
                    hit.store(true, Ordering::SeqCst);
                    let mut headers = HeaderMap::new();
                    headers.insert("X-Sync-Cursor", HeaderValue::from_static("5"));
                    headers.insert("X-Sync-Changed", HeaderValue::from_static("false"));
                    (
                        StatusCode::OK,
                        headers,
                        encode_raw(&Backup::default()).unwrap(),
                    )
                        .into_response()
                }
            }),
        )
        .route("/api/sync/event", post(|| async { StatusCode::OK }));

    let (host, server_handle) = spawn_mock_server(router).await;
    let (dir, db, _backup, runtime, scope) = setup_runtime(
        "scheduler",
        Duration::from_millis(1),
        Duration::from_secs(3600),
    )
    .await;
    configure_sync(&db, 1, &host, "key").await;
    set_user_setting(&db, 1, "syncInterval", json!("1s")).await;
    runtime.prefs().set_last_scheduled_sync_ms(1, 1).unwrap();

    runtime.start_scheduler();
    assert_eq!(wait_for_terminal(&runtime, 1).await, SyncState::Success);
    assert!(merge_hit.load(Ordering::SeqCst));
    assert!(runtime.prefs().last_scheduled_sync_ms(1).unwrap_or(0) > 1);

    set_user_setting(&db, 1, "syncYomiEnabled", json!(false)).await;
    runtime.notify_user_settings_changed(1);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(runtime.prefs().last_scheduled_sync_ms(1), None);
    assert_eq!(
        runtime.start_sync(1, false).await,
        StartSyncResult::SyncDisabled
    );

    scope.cancel();
    server_handle.abort();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn backup_deleted_item_prost_roundtrip() {
    let original = Backup {
        deletions: vec![BackupDeletedItem {
            kind: "tracking".to_owned(),
            key: "1|/m\u{1f}2".to_owned(),
            seq: 77,
            at: 1_700_000_000,
        }],
        ..Backup::default()
    };
    let bytes = original.encode_to_vec();
    let decoded = Backup::decode(bytes.as_slice()).unwrap();
    assert_eq!(decoded.deletions, original.deletions);
    let _ = SyncRestoreMode::Adopt;
}
