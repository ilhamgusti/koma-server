use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use prost::bytes::Bytes;
use serde_json::json;

use crate::backup::handlers::{category, global_meta, manga, source};
use crate::backup::{
    Backup, BackupCategory, BackupChapter, BackupFlags, BackupHistory, BackupImporter, BackupManga,
    BackupRestoreState, BackupServerSettings, BackupSource, BackupTracking,
    KoreaderSyncChecksumMethod, StringEntry, SyncRestoreMode, UpdateStrategy,
    cleanup_automated_backups, clear_syncing_flags, create_backup, create_backup_bytes, decode,
    decode_raw, encode, encode_raw, perform_restore, validate_backup, validate_bytes,
};
use crate::config::ServerConfig;
use crate::db::{connect, open};
use crate::track::http::HttpClient;
use crate::track::{MemoryStore, TrackerPreferences, Trackers};
use crate::user::settings as user_settings_store;

async fn setup_db() -> (crate::db::Database, crate::db::Connection) {
    let db = open(":memory:").await.expect("open in-memory db");
    let conn = connect(&db).await.expect("connect in-memory db");
    (db, conn)
}

fn sample_chapters() -> Vec<BackupChapter> {
    vec![
        BackupChapter {
            url: Some("/ch/1".to_owned()),
            name: Some("Chapter 1".to_owned()),
            scanlator: Some("Scan".to_owned()),
            read: true,
            bookmark: false,
            last_page_read: 12,
            date_fetch: 1_700_000_100_000,
            date_upload: 1_700_000_050_000,
            chapter_number: Some(1.0),
            source_order: 0,
            last_modified_at: 1_700_000_200,
            version: 3,
            memo: Some(Bytes::from_static(b"{}")),
            meta: vec![StringEntry {
                key: Some("ck".to_owned()),
                value: Some("cv".to_owned()),
            }],
        },
        BackupChapter {
            url: Some("/ch/2".to_owned()),
            name: Some("Chapter 2".to_owned()),
            scanlator: None,
            read: false,
            bookmark: true,
            last_page_read: 5,
            date_fetch: 1_700_000_300_000,
            date_upload: 0,
            chapter_number: Some(2.0),
            source_order: 1,
            last_modified_at: 1_700_000_400,
            version: 1,
            memo: Some(Bytes::from_static(b"{}")),
            meta: Vec::new(),
        },
    ]
}

fn sample_backup() -> Backup {
    Backup {
        backup_manga: vec![BackupManga {
            source: Some(0),
            url: Some("/manga/1".to_owned()),
            title: Some("Test Manga".to_owned()),
            artist: Some("Artist A".to_owned()),
            author: Some("Author B".to_owned()),
            description: Some("A description".to_owned()),
            genre: vec!["Action".to_owned(), "Drama".to_owned()],
            status: 1,
            thumbnail_url: Some("https://example.com/cover.jpg".to_owned()),
            date_added: 1_700_000_000_000,
            viewer: 2,
            chapters: sample_chapters(),
            categories: vec![1],
            tracking: vec![BackupTracking {
                sync_id: Some(1),
                library_id: Some(42),
                media_id_int: Some(0),
                tracking_url: Some("https://myanimelist.net/manga/100".to_owned()),
                title: Some("Test Manga".to_owned()),
                last_chapter_read: Some(1.0),
                total_chapters: Some(10),
                score: Some(8.5),
                status: Some(1),
                started_reading_date: Some(1_700_000_000_000),
                finished_reading_date: Some(0),
                r#private: Some(false),
                media_id: Some(100),
            }],
            favorite: Some(true),
            chapter_flags: 4,
            viewer_flags: Some(7),
            history: vec![BackupHistory {
                url: Some("/ch/1".to_owned()),
                last_read: Some(1_700_000_500_000),
            }],
            update_strategy: UpdateStrategy::OnlyFetchOnce as i32,
            last_modified_at: 1_700_000_600,
            version: 5,
            initialized: true,
            memo: Some(Bytes::from_static(b"{\"k\":\"v\"}")),
            meta: vec![StringEntry {
                key: Some("mk".to_owned()),
                value: Some("mv".to_owned()),
            }],
        }],
        backup_categories: vec![BackupCategory {
            name: Some("Reading".to_owned()),
            order: Some(1),
            flags: Some(2),
            version: Some(4),
            uid: Some(999),
            last_modified_at: Some(1_700_000_000),
            meta: vec![StringEntry {
                key: Some("catk".to_owned()),
                value: Some("catv".to_owned()),
            }],
        }],
        backup_sources: vec![BackupSource {
            name: Some("Local source".to_owned()),
            source_id: Some(0),
            meta: vec![StringEntry {
                key: Some("sk".to_owned()),
                value: Some("sv".to_owned()),
            }],
        }],
        meta: vec![StringEntry {
            key: Some("gk".to_owned()),
            value: Some("gv".to_owned()),
        }],
        server_settings: None,
        user_settings: None,
        deletions: Vec::new(),
    }
}

#[tokio::test]
async fn roundtrip_restore_and_export() {
    let (_db, conn) = setup_db().await;
    let backup = sample_backup();
    let (validation, errors) = perform_restore(
        &conn,
        1,
        &backup,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
        None,
    )
    .await
    .expect("restore");
    assert!(errors.is_empty(), "unexpected errors: {errors:?}");
    assert_eq!(validation.missing_sources, Vec::<String>::new());

    let exported = create_backup(&conn, 1, BackupFlags::default())
        .await
        .expect("export");
    assert_eq!(exported.backup_manga.len(), 1);
    let m = &exported.backup_manga[0];
    assert_eq!(m.title.as_deref(), Some("Test Manga"));
    assert_eq!(m.genre, vec!["Action".to_owned(), "Drama".to_owned()]);
    assert_eq!(m.chapters.len(), 2);
    assert_eq!(m.history.len(), 1);
    assert_eq!(m.history[0].last_read, Some(1_700_000_500_000));
    assert_eq!(m.tracking.len(), 1);
    assert_eq!(m.tracking[0].media_id, Some(100));
    assert_eq!(m.categories, vec![1]);
    assert_eq!(m.meta.len(), 1);
    assert_eq!(exported.meta.len(), 1);
    assert_eq!(exported.backup_sources.len(), 1);
    assert_eq!(exported.backup_sources[0].meta.len(), 1);

    let bytes = create_backup_bytes(&conn, 1, BackupFlags::default())
        .await
        .expect("export bytes");
    let v = validate_bytes(&conn, 1, &bytes, None)
        .await
        .expect("validate bytes");
    assert_eq!(v.missing_sources, Vec::<String>::new());
}

#[tokio::test]
async fn flags_filter_exported_sections() {
    let (_db, conn) = setup_db().await;
    let backup = sample_backup();
    perform_restore(
        &conn,
        1,
        &backup,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
        None,
    )
    .await
    .expect("restore");

    let flags = BackupFlags {
        include_manga: true,
        include_categories: false,
        include_chapters: false,
        include_tracking: false,
        include_history: false,
        include_client_data: false,
        include_server_settings: false,
        include_user_settings: false,
    };
    let exported = create_backup(&conn, 1, flags).await.expect("export");
    assert_eq!(exported.backup_manga.len(), 1);
    assert_eq!(exported.backup_manga[0].chapters.len(), 0);
    assert_eq!(exported.backup_manga[0].history.len(), 0);
    assert_eq!(exported.backup_manga[0].tracking.len(), 0);
    assert_eq!(exported.backup_manga[0].categories.len(), 0);
    assert_eq!(exported.backup_manga[0].meta.len(), 0);
    assert_eq!(exported.meta.len(), 0);
}

#[tokio::test]
async fn sync_adopt_respects_versions_and_clears_syncing() {
    let (_db, conn) = setup_db().await;
    let backup = sample_backup();
    perform_restore(
        &conn,
        1,
        &backup,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
        None,
    )
    .await
    .expect("initial restore");

    let mut older = sample_backup();
    older.backup_manga[0].version = 1;
    older.backup_manga[0].favorite = Some(false);
    older.backup_manga[0].chapters[0].version = 1;
    older.backup_manga[0].chapters[0].read = false;

    let raw = encode_raw(&older).expect("encode raw");
    let importer = BackupImporter::new();
    let _ = importer
        .restore_bytes(
            &conn,
            1,
            "sync-1",
            &raw,
            BackupFlags::default(),
            SyncRestoreMode::Adopt,
            None,
            None,
        )
        .await;
    assert_eq!(
        importer.get_restore_state("sync-1"),
        Some(BackupRestoreState::Success)
    );

    let exported = create_backup(&conn, 1, BackupFlags::default())
        .await
        .expect("export");
    assert_eq!(exported.backup_manga[0].favorite, Some(true));
    assert!(exported.backup_manga[0].chapters[0].read);

    let mut rows = conn
        .query("SELECT count(*) FROM mangauser WHERE is_syncing = 1", ())
        .await
        .expect("query");
    let syncing_count = rows
        .next()
        .await
        .expect("row")
        .expect("some")
        .get::<i64>(0)
        .expect("i64");
    assert_eq!(syncing_count, 0);
}

#[tokio::test]
async fn sync_converge_bumps_version_and_merges_chapters() {
    let (_db, conn) = setup_db().await;
    let backup = sample_backup();
    perform_restore(
        &conn,
        1,
        &backup,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
        None,
    )
    .await
    .expect("initial restore");

    let mut incoming = sample_backup();
    incoming.backup_manga[0].version = 7;
    incoming.backup_manga[0].chapters[0].version = 4;
    incoming.backup_manga[0].chapters[0].last_page_read = 20;
    incoming.backup_manga[0].chapters[0].bookmark = true;

    perform_restore(
        &conn,
        1,
        &incoming,
        BackupFlags::default(),
        SyncRestoreMode::Converge,
        None,
        None,
    )
    .await
    .expect("converge");

    let exported = create_backup(&conn, 1, BackupFlags::default())
        .await
        .expect("export");
    assert_eq!(exported.backup_manga[0].version, 8);
    let ch1 = exported.backup_manga[0]
        .chapters
        .iter()
        .find(|c| c.url.as_deref() == Some("/ch/1"))
        .expect("ch1");
    assert_eq!(ch1.version, 5);
    assert_eq!(ch1.last_page_read, 20);
    assert!(ch1.bookmark);
    assert!(ch1.read);
}

#[tokio::test]
async fn validator_reports_missing_sources_and_trackers() {
    let (_db, conn) = setup_db().await;
    let mut backup = sample_backup();
    backup.backup_sources.push(BackupSource {
        name: Some("Missing Ext".to_owned()),
        source_id: Some(12345),
        meta: Vec::new(),
    });
    let manager = Trackers::new(
        HttpClient::default(),
        TrackerPreferences::new(Arc::new(MemoryStore::default())),
    );
    let result = validate_backup(&conn, 1, &backup, Some(&manager))
        .await
        .expect("validate");
    assert_eq!(result.missing_sources, vec!["Missing Ext (12345)"]);
    assert_eq!(
        result.missing_source_ids,
        vec![(12345, "Missing Ext".to_owned())]
    );
    assert_eq!(result.missing_trackers, vec!["MyAnimeList"]);
}

#[tokio::test]
async fn importer_handles_invalid_bytes_and_memo_error() {
    let (_db, conn) = setup_db().await;
    let importer = BackupImporter::new();
    let _ = importer
        .restore_bytes(
            &conn,
            1,
            "bad-1",
            b"not-gzip",
            BackupFlags::default(),
            SyncRestoreMode::None,
            None,
            None,
        )
        .await;
    assert_eq!(
        importer.get_restore_state("bad-1"),
        Some(BackupRestoreState::Failure)
    );
    importer.remove_restore_state("bad-1");
    assert_eq!(importer.get_restore_state("bad-1"), None);

    let mut bad_memo = sample_backup();
    bad_memo.backup_manga[0].memo = Some(Bytes::from_static(b"not-json"));
    let (_, errors) = perform_restore(
        &conn,
        1,
        &bad_memo,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
        None,
    )
    .await
    .expect("restore with error");
    importer
        .restore_backup(
            &conn,
            1,
            "bad-memo",
            &bad_memo,
            BackupFlags::default(),
            SyncRestoreMode::None,
            None,
            None,
        )
        .await;
    assert_eq!(
        importer.get_restore_state("bad-memo"),
        Some(BackupRestoreState::Failure)
    );
    assert_eq!(errors.len(), 1);
    assert!(errors[0].contains("Test Manga [Local source]:"));
}

#[test]
fn basename_filename_and_cleanup() {
    assert_eq!(Backup::basename(""), "org.suwayomi.tachidesk");
    assert_eq!(
        Backup::basename("auto.admin"),
        "org.suwayomi.tachidesk.auto.admin"
    );
    assert_eq!(Backup::basename("a:b/c"), "org.suwayomi.tachidesk.a_b_c");
    let fname = Backup::filename("auto");
    assert!(fname.starts_with("org.suwayomi.tachidesk.auto_"));
    assert!(fname.ends_with(".tachibk"));

    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("suwa_backup_test_{unique}"));
    fs::create_dir_all(&dir).expect("mkdir");
    let old_file = dir.join("org.suwayomi.tachidesk.auto.admin_2020-01-01_00-00.tachibk");
    let other_file = dir.join("keep_me.txt");
    fs::write(&old_file, b"old").expect("write");
    fs::write(&other_file, b"keep").expect("write");

    let now_ms = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time")
            .as_millis(),
    )
    .expect("i64");
    assert_eq!(
        cleanup_automated_backups(&dir, 0, now_ms).expect("ttl 0"),
        0
    );
    assert!(old_file.exists());

    let future_ms = now_ms + 3 * 86_400_000;
    assert_eq!(
        cleanup_automated_backups(&dir, 2, future_ms).expect("cleanup"),
        1
    );
    assert!(!old_file.exists());
    assert!(other_file.exists());
    let missing_dir = dir.join("does_not_exist");
    assert_eq!(
        cleanup_automated_backups(&missing_dir, 2, future_ms).expect("missing dir"),
        0
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn source_map_and_raw_codec_happy_and_error() {
    let empty = Backup::default();
    assert!(empty.source_map().is_empty());

    let mut backup = sample_backup();
    backup.backup_sources.push(BackupSource {
        name: None,
        source_id: Some(77),
        meta: Vec::new(),
    });
    let map = backup.source_map();
    assert_eq!(map.get(&0).map(String::as_str), Some("Local source"));
    assert_eq!(map.get(&77).map(String::as_str), Some(""));

    let raw = encode_raw(&backup).expect("encode_raw");
    let decoded = decode_raw(&raw).expect("decode_raw");
    assert_eq!(decoded.backup_manga.len(), 1);
    assert_eq!(decoded.backup_sources.len(), 2);

    assert!(decode_raw(&[0xff, 0xff, 0xff]).is_err());

    let invalid_backup = Backup {
        meta: vec![StringEntry {
            key: None,
            value: Some("v".to_owned()),
        }],
        ..Backup::default()
    };
    assert!(encode_raw(&invalid_backup).is_err());
}

#[tokio::test]
async fn validate_backup_and_bytes_happy_and_error() {
    let (_db, conn) = setup_db().await;
    let backup = sample_backup();
    let ok = validate_backup(&conn, 1, &backup, None)
        .await
        .expect("validate_backup");
    assert_eq!(ok.missing_sources, Vec::<String>::new());
    assert_eq!(ok.missing_source_ids, Vec::<(i64, String)>::new());
    assert_eq!(ok.missing_trackers, Vec::<String>::new());

    let bytes = encode(&backup).expect("encode");
    let ok_bytes = validate_bytes(&conn, 1, &bytes, None)
        .await
        .expect("validate_bytes");
    assert_eq!(ok_bytes.missing_sources, Vec::<String>::new());

    assert!(validate_bytes(&conn, 1, b"not-gzip", None).await.is_err());

    conn.execute("DROP TABLE source", ()).await.expect("drop");
    assert!(validate_backup(&conn, 1, &backup, None).await.is_err());
}

#[tokio::test]
async fn importer_subscribe_restore_backup_and_error_paths() {
    let (_db, conn) = setup_db().await;
    let importer = BackupImporter::new();
    assert!(importer.subscribe_restore("missing").is_none());
    assert_eq!(importer.get_restore_state("missing"), None);
    importer.remove_restore_state("missing");

    let backup = sample_backup();
    let result = importer
        .restore_backup(
            &conn,
            1,
            "r-1",
            &backup,
            BackupFlags::default(),
            SyncRestoreMode::None,
            None,
            None,
        )
        .await;
    assert_eq!(result.missing_sources, Vec::<String>::new());
    assert_eq!(
        importer.get_restore_state("r-1"),
        Some(BackupRestoreState::Success)
    );
    let rx = importer.subscribe_restore("r-1").expect("watch receiver");
    assert_eq!(*rx.borrow(), BackupRestoreState::Success);

    let gzipped = encode(&backup).expect("encode");
    let bytes_result = importer
        .restore_bytes(
            &conn,
            1,
            "r-2",
            &gzipped,
            BackupFlags::default(),
            SyncRestoreMode::None,
            None,
            None,
        )
        .await;
    assert_eq!(bytes_result.missing_sources, Vec::<String>::new());
    assert_eq!(
        importer.get_restore_state("r-2"),
        Some(BackupRestoreState::Success)
    );
    importer.remove_restore_state("r-2");
    assert_eq!(importer.get_restore_state("r-2"), None);

    conn.execute("DROP TABLE source", ()).await.expect("drop");
    let fail_result = importer
        .restore_backup(
            &conn,
            1,
            "r-fail",
            &backup,
            BackupFlags::default(),
            SyncRestoreMode::None,
            None,
            None,
        )
        .await;
    assert_eq!(fail_result.missing_sources, Vec::<String>::new());
    assert_eq!(
        importer.get_restore_state("r-fail"),
        Some(BackupRestoreState::Failure)
    );
}

#[tokio::test]
async fn clear_syncing_flags_clears_only_target_user_and_errors_on_db_failure() {
    let (_db, conn) = setup_db().await;
    let backup = sample_backup();
    perform_restore(
        &conn,
        1,
        &backup,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
        None,
    )
    .await
    .expect("restore");

    conn.execute("UPDATE mangauser SET is_syncing = 1 WHERE user_id = 1", ())
        .await
        .expect("mark mangauser");
    conn.execute(
        "UPDATE chapteruser SET is_syncing = 1 WHERE user_id = 1",
        (),
    )
    .await
    .expect("mark chapteruser");
    conn.execute("UPDATE category SET is_syncing = 1 WHERE user_id = 1", ())
        .await
        .expect("mark category");

    clear_syncing_flags(&conn, 1).await.expect("clear");

    for table in ["mangauser", "chapteruser", "category"] {
        let mut rows = conn
            .query(
                &format!("SELECT count(*) FROM {table} WHERE is_syncing = 1 AND user_id = 1"),
                (),
            )
            .await
            .expect("query");
        let count = rows
            .next()
            .await
            .expect("next")
            .expect("row")
            .get::<i64>(0)
            .expect("i64");
        assert_eq!(count, 0);
    }

    conn.execute("DROP TABLE category", ())
        .await
        .expect("drop category");
    assert!(clear_syncing_flags(&conn, 1).await.is_err());
}

#[tokio::test]
async fn handlers_restore_category_global_meta_source_and_manga() {
    let (_db, conn) = setup_db().await;
    let backup = sample_backup();

    let cat_map = category::restore(&conn, 1, &backup.backup_categories, SyncRestoreMode::None)
        .await
        .expect("category restore");
    assert!(cat_map.contains_key(&1));

    global_meta::restore(&conn, 1, &backup.meta)
        .await
        .expect("global_meta restore");
    let exported_meta = global_meta::backup(&conn, 1, BackupFlags::default())
        .await
        .expect("global_meta backup");
    assert_eq!(exported_meta.len(), 1);
    assert_eq!(exported_meta[0].key.as_deref(), Some("gk"));
    assert_eq!(exported_meta[0].value.as_deref(), Some("gv"));

    source::restore(&conn, 1, &backup.backup_sources)
        .await
        .expect("source restore");
    let val = {
        let mut rows = conn
            .query(
                "SELECT value FROM sourcemeta WHERE user_id = 1 AND source_ref = 0 AND meta_key = 'sk'",
                (),
            )
            .await
            .expect("query sourcemeta");
        rows.next()
            .await
            .expect("next")
            .expect("row")
            .get::<String>(0)
            .expect("string")
    };
    assert_eq!(val, "sv");

    let source_map = backup.source_map();
    let mut errors = Vec::new();
    manga::restore(
        &conn,
        1,
        &backup.backup_manga[0],
        &cat_map,
        &source_map,
        &mut errors,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
    )
    .await;
    assert_eq!(errors, Vec::<String>::new());

    let mut bad_manga = backup.backup_manga[0].clone();
    bad_manga.source = Some(999);
    bad_manga.memo = Some(Bytes::from_static(b"[1,2,3]"));
    let empty_sources: HashMap<i64, String> = HashMap::new();
    manga::restore(
        &conn,
        1,
        &bad_manga,
        &cat_map,
        &empty_sources,
        &mut errors,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
    )
    .await;
    assert_eq!(errors.len(), 1);
    assert!(errors[0].contains("Test Manga [999]:"));
}

#[tokio::test]
async fn create_backup_and_bytes_and_handlers_error_on_db_failure() {
    let (_db, conn) = setup_db().await;
    let backup = sample_backup();
    let bytes = create_backup_bytes(&conn, 1, BackupFlags::default())
        .await
        .expect("create_backup_bytes");
    let decoded = decode(&bytes).expect("decode");
    assert_eq!(decoded.backup_manga.len(), 0);

    conn.execute("DROP TABLE sourcemeta", ())
        .await
        .expect("drop sourcemeta");
    assert!(
        source::restore(&conn, 1, &backup.backup_sources)
            .await
            .is_err()
    );

    conn.execute("DROP TABLE globalmeta", ())
        .await
        .expect("drop globalmeta");
    assert!(global_meta::restore(&conn, 1, &backup.meta).await.is_err());

    conn.execute("DROP TABLE category", ())
        .await
        .expect("drop category");
    assert!(
        category::restore(&conn, 1, &backup.backup_categories, SyncRestoreMode::None)
            .await
            .is_err()
    );
    assert!(
        create_backup(&conn, 1, BackupFlags::default())
            .await
            .is_err()
    );
    assert!(
        create_backup_bytes(&conn, 1, BackupFlags::default())
            .await
            .is_err()
    );
    assert!(
        perform_restore(
            &conn,
            1,
            &backup,
            BackupFlags::default(),
            SyncRestoreMode::None,
            None,
            None,
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn restore_full_backup_applies_settings_but_reports_invalid_chapter() {
    let (_db, conn) = setup_db().await;
    let dir = std::env::temp_dir().join(format!("suwayomi-bk-settings-{}", uuid::Uuid::new_v4()));
    let config = ServerConfig::open(&dir, HashMap::new()).expect("open config");
    let full_bytes = include_bytes!("../../tests/fixtures/backup/backup_full.tachibk");

    let importer = BackupImporter::new();
    let _ = importer
        .restore_bytes(
            &conn,
            1,
            "full-settings",
            full_bytes,
            BackupFlags::default(),
            SyncRestoreMode::None,
            None,
            Some(&config),
        )
        .await;
    assert_eq!(
        importer.get_restore_state("full-settings"),
        Some(BackupRestoreState::Failure)
    );

    verify_settings_export(&conn, &config).await;
    let reloaded = ServerConfig::open(&dir, HashMap::new()).expect("reload config");
    assert_eq!(reloaded.get_json("webUIFlavor"), Some(json!("CUSTOM")));
    assert_eq!(reloaded.get_json("webUIInterface"), Some(json!("ELECTRON")));
    assert_eq!(reloaded.get_json("webUIChannel"), Some(json!("PREVIEW")));
    assert_eq!(
        reloaded.get_json("webUIUpdateCheckInterval"),
        Some(json!(0.0))
    );
    assert_eq!(reloaded.get_json("globalUpdateInterval"), Some(json!(24.5)));
    assert_eq!(reloaded.get_json("jwtAudience"), Some(json!("aud 🎌")));
    assert_eq!(reloaded.get_json("jwtTokenExpiry"), Some(json!("1m 30s")));
    assert_eq!(reloaded.get_json("jwtRefreshExpiry"), Some(json!("1h")));
    assert_eq!(
        reloaded.get_json("autoBackupIncludeManga"),
        Some(json!(false))
    );
    assert_eq!(
        reloaded.get_json("kcefEnabled"),
        Some(json!(cfg!(target_os = "macos")))
    );
    assert_eq!(
        reloaded.get_json("hikariMaxPoolSize"),
        Some(json!(i32::MAX))
    );
    assert_eq!(reloaded.get_json("databaseSchema"), Some(json!("public")));
    assert_eq!(reloaded.get_json("backupInterval"), Some(json!(0)));
    assert_eq!(reloaded.get_json("authMode"), Some(json!("BASIC_AUTH")));
    assert_eq!(reloaded.get_json("authUsername"), Some(json!("legacy")));
    assert_eq!(reloaded.get_json("databaseType"), Some(json!("H2")));
    assert_eq!(reloaded.get_json("webUISubpath"), Some(json!("")));
    assert_eq!(reloaded.get_json("maxSourcesInParallel"), Some(json!(6)));
    assert_eq!(reloaded.get_json("maxLogFileSize"), Some(json!("10mb")));

    let conversions = reloaded
        .get_json("downloadConversions")
        .expect("downloadConversions");
    assert_eq!(conversions["application/zip"]["target"], json!("cbz"));
    assert_eq!(conversions["application/zip"]["callTimeout"], json!("1.5s"));
    assert_eq!(
        conversions["application/zip"]["connectTimeout"],
        json!("2h")
    );

    let opds_setting = user_settings_store::get("opdsItemsPerPage").expect("opdsItemsPerPage");
    assert_eq!(
        user_settings_store::value(&conn, 1, opds_setting)
            .await
            .expect("opds value"),
        json!(50)
    );
    let sync_interval = user_settings_store::get("syncInterval").expect("syncInterval");
    assert_eq!(
        user_settings_store::value(&conn, 1, sync_interval)
            .await
            .expect("syncInterval value"),
        json!("45s")
    );
    let sync_host = user_settings_store::get("syncYomiHost").expect("syncYomiHost");
    assert_eq!(
        user_settings_store::value(&conn, 1, sync_host)
            .await
            .expect("syncYomiHost value"),
        json!("sync.example 🎌")
    );

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn restore_with_include_server_settings_false_leaves_server_conf_unchanged() {
    let (_db, conn) = setup_db().await;
    let dir = std::env::temp_dir().join(format!("suwayomi-bk-nosettings-{}", uuid::Uuid::new_v4()));
    let config = ServerConfig::open(&dir, HashMap::new()).expect("open config");
    let before = fs::read_to_string(config.file()).expect("read before");
    let full_bytes = include_bytes!("../../tests/fixtures/backup/backup_full.tachibk");

    let flags = BackupFlags {
        include_manga: false,
        include_server_settings: false,
        ..BackupFlags::default()
    };
    let importer = BackupImporter::new();
    let _ = importer
        .restore_bytes(
            &conn,
            1,
            "no-server-settings",
            full_bytes,
            flags,
            SyncRestoreMode::None,
            None,
            Some(&config),
        )
        .await;
    assert_eq!(
        importer.get_restore_state("no-server-settings"),
        Some(BackupRestoreState::Success)
    );

    let after = fs::read_to_string(config.file()).expect("read after");
    assert_eq!(after, before);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn restore_legacy_backup_without_user_settings_populates_user_overrides() {
    let (_db, conn) = setup_db().await;
    let dir = std::env::temp_dir().join(format!("suwayomi-bk-legacy-{}", uuid::Uuid::new_v4()));
    let config = ServerConfig::open(&dir, HashMap::new()).expect("open config");
    let backup = Backup {
        server_settings: Some(Box::new(BackupServerSettings {
            global_update_interval: Some(24.0),
            opds_items_per_page: Some(300),
            exclude_unread_chapters: Some(false),
            koreader_sync_checksum_method: Some(KoreaderSyncChecksumMethod::Filename as i32),
            sync_interval: Some("PT5M".to_owned()),
            ..BackupServerSettings::default()
        })),
        user_settings: None,
        ..Backup::default()
    };

    perform_restore(
        &conn,
        1,
        &backup,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
        Some(&config),
    )
    .await
    .expect("restore legacy");

    assert_eq!(config.get_json("globalUpdateInterval"), Some(json!(24.0)));
    let opds = user_settings_store::get("opdsItemsPerPage").expect("opdsItemsPerPage");
    assert_eq!(
        user_settings_store::value(&conn, 1, opds)
            .await
            .expect("opds"),
        json!(300)
    );
    let exclude = user_settings_store::get("excludeUnreadChapters").expect("excludeUnreadChapters");
    assert_eq!(
        user_settings_store::value(&conn, 1, exclude)
            .await
            .expect("exclude"),
        json!(false)
    );
    let checksum =
        user_settings_store::get("koreaderSyncChecksumMethod").expect("koreaderSyncChecksumMethod");
    assert_eq!(
        user_settings_store::value(&conn, 1, checksum)
            .await
            .expect("checksum"),
        json!("FILENAME")
    );
    let sync = user_settings_store::get("syncInterval").expect("syncInterval");
    assert_eq!(
        user_settings_store::value(&conn, 1, sync)
            .await
            .expect("sync"),
        json!("5m")
    );

    let _ = fs::remove_dir_all(&dir);
}

async fn verify_settings_export(conn: &crate::db::Connection, config: &ServerConfig) {
    let bytes = super::export::export_bytes(conn, 1, BackupFlags::default(), Some(config))
        .await
        .unwrap();
    let exported = decode(&bytes).unwrap();
    let server = exported.server_settings.unwrap();
    assert_eq!(server.global_update_interval, Some(24.5));
    assert_eq!(server.download_conversions.len(), 2);
    assert_eq!(
        exported.user_settings.unwrap().opds_items_per_page,
        Some(50)
    );
    let excluded = BackupFlags {
        include_server_settings: false,
        include_user_settings: false,
        ..BackupFlags::default()
    };
    let bytes = super::export::export_bytes(conn, 1, excluded, Some(config))
        .await
        .unwrap();
    let excluded = decode(&bytes).unwrap();
    assert!(excluded.server_settings.is_none() && excluded.user_settings.is_none());
}
