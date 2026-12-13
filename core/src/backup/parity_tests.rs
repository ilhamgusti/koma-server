use std::collections::BTreeMap;
use std::io::Read;
use std::time::Instant;

use flate2::read::GzDecoder;
use prost::bytes::Bytes;
use turso::Value;

use crate::backup::{
    Backup, BackupCategory, BackupChapter, BackupFlags, BackupHistory, BackupImporter, BackupManga,
    BackupRestoreState, BackupSource, SyncRestoreMode, create_backup_bytes, decode, encode,
    perform_restore,
};
use crate::db::{Connection, connect, open};
use tokio_util::sync::CancellationToken;

const FULL_TACHIBK: &[u8] = include_bytes!("../../tests/fixtures/backup/backup_full.tachibk");
const DEFAULTS_TACHIBK: &[u8] =
    include_bytes!("../../tests/fixtures/backup/backup_defaults.tachibk");
const EMPTY_TACHIBK: &[u8] = include_bytes!("../../tests/fixtures/backup/backup_empty.tachibk");

fn gunzip(data: &[u8]) -> Vec<u8> {
    let mut raw = Vec::new();
    GzDecoder::new(data).read_to_end(&mut raw).unwrap();
    raw
}

fn format_value(value: Value, normalize_epoch: bool, normalize_uid: bool) -> String {
    match value {
        Value::Null => "NULL".to_owned(),
        Value::Integer(n) => {
            if normalize_epoch && (1_700_000_000..2_000_000_000).contains(&n) {
                "<EPOCH>".to_owned()
            } else if normalize_uid && n > 0 {
                "<UID>".to_owned()
            } else {
                format!("I:{n}")
            }
        }
        Value::Real(f) => {
            if f.is_nan() {
                "R:NaN".to_owned()
            } else {
                format!("R:{:016x}", f.to_bits())
            }
        }
        Value::Text(s) => format!("T:{s}"),
        Value::Blob(b) => format!("B:{}", b.len()),
    }
}

async fn dump_all_tables(conn: &Connection) -> BTreeMap<String, Vec<Vec<String>>> {
    let mut table_rows = conn
        .query(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
            (),
        )
        .await
        .unwrap();
    let mut tables = Vec::new();
    while let Some(row) = table_rows.next().await.unwrap() {
        tables.push(row.get::<String>(0).unwrap());
    }
    drop(table_rows);

    let mut dump = BTreeMap::new();
    for table in tables {
        let mut info = conn
            .query(format!("PRAGMA table_info(\"{table}\")"), ())
            .await
            .unwrap();
        let mut cols = Vec::new();
        while let Some(row) = info.next().await.unwrap() {
            cols.push(row.get::<String>(1).unwrap());
        }
        drop(info);

        let mut rows = conn
            .query(format!("SELECT * FROM \"{table}\""), ())
            .await
            .unwrap();
        let mut table_data = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            let mut record = Vec::with_capacity(cols.len());
            for (idx, col) in cols.iter().enumerate() {
                let normalize_epoch = (table == "manga" && col == "thumbnail_url_last_fetched")
                    || ((table == "mangauser" || table == "chapteruser" || table == "category")
                        && col == "last_modified_at");
                let normalize_uid = table == "category" && col == "uid";
                let val = row.get_value(idx).unwrap();
                record.push(format_value(val, normalize_epoch, normalize_uid));
            }
            table_data.push(record);
        }
        table_data.sort();
        dump.insert(table, table_data);
    }
    dump
}

async fn restore_and_capture(fixture: &[u8], second_pass: bool) -> (serde_json::Value, Vec<u8>) {
    let db = open(":memory:").await.unwrap();
    let conn = connect(&db).await.unwrap();
    let backup = decode(fixture).unwrap();
    let (_val, errs1) = perform_restore(
        &conn,
        1,
        &backup,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
        None,
    )
    .await
    .unwrap();
    let errs2 = if second_pass {
        let (_val2, errs) = perform_restore(
            &conn,
            1,
            &backup,
            BackupFlags::default(),
            SyncRestoreMode::None,
            None,
            None,
        )
        .await
        .unwrap();
        errs
    } else {
        Vec::new()
    };
    let tables = dump_all_tables(&conn).await;
    conn.execute("UPDATE mangauser SET last_modified_at = 1700000000", ())
        .await
        .unwrap();
    conn.execute("UPDATE chapteruser SET last_modified_at = 1700000000", ())
        .await
        .unwrap();
    let exported = create_backup_bytes(
        &conn,
        1,
        BackupFlags {
            include_server_settings: false,
            include_user_settings: false,
            ..BackupFlags::default()
        },
    )
    .await
    .unwrap();
    let exported_pb = gunzip(&exported);
    let snapshot = serde_json::json!({
        "errors_pass1": errs1,
        "errors_pass2": errs2,
        "tables": tables,
    });
    (snapshot, exported_pb)
}

fn synthetic_backup(manga_count: usize, chapters_per_manga: usize) -> Backup {
    let mut backup_manga = Vec::with_capacity(manga_count);
    for m in 0..manga_count {
        let mut chapters = Vec::with_capacity(chapters_per_manga);
        let mut history = Vec::new();
        for c in 0..chapters_per_manga {
            let url = format!("/m/{m}/ch/{c}");
            if c % 5 == 0 {
                history.push(BackupHistory {
                    url: Some(url.clone()),
                    last_read: Some(1_700_000_000_000 + i64::try_from(c).unwrap() * 1000),
                });
            }
            chapters.push(BackupChapter {
                url: Some(url),
                name: Some(format!("Chapter {c}")),
                scanlator: Some("ScanGroup".to_owned()),
                read: c % 3 == 0,
                bookmark: c % 7 == 0,
                last_page_read: i32::try_from(c % 20).unwrap(),
                date_fetch: 1_700_000_000_000,
                date_upload: 1_700_000_000_000,
                chapter_number: Some(f32::from(u16::try_from(c).unwrap())),
                source_order: i32::try_from(c).unwrap(),
                last_modified_at: 1_700_000_000,
                version: 1,
                memo: Some(Bytes::from_static(b"{}")),
                meta: Vec::new(),
            });
        }
        backup_manga.push(BackupManga {
            source: Some(100),
            url: Some(format!("/m/{m}")),
            title: Some(format!("Manga {m}")),
            artist: Some("Artist".to_owned()),
            author: Some("Author".to_owned()),
            description: Some("Description text".to_owned()),
            genre: vec!["Action".to_owned(), "Drama".to_owned()],
            status: 1,
            thumbnail_url: Some(format!("https://example.com/{m}.jpg")),
            date_added: 1_700_000_000_000,
            viewer: 0,
            chapters,
            categories: vec![1],
            tracking: Vec::new(),
            favorite: Some(true),
            chapter_flags: 0,
            viewer_flags: None,
            history,
            update_strategy: 0,
            last_modified_at: 1_700_000_000,
            version: 1,
            initialized: true,
            memo: Some(Bytes::from_static(b"{}")),
            meta: Vec::new(),
        });
    }
    Backup {
        backup_manga,
        backup_categories: vec![BackupCategory {
            name: Some("Action".to_owned()),
            order: Some(1),
            ..Default::default()
        }],
        backup_sources: vec![BackupSource {
            name: Some("TestSource".to_owned()),
            source_id: Some(100),
            meta: Vec::new(),
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn fixture_restore_parity_and_export_bytes() {
    let (full_1, full_1_pb) = restore_and_capture(FULL_TACHIBK, false).await;
    let (full_2, full_2_pb) = restore_and_capture(FULL_TACHIBK, true).await;
    let (defaults_1, defaults_1_pb) = restore_and_capture(DEFAULTS_TACHIBK, false).await;
    let (empty_1, empty_1_pb) = restore_and_capture(EMPTY_TACHIBK, false).await;

    let current = serde_json::json!({
        "full_pass1": full_1,
        "full_pass2": full_2,
        "defaults": defaults_1,
        "empty": empty_1,
        "full_pass1_export_pb": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &full_1_pb),
        "full_pass2_export_pb": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &full_2_pb),
        "defaults_export_pb": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &defaults_1_pb),
        "empty_export_pb": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &empty_1_pb),
    });

    let snapshot_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/backup/restore_parity_snapshot.json");
    let expected_str = std::fs::read_to_string(&snapshot_path).unwrap();
    let expected: serde_json::Value = serde_json::from_str(&expected_str).unwrap();
    for key in ["full_pass1", "full_pass2", "defaults", "empty"] {
        let mut cur = current[key].clone();
        let mut exp = expected[key].clone();
        for doc in [&mut cur, &mut exp] {
            if let Some(rows) = doc["tables"]["usersettings"].as_array_mut() {
                for row in rows {
                    if let Some(val) = row.get_mut(2)
                        && let Some(raw) = val.as_str().and_then(|s| s.strip_prefix("T:"))
                        && let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw)
                    {
                        *val = parsed;
                    }
                }
            }
        }
        assert_eq!(cur, exp, "table dump mismatch for {key}");
    }
    for key in [
        "full_pass1_export_pb",
        "full_pass2_export_pb",
        "defaults_export_pb",
        "empty_export_pb",
    ] {
        let cur_bytes = base64::Engine::decode(
            &base64::engine::general_purpose::STANDARD,
            current[key].as_str().unwrap(),
        )
        .unwrap();
        let exp_bytes = base64::Engine::decode(
            &base64::engine::general_purpose::STANDARD,
            expected[key].as_str().unwrap(),
        )
        .unwrap();
        let mut cur_bk = crate::backup::decode_raw(&cur_bytes).unwrap();
        let mut exp_bk = crate::backup::decode_raw(&exp_bytes).unwrap();
        for cat in cur_bk
            .backup_categories
            .iter_mut()
            .chain(exp_bk.backup_categories.iter_mut())
        {
            if cat.name.as_deref() == Some("") {
                cat.uid = None;
                cat.last_modified_at = None;
            }
        }
        assert_eq!(
            crate::backup::encode_raw(&cur_bk).unwrap(),
            crate::backup::encode_raw(&exp_bk).unwrap(),
            "exported protobuf mismatch for {key}"
        );
    }
}

#[tokio::test]
async fn measure_fixture_and_synthetic_restore_time() {
    let dir = tempfile::tempdir().unwrap();
    let full_db_path = dir.path().join("full.db");
    let full_db = open(full_db_path.to_str().unwrap()).await.unwrap();
    let full_conn = connect(&full_db).await.unwrap();
    let full_backup = decode(FULL_TACHIBK).unwrap();
    let t0 = Instant::now();
    perform_restore(
        &full_conn,
        1,
        &full_backup,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
        None,
    )
    .await
    .unwrap();
    let full_elapsed = t0.elapsed();

    let synth_db_path = dir.path().join("synth.db");
    let synth_db = open(synth_db_path.to_str().unwrap()).await.unwrap();
    let synth_conn = connect(&synth_db).await.unwrap();
    let synth = synthetic_backup(100, 25);
    let synth_bytes = encode(&synth).unwrap();
    let synth_decoded = decode(&synth_bytes).unwrap();
    let t1 = Instant::now();
    perform_restore(
        &synth_conn,
        1,
        &synth_decoded,
        BackupFlags::default(),
        SyncRestoreMode::None,
        None,
        None,
    )
    .await
    .unwrap();
    let synth_restore_elapsed = t1.elapsed();

    let t2 = Instant::now();
    let exported = create_backup_bytes(&synth_conn, 1, BackupFlags::default())
        .await
        .unwrap();
    let synth_export_elapsed = t2.elapsed();
    assert_ne!(exported.len(), 0);

    eprintln!(
        "TIMING: full_fixture_restore={full_elapsed:?} synth_100x25_restore={synth_restore_elapsed:?} synth_100x25_export={synth_export_elapsed:?}"
    );
}

#[tokio::test]
async fn importer_actor_bounded_history_and_cancellation() {
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let db = open(":memory:").await.unwrap();
        let importer = BackupImporter::new();
        let empty_bytes = EMPTY_TACHIBK.to_vec();

        for i in 0..40 {
            let id = format!("job-{i}");
            let started = importer
                .start_restore_bytes(
                    connect(&db).await.unwrap(),
                    1,
                    id.clone(),
                    empty_bytes.clone(),
                    BackupFlags::default(),
                    SyncRestoreMode::None,
                    None,
                    None,
                )
                .await;
            assert!(started.is_some());
            assert_ne!(started, Some(BackupRestoreState::Idle));
            let mut rx = importer.subscribe_restore(&id).unwrap();
            while !matches!(
                *rx.borrow(),
                BackupRestoreState::Success | BackupRestoreState::Failure
            ) {
                if rx.changed().await.is_err() {
                    break;
                }
            }
            assert_eq!(
                importer.get_restore_state(&id),
                Some(BackupRestoreState::Success)
            );
        }

        let retained = (0..40)
            .filter(|i| importer.get_restore_state(&format!("job-{i}")).is_some())
            .count();
        assert!(
            retained <= 32,
            "expected <= 32 retained jobs, got {retained}"
        );
        importer.shutdown().await;

        let cancel = CancellationToken::new();
        let cancel_importer = BackupImporter::with_cancellation(cancel.clone());
        let big = encode(&synthetic_backup(40, 10)).unwrap();
        let cancel_db = open(":memory:").await.unwrap();
        let started = cancel_importer
            .start_restore_bytes(
                connect(&cancel_db).await.unwrap(),
                1,
                "cancel-job".to_owned(),
                big,
                BackupFlags::default(),
                SyncRestoreMode::None,
                None,
                None,
            )
            .await;
        assert!(started.is_some());
        cancel.cancel();
        if let Some(mut rx) = cancel_importer.subscribe_restore("cancel-job") {
            while !matches!(
                *rx.borrow(),
                BackupRestoreState::Success | BackupRestoreState::Failure
            ) {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        }
        let final_state = cancel_importer.get_restore_state("cancel-job");
        assert_eq!(final_state, Some(BackupRestoreState::Failure));
        let conn = connect(&cancel_db).await.unwrap();
        let mut rows = conn.query("SELECT count(*) FROM manga", ()).await.unwrap();
        let count = rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
        assert_eq!(count, 0, "cancelled chunk must roll back cleanly");
        cancel_importer.shutdown().await;
    })
    .await
    .expect("importer actor test timed out");
}

#[tokio::test]
async fn shutdown_scope_cancels_and_drains_active_restore() {
    let scope = crate::lifecycle::TaskScope::new();
    let importer = BackupImporter::with_scope(&scope);
    let db = open(":memory:").await.unwrap();
    let backup = encode(&synthetic_backup(40, 10)).unwrap();
    let flags = BackupFlags {
        include_manga: true,
        include_chapters: true,
        include_categories: false,
        include_client_data: false,
        include_tracking: false,
        include_history: false,
        include_server_settings: false,
        include_user_settings: false,
    };
    let started = importer
        .start_restore_bytes(
            connect(&db).await.unwrap(),
            1,
            "shutdown-restore".to_owned(),
            backup,
            flags,
            SyncRestoreMode::None,
            None,
            None,
        )
        .await;
    assert!(matches!(
        started,
        Some(BackupRestoreState::RestoringManga { current: 1, .. })
    ));

    assert!(scope.drain(std::time::Duration::from_secs(10)).await);
    assert_eq!(
        importer.get_restore_state("shutdown-restore"),
        Some(BackupRestoreState::Failure)
    );
    let conn = connect(&db).await.unwrap();
    let mut rows = conn.query("SELECT count(*) FROM manga", ()).await.unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
}
