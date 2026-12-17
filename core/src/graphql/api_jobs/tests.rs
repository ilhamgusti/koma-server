use std::sync::Arc;

use crate::db::Database;
use async_graphql::futures_util::StreamExt;
use async_graphql::{Request, Schema, UploadValue, Variables};
use axum::body::Bytes;
use serde_json::json;

use crate::backup::{Backup, BackupImporter, BackupManga, BackupSource, encode};
use crate::db;
use crate::download::ChapterLayout;
use crate::download::{DownloadConfig, DownloadQueue};
use crate::graphql::auth::{UserPermission, UserRole, UserType};
use crate::graphql::context::{GraphQLContext, attach_request_data};
use crate::graphql::http::TemporaryFileStorage;
use crate::source::SourceRegistry;
use crate::update::{UpdateConfig, Updater};

use super::{JobsMutation, JobsQuery, JobsSubscription};

type TestSchema = Schema<JobsQuery, JobsMutation, JobsSubscription>;

struct TestEnv {
    db: Arc<Database>,
    schema: TestSchema,
    downloads: Arc<DownloadQueue>,
    updater: Arc<Updater>,
    importer: Arc<BackupImporter>,
    storage: Arc<TemporaryFileStorage>,
    _temp_dir: std::path::PathBuf,
}

async fn setup_env() -> TestEnv {
    let database = Arc::new(db::open(":memory:").await.unwrap());
    let sources = Arc::new(SourceRegistry::new());
    let temp_dir = std::env::temp_dir().join(format!("gqljobs-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&temp_dir).unwrap();
    let dl_config = DownloadConfig {
        max_sources_in_parallel: 1,
        download_as_cbz: false,
        downloads_root: temp_dir.join("downloads"),
        queue_file: temp_dir.join("queue.json"),
        layout: ChapterLayout {
            downloads: temp_dir.join("downloads").join("mangas"),
            cache: temp_dir.join("cache"),
            sources: Arc::clone(&sources),
        },
    };
    let downloads = Arc::new(DownloadQueue::new(
        database.as_ref().clone(),
        Arc::clone(&sources),
        dl_config,
    ));
    let updater = Arc::new(Updater::new(
        database.as_ref().clone(),
        Arc::clone(&sources),
        UpdateConfig::default(),
    ));
    let importer = Arc::new(BackupImporter::new());
    let storage = Arc::new(TemporaryFileStorage::new().unwrap());

    let schema = Schema::build(
        JobsQuery::default(),
        JobsMutation::default(),
        JobsSubscription::default(),
    )
    .data(Arc::clone(&downloads))
    .data(Arc::clone(&updater))
    .data(Arc::clone(&importer))
    .data(Arc::clone(&storage))
    .finish();

    TestEnv {
        db: database,
        schema,
        downloads,
        updater,
        importer,
        storage,
        _temp_dir: temp_dir,
    }
}

fn admin_user() -> UserType {
    UserType::Admin {
        id: 1,
        roles: vec![UserRole::Admin],
    }
}

fn limited_user() -> UserType {
    UserType::User {
        id: 2,
        permissions: vec![],
        roles: vec![UserRole::User],
    }
}

async fn exec(env: &TestEnv, user: UserType, query: &str) -> serde_json::Value {
    let ctx = GraphQLContext::new(Arc::clone(&env.db), user);
    let req = attach_request_data(Request::new(query), ctx);
    let resp = env.schema.execute(req).await;
    serde_json::to_value(&resp).unwrap()
}

async fn seed_manga_and_chapters(db: &Database) {
    let conn = db::connect(db).await.unwrap();
    conn.execute(
        "INSERT INTO extension (apk_name, icon_url, name, pkg_name, version_name, version_code, lang, is_installed, has_update, is_obsolete, extension_lib) VALUES ('test.apk', '', 'TestExt', 'com.test', '1.0', 1, 'en', 1, 0, 0, '')",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO source (id, name, lang, extension, content_warning) VALUES (100, 'TestSource', 'en', 1, 0)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO manga (id, url, title, initialized, source, status) VALUES (10, '/m/10', 'Test Manga', 1, 100, 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO chapter (id, url, name, date_upload, chapter_number, manga, source_order, is_downloaded) VALUES (101, '/c/101', 'Ch 1', 1000, 1.0, 10, 1, 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO chapter (id, url, name, date_upload, chapter_number, manga, source_order, is_downloaded) VALUES (102, '/c/102', 'Ch 2', 2000, 2.0, 10, 2, 0)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO chapteruser (chapter, user_id, is_downloaded, is_download_requested) VALUES (101, 1, 1, 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO chapteruser (chapter, user_id, is_downloaded, is_download_requested) VALUES (102, 1, 0, 0)",
        (),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn download_query_and_auth() {
    let env = setup_env().await;
    let res = exec(
        &env,
        admin_user(),
        "{ downloadStatus { state queue { position } } }",
    )
    .await;
    assert_eq!(res["errors"], serde_json::Value::Null);
    assert_eq!(res["data"]["downloadStatus"]["state"], "STOPPED");
    assert_eq!(res["data"]["downloadStatus"]["queue"], json!([]));

    let unauth = exec(&env, UserType::Visitor, "{ downloadStatus { state } }").await;
    assert_eq!(
        unauth["errors"][0]["message"],
        crate::graphql::auth::UNAUTHORIZED_MESSAGE
    );
}

#[tokio::test]
async fn download_mutations_full_lifecycle() {
    let env = setup_env().await;
    seed_manga_and_chapters(&env.db).await;

    let forbidden = exec(
        &env,
        limited_user(),
        r"mutation { enqueueChapterDownload(input: { id: 102 }) { downloadStatus { state } } }",
    )
    .await;
    assert_eq!(forbidden["errors"][0]["message"], "Forbidden");

    let enq1 = exec(
        &env,
        admin_user(),
        r#"mutation { enqueueChapterDownload(input: { clientMutationId: "m1", id: 102 }) { clientMutationId downloadStatus { state queue { position } } } }"#,
    )
    .await;
    assert_eq!(enq1["errors"], serde_json::Value::Null);
    assert_eq!(
        enq1["data"]["enqueueChapterDownload"]["clientMutationId"],
        "m1"
    );
    assert_eq!(
        enq1["data"]["enqueueChapterDownload"]["downloadStatus"]["queue"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let deq1 = exec(
        &env,
        admin_user(),
        r#"mutation { dequeueChapterDownload(input: { clientMutationId: "m2", id: 102 }) { clientMutationId downloadStatus { queue { position } } } }"#,
    )
    .await;
    assert_eq!(deq1["errors"], serde_json::Value::Null);
    assert_eq!(
        deq1["data"]["dequeueChapterDownload"]["clientMutationId"],
        "m2"
    );
    assert_eq!(
        deq1["data"]["dequeueChapterDownload"]["downloadStatus"]["queue"],
        json!([])
    );

    let enq_many = exec(
        &env,
        admin_user(),
        r#"mutation { enqueueChapterDownloads(input: { clientMutationId: "m3", ids: [102] }) { clientMutationId downloadStatus { queue { position } } } }"#,
    )
    .await;
    assert_eq!(enq_many["errors"], serde_json::Value::Null);
    assert_eq!(
        enq_many["data"]["enqueueChapterDownloads"]["downloadStatus"]["queue"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let reorder1 = exec(
        &env,
        admin_user(),
        r#"mutation { reorderChapterDownload(input: { clientMutationId: "r1", chapterId: 102, to: 0 }) { clientMutationId downloadStatus { queue { position } } } }"#,
    )
    .await;
    assert_eq!(reorder1["errors"], serde_json::Value::Null);

    let reorder_missing = exec(
        &env,
        admin_user(),
        r"mutation { reorderChapterDownload(input: { chapterId: 999, to: 0 }) { downloadStatus { state } } }",
    )
    .await;
    assert_eq!(reorder_missing["errors"], serde_json::Value::Null);

    let reorder_negative = exec(
        &env,
        admin_user(),
        r"mutation { reorderChapterDownload(input: { chapterId: 102, to: -1 }) { downloadStatus { state } } }",
    )
    .await;
    assert_eq!(
        reorder_negative["errors"][0]["message"],
        "'to' must be over or equal to 0"
    );

    let reorder_many = exec(
        &env,
        admin_user(),
        r#"mutation { reorderChapterDownloads(input: { clientMutationId: "r2", reorders: [{ chapterId: 102, to: 0 }] }) { clientMutationId downloadStatus { queue { position } } } }"#,
    )
    .await;
    assert_eq!(reorder_many["errors"], serde_json::Value::Null);

    let deq_many = exec(
        &env,
        admin_user(),
        r#"mutation { dequeueChapterDownloads(input: { clientMutationId: "m4", ids: [102] }) { clientMutationId downloadStatus { queue { position } } } }"#,
    )
    .await;
    assert_eq!(deq_many["errors"], serde_json::Value::Null);
}

#[tokio::test]
async fn download_control_mutations() {
    let env = setup_env().await;
    seed_manga_and_chapters(&env.db).await;

    let start = exec(
        &env,
        admin_user(),
        r#"mutation { startDownloader(input: { clientMutationId: "s1" }) { clientMutationId downloadStatus { state } } }"#,
    )
    .await;
    assert_eq!(start["errors"], serde_json::Value::Null);

    let stop = exec(
        &env,
        admin_user(),
        r#"mutation { stopDownloader(input: { clientMutationId: "s2" }) { clientMutationId downloadStatus { state } } }"#,
    )
    .await;
    assert_eq!(stop["errors"], serde_json::Value::Null);
    assert_eq!(
        stop["data"]["stopDownloader"]["downloadStatus"]["state"],
        "STOPPED"
    );

    let clear = exec(
        &env,
        admin_user(),
        r#"mutation { clearDownloader(input: { clientMutationId: "s3" }) { clientMutationId downloadStatus { state queue { position } } } }"#,
    )
    .await;
    assert_eq!(clear["errors"], serde_json::Value::Null);
    assert_eq!(
        clear["data"]["clearDownloader"]["downloadStatus"]["queue"],
        json!([])
    );

    let del_one = exec(
        &env,
        admin_user(),
        r#"mutation { deleteDownloadedChapter(input: { clientMutationId: "d1", id: 101 }) { clientMutationId chapters { id isDownloaded } } }"#,
    )
    .await;
    assert_eq!(del_one["errors"], serde_json::Value::Null);
    assert_eq!(
        del_one["data"]["deleteDownloadedChapter"]["chapters"]["id"],
        101
    );
    assert_eq!(
        del_one["data"]["deleteDownloadedChapter"]["chapters"]["isDownloaded"],
        false
    );

    let del_missing = exec(
        &env,
        admin_user(),
        r"mutation { deleteDownloadedChapter(input: { id: 9999 }) { chapters { id } } }",
    )
    .await;
    assert!(del_missing["errors"].is_array());

    let del_bulk = exec(
        &env,
        admin_user(),
        r#"mutation { deleteDownloadedChapters(input: { clientMutationId: "d2", ids: [101, 102] }) { clientMutationId chapters { id } } }"#,
    )
    .await;
    assert_eq!(del_bulk["errors"], serde_json::Value::Null);
    assert_eq!(
        del_bulk["data"]["deleteDownloadedChapters"]["chapters"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn download_subscriptions_emit_initial_and_updates() {
    let env = setup_env().await;

    let ctx1 = GraphQLContext::new(Arc::clone(&env.db), admin_user());
    let req1 = attach_request_data(
        Request::new("subscription { downloadChanged { state } }"),
        ctx1,
    );
    let mut stream1 = env.schema.execute_stream(req1);
    let first1 = stream1.next().await.unwrap();
    let v1 = serde_json::to_value(&first1).unwrap();
    assert_eq!(v1["data"]["downloadChanged"]["state"], "STOPPED");

    let ctx2 = GraphQLContext::new(Arc::clone(&env.db), admin_user());
    let req2 = attach_request_data(
        Request::new(
            "subscription { downloadStatusChanged(input: { maxUpdates: 10 }) { state initial { position } omittedUpdates } }",
        ),
        ctx2,
    );
    let mut stream2 = env.schema.execute_stream(req2);
    let first2 = stream2.next().await.unwrap();
    let v2 = serde_json::to_value(&first2).unwrap();
    assert_eq!(v2["data"]["downloadStatusChanged"]["state"], "STOPPED");
    assert_eq!(v2["data"]["downloadStatusChanged"]["initial"], json!([]));
    assert_eq!(v2["data"]["downloadStatusChanged"]["omittedUpdates"], false);

    let _ = env.downloads.status();
}

#[tokio::test]
async fn update_queries_mutations_and_subscriptions() {
    let env = setup_env().await;

    let status = exec(&env, admin_user(), "{ updateStatus { isRunning } }").await;
    assert_eq!(status["errors"], serde_json::Value::Null);
    assert_eq!(status["data"]["updateStatus"]["isRunning"], false);

    let lib_status = exec(
        &env,
        admin_user(),
        "{ libraryUpdateStatus { jobsInfo { isRunning totalJobs } } }",
    )
    .await;
    assert_eq!(lib_status["errors"], serde_json::Value::Null);
    assert_eq!(
        lib_status["data"]["libraryUpdateStatus"]["jobsInfo"]["totalJobs"],
        0
    );

    let ts = exec(&env, admin_user(), "{ lastUpdateTimestamp { timestamp } }").await;
    assert_eq!(ts["errors"], serde_json::Value::Null);
    assert_eq!(ts["data"]["lastUpdateTimestamp"]["timestamp"], "0");

    let unauth = exec(
        &env,
        UserType::Visitor,
        "{ lastUpdateTimestamp { timestamp } }",
    )
    .await;
    assert_eq!(
        unauth["errors"][0]["message"],
        crate::graphql::auth::UNAUTHORIZED_MESSAGE
    );

    let upd_lib = exec(
        &env,
        admin_user(),
        r#"mutation { updateLibrary(input: { clientMutationId: "u1", categories: null }) { clientMutationId updateStatus { jobsInfo { isRunning } } } }"#,
    )
    .await;
    assert_eq!(upd_lib["errors"], serde_json::Value::Null);
    assert_eq!(upd_lib["data"]["updateLibrary"]["clientMutationId"], "u1");

    let upd_manga = exec(
        &env,
        admin_user(),
        r#"mutation { updateLibraryManga(input: { clientMutationId: "u2" }) { clientMutationId updateStatus { isRunning } } }"#,
    )
    .await;
    assert_eq!(upd_manga["errors"], serde_json::Value::Null);

    let upd_cat = exec(
        &env,
        admin_user(),
        r#"mutation { updateCategoryManga(input: { clientMutationId: "u3", categories: [0] }) { clientMutationId updateStatus { isRunning } } }"#,
    )
    .await;
    assert_eq!(upd_cat["errors"], serde_json::Value::Null);

    let stop = exec(
        &env,
        admin_user(),
        r#"mutation { updateStop(input: { clientMutationId: "u4" }) { clientMutationId } }"#,
    )
    .await;
    assert_eq!(stop["errors"], serde_json::Value::Null);
    assert_eq!(stop["data"]["updateStop"]["clientMutationId"], "u4");

    let ctx1 = GraphQLContext::new(Arc::clone(&env.db), admin_user());
    let req1 = attach_request_data(
        Request::new("subscription { updateStatusChanged { isRunning } }"),
        ctx1,
    );
    let mut stream1 = env.schema.execute_stream(req1);
    let first1 = serde_json::to_value(stream1.next().await.unwrap()).unwrap();
    assert_eq!(first1["data"]["updateStatusChanged"]["isRunning"], false);

    let ctx2 = GraphQLContext::new(Arc::clone(&env.db), admin_user());
    let req2 = attach_request_data(
        Request::new(
            "subscription { libraryUpdateStatusChanged(input: { maxUpdates: 5 }) { jobsInfo { isRunning } omittedUpdates } }",
        ),
        ctx2,
    );
    let mut stream2 = env.schema.execute_stream(req2);
    let first2 = serde_json::to_value(stream2.next().await.unwrap()).unwrap();
    assert_eq!(
        first2["data"]["libraryUpdateStatusChanged"]["jobsInfo"]["isRunning"],
        false
    );
    assert_eq!(
        first2["data"]["libraryUpdateStatusChanged"]["omittedUpdates"],
        false
    );

    let _ = env.updater.status();
}

fn make_upload_request(query: &str, bytes: &[u8]) -> Request {
    let mut req = Request::new(query).variables(Variables::from_json(json!({ "file": null })));
    req.set_upload(
        "variables.file",
        UploadValue {
            filename: "backup.tachibk".to_owned(),
            content_type: Some("application/octet-stream".to_owned()),
            content: Bytes::copy_from_slice(bytes),
        },
    );
    req
}

async fn poll_restore_until_done(env: &TestEnv, restore_id: &str) -> String {
    for _ in 0..250 {
        let status_res = exec(
            env,
            admin_user(),
            &format!(
                r#"{{ restoreStatus(id: "{restore_id}") {{ state totalManga mangaProgress }} }}"#
            ),
        )
        .await;
        assert_eq!(status_res["errors"], serde_json::Value::Null);
        let state = status_res["data"]["restoreStatus"]["state"]
            .as_str()
            .unwrap()
            .to_owned();
        if state == "SUCCESS" || state == "FAILURE" {
            return state;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    String::new()
}

#[tokio::test]
async fn backup_queries_and_mutations() {
    let env = setup_env().await;

    let create_res = exec(
        &env,
        admin_user(),
        r#"mutation { createBackup(input: { clientMutationId: "b1", flags: { includeCategories: true } }) { clientMutationId url } }"#,
    )
    .await;
    assert_eq!(create_res["errors"], serde_json::Value::Null);
    assert_eq!(create_res["data"]["createBackup"]["clientMutationId"], "b1");
    let url = create_res["data"]["createBackup"]["url"].as_str().unwrap();
    assert!(url.starts_with("/api/graphql/files/backup/"));
    let token = url.strip_prefix("/api/graphql/files/backup/").unwrap();
    assert!(env.storage.retrieve_file(token).is_some());

    let create_no_settings = exec(
        &env,
        UserType::User {
            id: 1,
            permissions: vec![UserPermission::DownloadChapters],
            roles: vec![UserRole::User],
        },
        r"mutation { createBackup(input: { includeServerSettings: true }) { url } }",
    )
    .await;
    assert_eq!(create_no_settings["errors"], serde_json::Value::Null);
}

#[tokio::test]
async fn backup_validation_and_restore() {
    let env = setup_env().await;

    let backup = Backup {
        backup_sources: vec![BackupSource {
            name: Some("MissingSrc".to_owned()),
            source_id: Some(777),
            meta: vec![],
        }],
        ..Default::default()
    };
    let backup_bytes = encode(&backup).unwrap();

    let rejected = env
        .schema
        .execute(attach_request_data(
            make_upload_request(
                "query($file: Upload!) { validateBackup(input: { backup: $file }) { missingSources { id } } }",
                &backup_bytes,
            ),
            GraphQLContext::new(Arc::clone(&env.db), admin_user()),
        ))
        .await;
    assert_eq!(
        rejected.errors[0].message,
        "The Upload type is only allowed to be defined on a mutation"
    );

    let val_req = crate::graphql::http::promote_upload_query(make_upload_request(
        "query VALIDATE_BACKUP($file: Upload!) { validateBackup(input: { backup: $file }) { missingSources { id name } missingTrackers { name } } }",
        &backup_bytes,
    ));
    assert!(val_req.query.starts_with("mutation VALIDATE_BACKUP"));
    let val_ctx = GraphQLContext::new(Arc::clone(&env.db), admin_user());
    let val_resp = serde_json::to_value(
        env.schema
            .execute(attach_request_data(val_req, val_ctx))
            .await,
    )
    .unwrap();
    assert_eq!(val_resp["errors"], serde_json::Value::Null);
    assert!(val_resp["data"]["validateBackup"]["missingSources"].is_array());
    assert!(val_resp["data"]["validateBackup"]["missingTrackers"].is_array());

    let bad_val_req = crate::graphql::http::promote_upload_query(make_upload_request(
        "query($file: Upload!) { validateBackup(input: { backup: $file }) { missingSources { id } } }",
        b"not-a-gzip-backup",
    ));
    let bad_val_ctx = GraphQLContext::new(Arc::clone(&env.db), admin_user());
    let bad_val_resp = serde_json::to_value(
        env.schema
            .execute(attach_request_data(bad_val_req, bad_val_ctx))
            .await,
    )
    .unwrap();
    assert!(bad_val_resp["errors"].is_array());

    let restore_req = make_upload_request(
        r#"mutation($file: Upload!) { restoreBackup(input: { clientMutationId: "rb1", backup: $file }) { clientMutationId id status { state totalManga mangaProgress } } }"#,
        &backup_bytes,
    );
    let restore_ctx = GraphQLContext::new(Arc::clone(&env.db), admin_user());
    let restore_resp = serde_json::to_value(
        env.schema
            .execute(attach_request_data(restore_req, restore_ctx))
            .await,
    )
    .unwrap();
    assert_eq!(restore_resp["errors"], serde_json::Value::Null);
    assert_eq!(
        restore_resp["data"]["restoreBackup"]["clientMutationId"],
        "rb1"
    );
    let initial_state = restore_resp["data"]["restoreBackup"]["status"]["state"]
        .as_str()
        .unwrap();
    assert_ne!(initial_state, "IDLE");
    assert_ne!(initial_state, "FAILURE");
    let restore_id = restore_resp["data"]["restoreBackup"]["id"]
        .as_str()
        .unwrap();

    assert_eq!(poll_restore_until_done(&env, restore_id).await, "SUCCESS");

    let missing_status = exec(
        &env,
        admin_user(),
        r#"{ restoreStatus(id: "nonexistent") { state } }"#,
    )
    .await;
    assert_eq!(missing_status["errors"], serde_json::Value::Null);
    assert_eq!(
        missing_status["data"]["restoreStatus"],
        serde_json::Value::Null
    );

    let _ = env.importer.get_restore_state(restore_id);
}

#[tokio::test]
async fn restore_backup_runs_async_and_reaches_success() {
    let env = setup_env().await;

    let backup_manga = (0..40)
        .map(|i| BackupManga {
            source: Some(100),
            url: Some(format!("/m/async-{i}")),
            title: Some(format!("Async Manga {i}")),
            favorite: Some(true),
            ..Default::default()
        })
        .collect();
    let backup = Backup {
        backup_manga,
        backup_sources: vec![BackupSource {
            name: Some("TestSrc".to_owned()),
            source_id: Some(100),
            meta: vec![],
        }],
        ..Default::default()
    };
    let backup_bytes = encode(&backup).unwrap();

    let restore_req = make_upload_request(
        r#"mutation($file: Upload!) { restoreBackup(input: { clientMutationId: "async1", backup: $file }) { clientMutationId id status { state totalManga mangaProgress } } }"#,
        &backup_bytes,
    );
    let restore_resp = serde_json::to_value(
        env.schema
            .execute(attach_request_data(
                restore_req,
                GraphQLContext::new(Arc::clone(&env.db), admin_user()),
            ))
            .await,
    )
    .unwrap();
    assert_eq!(restore_resp["errors"], serde_json::Value::Null);
    assert_eq!(
        restore_resp["data"]["restoreBackup"]["clientMutationId"],
        "async1"
    );
    assert!(restore_resp["data"]["restoreBackup"]["status"].is_object());
    let initial_state = restore_resp["data"]["restoreBackup"]["status"]["state"]
        .as_str()
        .unwrap();
    assert_ne!(initial_state, "IDLE");
    assert_ne!(initial_state, "FAILURE");
    let restore_id = restore_resp["data"]["restoreBackup"]["id"]
        .as_str()
        .unwrap();

    assert_eq!(poll_restore_until_done(&env, restore_id).await, "SUCCESS");

    let bad_req = make_upload_request(
        "mutation($file: Upload!) { restoreBackup(input: { backup: $file }) { id status { state } } }",
        b"not-a-valid-backup",
    );
    let bad_resp = serde_json::to_value(
        env.schema
            .execute(attach_request_data(
                bad_req,
                GraphQLContext::new(Arc::clone(&env.db), admin_user()),
            ))
            .await,
    )
    .unwrap();
    assert_eq!(bad_resp["errors"], serde_json::Value::Null);
    assert_eq!(
        bad_resp["data"]["restoreBackup"]["status"]["state"],
        "FAILURE"
    );
}
