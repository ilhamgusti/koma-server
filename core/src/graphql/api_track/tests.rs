use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::db::Database;
use async_graphql::dataloader::DataLoader;
use async_graphql::futures_util::StreamExt;
use async_graphql::{Request, Schema};
use async_trait::async_trait;
use reqwest::Request as HttpRequest;
use serde_json::json;

use crate::config::ServerConfig;
use crate::db;
use crate::graphql::auth::{UserRole, UserType};
use crate::graphql::context::{GraphQLContext, attach_request_data};
use crate::graphql::loaders::track_data_loader::TrackerDataLoader;
use crate::graphql::long_as_string::LongString;
use crate::graphql::types::{StartSyncResult, SyncState, SyncStatus};
use crate::koreader::http::{HttpResponse, TransportError};
use crate::track::http::HttpClient;
use crate::track::manager::{ANILIST, MYANIMELIST, Trackers};
use crate::track::preferences::{MemoryStore, TrackerPreferences};

use super::{
    DynTransport, KoreaderSyncRuntime, SyncStates, TrackMutation, TrackQuery, TrackSubscription,
};

struct CannedTransport {
    responses: Mutex<Vec<Result<HttpResponse, TransportError>>>,
}

impl CannedTransport {
    fn new(responses: Vec<Result<HttpResponse, TransportError>>) -> Self {
        Self {
            responses: Mutex::new(responses),
        }
    }
}

#[async_trait]
impl DynTransport for CannedTransport {
    async fn send(&self, _request: HttpRequest) -> Result<HttpResponse, TransportError> {
        let mut guard = self.responses.lock().unwrap();
        if guard.is_empty() {
            Ok(HttpResponse {
                status: 200,
                body: "{}".to_owned(),
            })
        } else {
            guard.remove(0)
        }
    }
}

fn admin_user() -> UserType {
    UserType::Admin {
        id: 1,
        roles: vec![UserRole::Admin],
    }
}

async fn setup_db() -> Arc<Database> {
    let database = Arc::new(db::open(":memory:").await.unwrap());
    let conn = db::connect(&database).await.unwrap();
    conn.execute(
        "INSERT INTO manga (id, url, title, initialized, source, last_fetched_at, chapters_last_fetched_at, status, update_strategy) VALUES (10, '/m/10', 'Test Manga', 1, 0, 0, 0, 1, 'ALWAYS_UPDATE')",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO manga (id, url, title, initialized, source, last_fetched_at, chapters_last_fetched_at, status, update_strategy) VALUES (11, '/m/11', 'Other Manga', 1, 0, 0, 0, 1, 'ALWAYS_UPDATE')",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO mangauser (manga, user_id, in_library, in_library_at) VALUES (10, 1, 1, 0), (11, 1, 1, 0)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO chapter (id, url, name, date_upload, chapter_number, scanlator, manga, source_order, fetched_at, page_count) VALUES (100, '/c/100', 'Ch 1', 0, 1.0, NULL, 10, 1, 0, 10)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO trackrecord (id, manga_id, sync_id, remote_id, library_id, title, last_chapter_read, total_chapters, status, score, remote_url, start_date, finish_date, private, user_id) VALUES (50, 10, 1, 9001, 77, 'Tracked Title', 3.0, 12, 1, 8.0, 'https://mal/9001', 1000, 0, 0, 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO trackrecord (id, manga_id, sync_id, remote_id, library_id, title, last_chapter_read, total_chapters, status, score, remote_url, start_date, finish_date, private, user_id) VALUES (51, 10, 2, 9002, NULL, 'Second Track', 5.0, 20, 2, 9.0, 'https://al/9002', 2000, 3000, 1, 1)",
        (),
    )
    .await
    .unwrap();
    database
}

fn build_test_schema(
    manager: Arc<Trackers>,
    sync_service: Arc<SyncStates>,
    ko_runtime: Arc<KoreaderSyncRuntime>,
) -> Schema<TrackQuery, TrackMutation, TrackSubscription> {
    Schema::build(
        TrackQuery::default(),
        TrackMutation::default(),
        TrackSubscription::default(),
    )
    .data(manager)
    .data(sync_service)
    .data(ko_runtime)
    .finish()
}

fn make_request(query: &str, db: Arc<Database>, user: UserType, manager: Arc<Trackers>) -> Request {
    let uid = user.require_user().ok();
    let gql_ctx = GraphQLContext::new(db, user);
    let req = attach_request_data(Request::new(query), gql_ctx);
    if let Some(uid) = uid {
        req.data(DataLoader::new(
            TrackerDataLoader::new(Some(manager), uid),
            tokio::spawn,
        ))
    } else {
        req
    }
}

fn default_manager() -> (Arc<Trackers>, TrackerPreferences) {
    let prefs = TrackerPreferences::new(Arc::new(MemoryStore::new()));
    let manager = Arc::new(Trackers::new(HttpClient::new(), prefs.clone()));
    (manager, prefs)
}

fn test_config() -> ServerConfig {
    let dir = std::env::temp_dir().join(format!("suwa-track-cfg-{}", uuid::Uuid::new_v4()));
    ServerConfig::open(&dir, HashMap::new()).unwrap()
}

fn default_ko_runtime(
    responses: Vec<Result<HttpResponse, TransportError>>,
) -> Arc<KoreaderSyncRuntime> {
    Arc::new(KoreaderSyncRuntime::new(
        test_config(),
        Arc::new(CannedTransport::new(responses)),
        PathBuf::from("."),
        "Linux",
    ))
}

#[tokio::test]
async fn tracker_and_trackers_queries_work() {
    let db = setup_db().await;
    let (manager, _prefs) = default_manager();
    let schema = build_test_schema(
        Arc::clone(&manager),
        Arc::new(SyncStates::default()),
        default_ko_runtime(vec![]),
    );

    let resp = schema
        .execute(make_request(
            "{ tracker(id: 1) { id name isLoggedIn } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    let data = resp.data.into_json().unwrap();
    assert_eq!(data["tracker"]["id"], json!(1));
    assert_eq!(data["tracker"]["name"], json!("MyAnimeList"));
    assert_eq!(data["tracker"]["isLoggedIn"], json!(false));

    let missing = schema
        .execute(make_request(
            "{ tracker(id: 999) { id } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert_eq!(missing.errors.len(), 1);

    let list_resp = schema
        .execute(make_request(
            "{ trackers(first: 2, order: [{ by: ID, byType: ASC }]) { totalCount nodes { id name } pageInfo { hasNextPage hasPreviousPage } } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(list_resp.errors.is_empty(), "{:?}", list_resp.errors);
    let list_data = list_resp.data.into_json().unwrap();
    assert_eq!(list_data["trackers"]["nodes"].as_array().unwrap().len(), 2);
    assert_eq!(
        list_data["trackers"]["pageInfo"]["hasNextPage"],
        json!(true)
    );
    assert_eq!(
        list_data["trackers"]["pageInfo"]["hasPreviousPage"],
        json!(false)
    );

    let unauth = schema
        .execute(make_request(
            "{ trackers { totalCount } }",
            db,
            UserType::Visitor,
            manager,
        ))
        .await;
    assert_eq!(
        unauth.errors[0].message,
        crate::graphql::auth::UNAUTHORIZED_MESSAGE
    );
}

#[tokio::test]
async fn track_record_and_track_records_queries_work() {
    let db = setup_db().await;
    let (manager, _prefs) = default_manager();
    let schema = build_test_schema(
        Arc::clone(&manager),
        Arc::new(SyncStates::default()),
        default_ko_runtime(vec![]),
    );

    let single = schema
        .execute(make_request(
            "{ trackRecord(id: 50) { id mangaId trackerId remoteId title score } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(single.errors.is_empty(), "{:?}", single.errors);
    let data = single.data.into_json().unwrap();
    assert_eq!(data["trackRecord"]["id"], json!(50));
    assert_eq!(data["trackRecord"]["remoteId"], json!("9001"));
    assert_eq!(data["trackRecord"]["title"], json!("Tracked Title"));

    let missing = schema
        .execute(make_request(
            "{ trackRecord(id: 999) { id } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert_eq!(missing.errors.len(), 1);

    let filtered = schema
        .execute(make_request(
            "{ trackRecords(condition: { mangaId: 10 }, filter: { private: { equalTo: true } }, order: [{ by: ID, byType: DESC }]) { totalCount nodes { id title private } pageInfo { hasNextPage hasPreviousPage } } }",
            db,
            admin_user(),
            manager,
        ))
        .await;
    assert!(filtered.errors.is_empty(), "{:?}", filtered.errors);
    let fdata = filtered.data.into_json().unwrap();
    assert_eq!(fdata["trackRecords"]["totalCount"], json!(1));
    assert_eq!(fdata["trackRecords"]["nodes"][0]["id"], json!(51));
    assert_eq!(fdata["trackRecords"]["nodes"][0]["private"], json!(true));
}

#[tokio::test]
async fn search_tracker_error_paths() {
    let db = setup_db().await;
    let (manager, _prefs) = default_manager();
    let schema = build_test_schema(
        Arc::clone(&manager),
        Arc::new(SyncStates::default()),
        default_ko_runtime(vec![]),
    );

    let not_found = schema
        .execute(make_request(
            "{ searchTracker(input: { trackerId: 999, query: \"one\" }) { trackSearches { id } } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert_eq!(not_found.errors[0].message, "Tracker not found");

    let not_logged_in = schema
        .execute(make_request(
            "{ searchTracker(input: { trackerId: 1, query: \"one\" }) { trackSearches { id } } }",
            db,
            admin_user(),
            manager,
        ))
        .await;
    assert_eq!(
        not_logged_in.errors[0].message,
        "Tracker needs to be logged-in to search"
    );
}

#[tokio::test]
async fn track_mutations_work() {
    let db = setup_db().await;
    let (manager, prefs) = default_manager();
    let schema = build_test_schema(
        Arc::clone(&manager),
        Arc::new(SyncStates::default()),
        default_ko_runtime(vec![]),
    );

    prefs.set_track_credentials(1, MYANIMELIST, "alice", "token");
    let logout_ok = schema
        .execute(make_request(
            "mutation { logoutTracker(input: { clientMutationId: \"m4\", trackerId: 1 }) { clientMutationId isLoggedIn tracker { id isLoggedIn } } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(logout_ok.errors.is_empty(), "{:?}", logout_ok.errors);
    let ldata = logout_ok.data.into_json().unwrap();
    assert_eq!(ldata["logoutTracker"]["clientMutationId"], json!("m4"));
    assert_eq!(ldata["logoutTracker"]["isLoggedIn"], json!(false));

    let bind_rec = schema
        .execute(make_request(
            "mutation { bindTrackRecord(input: { clientMutationId: \"m5\", mangaId: 11, trackRecordId: 50 }) { clientMutationId trackRecord { mangaId trackerId remoteId } } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(bind_rec.errors.is_empty(), "{:?}", bind_rec.errors);
    let bdata = bind_rec.data.into_json().unwrap();
    assert_eq!(bdata["bindTrackRecord"]["clientMutationId"], json!("m5"));
    assert_eq!(
        bdata["bindTrackRecord"]["trackRecord"]["mangaId"],
        json!(11)
    );

    let progress = schema
        .execute(make_request(
            "mutation { trackProgress(input: { clientMutationId: \"m6\", mangaId: 10 }) { clientMutationId trackRecords { id } } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(progress.errors.is_empty(), "{:?}", progress.errors);
    let pdata = progress.data.into_json().unwrap();
    assert_eq!(pdata["trackProgress"]["clientMutationId"], json!("m6"));
    assert_eq!(
        pdata["trackProgress"]["trackRecords"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let unbind_via_update = schema
        .execute(make_request(
            "mutation { updateTrack(input: { clientMutationId: \"m7\", recordId: 51, unbind: true }) { clientMutationId trackRecord { id } } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(
        unbind_via_update.errors.is_empty(),
        "{:?}",
        unbind_via_update.errors
    );
    let udata = unbind_via_update.data.into_json().unwrap();
    assert_eq!(udata["updateTrack"]["trackRecord"], json!(null));

    let unbind_ok = schema
        .execute(make_request(
            "mutation { unbindTrack(input: { clientMutationId: \"m8\", recordId: 50 }) { clientMutationId trackRecord { id } } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(unbind_ok.errors.is_empty(), "{:?}", unbind_ok.errors);
    assert_eq!(
        unbind_ok.data.into_json().unwrap()["unbindTrack"]["trackRecord"],
        json!(null)
    );
}

#[tokio::test]
async fn track_mutation_errors_work() {
    let db = setup_db().await;
    let (manager, _prefs) = default_manager();
    let schema = build_test_schema(
        Arc::clone(&manager),
        Arc::new(SyncStates::default()),
        default_ko_runtime(vec![]),
    );

    let oauth_err = schema
        .execute(make_request(
            "mutation { loginTrackerOAuth(input: { clientMutationId: \"m1\", trackerId: 999, callbackUrl: \"https://cb\" }) { clientMutationId isLoggedIn } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert_eq!(oauth_err.errors[0].message, "Could not find tracker");

    let cred_err = schema
        .execute(make_request(
            "mutation { loginTrackerCredentials(input: { clientMutationId: \"m2\", trackerId: 999, username: \"u\", password: \"p\" }) { clientMutationId isLoggedIn } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert_eq!(cred_err.errors[0].message, "Could not find tracker");

    let logout_err = schema
        .execute(make_request(
            "mutation { logoutTracker(input: { clientMutationId: \"m3\", trackerId: 1 }) { clientMutationId isLoggedIn } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert_eq!(
        logout_err.errors[0].message,
        "Cannot logout of a tracker that is not logged-in"
    );

    let fetch_err = schema
        .execute(make_request(
            "mutation { fetchTrack(input: { clientMutationId: \"m9\", recordId: 50 }) { clientMutationId trackRecord { id } } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert_eq!(fetch_err.errors.len(), 1);

    let bind_err = schema
        .execute(make_request(
            &format!(
                "mutation {{ bindTrack(input: {{ clientMutationId: \"m10\", mangaId: 10, trackerId: {ANILIST}, remoteId: \"12345\" }}) {{ clientMutationId trackRecord {{ id }} }} }}"
            ),
            db,
            admin_user(),
            manager,
        ))
        .await;
    assert_eq!(bind_err.errors.len(), 1);
}

#[tokio::test]
async fn sync_query_mutation_and_subscription_work() {
    let db = setup_db().await;
    let (manager, _prefs) = default_manager();
    let sync_service = Arc::new(SyncStates::new(Arc::new(|_| StartSyncResult::Success)));
    let schema = build_test_schema(
        Arc::clone(&manager),
        Arc::clone(&sync_service),
        default_ko_runtime(vec![]),
    );

    let initial = schema
        .execute(make_request(
            "{ lastSyncStatus { state } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(initial.errors.is_empty(), "{:?}", initial.errors);
    assert_eq!(
        initial.data.into_json().unwrap()["lastSyncStatus"],
        json!(null)
    );

    let started = schema
        .execute(make_request(
            "mutation { startSync(input: { clientMutationId: \"s1\" }) { clientMutationId result } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(started.errors.is_empty(), "{:?}", started.errors);
    let sdata = started.data.into_json().unwrap();
    assert_eq!(sdata["startSync"]["clientMutationId"], json!("s1"));
    assert_eq!(sdata["startSync"]["result"], json!("SUCCESS"));

    sync_service.set_sync_state(
        1,
        Some(SyncStatus {
            state: SyncState::Uploading,
            start_date: LongString::new(1_700_000_000_000),
            end_date: None,
            backup_restore_id: None,
            error_message: None,
        }),
    );

    let after = schema
        .execute(make_request(
            "{ lastSyncStatus { state startDate } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(after.errors.is_empty(), "{:?}", after.errors);
    assert_eq!(
        after.data.into_json().unwrap()["lastSyncStatus"]["state"],
        json!("UPLOADING")
    );

    let mut stream = schema.execute_stream(make_request(
        "subscription { syncStatusChanged { state startDate } }",
        db,
        admin_user(),
        manager,
    ));
    let first = stream.next().await.unwrap();
    assert!(first.errors.is_empty(), "{:?}", first.errors);
    assert_eq!(
        first.data.into_json().unwrap()["syncStatusChanged"]["state"],
        json!("UPLOADING")
    );
}

#[tokio::test]
async fn koreader_sync_query_and_mutations_work() {
    let db = setup_db().await;
    let (manager, _prefs) = default_manager();
    let ko_runtime = default_ko_runtime(vec![
        Ok(HttpResponse {
            status: 200,
            body: r#"{"authorized":"OK"}"#.to_owned(),
        }),
        Ok(HttpResponse {
            status: 200,
            body: r#"{"authorized":"OK"}"#.to_owned(),
        }),
    ]);
    let schema = build_test_schema(
        Arc::clone(&manager),
        Arc::new(SyncStates::default()),
        ko_runtime,
    );

    let connect = schema
        .execute(make_request(
            "mutation { connectKoSyncAccount(input: { clientMutationId: \"k1\", serverAddress: \"https://sync.example\", username: \"bob\", password: \"secret\" }) { clientMutationId message status { isLoggedIn serverAddress username } } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(connect.errors.is_empty(), "{:?}", connect.errors);
    let cdata = connect.data.into_json().unwrap();
    assert_eq!(
        cdata["connectKoSyncAccount"]["clientMutationId"],
        json!("k1")
    );
    assert_eq!(
        cdata["connectKoSyncAccount"]["status"]["isLoggedIn"],
        json!(true)
    );
    assert_eq!(
        cdata["connectKoSyncAccount"]["status"]["username"],
        json!("bob")
    );

    let status = schema
        .execute(make_request(
            "{ koSyncStatus { isLoggedIn serverAddress username } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(status.errors.is_empty(), "{:?}", status.errors);
    assert_eq!(
        status.data.into_json().unwrap()["koSyncStatus"]["isLoggedIn"],
        json!(true)
    );

    let push = schema
        .execute(make_request(
            "mutation { pushKoSyncProgress(input: { clientMutationId: \"k2\", chapterId: 100 }) { clientMutationId success chapter { id name } } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(push.errors.is_empty(), "{:?}", push.errors);
    let pdata = push.data.into_json().unwrap();
    assert_eq!(pdata["pushKoSyncProgress"]["clientMutationId"], json!("k2"));
    assert_eq!(pdata["pushKoSyncProgress"]["success"], json!(true));
    assert_eq!(pdata["pushKoSyncProgress"]["chapter"]["id"], json!(100));

    let pull = schema
        .execute(make_request(
            "mutation { pullKoSyncProgress(input: { clientMutationId: \"k3\", chapterId: 100 }) { clientMutationId chapter { id } syncConflict { deviceName remotePage } } }",
            Arc::clone(&db),
            admin_user(),
            Arc::clone(&manager),
        ))
        .await;
    assert!(pull.errors.is_empty(), "{:?}", pull.errors);
    assert_eq!(
        pull.data.into_json().unwrap()["pullKoSyncProgress"]["chapter"]["id"],
        json!(100)
    );

    let logout = schema
        .execute(make_request(
            "mutation { logoutKoSyncAccount(input: { clientMutationId: \"k4\" }) { clientMutationId status { isLoggedIn serverAddress username } } }",
            db,
            admin_user(),
            manager,
        ))
        .await;
    assert!(logout.errors.is_empty(), "{:?}", logout.errors);
    let ldata = logout.data.into_json().unwrap();
    assert_eq!(
        ldata["logoutKoSyncAccount"]["clientMutationId"],
        json!("k4")
    );
    assert_eq!(
        ldata["logoutKoSyncAccount"]["status"]["isLoggedIn"],
        json!(false)
    );
}
