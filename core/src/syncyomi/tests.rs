use std::collections::BTreeMap;
use std::io::Read;

use prost::Message;

use super::{Error, body, delta, kotlin, merge, protocol};
use crate::backup::{Backup, BackupCategory, BackupHistory, BackupManga};

const FIXTURES: &str = include_str!("../../tests/fixtures/syncyomi/kotlin.tsv");

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let digits: Vec<u8> = bytes
        .iter()
        .flat_map(|byte| {
            [
                DIGITS[usize::from(byte >> 4)],
                DIGITS[usize::from(byte & 15)],
            ]
        })
        .collect();
    String::from_utf8(digits).unwrap()
}

fn rows(kind: &str) -> Vec<Vec<Vec<u8>>> {
    FIXTURES
        .lines()
        .filter_map(|line| {
            let mut fields = line.split('\t');
            (fields.next() == Some(kind)).then(|| fields.map(unhex).collect())
        })
        .collect()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

fn decode(bytes: &[u8]) -> Backup {
    Backup::decode(bytes).unwrap()
}

fn raw(backup: &Backup) -> Vec<u8> {
    body::request_body(backup, false).unwrap()
}

fn inflate(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(bytes)
        .read_to_end(&mut out)
        .unwrap();
    out
}

fn headers_of(block: &[u8]) -> Vec<(String, String)> {
    text(block)
        .split('\n')
        .filter(|line| !line.is_empty())
        .map(|line| {
            let (name, value) = line.split_once(": ").unwrap();
            (name.to_owned(), value.to_owned())
        })
        .collect()
}

fn render_error(error: &Error) -> String {
    match error {
        Error::Header(_) | Error::NotModifiedWithoutETag => {
            "EXC|IllegalArgumentException".to_owned()
        }
        other => format!("ERR|{other}"),
    }
}

fn render_request(request: &protocol::Request) -> String {
    let mut lines = vec![format!("{} {}", request.method, request.url)];
    lines.extend(
        request
            .headers
            .iter()
            .map(|(name, value)| format!("{name}: {value}")),
    );
    lines.push(format!("ct: {}", request.content_type.unwrap_or("-")));
    let body = match (request.content_type, request.body.as_deref()) {
        (Some(kind), Some(bytes)) if kind.starts_with("application/json") => hex(bytes),
        _ => "-".to_owned(),
    };
    lines.push(format!("body: {body}"));
    lines.join("\n")
}

fn render(result: Result<protocol::Request, Error>) -> String {
    result.map_or_else(
        |error| render_error(&error),
        |request| render_request(&request),
    )
}

fn last_field(fields: &[Vec<u8>]) -> String {
    text(fields.last().unwrap())
}

#[test]
fn seconds_of_millis_matches_kotlin() {
    for fields in rows("secs_of_millis") {
        let millis: i64 = text(&fields[0]).parse().unwrap();
        assert_eq!(
            kotlin::seconds_of_millis(millis).to_string(),
            text(&fields[1]),
            "millis {millis}"
        );
    }
}

#[test]
fn millis_of_seconds_matches_kotlin() {
    for fields in rows("millis_of_secs") {
        let seconds: i64 = text(&fields[0]).parse().unwrap();
        assert_eq!(
            kotlin::millis_of_seconds(seconds).to_string(),
            text(&fields[1]),
            "seconds {seconds}"
        );
    }
}

#[test]
fn java_long_matches_kotlin() {
    for fields in rows("java_long") {
        let input = text(&fields[0]);
        let actual =
            kotlin::java_long(&input).map_or_else(|| "null".to_owned(), |value| value.to_string());
        assert_eq!(actual, text(&fields[1]), "input {input:?}");
    }
}

#[test]
fn java_bool_matches_kotlin() {
    for fields in rows("java_bool") {
        let input = text(&fields[0]);
        assert_eq!(
            kotlin::java_bool(&input).to_string(),
            text(&fields[1]),
            "input {input:?}"
        );
    }
}

#[test]
fn newer_history_matches_kotlin() {
    for fields in rows("newer_history") {
        let mut local = BTreeMap::new();
        for entry in text(&fields[1])
            .split('|')
            .filter(|entry| !entry.is_empty())
        {
            let (key, value) = entry.rsplit_once('=').unwrap();
            local.insert(key.to_owned(), value.parse::<i64>().unwrap());
        }
        let remote = BackupManga {
            history: vec![BackupHistory {
                url: Some(text(&fields[2])),
                last_read: Some(text(&fields[3]).parse().unwrap()),
            }],
            ..BackupManga::default()
        };
        assert_eq!(
            delta::has_newer_history(&local, &remote).to_string(),
            text(&fields[4]),
            "case {}",
            text(&fields[0])
        );
    }
}

#[test]
fn tombstone_key_matches_kotlin() {
    for fields in rows("tombstone_key") {
        let source: i64 = text(&fields[0]).parse().unwrap();
        let key = delta::chapter_tombstone_key(source, &text(&fields[1]), &text(&fields[2]));
        assert_eq!(key, text(&fields[3]));
    }
}

#[test]
fn deleted_chapters_json_matches_kotlin() {
    for fields in rows("deleted_json") {
        let (keys, expected) = fields.split_at(fields.len() - 1);
        let keys: Vec<String> = keys.iter().map(|key| text(key)).collect();
        let json = protocol::deleted_chapters_json(&keys).unwrap();
        assert_eq!(text(&json), text(&expected[0]));
    }
}

#[test]
fn changed_since_matches_kotlin() {
    for fields in rows("changed_since") {
        let since: i64 = text(&fields[1]).parse().unwrap();
        let mangas = decode(&fields[2]).backup_manga;
        let changed = delta::changed_since(mangas, since);
        let expected = Backup {
            backup_manga: changed,
            ..Backup::default()
        };
        assert_eq!(raw(&expected), fields[3], "case {}", text(&fields[0]));
    }
}

#[test]
fn request_body_matches_kotlin() {
    for fields in rows("request_body") {
        let backup = decode(&fields[1]);
        assert_eq!(raw(&backup), fields[2], "case {}", text(&fields[0]));
        assert_eq!(
            inflate(&body::request_body(&backup, true).unwrap()),
            fields[2],
            "gzip case {}",
            text(&fields[0])
        );
    }
}

#[test]
fn merge_matches_kotlin() {
    for fields in rows("merge") {
        let name = text(&fields[0]);
        let last_sync: i64 = text(&fields[1]).parse().unwrap();
        let syncing = text(&fields[2]) == "1";
        let local = (text(&fields[3]) == "1").then(|| decode(&fields[4]));
        let remote = (text(&fields[5]) == "1").then(|| decode(&fields[6]));
        let merged = merge::merge_sync_data(local.as_ref(), remote.as_ref(), last_sync, syncing);
        assert_eq!(raw(&merged), fields[7], "case {name}");
    }
}

#[test]
fn probe_reply_matches_kotlin() {
    for fields in rows("resp_probe") {
        let status: u16 = text(&fields[0]).parse().unwrap();
        let actual = match protocol::probe_reply(status) {
            Ok(supported) => if supported { "1" } else { "0" }.to_owned(),
            Err(error) => render_error(&error),
        };
        assert_eq!(actual, text(&fields[1]), "status {status}");
    }
}

#[test]
fn merge_reply_matches_kotlin() {
    for fields in rows("resp_merge") {
        let status: u16 = text(&fields[0]).parse().unwrap();
        let headers = headers_of(&fields[1]);
        let actual = match protocol::merge_reply(status, &headers, &fields[2]) {
            Ok(reply) => format!(
                "OK|{}|{}|{}|{}",
                reply.cursor,
                reply.changed,
                reply.full_requested,
                hex(&raw(&reply.backup))
            ),
            Err(Error::Content(_)) => "BAD".to_owned(),
            Err(error) => render_error(&error),
        };
        assert_eq!(
            actual,
            text(&fields[3]),
            "status {status} headers {:?}",
            text(&fields[1])
        );
    }
}

#[test]
fn pull_reply_matches_kotlin() {
    for fields in rows("resp_pull") {
        let last_etag = text(&fields[0]);
        let status: u16 = text(&fields[1]).parse().unwrap();
        let headers = headers_of(&fields[2]);
        let actual = match protocol::pull_reply(status, &last_etag, &headers, &fields[3]) {
            Ok(protocol::Pull::NotModified(etag)) => format!("NOTMOD|{etag}"),
            Ok(protocol::Pull::Missing) => "MISSING".to_owned(),
            Ok(protocol::Pull::Invalid) => "BAD".to_owned(),
            Ok(protocol::Pull::Remote(etag, backup)) => format!("OK|{etag}|{}", hex(&raw(&backup))),
            Err(error) => render_error(&error),
        };
        assert_eq!(actual, text(&fields[4]), "status {status}");
    }
}

#[test]
fn push_reply_matches_kotlin() {
    for fields in rows("resp_push") {
        let status: u16 = text(&fields[0]).parse().unwrap();
        let headers = headers_of(&fields[1]);
        let actual = match protocol::push_reply(status, &headers) {
            Ok(Some(etag)) => format!("OK|{etag}"),
            Ok(None) => "FALSE".to_owned(),
            Err(error) => render_error(&error),
        };
        assert_eq!(actual, text(&fields[3]), "status {status}");
    }
}

#[test]
fn merge_request_matches_kotlin() {
    for fields in rows("req_merge") {
        let cursor: i64 = text(&fields[3]).parse().unwrap();
        let full = text(&fields[4]) == "true";
        let pending: Vec<String> = fields[5..fields.len() - 1]
            .iter()
            .map(|field| text(field))
            .collect();
        let request = protocol::merge(
            &text(&fields[0]),
            &text(&fields[1]),
            &text(&fields[2]),
            cursor,
            full,
            &pending,
            &Backup::default(),
        );
        assert_eq!(render(request), last_field(&fields));
    }
}

#[test]
fn pull_request_matches_kotlin() {
    for fields in rows("req_pull") {
        let request = protocol::pull(
            &text(&fields[0]),
            &text(&fields[1]),
            &text(&fields[2]),
            &text(&fields[3]),
        );
        assert_eq!(render(request), last_field(&fields));
    }
}

#[test]
fn push_request_matches_kotlin() {
    for fields in rows("req_push") {
        let backup = Backup {
            backup_manga: vec![BackupManga::default()],
            ..Backup::default()
        };
        let request = protocol::push(
            &text(&fields[0]),
            &text(&fields[1]),
            &text(&fields[2]),
            &text(&fields[3]),
            &backup,
        );
        assert_eq!(render(request), last_field(&fields));
    }
}

#[test]
fn deletions_request_matches_kotlin() {
    for fields in rows("req_deletions") {
        let keys: Vec<String> = fields[3..fields.len() - 1]
            .iter()
            .map(|field| text(field))
            .collect();
        let rendered = match protocol::deletions(
            &text(&fields[0]),
            &text(&fields[1]),
            &text(&fields[2]),
            &keys,
        ) {
            Ok(None) => "NONE".to_owned(),
            Ok(Some(request)) => render_request(&request),
            Err(error) => render_error(&error),
        };
        assert_eq!(rendered, last_field(&fields));
    }
}

#[test]
fn event_request_matches_kotlin() {
    for fields in rows("req_event") {
        let status: protocol::EventStatus =
            serde_json::from_str(&format!("\"{}\"", text(&fields[3]))).unwrap();
        let message = (text(&fields[4]) == "1").then(|| text(&fields[5]));
        let request = protocol::event(
            &text(&fields[0]),
            &text(&fields[1]),
            &text(&fields[2]),
            status,
            message.as_deref(),
        );
        assert_eq!(render(request), last_field(&fields));
    }
}

#[test]
fn probe_request_matches_kotlin() {
    for fields in rows("req_probe") {
        let request = protocol::probe(&text(&fields[0]), &text(&fields[1]), &text(&fields[2]));
        assert_eq!(render(request), last_field(&fields));
    }
}

#[test]
fn ensure_not_empty_rejects_a_backup_without_data() {
    assert!(matches!(
        body::ensure_not_empty(&Backup::default()),
        Err(Error::EmptyBackup)
    ));
    let categories = Backup {
        backup_categories: vec![BackupCategory {
            name: Some("A".to_owned()),
            ..BackupCategory::default()
        }],
        ..Backup::default()
    };
    assert!(body::ensure_not_empty(&categories).is_ok());
    let mangas = Backup {
        backup_manga: vec![BackupManga::default()],
        ..Backup::default()
    };
    assert!(body::ensure_not_empty(&mangas).is_ok());
}

#[test]
fn request_converts_to_reqwest_without_network() {
    let request = protocol::pull("https://sync.example", "k3y", "dev", "\"abc\"").unwrap();
    let built = request
        .into_builder(&reqwest::Client::new())
        .build()
        .unwrap();
    assert_eq!(built.method(), reqwest::Method::GET);
    assert_eq!(
        built.url().as_str(),
        "https://sync.example/api/sync/content"
    );
    assert_eq!(built.headers()["if-none-match"], "\"abc\"");
}

mod runtime_checks {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::Router;
    use axum::body::Body;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::Response;
    use axum::routing::{get, post};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    use crate::backup::BackupImporter;
    use crate::db::{self, DbPool};
    use crate::graphql::types::SyncState;
    use crate::lifecycle::TaskScope;
    use crate::syncyomi::SyncRuntime;
    use crate::syncyomi::state::{SyncPrefsStore, V2Commit};
    use crate::track::http::HttpClient;
    use crate::track::manager::Trackers;
    use crate::track::preferences::{MemoryStore, TrackerPreferences};
    use crate::user::settings as user_settings;

    struct Harness {
        _dir: tempfile::TempDir,
        db: DbPool,
        prefs: Arc<SyncPrefsStore>,
        scope: TaskScope,
        runtime: SyncRuntime,
    }

    impl Harness {
        async fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("sync.db");
            let db = db::open(db_path.to_str().unwrap()).await.unwrap();
            let prefs = Arc::new(SyncPrefsStore::open(dir.path().join("sync.xml")).unwrap());
            let scope = TaskScope::new();
            let http = reqwest::Client::new();
            let backup = Arc::new(BackupImporter::new());
            let trackers = Arc::new(Trackers::new(
                HttpClient::with_client(http.clone()),
                TrackerPreferences::new(Arc::new(MemoryStore::new())),
            ));
            let runtime = SyncRuntime::with_timing(
                db.clone(),
                http,
                backup,
                trackers,
                Arc::clone(&prefs),
                &scope,
                Duration::from_millis(5),
                Duration::from_secs(3600),
            );
            Self {
                _dir: dir,
                db,
                prefs,
                scope,
                runtime,
            }
        }

        async fn configure_user(&self, user_id: i32, host: &str, api_key: &str) {
            let conn = self.db.connection();
            let uid = i64::from(user_id);
            user_settings::set(
                &conn,
                uid,
                user_settings::get("syncYomiEnabled").unwrap(),
                &serde_json::Value::Bool(true),
            )
            .await
            .unwrap();
            user_settings::set(
                &conn,
                uid,
                user_settings::get("syncYomiHost").unwrap(),
                &serde_json::Value::String(host.to_owned()),
            )
            .await
            .unwrap();
            user_settings::set(
                &conn,
                uid,
                user_settings::get("syncYomiApiKey").unwrap(),
                &serde_json::Value::String(api_key.to_owned()),
            )
            .await
            .unwrap();
        }

        async fn shutdown(&self) {
            self.runtime.shutdown();
            self.scope.cancel();
            self.db.shutdown().await;
        }
    }

    async fn spawn_server(router: Router) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        (host, handle)
    }

    fn reply(status: StatusCode, headers: &[(&str, &str)], bytes: Vec<u8>) -> Response {
        let mut builder = Response::builder().status(status);
        for &(name, value) in headers {
            builder = builder.header(name, value);
        }
        builder.body(Body::from(bytes)).unwrap()
    }

    fn header_val(headers: &HeaderMap, name: &str) -> Option<String> {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    }

    async fn ok_event() -> StatusCode {
        StatusCode::OK
    }

    #[tokio::test]
    async fn v2_multipart_missing_echo_falls_back_to_single_request() {
        let seen_parts = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
        let router =
            Router::new()
                .route(
                    "/api/sync/v2/capabilities",
                    get(|| async {
                        reply(
                            StatusCode::OK,
                            &[("content-type", "application/json")],
                            br#"{"features":["parts"],"fullSync":{"parts":2}}"#.to_vec(),
                        )
                    }),
                )
                .route(
                    "/api/sync/v2/merge",
                    post(
                        |State(parts): State<Arc<Mutex<Vec<Option<String>>>>>,
                         headers: HeaderMap| async move {
                            let part = header_val(&headers, "x-sync-part");
                            parts.lock().unwrap().push(part.clone());
                            let cursor = if part.is_some() { "10" } else { "42" };
                            reply(
                                StatusCode::OK,
                                &[("x-sync-cursor", cursor), ("x-sync-changed", "false")],
                                Vec::new(),
                            )
                        },
                    ),
                )
                .route("/api/sync/event", post(ok_event))
                .with_state(Arc::clone(&seen_parts));

        let (host, handle) = spawn_server(router).await;
        let harness = Harness::new().await;
        harness.configure_user(1, &host, "mp-key").await;

        harness.runtime.ensure_sync(1).await;

        let status = harness.runtime.sync_states().last_sync_state(1).unwrap();
        assert_eq!(status.state, SyncState::Success);
        assert_eq!(harness.prefs.sync_cursor(1), 42);
        assert_eq!(
            *seen_parts.lock().unwrap(),
            vec![Some("0/2".to_owned()), None]
        );

        harness.shutdown().await;
        handle.abort();
    }

    #[tokio::test]
    async fn v2_multipart_failed_later_part_leaves_cursor_intact() {
        let seen_parts = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
        let router =
            Router::new()
                .route(
                    "/api/sync/v2/capabilities",
                    get(|| async {
                        reply(
                            StatusCode::OK,
                            &[("content-type", "application/json")],
                            br#"{"features":["parts"],"fullSync":{"parts":2}}"#.to_vec(),
                        )
                    }),
                )
                .route(
                    "/api/sync/v2/merge",
                    post(
                        |State(parts): State<Arc<Mutex<Vec<Option<String>>>>>,
                         headers: HeaderMap| async move {
                            let part = header_val(&headers, "x-sync-part");
                            parts.lock().unwrap().push(part.clone());
                            if part.as_deref() == Some("0/2") {
                                reply(
                                    StatusCode::OK,
                                    &[
                                        ("x-sync-cursor", "25"),
                                        ("x-sync-changed", "false"),
                                        ("x-sync-part", "0/2"),
                                    ],
                                    Vec::new(),
                                )
                            } else {
                                reply(StatusCode::BAD_REQUEST, &[], b"part failed".to_vec())
                            }
                        },
                    ),
                )
                .route("/api/sync/event", post(ok_event))
                .with_state(Arc::clone(&seen_parts));

        let (host, handle) = spawn_server(router).await;
        let harness = Harness::new().await;
        harness.configure_user(1, &host, "mp-fail-key").await;
        harness
            .prefs
            .ensure_endpoint(1, &host, "mp-fail-key")
            .unwrap();
        harness
            .prefs
            .commit_v2_success(
                1,
                &V2Commit {
                    cursor: 15,
                    full_requested: true,
                    full_sync_start_ms: Some(1000),
                    sent_deleted_categories: &[],
                    now_ms: 1000,
                    pushed_at_secs: 1,
                    mark_schema: true,
                },
            )
            .unwrap();

        harness.runtime.ensure_sync(1).await;

        let status = harness.runtime.sync_states().last_sync_state(1).unwrap();
        assert_eq!(status.state, SyncState::Error);
        assert_eq!(harness.prefs.sync_cursor(1), 15);
        assert_eq!(
            *seen_parts.lock().unwrap(),
            vec![Some("0/2".to_owned()), Some("1/2".to_owned())]
        );

        harness.shutdown().await;
        handle.abort();
    }

    #[tokio::test]
    async fn account_switch_isolates_cursor_probe_and_pending_deletions() {
        type MergeLog = Vec<(
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        )>;

        #[derive(Default)]
        struct SwitchState {
            probes: AtomicUsize,
            merges: Mutex<MergeLog>,
        }

        let state = Arc::new(SwitchState::default());
        let router = Router::new()
            .route(
                "/api/sync/v2/capabilities",
                get(|State(st): State<Arc<SwitchState>>| async move {
                    st.probes.fetch_add(1, Ordering::SeqCst);
                    reply(
                        StatusCode::OK,
                        &[("content-type", "application/json")],
                        b"{}".to_vec(),
                    )
                }),
            )
            .route(
                "/api/sync/v2/merge",
                post(
                    |State(st): State<Arc<SwitchState>>, headers: HeaderMap| async move {
                        let token = header_val(&headers, "x-api-token");
                        let cursor = header_val(&headers, "x-sync-cursor");
                        let full = header_val(&headers, "x-sync-full");
                        let deleted = header_val(&headers, "x-sync-deleted-categories");
                        let reply_cursor = if token.as_deref() == Some("key-a") {
                            "100"
                        } else {
                            "5"
                        };
                        st.merges
                            .lock()
                            .unwrap()
                            .push((token, cursor, full, deleted));
                        reply(
                            StatusCode::OK,
                            &[("x-sync-cursor", reply_cursor), ("x-sync-changed", "false")],
                            Vec::new(),
                        )
                    },
                ),
            )
            .route("/api/sync/event", post(ok_event))
            .with_state(Arc::clone(&state));

        let (host, handle) = spawn_server(router).await;
        let harness = Harness::new().await;
        harness.configure_user(1, &host, "key-a").await;
        harness.runtime.ensure_sync(1).await;
        assert_eq!(harness.prefs.sync_cursor(1), 100);

        harness.runtime.record_category_deleted(1, 77).await;
        assert_eq!(
            harness.prefs.pending_deleted_categories(1),
            vec!["77".to_owned()]
        );

        harness.configure_user(1, &host, "key-b").await;
        harness.runtime.ensure_sync(1).await;

        let status = harness.runtime.sync_states().last_sync_state(1).unwrap();
        assert_eq!(status.state, SyncState::Success);
        assert_eq!(harness.prefs.sync_cursor(1), 5);
        assert_eq!(
            harness.prefs.pending_deleted_categories(1),
            [] as [String; 0]
        );
        assert_eq!(state.probes.load(Ordering::SeqCst), 2);
        let merges = state.merges.lock().unwrap().clone();
        assert_eq!(merges.len(), 2);
        assert_eq!(
            merges[1],
            (
                Some("key-b".to_owned()),
                Some("0".to_owned()),
                Some("true".to_owned()),
                None,
            )
        );

        harness.shutdown().await;
        handle.abort();
    }
}
