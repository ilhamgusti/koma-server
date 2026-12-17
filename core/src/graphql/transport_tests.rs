use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::db::Database;
use async_graphql::futures_util::stream::{self, Stream};
use async_graphql::futures_util::{SinkExt, StreamExt};
use async_graphql::{Context, Object, Schema, Subscription};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;

use super::context::gql_context;
use super::directives::RequireAuth;
use super::http::{TemporaryFileStorage, graphql_router, graphql_router_for_schema};
use super::schema::build_schema;
use super::upload::Upload;
use super::ws::{
    PROTOCOL_GRAPHQL_TRANSPORT_WS, PROTOCOL_GRAPHQL_WS, WsProtocol, negotiate_protocol,
};
use crate::config::ServerConfig;
use crate::db;
use crate::user::jwt::generate_jwt;

#[derive(Default)]
struct TestQuery;

#[Object]
impl TestQuery {
    async fn ping(&self) -> &str {
        "pong"
    }

    async fn echo(&self, msg: String) -> String {
        msg
    }

    #[graphql(guard = "RequireAuth")]
    async fn me_id(&self, ctx: &Context<'_>) -> async_graphql::Result<i32> {
        tokio::task::yield_now().await;
        gql_context(ctx)?.user.require_user()
    }
}

#[derive(Default)]
struct TestMutation;

#[Object]
impl TestMutation {
    async fn upload_test(&self, ctx: &Context<'_>, file: Upload) -> async_graphql::Result<String> {
        tokio::task::yield_now().await;
        let gql_ctx = gql_context(ctx)?;
        let stored_path = gql_ctx.uploads.get("0")?;
        assert!(stored_path.is_some());
        let upload_val = file.value(ctx)?;
        let content = String::from_utf8_lossy(&upload_val.content);
        Ok(format!("{}:{content}", upload_val.filename))
    }
}

#[derive(Default)]
struct TestSubscription;

#[Subscription]
impl TestSubscription {
    async fn ticks(&self, count: i32) -> impl Stream<Item = i32> {
        stream::iter(1..=count)
    }

    async fn endless(&self) -> impl Stream<Item = i32> {
        stream::pending()
    }
}

async fn test_db() -> Arc<Database> {
    Arc::new(db::open(":memory:").await.unwrap())
}

fn default_config() -> Arc<ServerConfig> {
    let dir = std::env::temp_dir().join(format!("suwa-cfg-{}", uuid::Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&dir);
    Arc::new(ServerConfig::open(&dir, HashMap::new()).unwrap())
}

fn ui_login_config() -> Arc<ServerConfig> {
    let dir = std::env::temp_dir().join(format!("suwa-cfg-{}", uuid::Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&dir);
    let mut props = HashMap::new();
    props.insert(
        "suwayomi.tachidesk.config.server.authMode".to_owned(),
        "UI_LOGIN".to_owned(),
    );
    Arc::new(ServerConfig::open(&dir, props).unwrap())
}

async fn spawn_router(router: axum::Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    addr
}

async fn spawn_test_server(
    config: Arc<ServerConfig>,
) -> (SocketAddr, Arc<Database>, TemporaryFileStorage) {
    let db = test_db().await;
    let storage = TemporaryFileStorage::new().unwrap();
    let schema = Schema::build(TestQuery, TestMutation, TestSubscription).finish();
    let router = graphql_router_for_schema(
        schema,
        Arc::clone(&db),
        config,
        "test-secret-key".to_owned(),
        storage.clone(),
        None,
        None,
    );
    let addr = spawn_router(router).await;
    (addr, db, storage)
}

#[tokio::test]
async fn placeholder_app_schema_router_handles_json_post() {
    let db = test_db().await;
    let router = graphql_router(build_schema(), db, default_config(), "secret".to_owned());
    let addr = spawn_router(router).await;
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{addr}/api/graphql"))
        .json(&json!({ "query": "{ __typename }" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["data"]["__typename"], "Query");
}

#[tokio::test]
async fn http_post_json_and_batch_and_invalid_mime() {
    let (addr, _, _) = spawn_test_server(default_config()).await;
    let client = reqwest::Client::new();
    let url = format!("http://{addr}/api/graphql");

    let resp = client
        .post(&url)
        .json(&json!({ "query": "{ ping }" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["data"]["ping"], "pong");

    let batch_resp = client
        .post(&url)
        .json(&json!([
            { "query": "{ ping }" },
            { "query": "query($m: String!) { echo(msg: $m) }", "variables": { "m": "hi" } }
        ]))
        .send()
        .await
        .unwrap();
    assert_eq!(batch_resp.status(), 200);
    let batch_body: Value = batch_resp.json().await.unwrap();
    assert_eq!(batch_body[0]["data"]["ping"], "pong");
    assert_eq!(batch_body[1]["data"]["echo"], "hi");

    let bad_mime = client
        .post(&url)
        .header("content-type", "text/plain")
        .body("hello")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_mime.status(), 400);
    assert_eq!(bad_mime.text().await.unwrap(), "Invalid mime type");
}

#[tokio::test]
async fn http_get_query_and_playground() {
    let (addr, _, _) = spawn_test_server(default_config()).await;
    let client = reqwest::Client::new();

    let playground = client
        .get(format!("http://{addr}/api/graphql"))
        .send()
        .await
        .unwrap();
    assert_eq!(playground.status(), 200);
    assert!(
        playground
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/html")
    );

    let query_resp = client
        .get(format!("http://{addr}/api/graphql?query=%7B%20ping%20%7D"))
        .send()
        .await
        .unwrap();
    assert_eq!(query_resp.status(), 200);
    let body: Value = query_resp.json().await.unwrap();
    assert_eq!(body["data"]["ping"], "pong");
}

#[tokio::test]
async fn http_multipart_upload_reaches_upload_store_and_cleans_up() {
    let (addr, _, storage) = spawn_test_server(default_config()).await;
    let client = reqwest::Client::new();

    let boundary = "----SuwaTestBoundary";
    let body = format!(
        "--{boundary}\r\n\
         Content-Disposition: form-data; name=\"operations\"\r\n\r\n\
         {{\"query\":\"mutation($file: Upload!) {{ uploadTest(file: $file) }}\",\"variables\":{{\"file\":null}}}}\r\n\
         --{boundary}\r\n\
         Content-Disposition: form-data; name=\"map\"\r\n\r\n\
         {{\"0\":[\"variables.file\"]}}\r\n\
         --{boundary}\r\n\
         Content-Disposition: form-data; name=\"0\"; filename=\"hello.txt\"\r\n\
         Content-Type: text/plain\r\n\r\n\
         hello-multipart\r\n\
         --{boundary}--\r\n"
    );

    let resp = client
        .post(format!("http://{addr}/api/graphql"))
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let json: Value = resp.json().await.unwrap();
    assert_eq!(json["data"]["uploadTest"], "hello.txt:hello-multipart");

    let leftover = std::fs::read_dir(storage.folder()).unwrap().count();
    assert_eq!(leftover, 0);
}

#[tokio::test]
async fn http_temporary_file_storage_serves_and_404s() {
    let (addr, _, storage) = spawn_test_server(default_config()).await;
    let token = storage
        .save_file_with_ttl("backup.tachibk", b"backup-bytes", Duration::from_secs(60))
        .unwrap();
    assert!(token.ends_with(".tachibk"));

    let client = reqwest::Client::new();
    let resp = client
        .get(format!("http://{addr}/api/graphql/files/backup/{token}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.bytes().await.unwrap().as_ref(), b"backup-bytes");

    let missing = client
        .get(format!(
            "http://{addr}/api/graphql/files/backup/nonexistent"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 500);
}

#[tokio::test]
async fn http_auth_jwt_header_and_cookie() {
    let config = ui_login_config();
    let (addr, db, _) = spawn_test_server(Arc::clone(&config)).await;
    let conn = db::connect(&db).await.unwrap();
    conn.execute(
        "INSERT INTO useraccount (id, username, password, session_version) VALUES (42, 'alice', 'hash', 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO userroles (user_id, role) VALUES (42, 'ADMIN')",
        (),
    )
    .await
    .unwrap();
    let tokens = generate_jwt(&conn, &config, "test-secret-key", 42)
        .await
        .unwrap();

    let client = reqwest::Client::new();
    let url = format!("http://{addr}/api/graphql");

    let unauth: Value = client
        .post(&url)
        .json(&json!({ "query": "{ meId }" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        unauth["errors"][0]["message"],
        crate::graphql::auth::UNAUTHORIZED_MESSAGE
    );

    let with_header: Value = client
        .post(&url)
        .header("Authorization", format!("Bearer {}", tokens.access_token))
        .json(&json!({ "query": "{ meId }" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(with_header["data"]["meId"], 42);

    let with_cookie: Value = client
        .post(&url)
        .header(
            "Cookie",
            format!("suwayomi-server-token={}", tokens.access_token),
        )
        .json(&json!({ "query": "{ meId }" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(with_cookie["data"]["meId"], 42);
}

#[tokio::test]
async fn ws_graphql_transport_ws_handshake_ping_subscribe_complete() {
    let (addr, _, _) = spawn_test_server(default_config()).await;
    let mut req = format!("ws://{addr}/api/graphql")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        HeaderValue::from_static(PROTOCOL_GRAPHQL_TRANSPORT_WS),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();

    ws.send(WsMessage::Text(
        json!({ "type": "connection_init" }).to_string().into(),
    ))
    .await
    .unwrap();
    let ack: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(ack["type"], "connection_ack");

    ws.send(WsMessage::Text(
        json!({ "type": "ping" }).to_string().into(),
    ))
    .await
    .unwrap();
    let pong: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(pong["type"], "pong");

    ws.send(WsMessage::Text(
        json!({
            "id": "sub-1",
            "type": "subscribe",
            "payload": { "query": "subscription { ticks(count: 2) }" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let first: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(first["type"], "next");
    assert_eq!(first["id"], "sub-1");
    assert_eq!(first["payload"]["data"]["ticks"], 1);

    let second: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(second["type"], "next");
    assert_eq!(second["payload"]["data"]["ticks"], 2);

    let done: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(done["type"], "complete");
    assert_eq!(done["id"], "sub-1");
}

#[tokio::test]
async fn ws_apollo_graphql_ws_init_ack_start_stop() {
    let (addr, _, _) = spawn_test_server(default_config()).await;
    let mut req = format!("ws://{addr}/api/graphql")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        HeaderValue::from_static(PROTOCOL_GRAPHQL_WS),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();

    ws.send(WsMessage::Text(
        json!({ "type": "connection_init" }).to_string().into(),
    ))
    .await
    .unwrap();

    let ack: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(ack["type"], "connection_ack");

    let ka: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(ka["type"], "ka");

    ws.send(WsMessage::Text(
        json!({
            "id": "op-1",
            "type": "start",
            "payload": { "query": "subscription { endless }" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    ws.send(WsMessage::Text(
        json!({ "id": "op-1", "type": "stop" }).to_string().into(),
    ))
    .await
    .unwrap();

    ws.send(WsMessage::Text(
        json!({ "type": "connection_terminate" }).to_string().into(),
    ))
    .await
    .unwrap();
}

#[test]
fn ws_protocol_negotiation() {
    let mut headers = axum::http::HeaderMap::new();
    assert_eq!(negotiate_protocol(&headers), WsProtocol::GraphqlTransportWs);

    headers.insert(
        axum::http::header::SEC_WEBSOCKET_PROTOCOL,
        axum::http::HeaderValue::from_static("graphql-ws"),
    );
    assert_eq!(negotiate_protocol(&headers), WsProtocol::GraphqlWs);
    assert_eq!(WsProtocol::GraphqlWs.as_str(), "graphql-ws");
    assert_eq!(
        WsProtocol::GraphqlTransportWs.as_str(),
        "graphql-transport-ws"
    );
}

#[test]
fn promote_upload_query_only_touches_queries_with_upload_variables() {
    use super::http::promote_upload_query;
    let promote = |q: &str| promote_upload_query(async_graphql::Request::new(q)).query;
    assert_eq!(
        promote(
            "query V($b: Upload!) { validateBackup(input: { backup: $b }) { missingSources { id } } }"
        ),
        "mutation V($b: Upload!) { validateBackup(input: { backup: $b }) { missingSources { id } } }"
    );
    assert_eq!(
        promote("\n  query ($b: [Upload!]) { x }"),
        "\n  mutation ($b: [Upload!]) { x }"
    );
    assert_eq!(
        promote("query Q($id: Int!) { manga(id: $id) { id } }"),
        "query Q($id: Int!) { manga(id: $id) { id } }"
    );
    assert_eq!(
        promote("mutation M($b: Upload!) { x }"),
        "mutation M($b: Upload!) { x }"
    );
    assert_eq!(promote("not graphql {"), "not graphql {");
}

#[tokio::test]
async fn ws_reusing_operation_id_after_complete_succeeds() {
    let (addr, _, _) = spawn_test_server(default_config()).await;
    let mut req = format!("ws://{addr}/api/graphql")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        HeaderValue::from_static(PROTOCOL_GRAPHQL_TRANSPORT_WS),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();

    ws.send(WsMessage::Text(
        json!({ "type": "connection_init" }).to_string().into(),
    ))
    .await
    .unwrap();
    let ack: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(ack["type"], "connection_ack");

    for _ in 0..2 {
        ws.send(WsMessage::Text(
            json!({
                "id": "1",
                "type": "subscribe",
                "payload": { "query": "subscription { ticks(count: 1) }" }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

        let next_msg = ws.next().await.unwrap().unwrap();
        let next_val: Value = serde_json::from_str(next_msg.to_text().unwrap()).unwrap();
        assert_eq!(next_val["type"], "next");
        assert_eq!(next_val["id"], "1");
        assert_eq!(next_val["payload"]["data"]["ticks"], 1);

        let complete_msg = ws.next().await.unwrap().unwrap();
        let complete_val: Value = serde_json::from_str(complete_msg.to_text().unwrap()).unwrap();
        assert_eq!(complete_val["type"], "complete");
        assert_eq!(complete_val["id"], "1");
    }
}

struct DropCounter {
    count: Arc<std::sync::atomic::AtomicUsize>,
    dropped: Arc<tokio::sync::Notify>,
}

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.dropped.notify_waiters();
    }
}

struct TrackedSubscription {
    drops: Arc<std::sync::atomic::AtomicUsize>,
    dropped: Arc<tokio::sync::Notify>,
}

#[Subscription]
impl TrackedSubscription {
    async fn watch(&self) -> impl Stream<Item = i32> {
        let guard = DropCounter {
            count: Arc::clone(&self.drops),
            dropped: Arc::clone(&self.dropped),
        };
        stream::unfold((Some(guard), false), |(state, yielded)| async move {
            state.as_ref()?;
            if !yielded {
                return Some((1, (state, true)));
            }
            std::future::pending::<()>().await;
            None
        })
    }
}

#[tokio::test]
async fn ws_session_drop_cancels_active_subscriptions() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::{Mutex as TokioMutex, Notify};

    let drops = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(Notify::new());
    let schema = Schema::build(
        TestQuery,
        TestMutation,
        TrackedSubscription {
            drops: Arc::clone(&drops),
            dropped: Arc::clone(&dropped),
        },
    )
    .finish();
    let db = test_db().await;
    let storage = TemporaryFileStorage::new().unwrap();
    let state = super::http::GraphQLState {
        schema,
        db,
        config: default_config(),
        jwt_secret: "secret".to_owned(),
        file_storage: storage,
        sources: None,
        trackers: None,
        shutdown: tokio_util::sync::CancellationToken::new(),
    };
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
    let cancel_rx = Arc::new(TokioMutex::new(Some(cancel_rx)));
    let router = axum::Router::new().route(
        "/api/graphql",
        axum::routing::get(
            move |ws: axum::extract::WebSocketUpgrade, headers: axum::http::HeaderMap| {
                let state = state.clone();
                let cancel_rx = Arc::clone(&cancel_rx);
                async move {
                    let protocol = negotiate_protocol(&headers);
                    ws.protocols([PROTOCOL_GRAPHQL_TRANSPORT_WS, PROTOCOL_GRAPHQL_WS])
                        .on_upgrade(move |socket| async move {
                            let task = tokio::spawn(super::ws::run_ws_session(
                                socket, headers, state, protocol,
                            ));
                            let rx = cancel_rx.lock().await.take();
                            if let Some(rx) = rx {
                                let _ = rx.await;
                            }
                            task.abort();
                        })
                }
            },
        ),
    );
    let addr = spawn_router(router).await;
    let mut req = format!("ws://{addr}/api/graphql")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        HeaderValue::from_static(PROTOCOL_GRAPHQL_TRANSPORT_WS),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();

    ws.send(WsMessage::Text(
        json!({ "type": "connection_init" }).to_string().into(),
    ))
    .await
    .unwrap();
    let _ = ws.next().await.unwrap().unwrap();

    ws.send(WsMessage::Text(
        json!({
            "id": "watch-1",
            "type": "subscribe",
            "payload": { "query": "subscription { watch }" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let first: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(first["payload"]["data"]["watch"], 1);
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    let _ = cancel_tx.send(());
    tokio::time::timeout(Duration::from_secs(2), dropped.notified())
        .await
        .expect("subscription stream should drop when session is cancelled");
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn http_oversized_json_body_returns_413() {
    use tower::ServiceExt;

    let db = test_db().await;
    let storage = TemporaryFileStorage::new().unwrap();
    let schema = Schema::build(TestQuery, TestMutation, TestSubscription).finish();
    let router = graphql_router_for_schema(
        schema,
        db,
        default_config(),
        "test-secret-key".to_owned(),
        storage,
        None,
        None,
    );
    let huge = vec![b' '; 17 * 1024 * 1024];
    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/api/graphql")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(huge))
        .unwrap();
    let resp = router.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), axum::http::StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn ws_closes_with_1001_on_shutdown() {
    let db = test_db().await;
    let storage = TemporaryFileStorage::new().unwrap();
    let schema = Schema::build(TestQuery, TestMutation, TestSubscription).finish();
    let token = tokio_util::sync::CancellationToken::new();
    let router = super::http::graphql_router_for_state(super::http::GraphQLState {
        schema,
        db,
        config: default_config(),
        jwt_secret: "test-secret-key".to_owned(),
        file_storage: storage,
        sources: None,
        trackers: None,
        shutdown: token.clone(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown_token = token.clone();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(shutdown_token.cancelled_owned())
            .await;
    });

    let mut req = format!("ws://{addr}/api/graphql")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        HeaderValue::from_static(PROTOCOL_GRAPHQL_TRANSPORT_WS),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    ws.send(WsMessage::Text(
        json!({ "type": "connection_init" }).to_string().into(),
    ))
    .await
    .unwrap();
    let _ = ws.next().await.unwrap().unwrap();

    token.cancel();
    let frame = tokio::time::timeout(Duration::from_millis(500), ws.next())
        .await
        .expect("ws should close promptly on shutdown")
        .expect("ws stream should yield close frame")
        .expect("ws close frame should be valid");
    match frame {
        WsMessage::Close(Some(close)) => {
            assert_eq!(u16::from(close.code), 1001);
        }
        other => panic!("expected Close(1001), got {other:?}"),
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .expect("server should finish graceful shutdown");
}
