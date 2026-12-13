use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::Router;
use axum::body::Body;
use axum::http::header::{
    AUTHORIZATION, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_TYPE, LOCATION,
    WWW_AUTHENTICATE,
};
use axum::http::{HeaderMap, Request, StatusCode};
use axum::response::IntoResponse;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use tower::ServiceExt;

use crate::config::ServerConfig;
use crate::db;
use crate::download::ChapterLayout;
use crate::opds::i18n::Localization;
use crate::pages::thumbnail::Dirs;
use crate::source::SourceRegistry;

use super::tracker::logo;
use super::webview::render;
use super::{RestDeps, RestError, RestPaths, rest_router};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

const ABOUT: &str = include_str!("../../../app-cases/http/c250-about.body");
const WEBVIEW_EN: &str = include_str!("../../../app-cases/http/c181-rest-webview.body");
const WEBVIEW_DE: &str = include_str!("../../../app-cases/http/c182-rest-webview-lang-de.body");
const THUMB_PNG: &[u8] = include_bytes!("../../../app-cases/http/c185-rest-manga-thumbnail-1.body");
const PAGE_PNG: &[u8] = include_bytes!("../../../app-cases/http/c189-rest-manga-page-1-1-0.body");
const TRACK_PNG: &[u8] = include_bytes!("../../../app-cases/http/c202-rest-track-thumbnail-1.body");
const MAL_PNG: &[u8] = include_bytes!("../../assets/tracker/mal.png");
const LOCAL_PKG: &str = "eu.kanade.tachiyomi.source.local";

fn temp_root(name: &str) -> PathBuf {
    let id = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("suwayomi-rest-{name}-{}-{id}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn sql_text(path: &Path) -> String {
    text(path).replace('\'', "''")
}

struct Harness {
    router: Router,
}

async fn harness(root: PathBuf, auth_mode: Option<&str>, seeds: &[String]) -> Harness {
    harness_with(root, auth_mode, &[], seeds).await
}

async fn harness_with(
    root: PathBuf,
    auth_mode: Option<&str>,
    settings: &[(&str, serde_json::Value)],
    seeds: &[String],
) -> Harness {
    let config = ServerConfig::open(&root.join("config"), HashMap::new()).unwrap();
    if let Some(mode) = auth_mode {
        config.set("authMode", &serde_json::json!(mode)).unwrap();
    }
    for (key, value) in settings {
        config.set(key, value).unwrap();
    }
    let database = Arc::new(db::open(":memory:").await.unwrap());
    let conn = db::connect(&database).await.unwrap();
    for statement in seeds {
        conn.execute(statement, ()).await.unwrap();
    }
    let chapters = ChapterLayout {
        downloads: root.join("dl").join("mangas"),
        cache: root.join("cache"),
        sources: Arc::new(SourceRegistry::new()),
    };
    let deps = RestDeps {
        db: database,
        config: Arc::new(config),
        jwt_secret: Arc::from("secret"),
        sources: Arc::new(SourceRegistry::new()),
        http: reqwest::Client::builder().no_proxy().build().unwrap(),
        localization: Arc::new(Localization::initialize().unwrap()),
        paths: Arc::new(RestPaths {
            thumbnails: Dirs {
                downloads: text(&root.join("thumb/downloads")),
                cache: text(&root.join("thumb/cache")),
            },
            extension_icons: text(&root.join("icons")),
            downloads_root: text(&root.join("dl")),
            chapters,
        }),
        tasks: crate::lifecycle::TaskScope::new(),
    };
    Harness {
        router: rest_router(deps),
    }
}

async fn send(router: &Router, method: &str, uri: &str) -> (StatusCode, HeaderMap, Vec<u8>) {
    send_with(router, method, uri, &[]).await
}

async fn send_with(
    router: &Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Vec<u8>) {
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let request = builder.body(Body::empty()).unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let response_headers = response.headers().clone();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, response_headers, body)
}

fn header(headers: &HeaderMap, name: axum::http::HeaderName) -> String {
    headers
        .get(name)
        .map_or_else(String::new, |value| value.to_str().unwrap().to_owned())
}

fn assert_plain(
    status: StatusCode,
    headers: &HeaderMap,
    body: &[u8],
    expected_status: u16,
    expected_body: &str,
) {
    assert_eq!(status.as_u16(), expected_status);
    assert_eq!(header(headers, CONTENT_TYPE), "text/plain");
    assert_eq!(String::from_utf8_lossy(body), expected_body);
}

fn write_file(path: &Path, bytes: &[u8]) -> PathBuf {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
    path.to_path_buf()
}

fn local_manga_seeds(root: &Path) -> Vec<String> {
    let thumb = write_file(&root.join("local/thumb.png"), THUMB_PNG);
    let page = write_file(&root.join("local/page0.png"), PAGE_PNG);
    vec![
        format!("INSERT INTO manga (id, url, title, source, thumbnail_url, initialized) VALUES (1, 'local/a', 'Fixture A', 0, '{}', 1)", sql_text(&thumb)),
        "INSERT INTO chapter (id, url, name, chapter_number, source_order, manga, is_downloaded, page_count) VALUES (1, 'local/a/1', 'Chapter 1', 1, 1, 1, 0, 2)".to_owned(),
        format!("INSERT INTO page (\"index\", url, image_url, chapter) VALUES (0, 'p0', '{}', 1)", sql_text(&page)),
        format!("INSERT INTO page (\"index\", url, image_url, chapter) VALUES (1, 'p1', '{}', 1)", sql_text(&page)),
    ]
}

fn download_seeds() -> Vec<String> {
    vec![
        "INSERT INTO manga (id, url, title, source, initialized) VALUES (1, 'local/a', 'Fixture A', 0, 1)".to_owned(),
        "INSERT INTO manga (id, url, title, source, initialized) VALUES (2, 'local/b', 'Fixture B', 0, 1)".to_owned(),
        "INSERT INTO chapter (id, url, name, chapter_number, source_order, manga, is_downloaded, page_count) VALUES (1, 'local/a/1', 'Chapter 1', 1, 1, 1, 0, 0)".to_owned(),
        "INSERT INTO chapter (id, url, name, chapter_number, source_order, manga, is_downloaded, page_count) VALUES (4, 'local/b/1', 'Chapter 4', 4, 1, 2, 0, 0)".to_owned(),
    ]
}

async fn icon_server() -> std::net::SocketAddr {
    let app = Router::new()
        .route(
            "/ok.png",
            axum::routing::get(|| async { ([(CONTENT_TYPE, "image/png")], THUMB_PNG) }),
        )
        .route(
            "/gone.png",
            axum::routing::get(|| async { StatusCode::NOT_FOUND }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    address
}

#[tokio::test]
async fn about_matches_recorded_case() {
    let h = harness(temp_root("about"), None, &[]).await;
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/settings/about").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header(&headers, CONTENT_TYPE), "application/json");
    let mut expected: serde_json::Value = serde_json::from_str(ABOUT).unwrap();
    expected["name"] = serde_json::json!("Koma-Server");
    expected["version"] = serde_json::json!(concat!("v", env!("CARGO_PKG_VERSION")));
    expected["github"] = serde_json::json!("https://github.com/koma-reader/koma-server");
    expected["discord"] =
        serde_json::json!("https://github.com/koma-reader/koma-server/discussions");
    let actual: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn about_post_is_not_found_c180() {
    let h = harness(temp_root("about-post"), None, &[]).await;
    let (status, headers, body) = send(&h.router, "POST", "/api/v1/settings/about").await;
    assert_plain(status, &headers, &body, 404, "Not Found");
}

#[tokio::test]
async fn about_requires_login_in_ui_login_mode() {
    let h = harness(temp_root("about-login"), Some("UI_LOGIN"), &[]).await;
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/settings/about").await;
    assert_plain(status, &headers, &body, 401, "Unauthorized");
}

#[tokio::test]
async fn opds_basic_fallback_for_thumbnail() {
    let root = temp_root("basic");
    let seeds = local_manga_seeds(&root);
    let settings = [
        ("authUsername", serde_json::json!("reader")),
        ("authPassword", serde_json::json!("secret")),
    ];
    let h = harness_with(root, Some("UI_LOGIN"), &settings, &seeds).await;
    let good = format!("Basic {}", STANDARD.encode("reader:secret"));
    let (status, _, body) = send_with(
        &h.router,
        "GET",
        "/api/v1/manga/1/thumbnail?opds=true",
        &[(AUTHORIZATION.as_str(), good.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, THUMB_PNG);
    let bad = format!("Basic {}", STANDARD.encode("reader:wrong"));
    let (status, headers, _) = send_with(
        &h.router,
        "GET",
        "/api/v1/manga/1/thumbnail?opds=true",
        &[(AUTHORIZATION.as_str(), bad.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(header(&headers, WWW_AUTHENTICATE), "Basic");
    let (status, headers, _) = send(&h.router, "GET", "/api/v1/manga/1/thumbnail").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(header(&headers, WWW_AUTHENTICATE), "");
}

#[tokio::test]
async fn unknown_rest_path_is_not_found() {
    let h = harness(temp_root("unknown"), None, &[]).await;
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/nope").await;
    assert_plain(status, &headers, &body, 404, "Not Found");
}

#[tokio::test]
async fn webview_serves_english_page_c181() {
    let h = harness(temp_root("webview-en"), None, &[]).await;
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/webview").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header(&headers, CONTENT_TYPE), "text/html");
    assert_eq!(String::from_utf8(body).unwrap(), WEBVIEW_EN);
}

#[tokio::test]
async fn webview_serves_german_page_c182() {
    let h = harness(temp_root("webview-de"), None, &[]).await;
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/webview?lang=de").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header(&headers, CONTENT_TYPE), "text/html");
    assert_eq!(String::from_utf8(body).unwrap(), WEBVIEW_DE);
}

#[tokio::test]
async fn webview_simple_login_redirects_visitor() {
    let h = harness(temp_root("webview-simple"), Some("SIMPLE_LOGIN"), &[]).await;
    let (status, headers, _) = send(&h.router, "GET", "/api/v1/webview?lang=de").await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    assert_eq!(
        header(&headers, LOCATION),
        "/login.html?redirect=%2Fapi%2Fv1%2Fwebview%3Flang%3Dde"
    );
}

#[tokio::test]
async fn extension_icon_unknown_package_c184() {
    let h = harness(temp_root("icon-unknown"), None, &[]).await;
    let (status, headers, body) = send(
        &h.router,
        "GET",
        "/api/v1/extension/icon/eu.kanade.tachiyomi.extension.none",
    )
    .await;
    assert_plain(status, &headers, &body, 404, "");
}

#[tokio::test]
async fn extension_icon_served_from_cache() {
    let root = temp_root("icon-cache");
    write_file(&root.join(format!("icons/{LOCAL_PKG}.png")), THUMB_PNG);
    let h = harness(root, None, &[]).await;
    let (status, headers, body) = send(
        &h.router,
        "GET",
        &format!("/api/v1/extension/icon/{LOCAL_PKG}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header(&headers, CONTENT_TYPE), "image/png");
    assert_eq!(
        header(&headers, CACHE_CONTROL),
        "max-age=31536000, immutable"
    );
    assert_eq!(body, THUMB_PNG);
}

#[tokio::test]
async fn extension_icon_fetched_then_failed_upstream() {
    let address = icon_server().await;
    let root = temp_root("icon-fetch");
    let seeds = vec![
        format!(
            "UPDATE extension SET icon_url = 'http://{address}/ok.png' WHERE pkg_name = '{LOCAL_PKG}'"
        ),
        format!(
            "INSERT INTO extension (apk_name, name, pkg_name, version_name, version_code, lang, extension_lib, icon_url) VALUES ('gone', 'Gone', 'eu.gone', '1', 1, 'en', '1', 'http://{address}/gone.png')"
        ),
    ];
    let icons = root.join("icons");
    let h = harness(root, None, &seeds).await;
    let (status, headers, body) = send(
        &h.router,
        "GET",
        &format!("/api/v1/extension/icon/{LOCAL_PKG}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header(&headers, CONTENT_TYPE), "image/png");
    assert_eq!(body, THUMB_PNG);
    assert!(icons.join(format!("{LOCAL_PKG}.png")).exists());
    let (status, _, _) = send(&h.router, "GET", "/api/v1/extension/icon/eu.gone").await;
    assert_eq!(status, StatusCode::FAILED_DEPENDENCY);
}

#[tokio::test]
async fn manga_thumbnail_local_source_c185_and_opds_c186() {
    let root = temp_root("thumb");
    let seeds = local_manga_seeds(&root);
    let h = harness(root, None, &seeds).await;
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/manga/1/thumbnail").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header(&headers, CONTENT_TYPE), "image/png");
    assert_eq!(header(&headers, CACHE_CONTROL), "max-age=86400");
    assert_eq!(body, THUMB_PNG);
    let (status, _, body) = send(&h.router, "GET", "/api/v1/manga/1/thumbnail?opds=true").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, THUMB_PNG);
}

#[tokio::test]
async fn manga_thumbnail_unknown_and_bad_id_c187_c188() {
    let h = harness(temp_root("thumb-missing"), None, &[]).await;
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/manga/999999/thumbnail").await;
    assert_plain(status, &headers, &body, 404, "");
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/manga/abc/thumbnail").await;
    assert_plain(status, &headers, &body, 404, "");
}

#[tokio::test]
async fn chapter_page_serves_image_c189_to_c191() {
    let root = temp_root("page");
    let seeds = local_manga_seeds(&root);
    let h = harness(root, None, &seeds).await;
    for uri in [
        "/api/v1/manga/1/chapter/1/page/0",
        "/api/v1/manga/1/chapter/1/page/1?updateProgress=true",
        "/api/v1/manga/1/chapter/1/page/0?format=png",
    ] {
        let (status, headers, body) = send(&h.router, "GET", uri).await;
        assert_eq!(status, StatusCode::OK, "{uri}");
        assert_eq!(header(&headers, CONTENT_TYPE), "image/png", "{uri}");
        assert_eq!(header(&headers, CACHE_CONTROL), "max-age=86400", "{uri}");
        assert_eq!(body, PAGE_PNG, "{uri}");
    }
}

#[tokio::test]
async fn chapter_page_misses_c192_to_c195() {
    let root = temp_root("page-miss");
    let seeds = local_manga_seeds(&root);
    let h = harness(root, None, &seeds).await;
    for uri in [
        "/api/v1/manga/1/chapter/1/page/9999",
        "/api/v1/manga/1/chapter/999999/page/0",
        "/api/v1/manga/999999/chapter/1/page/0",
        "/api/v1/manga/1/chapter/1/page/x",
    ] {
        let (status, headers, body) = send(&h.router, "GET", uri).await;
        assert_plain(status, &headers, &body, 404, "");
    }
}

#[tokio::test]
async fn chapter_download_errors_c196_to_c198_and_c201() {
    let h = harness(temp_root("dl-errors"), None, &download_seeds()).await;
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/chapter/1/download").await;
    assert_plain(
        status,
        &headers,
        &body,
        400,
        "Invalid folder to create CBZ for chapter ID: 1",
    );
    let (status, headers, body) = send(
        &h.router,
        "GET",
        "/api/v1/chapter/4/download?markAsRead=true",
    )
    .await;
    assert_plain(
        status,
        &headers,
        &body,
        400,
        "Invalid folder to create CBZ for chapter ID: 4",
    );
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/chapter/999999/download").await;
    assert_plain(status, &headers, &body, 400, "ChapterId 999999 not found");
    let (status, headers, body) = send(&h.router, "POST", "/api/v1/chapter/1/download").await;
    assert_plain(status, &headers, &body, 404, "Not Found");
}

#[tokio::test]
async fn chapter_download_head_c199_and_c200() {
    let h = harness(temp_root("dl-head"), None, &download_seeds()).await;
    let (status, headers, _) = send(&h.router, "HEAD", "/api/v1/chapter/1/download").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        header(&headers, CONTENT_TYPE),
        "application/vnd.comicbook+zip"
    );
    assert_eq!(
        header(&headers, CONTENT_DISPOSITION),
        "attachment; filename=\"Fixture A - Chapter 1.cbz\""
    );
    let (status, _, _) = send(&h.router, "HEAD", "/api/v1/chapter/999999/download").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn chapter_download_stream_preserves_cbz_bytes_and_length() {
    let root = tempfile::tempdir().unwrap();
    let archive = root.path().join("dl/mangas/0/Fixture A/Chapter 1.cbz");
    let expected = vec![0xA5; 130_000];
    write_file(&archive, &expected);
    let h = harness(root.path().to_path_buf(), None, &download_seeds()).await;
    let uri = "/api/v1/chapter/1/download";
    let (status, headers, body) = send(&h.router, "GET", uri).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header(&headers, CONTENT_LENGTH), expected.len().to_string());
    assert_eq!(
        header(&headers, CONTENT_TYPE),
        "application/vnd.comicbook+zip"
    );
    assert_eq!(
        header(&headers, CONTENT_DISPOSITION),
        "attachment; filename=\"Fixture A - Chapter 1.cbz\""
    );
    assert_eq!(body, expected);

    let (status, headers, body) = send(&h.router, "HEAD", uri).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header(&headers, CONTENT_LENGTH), expected.len().to_string());
    assert_eq!(body, [] as [u8; 0]);
}

#[tokio::test]
async fn track_thumbnail_c202_and_unknown_c203() {
    let h = harness(temp_root("track"), None, &[]).await;
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/track/1/thumbnail").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header(&headers, CONTENT_TYPE), "image/png");
    assert_eq!(header(&headers, CACHE_CONTROL), "max-age=86400");
    assert_eq!(body, TRACK_PNG);
    assert_eq!(TRACK_PNG, MAL_PNG);
    let (status, headers, body) = send(&h.router, "GET", "/api/v1/track/999999/thumbnail").await;
    assert_plain(status, &headers, &body, 404, "");
}

#[test]
fn tracker_logo_ids() {
    for id in [1, 2, 3, 4, 5, 7, 11] {
        assert!(logo(id).is_some(), "tracker {id}");
    }
    for id in [0, 6, 8, 9, 10, 12] {
        assert!(logo(id).is_none(), "tracker {id}");
    }
}

#[test]
fn render_replaces_keys_and_escapes_values() {
    let out = render("<a>{{one}}</a>{{two}}", |key| Ok(format!("{key}&\"")));
    assert_eq!(out.unwrap(), "<a>one&amp;&quot;</a>two&amp;&quot;");
    assert!(render("{{open", |_| Ok(String::new())).is_err());
}

#[test]
fn rest_error_status_mapping() {
    assert_eq!(
        RestError::NotFound.into_response().status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        RestError::BadRequest(String::new())
            .into_response()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        RestError::Unauthorized { challenge: true }
            .into_response()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        RestError::FailedDependency(String::new())
            .into_response()
            .status(),
        StatusCode::FAILED_DEPENDENCY
    );
    assert_eq!(
        RestError::Internal(String::new()).into_response().status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[tokio::test]
async fn folder_download_head_matches_zip_length() {
    let root = tempfile::tempdir().unwrap();
    write_file(
        &root.path().join("dl/mangas/0/Fixture A/Chapter 1/1.jpg"),
        &[0; 100],
    );
    let h = harness(root.path().to_path_buf(), None, &download_seeds()).await;
    let uri = "/api/v1/chapter/1/download";
    let (status, _, body) = send(&h.router, "GET", uri).await;
    assert_eq!(status, StatusCode::OK);
    let (_, headers, _) = send(&h.router, "HEAD", uri).await;
    assert_eq!(header(&headers, CONTENT_LENGTH), body.len().to_string());
}
