use std::sync::Arc;

use async_graphql::Request;
use async_graphql::futures_util::StreamExt;
use axum::http::StatusCode;
use serde_json::{Value, json};

use super::info_query::{
    CheckForServerUpdatesPayload, ServerUpdateSource, about_server, combine_channel_results,
    parse_release, platform_info,
};
use super::info_webui::WebUiControl;
use super::test_support::{
    FakeWebUi, admin, database, request, run, schema, serve_release, temp_dir, user_with, visitor,
};
use crate::webui::{AboutWebUi, UpdateState, WebUiChannel};

fn with_web_ui(request: Request, fake: &Arc<FakeWebUi>) -> Request {
    let manager: Arc<dyn WebUiControl> = Arc::<FakeWebUi>::clone(fake);
    request.data(manager)
}

fn with_update_source(request: Request, source: ServerUpdateSource) -> Request {
    request.data(Arc::new(source))
}

fn about(timestamp: i64) -> AboutWebUi {
    AboutWebUi {
        channel: WebUiChannel::Stable,
        tag: "r3518".to_owned(),
        update_timestamp: timestamp,
    }
}

fn errors(response: &Value) -> Vec<String> {
    response["errors"]
        .as_array()
        .map_or_else(Vec::new, |items| {
            items
                .iter()
                .filter_map(|item| item["message"].as_str().map(str::to_owned))
                .collect()
        })
}

#[tokio::test]
async fn about_server_reports_build_constants_without_auth() {
    let db = database().await;
    let response = run(
        &schema(),
        request(
            &db,
            visitor(),
            "{ aboutServer { name version revision buildType buildTime github discord platformInfo { arch headless os { name } jvm { vmName } } } }",
        ),
    )
    .await;
    let about = &response["data"]["aboutServer"];
    assert_eq!(about["name"], "Koma-Server");
    assert_eq!(about["version"], concat!("v", env!("CARGO_PKG_VERSION")));
    assert_eq!(about["revision"], "r2512");
    assert_eq!(about["buildType"], "Preview");
    assert_eq!(about["buildTime"], "1796388437");
    assert_eq!(
        about["github"],
        "https://github.com/koma-reader/koma-server"
    );
    assert_eq!(
        about["discord"],
        "https://github.com/koma-reader/koma-server/discussions"
    );
    assert_eq!(about["platformInfo"]["headless"], true);
    assert_eq!(about["platformInfo"]["arch"], std::env::consts::ARCH);
    assert!(
        about["platformInfo"]["os"]["name"]
            .as_str()
            .is_some_and(|name| !name.is_empty())
    );
    assert_eq!(about["platformInfo"]["jvm"]["vmName"], "");
    assert_eq!(errors(&response), Vec::<String>::new());
}

#[test]
fn platform_info_reports_the_rust_target() {
    let info = platform_info();
    assert_eq!(info.arch, std::env::consts::ARCH);
    assert!(info.headless);
    assert_eq!(info.os.build, None);
    assert_ne!(info.os.name, "");
}

#[test]
fn parse_release_reads_tag_and_html_url() {
    let body = r#"{"tag_name":"v2.4.2600","html_url":"https://github.com/x/releases/tag/v2.4.2600","extra":1}"#;
    let payload = parse_release("Stable", body).unwrap();
    assert_eq!(payload.channel, "Stable");
    assert_eq!(payload.tag, "v2.4.2600");
    assert_eq!(payload.url, "https://github.com/x/releases/tag/v2.4.2600");
}

#[test]
fn parse_release_reads_first_element_of_release_array() {
    let body = r#"[{"tag_name":"v0.2.0-pre.1","html_url":"https://github.com/x/releases/tag/v0.2.0-pre.1"}]"#;
    let payload = parse_release("Preview", body).unwrap();
    assert_eq!(payload.channel, "Preview");
    assert_eq!(payload.tag, "v0.2.0-pre.1");
    assert_eq!(
        payload.url,
        "https://github.com/x/releases/tag/v0.2.0-pre.1"
    );
    let empty = parse_release("Preview", "[]").unwrap_err();
    assert_eq!(empty.message, "Release is missing tag_name");
}

#[test]
fn parse_release_rejects_missing_fields_and_invalid_json() {
    let missing = parse_release("Preview", r#"{"html_url":"u"}"#).unwrap_err();
    assert_eq!(missing.message, "Release is missing tag_name");
    let no_url = parse_release("Preview", r#"{"tag_name":"t"}"#).unwrap_err();
    assert_eq!(no_url.message, "Release is missing html_url");
    assert!(parse_release("Preview", "not json").is_err());
}

#[test]
fn combine_channel_results_skips_single_channel_failure() {
    let payload = |channel: &str, tag: &str| CheckForServerUpdatesPayload {
        channel: channel.to_owned(),
        tag: tag.to_owned(),
        url: format!("https://example.test/{tag}"),
    };
    let stable = payload("Stable", "v1.0.0");
    let preview = payload("Preview", "v1.1.0-pre.1");

    assert_eq!(
        combine_channel_results(Ok(stable.clone()), Ok(preview.clone())).unwrap(),
        vec![stable.clone(), preview.clone()]
    );
    assert_eq!(
        combine_channel_results(Err(async_graphql::Error::new("404")), Ok(preview.clone()))
            .unwrap(),
        vec![preview]
    );
    assert_eq!(
        combine_channel_results(Ok(stable.clone()), Err(async_graphql::Error::new("500"))).unwrap(),
        vec![stable]
    );
    let both_failed = combine_channel_results(
        Err(async_graphql::Error::new("stable down")),
        Err(async_graphql::Error::new("preview down")),
    )
    .unwrap_err();
    assert_eq!(both_failed.message, "stable down");
}

#[tokio::test]
async fn check_for_server_updates_returns_surviving_channel_when_other_fails() {
    let missing = serve_release(StatusCode::NOT_FOUND, r#"{"message":"Not Found"}"#).await;
    let preview = serve_release(
        StatusCode::OK,
        r#"[{"tag_name":"v0.2.0-pre.1","html_url":"https://example.test/preview"}]"#,
    )
    .await;
    let db = database().await;
    let source = ServerUpdateSource::new(reqwest::Client::new(), &missing, &preview);
    let response = run(
        &schema(),
        with_update_source(
            request(
                &db,
                admin(),
                "{ checkForServerUpdates { channel tag url } }",
            ),
            source,
        ),
    )
    .await;
    assert!(errors(&response).is_empty(), "{response}");
    assert_eq!(
        response["data"]["checkForServerUpdates"],
        json!([
            {"channel": "Preview", "tag": "v0.2.0-pre.1", "url": "https://example.test/preview"}
        ])
    );

    let stable = serve_release(
        StatusCode::OK,
        r#"{"tag_name":"v1.0.0","html_url":"https://example.test/stable"}"#,
    )
    .await;
    let broken = serve_release(StatusCode::INTERNAL_SERVER_ERROR, "{}").await;
    let source = ServerUpdateSource::new(reqwest::Client::new(), &stable, &broken);
    let response = run(
        &schema(),
        with_update_source(
            request(
                &db,
                admin(),
                "{ checkForServerUpdates { channel tag url } }",
            ),
            source,
        ),
    )
    .await;
    assert!(errors(&response).is_empty(), "{response}");
    assert_eq!(
        response["data"]["checkForServerUpdates"],
        json!([
            {"channel": "Stable", "tag": "v1.0.0", "url": "https://example.test/stable"}
        ])
    );
}

#[tokio::test]
async fn check_for_server_updates_returns_stable_and_preview_releases() {
    let stable = serve_release(
        StatusCode::OK,
        r#"{"tag_name":"v2.4.2600","html_url":"https://example.test/stable"}"#,
    )
    .await;
    let preview = serve_release(
        StatusCode::OK,
        r#"[{"tag_name":"v2.4.2601","html_url":"https://example.test/preview"}]"#,
    )
    .await;
    let source = ServerUpdateSource::new(reqwest::Client::new(), &stable, &preview);
    let db = database().await;
    let req = with_update_source(
        request(
            &db,
            admin(),
            "{ checkForServerUpdates { channel tag url } }",
        ),
        source,
    );
    let response = run(&schema(), req).await;
    assert!(errors(&response).is_empty(), "{response}");
    assert_eq!(
        response["data"]["checkForServerUpdates"],
        json!([
            {"channel": "Stable", "tag": "v2.4.2600", "url": "https://example.test/stable"},
            {"channel": "Preview", "tag": "v2.4.2601", "url": "https://example.test/preview"}
        ])
    );
}

#[tokio::test]
async fn check_for_server_updates_fails_on_http_error_and_bad_body() {
    let db = database().await;
    let failing = serve_release(StatusCode::INTERNAL_SERVER_ERROR, "{}").await;
    let source = ServerUpdateSource::new(reqwest::Client::new(), &failing, &failing);
    let response = run(
        &schema(),
        with_update_source(
            request(&db, admin(), "{ checkForServerUpdates { tag } }"),
            source,
        ),
    )
    .await;
    assert_eq!(errors(&response).len(), 1);
    let broken = serve_release(StatusCode::OK, "<html>").await;
    let source = ServerUpdateSource::new(reqwest::Client::new(), &broken, &broken);
    let response = run(
        &schema(),
        with_update_source(
            request(&db, admin(), "{ checkForServerUpdates { tag } }"),
            source,
        ),
    )
    .await;
    assert_eq!(errors(&response).len(), 1);
    assert!(response["data"].is_null());
}

#[tokio::test]
async fn check_for_server_updates_requires_auth_and_a_source() {
    let db = database().await;
    let response = run(
        &schema(),
        request(&db, visitor(), "{ checkForServerUpdates { tag } }"),
    )
    .await;
    assert_eq!(
        errors(&response),
        vec![crate::graphql::auth::UNAUTHORIZED_MESSAGE.to_owned()]
    );
    let response = run(
        &schema(),
        request(&db, admin(), "{ checkForServerUpdates { tag } }"),
    )
    .await;
    assert_eq!(
        errors(&response),
        vec!["Missing server update source".to_owned()]
    );
}

#[tokio::test]
async fn about_web_ui_returns_the_current_webui_info() {
    let db = database().await;
    let fake = FakeWebUi::new(UpdateState::Idle, Some(about(1_700_000_000)), None);
    let response = run(
        &schema(),
        with_web_ui(
            request(
                &db,
                admin(),
                "{ aboutWebUI { channel tag updateTimestamp } }",
            ),
            &fake,
        ),
    )
    .await;
    assert_eq!(
        response["data"]["aboutWebUI"],
        json!({"channel": "STABLE", "tag": "r3518", "updateTimestamp": "1700000000"})
    );
}

#[tokio::test]
async fn about_web_ui_surfaces_failure_and_requires_auth() {
    let db = database().await;
    let fake = FakeWebUi::new(UpdateState::Idle, None, None);
    let response = run(
        &schema(),
        with_web_ui(request(&db, admin(), "{ aboutWebUI { tag } }"), &fake),
    )
    .await;
    assert_eq!(
        errors(&response),
        vec!["Failed to get current version".to_owned()]
    );
    let response = run(
        &schema(),
        with_web_ui(request(&db, visitor(), "{ aboutWebUI { tag } }"), &fake),
    )
    .await;
    assert_eq!(
        errors(&response),
        vec![crate::graphql::auth::UNAUTHORIZED_MESSAGE.to_owned()]
    );
}

#[tokio::test]
async fn check_for_web_ui_update_reports_channel_tag_and_availability() {
    let db = database().await;
    let fake = FakeWebUi::new(
        UpdateState::Idle,
        Some(about(1)),
        Some(("r3600".to_owned(), true)),
    );
    let response = run(
        &schema(),
        with_web_ui(
            request(
                &db,
                admin(),
                "{ checkForWebUIUpdate { channel tag updateAvailable } }",
            ),
            &fake,
        ),
    )
    .await;
    assert_eq!(
        response["data"]["checkForWebUIUpdate"],
        json!({"channel": "STABLE", "tag": "r3600", "updateAvailable": true})
    );
}

#[tokio::test]
async fn check_for_web_ui_update_raises_check_errors() {
    let db = database().await;
    let fake = FakeWebUi::new(UpdateState::Idle, Some(about(1)), None);
    let response = run(
        &schema(),
        with_web_ui(
            request(&db, admin(), "{ checkForWebUIUpdate { tag } }"),
            &fake,
        ),
    )
    .await;
    assert_eq!(
        errors(&response),
        vec!["No compatible webUI version found".to_owned()]
    );
}

#[tokio::test]
async fn get_web_ui_update_status_returns_the_current_status() {
    let db = database().await;
    let fake = FakeWebUi::new(UpdateState::Finished, Some(about(1)), None);
    let response = run(
        &schema(),
        with_web_ui(
            request(
                &db,
                admin(),
                "{ getWebUIUpdateStatus { info { channel tag } state progress } }",
            ),
            &fake,
        ),
    )
    .await;
    assert_eq!(
        response["data"]["getWebUIUpdateStatus"],
        json!({"info": {"channel": "STABLE", "tag": "r3518"}, "state": "FINISHED", "progress": 0})
    );
    let response = run(
        &schema(),
        with_web_ui(
            request(&db, visitor(), "{ getWebUIUpdateStatus { state } }"),
            &fake,
        ),
    )
    .await;
    assert_eq!(
        errors(&response),
        vec![crate::graphql::auth::UNAUTHORIZED_MESSAGE.to_owned()]
    );
}

#[tokio::test]
async fn update_web_ui_starts_a_download_when_an_update_is_available() {
    let db = database().await;
    let fake = FakeWebUi::new(
        UpdateState::Idle,
        Some(about(1)),
        Some(("r3600".to_owned(), true)),
    );
    let response = run(
        &schema(),
        with_web_ui(
            request(
                &db,
                admin(),
                "mutation { updateWebUI(input: { clientMutationId: \"m1\" }) { clientMutationId updateStatus { info { tag } state } } }",
            ),
            &fake,
        ),
    )
    .await;
    assert_eq!(
        response["data"]["updateWebUI"],
        json!({"clientMutationId": "m1", "updateStatus": {"info": {"tag": "r3600"}, "state": "DOWNLOADING"}})
    );
    assert_eq!(fake.downloads.lock().unwrap().as_slice(), ["r3600"]);
}

#[tokio::test]
async fn update_web_ui_reports_idle_or_error_without_downloading() {
    let db = database().await;
    let current = FakeWebUi::new(
        UpdateState::Idle,
        Some(about(1)),
        Some(("r3518".to_owned(), false)),
    );
    let response = run(
        &schema(),
        with_web_ui(
            request(&db, admin(), "mutation { updateWebUI(input: {}) { clientMutationId updateStatus { info { tag } state } } }"),
            &current,
        ),
    )
    .await;
    assert_eq!(
        response["data"]["updateWebUI"],
        json!({"clientMutationId": null, "updateStatus": {"info": {"tag": "r3518"}, "state": "IDLE"}})
    );
    assert!(current.downloads.lock().unwrap().is_empty());
    let failed = FakeWebUi::new(
        UpdateState::Idle,
        Some(about(1)),
        Some((String::new(), false)),
    );
    let response = run(
        &schema(),
        with_web_ui(
            request(
                &db,
                admin(),
                "mutation { updateWebUI(input: {}) { updateStatus { state } } }",
            ),
            &failed,
        ),
    )
    .await;
    assert_eq!(
        response["data"]["updateWebUI"]["updateStatus"]["state"],
        "ERROR"
    );
}

#[tokio::test]
async fn update_web_ui_returns_the_running_download_and_propagates_check_errors() {
    let db = database().await;
    let downloading = FakeWebUi::new(UpdateState::Downloading, Some(about(1)), None);
    let response = run(
        &schema(),
        with_web_ui(
            request(
                &db,
                admin(),
                "mutation { updateWebUI(input: {}) { updateStatus { state } } }",
            ),
            &downloading,
        ),
    )
    .await;
    assert_eq!(
        response["data"]["updateWebUI"]["updateStatus"]["state"],
        "DOWNLOADING"
    );
    assert!(downloading.downloads.lock().unwrap().is_empty());
    let broken = FakeWebUi::new(UpdateState::Idle, Some(about(1)), None);
    let response = run(
        &schema(),
        with_web_ui(
            request(
                &db,
                admin(),
                "mutation { updateWebUI(input: {}) { updateStatus { state } } }",
            ),
            &broken,
        ),
    )
    .await;
    assert_eq!(errors(&response), Vec::<String>::new());
    assert_eq!(
        response["data"]["updateWebUI"]["updateStatus"]["state"],
        "ERROR"
    );
}

#[tokio::test]
async fn reset_web_ui_update_status_returns_idle() {
    let db = database().await;
    let fake = FakeWebUi::new(UpdateState::Finished, Some(about(1)), None);
    let response = run(
        &schema(),
        with_web_ui(
            request(
                &db,
                admin(),
                "mutation { resetWebUIUpdateStatus { info { tag } state progress } }",
            ),
            &fake,
        ),
    )
    .await;
    assert_eq!(
        response["data"]["resetWebUIUpdateStatus"],
        json!({"info": {"tag": ""}, "state": "IDLE", "progress": 0})
    );
}

#[tokio::test]
async fn reset_web_ui_update_status_is_refused_while_downloading() {
    let db = database().await;
    let fake = FakeWebUi::new(UpdateState::Downloading, Some(about(1)), None);
    let response = run(
        &schema(),
        with_web_ui(
            request(
                &db,
                admin(),
                "mutation { resetWebUIUpdateStatus { state } }",
            ),
            &fake,
        ),
    )
    .await;
    assert_eq!(
        errors(&response),
        vec!["Status reset is not allowed during status \"DOWNLOADING\"".to_owned()]
    );
    assert_eq!(fake.status().state, UpdateState::Downloading);
}

#[tokio::test]
async fn web_ui_update_status_change_streams_the_current_status_first() {
    let db = database().await;
    let fake = FakeWebUi::new(UpdateState::Finished, Some(about(1)), None);
    let req = with_web_ui(
        request(
            &db,
            admin(),
            "subscription { webUIUpdateStatusChange { info { tag } state } }",
        ),
        &fake,
    );
    let mut stream = schema().execute_stream(req);
    let first = serde_json::to_value(stream.next().await.unwrap()).unwrap();
    assert_eq!(
        first["data"]["webUIUpdateStatusChange"],
        json!({"info": {"tag": "r3518"}, "state": "FINISHED"})
    );
}

#[tokio::test]
async fn web_ui_update_status_change_requires_auth() {
    let db = database().await;
    let fake = FakeWebUi::new(UpdateState::Finished, Some(about(1)), None);
    let req = with_web_ui(
        request(
            &db,
            visitor(),
            "subscription { webUIUpdateStatusChange { state } }",
        ),
        &fake,
    );
    let mut stream = schema().execute_stream(req);
    let first = serde_json::to_value(stream.next().await.unwrap()).unwrap();
    assert_eq!(
        errors(&first),
        vec![crate::graphql::auth::UNAUTHORIZED_MESSAGE.to_owned()]
    );
}

#[tokio::test]
async fn info_roots_without_a_web_ui_manager_report_it() {
    let db = database().await;
    let response = run(
        &schema(),
        request(&db, admin(), "{ getWebUIUpdateStatus { state } }"),
    )
    .await;
    assert_eq!(errors(&response), vec!["Missing WebUI manager".to_owned()]);
}

#[tokio::test]
async fn schema_exposes_every_user_slice_root_with_webui_names() {
    let db = database().await;
    let query = "{ __schema { queryType { fields { name } } mutationType { fields { name } } subscriptionType { fields { name } } } }";
    let response = run(&schema(), request(&db, visitor(), query)).await;
    let names = |kind: &str| -> Vec<String> {
        let mut out: Vec<String> = response["data"]["__schema"][kind]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|field| field["name"].as_str().unwrap().to_owned())
            .collect();
        out.sort();
        out
    };
    let sorted = |items: &[&str]| -> Vec<String> {
        let mut out: Vec<String> = items.iter().map(|s| (*s).to_owned()).collect();
        out.sort();
        out
    };
    assert_eq!(
        names("queryType"),
        sorted(&[
            "user",
            "userCodes",
            "users",
            "userSettings",
            "settings",
            "aboutServer",
            "checkForServerUpdates",
            "aboutWebUI",
            "checkForWebUIUpdate",
            "getWebUIUpdateStatus",
        ])
    );
    assert_eq!(
        names("mutationType"),
        sorted(&[
            "login",
            "refreshToken",
            "register",
            "createRecoveryCode",
            "createRegistrationCode",
            "revokeUserCode",
            "redeemRecoveryCode",
            "redeemRegistrationCode",
            "updateUser",
            "setPassword",
            "setUserSettings",
            "resetUserSettings",
            "setSettings",
            "resetSettings",
            "updateWebUI",
            "resetWebUIUpdateStatus",
            "clearCookiesAndCache",
        ])
    );
    assert_eq!(
        names("subscriptionType"),
        sorted(&["webUIUpdateStatusChange"])
    );
}

#[tokio::test]
async fn clear_cookies_and_cache_removes_the_cache_dir() {
    let dir = temp_dir("webview-clear");
    let cache = dir.join("cache");
    std::fs::create_dir_all(cache.join("nested")).unwrap();
    std::fs::write(cache.join("nested/file.bin"), b"x").unwrap();
    let db = database().await;
    let cache_dir: Arc<super::webview_mutation::CacheDir> =
        Arc::new(super::webview_mutation::CacheDir(cache.clone()));
    let req = request(
        &db,
        admin(),
        "mutation { clearCookiesAndCache(input: { clientMutationId: \"w1\" }) { clientMutationId } }",
    )
    .data(cache_dir);
    let response = run(&schema(), req).await;
    assert_eq!(
        response["data"]["clearCookiesAndCache"],
        json!({"clientMutationId": "w1"})
    );
    assert!(!cache.exists());
}

#[tokio::test]
async fn clear_cookies_and_cache_needs_manage_cache_and_auth() {
    let db = database().await;
    let response = run(
        &schema(),
        request(
            &db,
            visitor(),
            "mutation { clearCookiesAndCache { clientMutationId } }",
        ),
    )
    .await;
    assert_eq!(
        errors(&response),
        vec![crate::graphql::auth::UNAUTHORIZED_MESSAGE.to_owned()]
    );
    let response = run(
        &schema(),
        request(
            &db,
            user_with(2, vec![]),
            "mutation { clearCookiesAndCache { clientMutationId } }",
        ),
    )
    .await;
    assert_eq!(errors(&response), vec!["Forbidden".to_owned()]);
    let response = run(
        &schema(),
        request(
            &db,
            admin(),
            "mutation { clearCookiesAndCache { clientMutationId } }",
        ),
    )
    .await;
    assert_eq!(
        response["data"]["clearCookiesAndCache"],
        json!({"clientMutationId": null})
    );
}

#[test]
fn about_server_and_github_source_expose_the_release_endpoints() {
    let payload = about_server();
    assert_eq!(payload.revision, "r2512");
    assert_eq!(payload.build_time.value(), 1_796_388_437);
    let source = ServerUpdateSource::github(reqwest::Client::new());
    let debug = format!("{source:?}");
    assert!(debug.contains("https://api.github.com/repos/koma-reader/koma-server/releases/latest"));
    assert!(
        debug.contains("https://api.github.com/repos/koma-reader/koma-server/releases?per_page=1")
    );
}
