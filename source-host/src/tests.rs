use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, Lines};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use super::client::{HostIo, SpawnFn};
use super::*;

const EXPECTED: &str = include_str!("../tests/fixtures/source/gen/expected.txt");

fn expected() -> HashMap<&'static str, &'static str> {
    EXPECTED
        .lines()
        .filter_map(|line| line.split_once('='))
        .collect()
}

fn memo() -> serde_json::Map<String, Value> {
    serde_json::Map::from_iter([("k".to_owned(), json!("v"))])
}

#[test]
fn manga_defaults_match_original() {
    let expected = expected();
    let manga = SManga::default();
    assert_eq!(manga.status.to_string(), *expected["manga.default.status"]);
    assert_eq!(
        serde_json::to_value(manga.update_strategy).unwrap(),
        json!(expected["manga.default.update_strategy"])
    );
    assert_eq!(
        manga.initialized.to_string(),
        *expected["manga.default.initialized"]
    );
    assert_eq!(json!(manga.memo), json!({}));
}

#[test]
fn chapter_defaults_match_original() {
    let expected = expected();
    let chapter = SChapter::default();
    assert_eq!(
        serde_json::to_string(&chapter.chapter_number).unwrap(),
        expected["chapter.default.chapter_number"]
    );
    assert_eq!(
        chapter.date_upload.to_string(),
        *expected["chapter.default.date_upload"]
    );
    let assigned = SChapter {
        chapter_number: 10.1,
        ..SChapter::default()
    };
    assert_eq!(
        serde_json::to_string(&assigned.chapter_number).unwrap(),
        expected["chapter.chapter_number"]
    );
    let assigned = SChapter {
        chapter_number: -1.0,
        ..SChapter::default()
    };
    assert_eq!(
        serde_json::to_string(&assigned.chapter_number).unwrap(),
        expected["chapter.negative_number"]
    );
    let assigned = SChapter {
        date_upload: i64::MAX,
        ..SChapter::default()
    };
    assert_eq!(
        assigned.date_upload.to_string(),
        *expected["chapter.date_upload.max"]
    );
}

#[test]
fn page_defaults_match_original() {
    let expected = expected();
    let page = Page::default();
    assert_eq!(page.url, "");
    assert_eq!(json!(page.image_url), json!(null));
    assert_eq!((-3_i32).to_string(), *expected["page.index"]);
    assert_eq!(i32::MAX.to_string(), *expected["page.max.index"]);
}

#[test]
fn mangas_page_matches_original() {
    let expected = expected();
    let page = MangasPage {
        mangas: vec![SManga::default()],
        has_next_page: true,
    };
    assert_eq!(page.mangas.len().to_string(), *expected["mangasPage.size"]);
    assert_eq!(
        page.has_next_page.to_string(),
        *expected["mangasPage.hasNextPage"]
    );
    let empty = MangasPage::default();
    assert_eq!(
        empty.mangas.len().to_string(),
        *expected["mangasPage.empty.size"]
    );
    assert_eq!(
        empty.has_next_page.to_string(),
        *expected["mangasPage.empty.hasNextPage"]
    );
}

#[tokio::test]
async fn stub_source_matches_original() {
    let expected = expected();
    let stub = StubSource::new(9_223_372_036_854_775_806);
    assert_eq!(stub.info().name, *expected["stub.name"]);
    assert_eq!(stub.info().lang, *expected["stub.lang"]);
    assert_eq!(
        stub.info().supports_latest.to_string(),
        *expected["stub.supportsLatest"]
    );
    assert_eq!(stub.info().display_name, *expected["stub.toString"]);
    assert_eq!(stub.info().base_url, None);
    assert_eq!(stub.info().home_url, None);
    assert!(!stub.info().is_configurable);
    assert_eq!(stub.filters().await.unwrap(), Vec::<Filter>::new());
    match stub.popular(1).await.unwrap_err() {
        SourceError::Other(message) => assert_eq!(message, *expected["stub.error"]),
        other => panic!("unexpected error: {other:?}"),
    }
    match stub.page_list(&SChapter::default()).await.unwrap_err() {
        SourceError::Other(message) => assert_eq!(message, *expected["stub.page.error"]),
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn tri_state_and_update_strategy_match_original() {
    let expected = expected();
    assert_eq!(
        TriState::Ignore as u8,
        expected["tristate.ignore"].parse::<u8>().unwrap()
    );
    assert_eq!(
        TriState::Include as u8,
        expected["tristate.include"].parse::<u8>().unwrap()
    );
    assert_eq!(
        TriState::Exclude as u8,
        expected["tristate.exclude"].parse::<u8>().unwrap()
    );
    assert_eq!(
        serde_json::to_value(UpdateStrategy::AlwaysUpdate).unwrap(),
        json!(expected["update.always"])
    );
    assert_eq!(
        serde_json::to_value(UpdateStrategy::OnlyFetchOnce).unwrap(),
        json!(expected["update.once"])
    );
    let selection = SortSelection {
        index: 3,
        ascending: false,
    };
    assert_eq!(selection.index.to_string(), *expected["sort.index"]);
    assert_eq!(selection.ascending.to_string(), *expected["sort.ascending"]);
}

#[test]
fn manga_serializes_to_protocol_shape() {
    let manga = SManga {
        url: String::new(),
        title: Some("漫画 🎌".to_owned()),
        thumbnail_url: Some("https://x/😀.jpg".to_owned()),
        artist: Some(String::new()),
        author: None,
        description: Some("d".to_owned()),
        genre: Some(String::new()),
        status: -7,
        update_strategy: UpdateStrategy::OnlyFetchOnce,
        initialized: true,
        memo: memo(),
    };
    assert_eq!(
        serde_json::to_value(&manga).unwrap(),
        json!({
            "url": "",
            "title": "漫画 🎌",
            "thumbnail_url": "https://x/😀.jpg",
            "artist": "",
            "author": null,
            "description": "d",
            "genre": "",
            "status": -7,
            "update_strategy": "ONLY_FETCH_ONCE",
            "initialized": true,
            "memo": {"k": "v"},
        })
    );
    let parsed: SManga = serde_json::from_value(serde_json::to_value(&manga).unwrap()).unwrap();
    assert_eq!(parsed, manga);
}

#[test]
fn chapter_serializes_to_protocol_shape() {
    let chapter = SChapter {
        url: String::new(),
        name: "😀".to_owned(),
        chapter_number: 10.1,
        scanlator: None,
        date_upload: i64::MIN,
        memo: memo(),
    };
    let value = serde_json::to_value(&chapter).unwrap();
    assert_eq!(
        value,
        json!({
            "url": "",
            "name": "😀",
            "chapter_number": json!(10.1_f32),
            "scanlator": null,
            "date_upload": i64::MIN,
            "memo": {"k": "v"},
        })
    );
    assert!(
        serde_json::to_string(&chapter)
            .unwrap()
            .contains("\"chapter_number\":10.1")
    );
    let parsed: SChapter = serde_json::from_value(value).unwrap();
    assert_eq!(parsed, chapter);
}

#[test]
fn page_and_mangas_page_use_camel_case() {
    let page = Page {
        index: -3,
        url: String::new(),
        image_url: Some("https://x/😀.jpg".to_owned()),
    };
    assert_eq!(
        serde_json::to_value(&page).unwrap(),
        json!({"index": -3, "url": "", "imageUrl": "https://x/😀.jpg"})
    );
    let page = MangasPage {
        mangas: vec![SManga::default()],
        has_next_page: false,
    };
    let value = serde_json::to_value(&page).unwrap();
    assert_eq!(value["hasNextPage"], json!(false));
    assert!(value["mangas"].is_array());
}

#[test]
fn filters_serialize_to_protocol_shape() {
    let filters = vec![
        (
            Filter::Header {
                name: "H".to_owned(),
            },
            json!({"type": "Header", "name": "H"}),
        ),
        (
            Filter::Separator {
                name: String::new(),
            },
            json!({"type": "Separator", "name": ""}),
        ),
        (
            Filter::Select {
                name: "S".to_owned(),
                values: vec!["a".to_owned(), String::new()],
                default: -2,
            },
            json!({"type": "Select", "name": "S", "values": ["a", ""], "default": -2}),
        ),
        (
            Filter::Text {
                name: "T".to_owned(),
                default: String::new(),
            },
            json!({"type": "Text", "name": "T", "default": ""}),
        ),
        (
            Filter::CheckBox {
                name: "C".to_owned(),
                default: true,
            },
            json!({"type": "CheckBox", "name": "C", "default": true}),
        ),
        (
            Filter::TriState {
                name: "Ts".to_owned(),
                default: TriState::Exclude,
            },
            json!({"type": "TriState", "name": "Ts", "default": "EXCLUDE"}),
        ),
        (
            Filter::Sort {
                name: "So".to_owned(),
                values: vec!["x".to_owned()],
                default: None,
            },
            json!({"type": "Sort", "name": "So", "values": ["x"], "default": null}),
        ),
        (
            Filter::Sort {
                name: "So".to_owned(),
                values: vec!["x".to_owned()],
                default: Some(SortSelection {
                    index: 4,
                    ascending: false,
                }),
            },
            json!({"type": "Sort", "name": "So", "values": ["x"],
                   "default": {"index": 4, "ascending": false}}),
        ),
        (
            Filter::Group {
                name: "G".to_owned(),
                filters: vec![
                    Filter::Header {
                        name: "H".to_owned(),
                    },
                    Filter::CheckBox {
                        name: "C".to_owned(),
                        default: false,
                    },
                ],
            },
            json!({"type": "Group", "name": "G",
                   "filters": [{"type": "Header", "name": "H"},
                               {"type": "CheckBox", "name": "C", "default": false}]}),
        ),
    ];
    for (filter, shape) in filters {
        assert_eq!(serde_json::to_value(&filter).unwrap(), shape);
        let parsed: Filter = serde_json::from_value(shape).unwrap();
        assert_eq!(parsed, filter);
    }
}

#[test]
fn filter_changes_serialize_to_protocol_shape() {
    let minimal = FilterChange::default();
    assert_eq!(
        serde_json::to_value(&minimal).unwrap(),
        json!({"position": 0})
    );
    let change = FilterChange {
        position: 2,
        select_state: Some(1),
        text_state: Some("q".to_owned()),
        check_box_state: Some(false),
        tri_state: Some(TriState::Include),
        sort_state: Some(SortSelection {
            index: 0,
            ascending: true,
        }),
        group_change: Some(Box::new(FilterChange {
            position: 1,
            text_state: Some("inner".to_owned()),
            ..FilterChange::default()
        })),
    };
    let shape = json!({
        "position": 2,
        "selectState": 1,
        "textState": "q",
        "checkBoxState": false,
        "triState": "INCLUDE",
        "sortState": {"index": 0, "ascending": true},
        "groupChange": {"position": 1, "textState": "inner"},
    });
    assert_eq!(serde_json::to_value(&change).unwrap(), shape);
    assert_eq!(
        serde_json::from_value::<FilterChange>(shape).unwrap(),
        change
    );
}

#[test]
fn preferences_serialize_to_protocol_shape() {
    let preferences = vec![
        (
            Preference::SwitchPreference {
                key: Some("k".to_owned()),
                title: None,
                summary: Some("s".to_owned()),
                visible: true,
                enabled: false,
                current_value: Some(true),
                default: true,
            },
            json!({"type": "SwitchPreference", "key": "k", "title": null, "summary": "s",
                   "visible": true, "enabled": false, "currentValue": true, "default": true}),
        ),
        (
            Preference::CheckBoxPreference {
                key: None,
                title: Some("t".to_owned()),
                summary: None,
                visible: true,
                enabled: true,
                current_value: None,
                default: false,
            },
            json!({"type": "CheckBoxPreference", "key": null, "title": "t", "summary": null,
                   "visible": true, "enabled": true, "currentValue": null, "default": false}),
        ),
        (
            Preference::EditTextPreference {
                key: Some("k".to_owned()),
                title: Some("t".to_owned()),
                summary: Some("s".to_owned()),
                visible: false,
                enabled: true,
                current_value: Some("v".to_owned()),
                default: Some(String::new()),
                dialog_title: None,
                dialog_message: Some("m".to_owned()),
                text: Some("t".to_owned()),
            },
            json!({"type": "EditTextPreference", "key": "k", "title": "t", "summary": "s",
                   "visible": false, "enabled": true, "currentValue": "v", "default": "",
                   "dialogTitle": null, "dialogMessage": "m", "text": "t"}),
        ),
        (
            Preference::ListPreference {
                key: Some("k".to_owned()),
                title: Some("t".to_owned()),
                summary: None,
                visible: true,
                enabled: true,
                current_value: Some("1".to_owned()),
                default: Some("0".to_owned()),
                entries: vec!["A".to_owned(), "B".to_owned()],
                entry_values: vec!["0".to_owned(), "1".to_owned()],
            },
            json!({"type": "ListPreference", "key": "k", "title": "t", "summary": null,
                   "visible": true, "enabled": true, "currentValue": "1", "default": "0",
                   "entries": ["A", "B"], "entryValues": ["0", "1"]}),
        ),
        (
            Preference::MultiSelectListPreference {
                key: Some("k".to_owned()),
                title: Some("t".to_owned()),
                summary: Some("s".to_owned()),
                visible: true,
                enabled: false,
                current_value: Some(vec!["a".to_owned(), "b".to_owned()]),
                default: None,
                dialog_title: Some("d".to_owned()),
                dialog_message: None,
                entries: vec!["A".to_owned()],
                entry_values: vec!["a".to_owned()],
            },
            json!({"type": "MultiSelectListPreference", "key": "k", "title": "t", "summary": "s",
                   "visible": true, "enabled": false, "currentValue": ["a", "b"], "default": null,
                   "dialogTitle": "d", "dialogMessage": null,
                   "entries": ["A"], "entryValues": ["a"]}),
        ),
    ];
    for (preference, shape) in preferences {
        assert_eq!(serde_json::to_value(&preference).unwrap(), shape);
        let parsed: Preference = serde_json::from_value(shape).unwrap();
        assert_eq!(parsed, preference);
    }
}

#[test]
fn source_info_and_results_serialize_to_protocol_shape() {
    let info = SourceInfo {
        id: i64::MAX,
        name: "n".to_owned(),
        lang: "all".to_owned(),
        supports_latest: true,
        is_configurable: false,
        display_name: "n (ALL)".to_owned(),
        base_url: None,
        home_url: Some("https://h/😀".to_owned()),
    };
    let shape = json!({
        "id": i64::MAX,
        "name": "n",
        "lang": "all",
        "supportsLatest": true,
        "isConfigurable": false,
        "displayName": "n (ALL)",
        "baseUrl": null,
        "homeUrl": "https://h/😀",
    });
    assert_eq!(serde_json::to_value(&info).unwrap(), shape);
    assert_eq!(serde_json::from_value::<SourceInfo>(shape).unwrap(), info);

    let update = MangaUpdate {
        manga: SManga::default(),
        chapters: vec![SChapter::default()],
    };
    let value = serde_json::to_value(&update).unwrap();
    assert!(value["manga"].is_object());
    assert_eq!(value["chapters"].as_array().unwrap().len(), 1);

    let fetched = Fetched {
        content_type: "image/jpeg".to_owned(),
        body: vec![1],
    };
    assert_eq!(
        serde_json::to_value(&fetched).unwrap(),
        json!({"contentType": "image/jpeg", "body": [1]})
    );

    let urls = Urls {
        manga_url: None,
        chapter_urls: vec![Some("/a".to_owned()), None],
    };
    assert_eq!(
        serde_json::to_value(&urls).unwrap(),
        json!({"mangaUrl": null, "chapterUrls": ["/a", null]})
    );

    assert_eq!(
        serde_json::to_value(PrefValue::Bool(true)).unwrap(),
        json!(true)
    );
    assert_eq!(
        serde_json::to_value(PrefValue::Text("x".to_owned())).unwrap(),
        json!("x")
    );
    assert_eq!(
        serde_json::to_value(PrefValue::Multi(vec!["a".to_owned()])).unwrap(),
        json!(["a"])
    );
}

struct FakeConnection {
    input: DuplexStream,
    output: DuplexStream,
}

struct FakeSession {
    lines: Lines<BufReader<DuplexStream>>,
    output: DuplexStream,
}

impl FakeSession {
    fn new(connection: FakeConnection) -> Self {
        Self {
            lines: BufReader::new(connection.input).lines(),
            output: connection.output,
        }
    }

    async fn request(&mut self) -> Value {
        let line = self.lines.next_line().await.unwrap().unwrap();
        serde_json::from_str(&line).unwrap()
    }

    async fn send(&mut self, value: Value) {
        let mut line = serde_json::to_string(&value).unwrap();
        line.push('\n');
        self.output.write_all(line.as_bytes()).await.unwrap();
        self.output.flush().await.unwrap();
    }

    async fn complete(&mut self, request: &Value, result: Value) {
        self.send(json!({"jsonrpc": "2.0", "id": request["id"], "result": result}))
            .await;
    }
}

fn fake_host() -> (SpawnFn, UnboundedReceiver<FakeConnection>, Arc<AtomicUsize>) {
    let (sender, receiver) = unbounded_channel();
    let spawns = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&spawns);
    let spawn: SpawnFn = Arc::new(move || {
        counter.fetch_add(1, Ordering::SeqCst);
        let (client_stdin, host_stdin) = tokio::io::duplex(65_536);
        let (host_stdout, client_stdout) = tokio::io::duplex(65_536);
        sender
            .send(FakeConnection {
                input: host_stdin,
                output: host_stdout,
            })
            .unwrap();
        Box::pin(async move {
            Ok(HostIo {
                stdin: Box::new(client_stdin),
                stdout: Box::new(client_stdout),
                child: None,
            })
        })
    });
    (spawn, receiver, spawns)
}

fn info() -> SourceInfo {
    SourceInfo {
        id: 42,
        name: "S".to_owned(),
        lang: "en".to_owned(),
        supports_latest: true,
        is_configurable: true,
        display_name: "S (EN)".to_owned(),
        base_url: Some("https://s".to_owned()),
        home_url: Some("https://s".to_owned()),
    }
}

#[tokio::test]
async fn responses_arrive_out_of_order() {
    let (spawn, mut connections, _) = fake_host();
    let client = HostClient::from_spawner(spawn);
    let one = {
        let client = client.clone();
        tokio::spawn(async move { client.call::<_, Value>("one", json!({})).await })
    };
    let two = {
        let client = client.clone();
        tokio::spawn(async move { client.call::<_, Value>("two", json!({})).await })
    };
    let mut session = FakeSession::new(connections.recv().await.unwrap());
    let first = session.request().await;
    let second = session.request().await;
    assert_ne!(first["id"], second["id"]);
    let (one_request, two_request) = if first["method"] == "one" {
        (first, second)
    } else {
        (second, first)
    };
    session
        .send(json!({"jsonrpc": "2.0", "id": two_request["id"], "result": {"which": "two"}}))
        .await;
    session
        .send(json!({"jsonrpc": "2.0", "id": one_request["id"], "result": {"which": "one"}}))
        .await;
    assert_eq!(one.await.unwrap().unwrap()["which"], "one");
    assert_eq!(two.await.unwrap().unwrap()["which"], "two");
}

#[tokio::test]
async fn notifications_reach_subscribers() {
    let (spawn, mut connections, _) = fake_host();
    let client = HostClient::from_spawner(spawn);
    let mut notifications = client.subscribe();
    let call = {
        let client = client.clone();
        tokio::spawn(async move { client.call::<_, Value>("work", json!({})).await })
    };
    let mut session = FakeSession::new(connections.recv().await.unwrap());
    let request = session.request().await;
    session
        .send(json!({"jsonrpc": "2.0", "method": "progress",
                     "params": {"progressToken": 7, "percent": -1}}))
        .await;
    session
        .send(json!({"jsonrpc": "2.0", "method": "log",
                     "params": {"level": "warn", "msg": "hi"}}))
        .await;
    session.complete(&request, json!({"ok": true})).await;
    assert!(call.await.unwrap().unwrap()["ok"].as_bool().unwrap());
    assert_eq!(
        notifications.recv().await.unwrap(),
        Notification::Progress {
            progress_token: 7,
            percent: -1
        }
    );
    assert_eq!(
        notifications.recv().await.unwrap(),
        Notification::Log {
            level: "warn".to_owned(),
            msg: "hi".to_owned()
        }
    );
}

#[tokio::test]
async fn each_error_code_maps_to_source_error() {
    let cases = [
        (
            -32001,
            "boom",
            json!({"httpCode": 404}),
            SourceError::Http { code: 404 },
        ),
        (
            -32002,
            "boom",
            json!({"hostUnreachable": true}),
            SourceError::Io {
                host_unreachable: true,
            },
        ),
        (
            -32002,
            "IO error",
            json!({"hostUnreachable": false}),
            SourceError::Io {
                host_unreachable: false,
            },
        ),
        (
            -32002,
            "",
            json!({}),
            SourceError::Io {
                host_unreachable: false,
            },
        ),
        (
            -32002,
            "Cloudflare bypass currently disabled",
            json!({"hostUnreachable": false}),
            SourceError::Other("Cloudflare bypass currently disabled".to_owned()),
        ),
        (
            -32002,
            "Cloudflare bypass currently disabled",
            json!({}),
            SourceError::Other("Cloudflare bypass currently disabled".to_owned()),
        ),
        (-32003, "boom", json!({}), SourceError::NotFound),
        (-32004, "boom", json!({}), SourceError::Unsupported),
        (
            -32000,
            "boom",
            json!({"class": "java.io.IOException", "message": "boom"}),
            SourceError::Other("boom".to_owned()),
        ),
    ];
    for (code, message, data, expected) in cases {
        let (spawn, mut connections, _) = fake_host();
        let client = HostClient::from_spawner(spawn);
        let call = {
            let client = client.clone();
            tokio::spawn(async move { client.call::<_, Value>("fail", json!({})).await })
        };
        let mut session = FakeSession::new(connections.recv().await.unwrap());
        let request = session.request().await;
        session
            .send(json!({"jsonrpc": "2.0", "id": request["id"],
                         "error": {"code": code, "message": message, "data": data}}))
            .await;
        assert_eq!(call.await.unwrap().unwrap_err(), expected);
    }
}

#[tokio::test]
async fn crash_restarts_host_and_replays_ext_load() {
    let (spawn, mut connections, spawns) = fake_host();
    let client = HostClient::from_spawner(spawn);
    let load = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .load_extension("/ext/x.jar".to_owned(), "pkg.S".to_owned())
                .await
        })
    };
    let mut first = FakeSession::new(connections.recv().await.unwrap());
    let request = first.request().await;
    assert_eq!(request["method"], "ext.load");
    assert_eq!(request["params"]["jarPath"], "/ext/x.jar");
    assert_eq!(request["params"]["className"], "pkg.S");
    first.complete(&request, json!([info()])).await;
    let loaded = load.await.unwrap().unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].id, 42);

    let call = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .call::<_, Value>("source.popular", json!({"sourceId": 42, "page": 1}))
                .await
        })
    };
    let request = first.request().await;
    assert_eq!(request["method"], "source.popular");
    drop(first);

    let mut second = FakeSession::new(connections.recv().await.unwrap());
    let replay = second.request().await;
    assert_eq!(replay["method"], "ext.load");
    assert_eq!(replay["params"]["jarPath"], "/ext/x.jar");
    assert_eq!(replay["params"]["className"], "pkg.S");
    second.complete(&replay, json!([])).await;
    let retried = second.request().await;
    assert_eq!(retried["method"], "source.popular");
    assert_eq!(retried["params"]["sourceId"], 42);
    second
        .complete(&retried, json!({"mangas": [], "hasNextPage": false}))
        .await;
    let result = call.await.unwrap().unwrap();
    assert_eq!(result["hasNextPage"], false);
    assert_eq!(spawns.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn jvm_source_loads_and_calls_host() {
    let (spawn, mut connections, _) = fake_host();
    let client = HostClient::from_spawner(spawn);
    let load = {
        let client = client.clone();
        tokio::spawn(async move {
            JvmSource::load(client, "/ext/a.jar".to_owned(), "pkg.A".to_owned()).await
        })
    };
    let mut session = FakeSession::new(connections.recv().await.unwrap());
    let request = session.request().await;
    assert_eq!(request["method"], "ext.load");
    session.complete(&request, json!([info()])).await;
    let mut sources = load.await.unwrap().unwrap();
    let source = sources.remove(0);
    assert_eq!(source.info(), &info());

    let call = {
        let source = source.clone();
        tokio::spawn(async move { source.popular(2).await })
    };
    let request = session.request().await;
    assert_eq!(request["method"], "source.popular");
    assert_eq!(request["params"]["sourceId"], 42);
    assert_eq!(request["params"]["page"], 2);
    session
        .complete(&request, json!({"mangas": [], "hasNextPage": true}))
        .await;
    assert!(call.await.unwrap().unwrap().has_next_page);

    let chapter = SChapter::default();
    let call = {
        let source = source.clone();
        let chapter = chapter.clone();
        tokio::spawn(async move { source.urls(None, &[chapter]).await })
    };
    let request = session.request().await;
    assert_eq!(request["method"], "source.urls");
    assert!(request["params"].get("manga").is_none());
    assert_eq!(request["params"]["chapters"].as_array().unwrap().len(), 1);
    session
        .complete(&request, json!({"mangaUrl": null, "chapterUrls": [null]}))
        .await;
    let (manga_url, chapter_urls) = call.await.unwrap().unwrap();
    assert_eq!(manga_url, None);
    assert_eq!(chapter_urls, vec![None]);
}

#[tokio::test]
async fn fetch_image_forwards_progress() {
    let (spawn, mut connections, _) = fake_host();
    let client = HostClient::from_spawner(spawn);
    let source = JvmSource::new(client, info());
    let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
    let call = {
        let source = source.clone();
        tokio::spawn(async move { source.fetch_image(&Page::default(), Some(sender)).await })
    };
    let mut session = FakeSession::new(connections.recv().await.unwrap());
    let request = session.request().await;
    assert_eq!(request["method"], "source.fetchImage");
    let dest = request["params"]["destPath"].as_str().unwrap().to_owned();
    std::fs::write(&dest, b"png").unwrap();
    let token = request["params"]["progressToken"].as_u64().unwrap();
    session
        .send(json!({"jsonrpc": "2.0", "method": "progress",
                     "params": {"progressToken": token, "percent": 55}}))
        .await;
    session
        .complete(&request, json!({"contentType": "image/png", "bytes": 12}))
        .await;
    assert_eq!(receiver.recv().await, Some(55));
    assert_eq!(
        call.await.unwrap().unwrap(),
        Fetched {
            content_type: "image/png".to_owned(),
            body: b"png".to_vec()
        }
    );
}

#[tokio::test]
async fn registry_keeps_or_null_and_or_stub_semantics() {
    let registry = SourceRegistry::<StubSource>::new();
    assert!(registry.is_empty());
    assert!(registry.or_null(7).is_none());
    let stub = registry.or_stub(7);
    assert_eq!(stub.info().id, 7);
    assert_eq!(stub.info().name, "7");

    let zero = Arc::new(StubSource::new(0));
    registry.register(0, Arc::clone(&zero));
    registry.register(7, Arc::new(StubSource::new(7)));
    assert_eq!(registry.len(), 2);
    assert_eq!(registry.get(0).unwrap().info().name, "0");
    assert_eq!(registry.or_null(0).unwrap().info().id, 0);

    registry.unregister(7);
    assert!(registry.or_null(7).is_none());
    assert_eq!(registry.len(), 1);

    registry.register(9, Arc::new(StubSource::new(9)));
    registry.unregister_all();
    assert_eq!(registry.len(), 1);
    assert!(registry.or_null(0).is_some());
    assert!(registry.or_null(9).is_none());
}

#[tokio::test]
async fn cancelled_image_removes_scratch_file() {
    let (spawn, mut connections, _) = fake_host();
    let client = HostClient::from_spawner(spawn);
    let call = tokio::spawn(async move { client.fetch_thumbnail(42, "image").await });
    let mut session = FakeSession::new(connections.recv().await.unwrap());
    let request = session.request().await;
    let path = std::path::PathBuf::from(request["params"]["destPath"].as_str().unwrap());
    std::fs::write(&path, b"partial").unwrap();
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    let remained = path.exists();
    if remained {
        std::fs::remove_file(&path).unwrap();
    }
    assert!(!remained);
    assert!(std::fs::write(path, b"late reply").is_err());
}

#[tokio::test]
async fn cancelled_rpc_finishes_its_frame_before_next_request() {
    let (spawn, mut connections, _) = fake_host();
    let client = HostClient::from_spawner(spawn);
    let call = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .call::<_, Value>("large", "x".repeat(128 * 1024))
                .await
        })
    };
    let FakeConnection { mut input, output } = connections.recv().await.unwrap();
    let mut prefix = [0];
    tokio::io::AsyncReadExt::read_exact(&mut input, &mut prefix)
        .await
        .unwrap();
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    let next = tokio::spawn(async move { client.call::<_, Value>("next", ()).await });
    let mut lines = BufReader::new(input).lines();
    let tail = lines.next_line().await.unwrap().unwrap();
    let frame: Value = serde_json::from_str(&format!("{}{tail}", char::from(prefix[0]))).unwrap();
    assert_eq!(frame["method"], "large");
    let frame: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(frame["method"], "next");
    let mut session = FakeSession { lines, output };
    session.complete(&frame, json!(true)).await;
    assert_eq!(next.await.unwrap().unwrap(), json!(true));
}

#[tokio::test]
async fn refresh_drains_active_calls_and_replays_before_queued_calls() {
    let (spawn, mut connections, spawns) = fake_host();
    let client = HostClient::from_spawner(spawn);
    client.remember(ExtensionLoad {
        jar_path: "source.jar".into(),
        class_name: "Source".into(),
    });
    client.refresh();
    assert!(!client.is_running().await);
    let call = |method: &'static str| {
        let client = client.clone();
        tokio::spawn(async move { client.call::<_, Value>(method, ()).await })
    };
    let active = call("active");
    let mut first = FakeSession::new(connections.recv().await.unwrap());
    let load = first.request().await;
    first.complete(&load, json!([])).await;
    let old = first.request().await;
    client.refresh();
    let queued = call("queued");
    tokio::task::yield_now().await;
    assert_eq!(spawns.load(Ordering::SeqCst), 1);
    first.complete(&old, json!(1)).await;
    assert_eq!(active.await.unwrap().unwrap(), json!(1));
    let mut second = FakeSession::new(connections.recv().await.unwrap());
    let replay = second.request().await;
    assert_eq!(replay["method"], "ext.load");
    second.complete(&replay, json!([])).await;
    let next = second.request().await;
    assert_eq!(next["method"], "queued");
    second.complete(&next, json!(2)).await;
    assert_eq!(queued.await.unwrap().unwrap(), json!(2));
    assert_eq!(spawns.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn refresh_waits_for_jvm_work_after_caller_cancellation() {
    let (spawn, mut connections, spawns) = fake_host();
    let client = HostClient::from_spawner(spawn);
    let active = {
        let client = client.clone();
        tokio::spawn(async move { client.call::<_, Value>("cancelled", ()).await })
    };
    let mut first = FakeSession::new(connections.recv().await.unwrap());
    let request = first.request().await;
    active.abort();
    assert!(active.await.unwrap_err().is_cancelled());
    client.refresh();
    tokio::task::yield_now().await;
    assert_eq!(spawns.load(Ordering::SeqCst), 1);
    first.complete(&request, json!(null)).await;
    assert!(client.is_running().await);
    assert_eq!(spawns.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn refresh_times_out_without_repeating_the_interrupted_call() {
    let (spawn, mut connections, spawns) = fake_host();
    let client = HostClient::from_spawner(spawn);
    let active = {
        let client = client.clone();
        tokio::spawn(async move { client.call::<_, Value>("stalled", ()).await })
    };
    let mut first = FakeSession::new(connections.recv().await.unwrap());
    first.request().await;
    client.refresh();
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_secs(119)).await;
    assert!(!active.is_finished());
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    assert!(
        matches!(active.await.unwrap(), Err(SourceError::Other(message)) if message.contains("120 seconds"))
    );
    assert!(client.is_running().await);
    assert_eq!(spawns.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn failed_refresh_retries_startup_on_next_call() {
    let (spawn, mut connections, _) = fake_host();
    let attempts = AtomicUsize::new(0);
    let client = HostClient::from_spawner(Arc::new(move || {
        if attempts.fetch_add(1, Ordering::SeqCst) == 1 {
            Box::pin(async { Err(std::io::Error::other("restart failed")) })
        } else {
            spawn()
        }
    }));
    for i in 0..2 {
        let request = {
            let client = client.clone();
            tokio::spawn(async move { client.call::<_, Value>("test", ()).await })
        };
        let mut session = FakeSession::new(connections.recv().await.unwrap());
        let rpc = session.request().await;
        session.complete(&rpc, json!(i)).await;
        assert_eq!(request.await.unwrap().unwrap(), json!(i));
        if i == 0 {
            client.refresh();
            assert!(!client.is_running().await);
        }
    }
}

#[tokio::test]
async fn idle_timeout_drops_connection_and_respawns_with_replay() {
    use std::time::Duration;

    tokio::time::pause();
    let (spawn, mut connections, spawns) = fake_host();
    let client = HostClient::from_spawner(spawn).with_idle_timeout(Duration::from_secs(60));

    let load = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .load_extension("/ext/idle.jar".to_owned(), "pkg.Idle".to_owned())
                .await
        })
    };
    let mut first = FakeSession::new(connections.recv().await.unwrap());
    let req = first.request().await;
    assert_eq!(req["method"], "ext.load");
    first.complete(&req, json!([info()])).await;
    assert_eq!(load.await.unwrap().unwrap().len(), 1);
    assert_eq!(spawns.load(Ordering::SeqCst), 1);
    assert!(client.is_running().await);

    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::task::yield_now().await;
    assert!(client.is_running().await);

    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::task::yield_now().await;
    assert!(!client.is_running().await);
    assert!(first.lines.next_line().await.unwrap().is_none());

    let call = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .call::<_, Value>("source.popular", json!({"sourceId": 42, "page": 1}))
                .await
        })
    };
    let mut second = FakeSession::new(connections.recv().await.unwrap());
    let replay = second.request().await;
    assert_eq!(replay["method"], "ext.load");
    assert_eq!(replay["params"]["jarPath"], "/ext/idle.jar");
    assert_eq!(replay["params"]["className"], "pkg.Idle");
    second.complete(&replay, json!([])).await;
    let next = second.request().await;
    assert_eq!(next["method"], "source.popular");
    second
        .complete(&next, json!({"mangas": [], "hasNextPage": false}))
        .await;
    assert_eq!(call.await.unwrap().unwrap()["hasNextPage"], false);
    assert_eq!(spawns.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn remember_registers_extension_without_spawning() {
    let (spawn, mut connections, spawns) = fake_host();
    let client = HostClient::from_spawner(spawn);
    client.remember(ExtensionLoad {
        jar_path: "/ext/boot.jar".to_owned(),
        class_name: "pkg.Boot".to_owned(),
    });
    tokio::task::yield_now().await;
    assert_eq!(spawns.load(Ordering::SeqCst), 0);
    assert!(!client.is_running().await);

    let call = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .call::<_, Value>("source.popular", json!({"sourceId": 42, "page": 1}))
                .await
        })
    };
    let mut session = FakeSession::new(connections.recv().await.unwrap());
    let replay = session.request().await;
    assert_eq!(replay["method"], "ext.load");
    assert_eq!(replay["params"]["jarPath"], "/ext/boot.jar");
    assert_eq!(replay["params"]["className"], "pkg.Boot");
    session.complete(&replay, json!([])).await;
    let next = session.request().await;
    assert_eq!(next["method"], "source.popular");
    session
        .complete(&next, json!({"mangas": [], "hasNextPage": true}))
        .await;
    assert_eq!(call.await.unwrap().unwrap()["hasNextPage"], true);
    assert_eq!(spawns.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn remember_waits_for_replay_before_sending_call() {
    use std::time::Duration;

    tokio::time::pause();
    let (spawn, mut connections, spawns) = fake_host();
    let client = HostClient::from_spawner(spawn);
    client.remember(ExtensionLoad {
        jar_path: "/ext/a.jar".to_owned(),
        class_name: "pkg.A".to_owned(),
    });
    client.remember(ExtensionLoad {
        jar_path: "/ext/b.jar".to_owned(),
        class_name: "pkg.B".to_owned(),
    });

    let call = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .call::<_, Value>("source.popular", json!({"sourceId": 42, "page": 1}))
                .await
        })
    };
    let mut session = FakeSession::new(connections.recv().await.unwrap());
    let first_replay = session.request().await;
    assert_eq!(first_replay["method"], "ext.load");
    assert_eq!(first_replay["params"]["jarPath"], "/ext/a.jar");
    let second_replay = session.request().await;
    assert_eq!(second_replay["method"], "ext.load");
    assert_eq!(second_replay["params"]["jarPath"], "/ext/b.jar");

    assert!(
        tokio::time::timeout(Duration::from_millis(50), session.lines.next_line())
            .await
            .is_err()
    );

    session
        .send(json!({"jsonrpc": "2.0", "id": first_replay["id"],
                     "error": {"code": -32000, "message": "boom", "data": {}}}))
        .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), session.lines.next_line())
            .await
            .is_err()
    );

    session.complete(&second_replay, json!([])).await;
    let next = session.request().await;
    assert_eq!(next["method"], "source.popular");
    session
        .complete(&next, json!({"mangas": [], "hasNextPage": true}))
        .await;
    assert_eq!(call.await.unwrap().unwrap()["hasNextPage"], true);
    assert_eq!(spawns.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn idle_timeout_respawn_waits_for_replay_before_sending_call() {
    use std::time::Duration;

    tokio::time::pause();
    let (spawn, mut connections, spawns) = fake_host();
    let client = HostClient::from_spawner(spawn).with_idle_timeout(Duration::from_secs(60));

    let load = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .load_extension("/ext/idle.jar".to_owned(), "pkg.Idle".to_owned())
                .await
        })
    };
    let mut first = FakeSession::new(connections.recv().await.unwrap());
    let req = first.request().await;
    assert_eq!(req["method"], "ext.load");
    first.complete(&req, json!([info()])).await;
    assert_eq!(load.await.unwrap().unwrap().len(), 1);

    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::task::yield_now().await;
    assert!(!client.is_running().await);
    assert!(first.lines.next_line().await.unwrap().is_none());

    let call = {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .call::<_, Value>("source.popular", json!({"sourceId": 42, "page": 1}))
                .await
        })
    };
    let mut second = FakeSession::new(connections.recv().await.unwrap());
    let replay = second.request().await;
    assert_eq!(replay["method"], "ext.load");
    assert!(
        tokio::time::timeout(Duration::from_millis(50), second.lines.next_line())
            .await
            .is_err()
    );

    second.complete(&replay, json!([])).await;
    let next = second.request().await;
    assert_eq!(next["method"], "source.popular");
    second
        .complete(&next, json!({"mangas": [], "hasNextPage": false}))
        .await;
    assert_eq!(call.await.unwrap().unwrap()["hasNextPage"], false);
    assert_eq!(spawns.load(Ordering::SeqCst), 2);
}
