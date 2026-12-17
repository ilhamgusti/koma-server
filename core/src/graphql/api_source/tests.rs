use std::sync::{Arc, Mutex};

use crate::db::Database;
use async_graphql::{EmptySubscription, Request, Schema, UploadValue};

use crate::db;
use crate::graphql::api_source::{SourceMutation, SourceQuery};
use crate::graphql::auth::{UserPermission, UserRole, UserType};
use crate::graphql::context::{GraphQLContext, attach_request_data};
use crate::graphql::loaders::attach_all_loaders;
use crate::source::{
    Fetched, Filter, FilterChange, HostSource, MangaUpdate, MangasPage, Page, PrefValue,
    Preference, ProgressTx, SChapter, SManga, Source, SourceError, SourceInfo, SourceRegistry,
    UpdateStrategy,
};

struct MockSource {
    info: SourceInfo,
    prefs: Mutex<Vec<Preference>>,
}

impl MockSource {
    fn new(id: i64, name: &str, supports_latest: bool) -> Self {
        Self {
            info: SourceInfo {
                id,
                name: name.to_owned(),
                lang: "en".to_owned(),
                display_name: format!("{name} (EN)"),
                supports_latest,
                is_configurable: true,
                base_url: Some("https://example.com".to_owned()),
                home_url: Some("https://example.com".to_owned()),
            },
            prefs: Mutex::new(vec![Preference::SwitchPreference {
                key: Some("k1".to_owned()),
                title: Some("Toggle".to_owned()),
                summary: None,
                visible: true,
                enabled: true,
                current_value: Some(false),
                default: false,
            }]),
        }
    }
}

fn manga(url: &str, title: &str) -> SManga {
    SManga {
        url: url.to_owned(),
        title: Some(title.to_owned()),
        artist: None,
        author: None,
        description: None,
        genre: None,
        status: 1,
        thumbnail_url: None,
        update_strategy: UpdateStrategy::AlwaysUpdate,
        initialized: false,
        memo: serde_json::Map::new(),
    }
}

#[async_trait::async_trait]
impl Source for MockSource {
    fn info(&self) -> &SourceInfo {
        &self.info
    }

    async fn popular(&self, _page: i32) -> Result<MangasPage, SourceError> {
        Ok(MangasPage {
            mangas: vec![manga("/manga/pop-1", "Popular One")],
            has_next_page: true,
        })
    }

    async fn latest(&self, _page: i32) -> Result<MangasPage, SourceError> {
        Ok(MangasPage {
            mangas: vec![manga("/manga/lat-1", "Latest One")],
            has_next_page: false,
        })
    }

    async fn search(
        &self,
        _page: i32,
        query: &str,
        _filters: &[FilterChange],
    ) -> Result<MangasPage, SourceError> {
        Ok(MangasPage {
            mangas: vec![manga("/manga/search-1", &format!("Search: {query}"))],
            has_next_page: false,
        })
    }

    async fn filters(&self) -> Result<Vec<Filter>, SourceError> {
        Ok(vec![
            Filter::Text {
                name: "Genre".to_owned(),
                default: String::new(),
            },
            Filter::Header {
                name: "Section".to_owned(),
            },
            Filter::Sort {
                name: "Sort".to_owned(),
                values: vec!["Name".to_owned(), "Date".to_owned()],
                default: None,
            },
            Filter::Group {
                name: "Group".to_owned(),
                filters: vec![Filter::CheckBox {
                    name: "Adult".to_owned(),
                    default: false,
                }],
            },
        ])
    }

    async fn manga_update(
        &self,
        _manga: SManga,
        _chapters: Vec<SChapter>,
        _details: bool,
        _chapters_requested: bool,
    ) -> Result<MangaUpdate, SourceError> {
        Err(SourceError::Unsupported)
    }

    async fn urls(
        &self,
        _manga: Option<&SManga>,
        chapters: &[SChapter],
    ) -> Result<(Option<String>, Vec<Option<String>>), SourceError> {
        Ok((None, vec![None; chapters.len()]))
    }

    async fn page_list(&self, _chapter: &SChapter) -> Result<Vec<Page>, SourceError> {
        Ok(Vec::new())
    }

    async fn image_url(&self, _page: &Page) -> Result<String, SourceError> {
        Err(SourceError::Unsupported)
    }

    async fn fetch_image(
        &self,
        _page: &Page,
        _progress: Option<ProgressTx>,
    ) -> Result<Fetched, SourceError> {
        Err(SourceError::Unsupported)
    }

    async fn fetch_thumbnail(&self, _url: &str) -> Result<Fetched, SourceError> {
        Err(SourceError::Unsupported)
    }

    async fn preferences(&self) -> Result<Vec<Preference>, SourceError> {
        Ok(self.prefs.lock().unwrap().clone())
    }

    async fn set_preference(
        &self,
        position: usize,
        value: PrefValue,
    ) -> Result<Vec<Preference>, SourceError> {
        let mut guard = self.prefs.lock().unwrap();
        if let (Some(Preference::SwitchPreference { current_value, .. }), PrefValue::Bool(flag)) =
            (guard.get_mut(position), value)
        {
            *current_value = Some(flag);
        }
        Ok(guard.clone())
    }
}

type TestSchema = Schema<SourceQuery, SourceMutation, EmptySubscription>;

fn admin_user() -> UserType {
    UserType::Admin {
        id: 1,
        roles: vec![UserRole::Admin],
    }
}

fn limited_user(permissions: Vec<UserPermission>) -> UserType {
    UserType::User {
        id: 1,
        permissions,
        roles: vec![UserRole::User],
    }
}

async fn setup_db() -> (Arc<Database>, Arc<SourceRegistry>) {
    let database = Arc::new(db::open(":memory:").await.unwrap());
    let conn = db::connect(&database).await.unwrap();

    conn.execute(
        "INSERT INTO extensionstore (id, index_url, name, badge_label, signing_key, contact_website, contact_discord, is_legacy, extension_list_url) \
         VALUES (1, 'https://alpha.test/index.json', 'Alpha Store', 'ALPHA', 'key1', 'https://alpha.test', NULL, 0, NULL), \
                (2, 'https://beta.test/index.json', 'Beta Store', 'BETA', 'key2', 'https://beta.test', NULL, 0, NULL)",
        (),
    )
    .await
    .unwrap();

    conn.execute(
        "INSERT INTO extension (id, store_index_url, apk_name, icon_url, name, pkg_name, version_name, version_code, lang, is_installed, has_update, is_obsolete, class_name, extension_lib, content_warning) \
         VALUES (10, 'https://alpha.test/index.json', 'alpha.apk', '/icon/a', 'Alpha Ext', 'eu.test.alpha', '1.0', 1, 'en', 1, 1, 0, 'eu.test.Alpha', 'tachiyomi', 0), \
                (11, 'https://beta.test/index.json', 'beta.apk', '/icon/b', 'Beta Ext', 'eu.test.beta', '2.0', 2, 'ja', 0, 0, 0, 'eu.test.Beta', 'tachiyomi', 2)",
        (),
    )
    .await
    .unwrap();

    conn.execute(
        "INSERT INTO source (id, name, lang, extension, content_warning) \
         VALUES (100, 'Alpha Source', 'en', 10, 0), \
                (200, 'Beta Source', 'ja', 11, 2)",
        (),
    )
    .await
    .unwrap();

    let registry = Arc::new(SourceRegistry::new());
    registry.register(
        100,
        HostSource::test(Arc::new(MockSource::new(100, "Alpha Source", true))),
    );
    registry.register(
        200,
        HostSource::test(Arc::new(MockSource::new(200, "Beta Source", false))),
    );

    (database, registry)
}

fn build_schema(registry: Arc<SourceRegistry>) -> TestSchema {
    Schema::build(
        SourceQuery::default(),
        SourceMutation::default(),
        EmptySubscription,
    )
    .data(registry)
    .finish()
}

async fn exec(
    schema: &TestSchema,
    db: &Arc<Database>,
    reg: &Arc<SourceRegistry>,
    user: UserType,
    query: &str,
) -> serde_json::Value {
    let gql_ctx = GraphQLContext::new(Arc::clone(db), user.clone());
    let req = attach_request_data(Request::new(query), gql_ctx);
    let req = attach_all_loaders(req, db, &user, Some(Arc::clone(reg)), None);
    let resp = schema.execute(req).await;
    serde_json::to_value(resp).unwrap()
}

#[tokio::test]
async fn source_and_sources_queries() {
    let (db, reg) = setup_db().await;
    let schema = build_schema(Arc::clone(&reg));

    let res = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"{ source(id: "100") { id name lang supportsLatest } }"#,
    )
    .await;
    assert_eq!(res["data"]["source"]["id"], "100");
    assert_eq!(res["data"]["source"]["name"], "Alpha Source");
    assert_eq!(res["data"]["source"]["supportsLatest"], true);

    let err = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"{ source(id: "999") { id } }"#,
    )
    .await;
    assert!(
        err["errors"][0]["message"]
            .as_str()
            .unwrap()
            .contains("Source not found")
    );

    let unauth = exec(
        &schema,
        &db,
        &reg,
        UserType::Visitor,
        r#"{ source(id: "100") { id } }"#,
    )
    .await;
    assert_eq!(
        unauth["errors"][0]["message"],
        crate::graphql::auth::UNAUTHORIZED_MESSAGE
    );

    let list = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"{ sources(condition: { lang: "en" }, first: 1) { totalCount nodes { id name } pageInfo { hasNextPage hasPreviousPage startCursor endCursor } } }"#,
    )
    .await;
    assert_eq!(list["data"]["sources"]["totalCount"], 1);
    assert_eq!(list["data"]["sources"]["nodes"][0]["id"], "100");
    assert_eq!(list["data"]["sources"]["pageInfo"]["hasNextPage"], false);
}

#[tokio::test]
async fn extension_and_extensions_queries() {
    let (db, reg) = setup_db().await;
    let schema = build_schema(Arc::clone(&reg));

    let res = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"{ extension(pkgName: "eu.test.alpha") { pkgName name isInstalled hasUpdate } }"#,
    )
    .await;
    assert_eq!(res["data"]["extension"]["pkgName"], "eu.test.alpha");
    assert_eq!(res["data"]["extension"]["isInstalled"], true);

    let err = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"{ extension(pkgName: "missing") { pkgName } }"#,
    )
    .await;
    assert!(
        err["errors"][0]["message"]
            .as_str()
            .unwrap()
            .contains("Extension not found")
    );

    let list = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"{ extensions(filter: { lang: { equalTo: "ja" } }) { totalCount nodes { pkgName name } } }"#,
    )
    .await;
    assert_eq!(list["data"]["extensions"]["totalCount"], 1);
    assert_eq!(
        list["data"]["extensions"]["nodes"][0]["pkgName"],
        "eu.test.beta"
    );
}

#[tokio::test]
async fn extension_store_and_stores_queries() {
    let (db, reg) = setup_db().await;
    let schema = build_schema(Arc::clone(&reg));

    let res = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"{ extensionStore(indexUrl: "https://alpha.test/index.json") { name badgeLabel } }"#,
    )
    .await;
    assert_eq!(res["data"]["extensionStore"]["name"], "Alpha Store");

    let err = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"{ extensionStore(indexUrl: "https://missing.test") { name } }"#,
    )
    .await;
    assert!(
        err["errors"][0]["message"]
            .as_str()
            .unwrap()
            .contains("ExtensionStore not found")
    );

    let list = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r"{ extensionStores(order: [{ by: NAME, byType: DESC }]) { totalCount nodes { name indexUrl } } }",
    )
    .await;
    assert_eq!(list["data"]["extensionStores"]["totalCount"], 2);
    assert_eq!(
        list["data"]["extensionStores"]["nodes"][0]["name"],
        "Beta Store"
    );
}

#[tokio::test]
async fn source_meta_mutations() {
    let (db, reg) = setup_db().await;
    let schema = build_schema(Arc::clone(&reg));

    let set_res = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { setSourceMeta(input: { clientMutationId: "c1", meta: { sourceId: "100", key: "k1", value: "v1" } }) { clientMutationId meta { key value sourceId } } }"#,
    )
    .await;
    assert_eq!(set_res["data"]["setSourceMeta"]["clientMutationId"], "c1");
    assert_eq!(set_res["data"]["setSourceMeta"]["meta"]["value"], "v1");

    let del_res = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { deleteSourceMeta(input: { clientMutationId: "c2", sourceId: "100", key: "k1" }) { clientMutationId meta { key value } source { id } } }"#,
    )
    .await;
    assert_eq!(del_res["data"]["deleteSourceMeta"]["meta"]["key"], "k1");
    assert_eq!(del_res["data"]["deleteSourceMeta"]["source"]["id"], "100");

    let set_many = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { setSourceMetas(input: { items: [{ sourceIds: ["100"], metas: [{ key: "p_a", value: "1" }, { key: "p_b", value: "2" }] }] }) { metas { key value } sources { id } } }"#,
    )
    .await;
    assert_eq!(
        set_many["data"]["setSourceMetas"]["metas"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let del_err = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { deleteSourceMetas(input: { items: [{ sourceIds: ["100"] }] }) { metas { key } } }"#,
    )
    .await;
    assert_eq!(
        del_err["errors"][0]["message"],
        "Either 'keys' or 'prefixes' must be provided for each item"
    );

    let del_many = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { deleteSourceMetas(input: { items: [{ sourceIds: ["100"], prefixes: ["p_"] }] }) { metas { key } sources { id } } }"#,
    )
    .await;
    assert_eq!(
        del_many["data"]["deleteSourceMetas"]["metas"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn fetch_source_manga_and_update_preference_mutations() {
    let (db, reg) = setup_db().await;
    let schema = build_schema(Arc::clone(&reg));

    let pop = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { fetchSourceManga(input: { clientMutationId: "f1", source: "100", type: POPULAR, page: 1 }) { clientMutationId hasNextPage mangas { title url } } }"#,
    )
    .await;
    assert_eq!(pop["data"]["fetchSourceManga"]["hasNextPage"], true);
    assert_eq!(
        pop["data"]["fetchSourceManga"]["mangas"][0]["title"],
        "Popular One"
    );

    let search = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { fetchSourceManga(input: { source: "100", type: SEARCH, page: 1, query: "naruto", filters: [{ position: 0, textState: "action" }] }) { mangas { title } } }"#,
    )
    .await;
    assert_eq!(
        search["data"]["fetchSourceManga"]["mangas"][0]["title"],
        "Search: naruto"
    );

    let latest_err = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { fetchSourceManga(input: { source: "200", type: LATEST, page: 1 }) { mangas { title } } }"#,
    )
    .await;
    assert_eq!(
        latest_err["errors"][0]["message"],
        "Source does not support latest"
    );

    let pref_ok = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { updateSourcePreference(input: { clientMutationId: "p1", source: "100", change: { position: 0, switchState: true } }) { clientMutationId source { id } preferences { ... on SwitchPreference { key currentValue } } } }"#,
    )
    .await;
    assert_eq!(
        pref_ok["data"]["updateSourcePreference"]["preferences"][0]["currentValue"],
        true
    );

    let pref_wrong = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { updateSourcePreference(input: { source: "100", change: { position: 0, editTextState: "x" } }) { source { id } } }"#,
    )
    .await;
    assert_eq!(
        pref_wrong["errors"][0]["message"],
        "Expected change to SwitchPreferenceCompat"
    );

    let pref_forbidden = exec(
        &schema,
        &db,
        &reg,
        limited_user(vec![]),
        r#"mutation { updateSourcePreference(input: { source: "100", change: { position: 0, switchState: false } }) { source { id } } }"#,
    )
    .await;
    assert_eq!(pref_forbidden["errors"][0]["message"], "Forbidden");
}

#[tokio::test]
async fn extension_and_store_mutations() {
    let (db, reg) = setup_db().await;
    let schema = build_schema(Arc::clone(&reg));

    let upd_install = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { updateExtension(input: { clientMutationId: "u1", id: "eu.test.beta", patch: { install: true } }) { clientMutationId extension { pkgName isInstalled } } }"#,
    )
    .await;
    assert_eq!(
        upd_install["errors"][0]["message"],
        "Extension installation requires the extension host"
    );

    let upd_plain = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { updateExtension(input: { clientMutationId: "u2", id: "eu.test.alpha", patch: {} }) { clientMutationId extension { pkgName isInstalled } } }"#,
    )
    .await;
    assert_eq!(
        upd_plain["data"]["updateExtension"]["clientMutationId"],
        "u2"
    );
    assert_eq!(
        upd_plain["data"]["updateExtension"]["extension"]["pkgName"],
        "eu.test.alpha"
    );

    let upd_noop = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { updateExtensions(input: { ids: ["eu.test.beta"], patch: { update: true, install: false } }) { extensions { pkgName isInstalled } } }"#,
    )
    .await;
    assert_eq!(
        upd_noop["data"]["updateExtensions"]["extensions"][0]["isInstalled"],
        false
    );

    let upd_forbidden = exec(
        &schema,
        &db,
        &reg,
        limited_user(vec![]),
        r#"mutation { updateExtension(input: { id: "eu.test.beta", patch: { install: true } }) { extension { pkgName } } }"#,
    )
    .await;
    assert_eq!(upd_forbidden["errors"][0]["message"], "Forbidden");

    let upd_many = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { updateExtensions(input: { ids: ["eu.test.alpha", "eu.test.beta"], patch: { uninstall: true } }) { extensions { pkgName isInstalled } } }"#,
    )
    .await;
    assert_eq!(
        upd_many["errors"][0]["message"],
        "Extension uninstallation requires the extension host"
    );
}

#[tokio::test]
async fn extension_store_mutations() {
    let (db, reg) = setup_db().await;
    let schema = build_schema(Arc::clone(&reg));

    let rm_store = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { removeExtensionStore(input: { clientMutationId: "r1", indexUrl: "https://beta.test/index.json" }) { clientMutationId extensionStore { name } } }"#,
    )
    .await;
    assert_eq!(
        rm_store["data"]["removeExtensionStore"]["extensionStore"]["name"],
        "Beta Store"
    );

    let rm_missing = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { removeExtensionStore(input: { indexUrl: "https://none.test" }) { extensionStore { name } } }"#,
    )
    .await;
    assert!(rm_missing["data"]["removeExtensionStore"]["extensionStore"].is_null());

    let add_forbidden = exec(
        &schema,
        &db,
        &reg,
        limited_user(vec![]),
        r#"mutation { addExtensionStore(input: { indexUrl: "https://alpha.test/index.json" }) { extensionStore { name } } }"#,
    )
    .await;
    assert_eq!(add_forbidden["errors"][0]["message"], "Forbidden");

    let fetch_ext_unauth = exec(
        &schema,
        &db,
        &reg,
        UserType::Visitor,
        r"mutation { fetchExtensions(input: {}) { extensions { pkgName } } }",
    )
    .await;
    assert_eq!(
        fetch_ext_unauth["errors"][0]["message"],
        crate::graphql::auth::UNAUTHORIZED_MESSAGE
    );

    let mut req = Request::new(
        "mutation($file: Upload!) { installExternalExtension(input: { extensionFile: $file }) { extension { pkgName } } }",
    );
    req = req.variables(async_graphql::Variables::from_json(
        serde_json::json!({ "file": null }),
    ));
    req.set_upload(
        "variables.file",
        UploadValue {
            filename: "test.apk".to_owned(),
            content_type: Some("application/vnd.android.package-archive".to_owned()),
            content: axum::body::Bytes::from_static(b"fake"),
        },
    );
    let gql_ctx = GraphQLContext::new(Arc::clone(&db), admin_user());
    let resp = schema.execute(attach_request_data(req, gql_ctx)).await;
    let val = serde_json::to_value(resp).unwrap();
    assert!(
        val["errors"][0]["message"]
            .as_str()
            .unwrap()
            .contains("extension host")
    );
}

#[tokio::test]
async fn fetch_source_manga_filter_changes() {
    let (db, reg) = setup_db().await;
    let schema = build_schema(Arc::clone(&reg));

    let ok = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { fetchSourceManga(input: { source: "100", type: SEARCH, page: 1, query: "q", filters: [
            { position: 0, textState: "action" },
            { position: 1 },
            { position: 2, sortState: { index: 1, ascending: true } },
            { position: 3, groupChange: { position: 0, checkBoxState: true } }
        ] }) { mangas { title } } }"#,
    )
    .await;
    assert!(ok["errors"].is_null());
    assert_eq!(
        ok["data"]["fetchSourceManga"]["mangas"][0]["title"],
        "Search: q"
    );

    let cases = [
        (
            r"{ position: 0 }",
            "Expected text state change at position 0",
        ),
        (
            r#"{ position: 2, textState: "x" }"#,
            "Expected sort state change at position 2",
        ),
        (r"{ position: 3 }", "Expected group change at position 3"),
        (
            r"{ position: 3, groupChange: { position: 0 } }",
            "Expected checkbox state change at position 0",
        ),
        (
            r#"{ position: 9, textState: "x" }"#,
            "Index 9 out of bounds for length 4",
        ),
        (
            r#"{ position: -1, textState: "x" }"#,
            "Index -1 out of bounds for length 4",
        ),
    ];
    for (change, expected) in cases {
        let query = format!(
            r#"mutation {{ fetchSourceManga(input: {{ source: "100", type: SEARCH, page: 1, filters: [{change}] }}) {{ mangas {{ title }} }} }}"#
        );
        let err = exec(&schema, &db, &reg, admin_user(), &query).await;
        assert_eq!(err["errors"][0]["message"], expected, "change {change}");
    }

    let missing_source = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { fetchSourceManga(input: { source: "999", type: POPULAR, page: 1 }) { mangas { title } } }"#,
    )
    .await;
    assert_eq!(
        missing_source["errors"][0]["message"],
        "Source not found: 999"
    );
}

#[tokio::test]
async fn sources_pagination_and_preference_range() {
    let (db, reg) = setup_db().await;
    let schema = build_schema(Arc::clone(&reg));

    let first = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r"{ sources(first: 1) { totalCount nodes { id } pageInfo { hasNextPage hasPreviousPage startCursor endCursor } } }",
    )
    .await;
    assert_eq!(first["data"]["sources"]["totalCount"], 3);
    assert_eq!(first["data"]["sources"]["nodes"][0]["id"], "0");
    assert_eq!(first["data"]["sources"]["pageInfo"]["hasNextPage"], true);
    assert_eq!(
        first["data"]["sources"]["pageInfo"]["hasPreviousPage"],
        false
    );
    assert_eq!(first["data"]["sources"]["pageInfo"]["startCursor"], "0");
    assert_eq!(first["data"]["sources"]["pageInfo"]["endCursor"], "0");

    let after = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"{ sources(first: 1, after: "100") { nodes { id } pageInfo { hasNextPage hasPreviousPage } } }"#,
    )
    .await;
    assert_eq!(after["data"]["sources"]["nodes"][0]["id"], "200");
    assert_eq!(after["data"]["sources"]["pageInfo"]["hasNextPage"], false);
    assert_eq!(
        after["data"]["sources"]["pageInfo"]["hasPreviousPage"],
        true
    );

    let last = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r"{ sources(last: 1) { nodes { id } } }",
    )
    .await;
    assert_eq!(last["data"]["sources"]["nodes"][0]["id"], "200");

    let out_of_range = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"mutation { updateSourcePreference(input: { source: "100", change: { position: 5, switchState: true } }) { source { id } } }"#,
    )
    .await;
    assert_eq!(
        out_of_range["errors"][0]["message"],
        "Index 5 out of bounds for length 1"
    );
}

#[tokio::test]
async fn extension_name_cursor_matches_original() {
    let (db, reg) = setup_db().await;
    let schema = build_schema(Arc::clone(&reg));

    let res = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r"{ extensions(order: [{ by: NAME }]) { edges { cursor node { pkgName } } } }",
    )
    .await;
    assert_eq!(
        res["data"]["extensions"]["edges"][0]["cursor"],
        "eu.test.alpha\\-Alpha Ext"
    );
    assert_eq!(
        res["data"]["extensions"]["edges"][0]["node"]["pkgName"],
        "eu.test.alpha"
    );

    let after = exec(
        &schema,
        &db,
        &reg,
        admin_user(),
        r#"{ extensions(order: [{ by: NAME }], after: "eu.test.alpha\\-Alpha Ext") { nodes { pkgName } } }"#,
    )
    .await;
    assert_eq!(
        after["data"]["extensions"]["nodes"][0]["pkgName"],
        "eu.test.beta"
    );
}

#[tokio::test]
#[ignore = "requires WASM_PACKAGE pointing at a built extension .wasm"]
async fn installs_and_uninstalls_a_signed_wasm_extension() {
    use crate::extension::install::fixture::{index, serve, store};

    let wasm_path = std::path::PathBuf::from(std::env::var("WASM_PACKAGE").unwrap());
    let wasm = std::fs::read(&wasm_path).unwrap();
    let probe = SourceRegistry::new();
    let loaded = crate::source::load_wasm_files(&probe, vec![wasm_path])
        .await
        .unwrap();
    let pkg = loaded[0].1.pkg.clone();
    let source_count = loaded[0].1.sources.len();
    let digest = crate::extension::install::sha256_hex(&wasm);
    let key = ed25519_dalek::SigningKey::from_bytes(&[3; 32]);
    let base = serve(store(&key, index(&key, 1, &pkg, &digest), &wasm)).await;

    let database = Arc::new(db::open(":memory:").await.unwrap());
    let reg = Arc::new(SourceRegistry::new());
    let dir = std::env::temp_dir().join(format!("wasm-gql-{}", uuid::Uuid::new_v4()));
    reg.set_extensions_dir(dir.clone());
    let schema = build_schema(Arc::clone(&reg));
    let run = |query: String| {
        let (schema, database, reg) = (&schema, &database, &reg);
        async move { exec(schema, database, reg, admin_user(), &query).await }
    };

    let added = run(format!(
        r#"mutation {{ addExtensionStore(input: {{ indexUrl: "{base}/index.json" }}) {{ extensionStore {{ name }} }} }}"#
    ))
    .await;
    assert_eq!(
        added["data"]["addExtensionStore"]["extensionStore"]["name"], "Test",
        "{added}"
    );
    let fetched =
        run("mutation { fetchExtensions(input: {}) { extensions { pkgName } } }".into()).await;
    assert!(
        fetched["data"]["fetchExtensions"]["extensions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|ext| ext["pkgName"] == pkg.as_str()),
        "{fetched}"
    );

    let installed = run(format!(
        r#"mutation {{ updateExtension(input: {{ id: "{pkg}", patch: {{ install: true }} }}) {{ extension {{ isInstalled }} }} }}"#
    ))
    .await;
    assert_eq!(
        installed["data"]["updateExtension"]["extension"]["isInstalled"], true,
        "{installed}"
    );
    assert_eq!(reg.len(), source_count);
    assert!(dir.join(format!("{pkg}.wasm")).exists());

    let removed = run(format!(
        r#"mutation {{ updateExtension(input: {{ id: "{pkg}", patch: {{ uninstall: true }} }}) {{ extension {{ isInstalled }} }} }}"#
    ))
    .await;
    assert_eq!(
        removed["data"]["updateExtension"]["extension"]["isInstalled"], false,
        "{removed}"
    );
    assert!(reg.is_empty());
    assert!(!dir.join(format!("{pkg}.wasm")).exists());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
#[ignore = "requires STORE_URL (a signed index.json) and STORE_PKGS, and live network access"]
async fn installs_store_packages_and_browses_them_live() {
    let index_url = std::env::var("STORE_URL").unwrap();
    let pkgs = std::env::var("STORE_PKGS").unwrap();
    let database = Arc::new(db::open(":memory:").await.unwrap());
    let reg = Arc::new(SourceRegistry::new());
    let dir = std::env::temp_dir().join(format!("store-live-{}", uuid::Uuid::new_v4()));
    reg.set_extensions_dir(dir.clone());
    let schema = build_schema(Arc::clone(&reg));
    let run = |query: String| {
        let (schema, database, reg) = (&schema, &database, &reg);
        async move { exec(schema, database, reg, admin_user(), &query).await }
    };
    let added = run(format!(
        r#"mutation {{ addExtensionStore(input: {{ indexUrl: "{index_url}" }}) {{ extensionStore {{ name }} }} }}"#
    ))
    .await;
    assert!(added["errors"].is_null(), "{added}");
    run("mutation { fetchExtensions(input: {}) { extensions { pkgName } } }".into()).await;
    for pkg in pkgs.split(',') {
        let installed = run(format!(
            r#"mutation {{ updateExtension(input: {{ id: "{pkg}", patch: {{ install: true }} }}) {{ extension {{ isInstalled }} }} }}"#
        ))
        .await;
        assert_eq!(
            installed["data"]["updateExtension"]["extension"]["isInstalled"], true,
            "{pkg}: {installed}"
        );
    }
    assert!(!reg.is_empty());
    let conn = db::connect(&database).await.unwrap();
    let mut rows = conn.query("SELECT id, name FROM source", ()).await.unwrap();
    while let Some(row) = rows.next().await.unwrap() {
        let id: i64 = row.get(0).unwrap();
        let name: String = row.get(1).unwrap();
        if let Some(source) = reg.get(id) {
            let page = source.popular(1).await;
            eprintln!("{name}: {:?}", page.map(|page| page.mangas.len()));
        }
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

async fn serve_signed_store(pkg: &str, include_jar: bool) -> String {
    use std::collections::HashMap;

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use ed25519_dalek::{Signer, SigningKey};

    use crate::extension::install::fixture::serve;

    let mut files = HashMap::from([(
        "/apk/tachiyomi-en.demo-v1.4.2.apk".to_owned(),
        b"fake-apk".to_vec(),
    )]);
    if include_jar {
        files.insert(
            "/jar/tachiyomi-en.demo-v1.4.2.jar".to_owned(),
            b"fake-jar".to_vec(),
        );
    }
    let pkg_base = serve(files).await;
    let key = SigningKey::from_bytes(&[5; 32]);
    let mut resources = serde_json::json!({
        "apkUrl": format!("{pkg_base}/apk/tachiyomi-en.demo-v1.4.2.apk"),
        "iconUrl": format!("{pkg_base}/icon/demo.png")
    });
    if include_jar {
        resources["jarUrl"] =
            serde_json::Value::String(format!("{pkg_base}/jar/tachiyomi-en.demo-v1.4.2.jar"));
    }
    let index_body = serde_json::to_vec(&serde_json::json!({
        "name": "Pinned APK Store",
        "badgeLabel": "PAS",
        "signingKey": STANDARD.encode(key.verifying_key().as_bytes()),
        "contact": {"website": "https://example.org"},
        "sequence": 1,
        "extensionList": {
            "extensions": [{
                "name": "Demo",
                "packageName": pkg,
                "resources": resources,
                "extensionLib": "1.4",
                "versionCode": 2,
                "versionName": "1.4.2",
                "contentWarning": "SAFE",
                "sources": [{
                    "id": 1001,
                    "name": "Demo",
                    "language": "en",
                    "homeUrl": "https://demo.example"
                }]
            }]
        }
    }))
    .unwrap();
    let sig = STANDARD
        .encode(key.sign(&index_body).to_bytes())
        .into_bytes();
    let store_base = serve(HashMap::from([
        ("/index.json".to_owned(), index_body),
        ("/index.json.sig".to_owned(), sig),
    ]))
    .await;
    format!("{store_base}/index.json")
}

#[tokio::test]
async fn pinned_store_apk_only_extension_routes_to_apk_install() {
    use std::collections::HashMap;

    use crate::extension::apk::fixture::{demo_source, fake_host_client};
    use crate::extension::install;
    use crate::source::HostSource;

    let pkg = "eu.kanade.tachiyomi.extension.en.demo";
    let index_url = serve_signed_store(pkg, false).await;

    let dir = std::env::temp_dir().join(format!("pinned-apk-gql-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let inspect = serde_json::json!({
        "pkgName": pkg,
        "versionName": "1.4.2",
        "versionCode": 2,
        "label": "Tachiyomi: Demo",
        "reqFeatures": ["tachiyomi.extension"],
        "metaData": {
            "tachiyomi.extension.class": ".DemoSource"
        }
    });
    let sources = HashMap::from([(
        format!("{pkg}.DemoSource"),
        vec![demo_source(1001, "Demo", "en")],
    )]);
    let (client, _, _) = fake_host_client(dir.clone(), inspect, sources);
    let database = Arc::new(db::open(":memory:").await.unwrap());
    let reg = Arc::new(SourceRegistry::new());
    reg.set_extensions_dir(dir.clone());
    reg.set_host_client(client);
    let schema = build_schema(Arc::clone(&reg));
    let run = |query: String| {
        let (schema, database, reg) = (&schema, &database, &reg);
        async move { exec(schema, database, reg, admin_user(), &query).await }
    };

    let added = run(format!(
        r#"mutation {{ addExtensionStore(input: {{ indexUrl: "{index_url}" }}) {{ extensionStore {{ name }} }} }}"#
    ))
    .await;
    assert_eq!(
        added["data"]["addExtensionStore"]["extensionStore"]["name"], "Pinned APK Store",
        "{added}"
    );
    assert!(install::is_pinned(&dir, &index_url).unwrap());

    let fetched =
        run("mutation { fetchExtensions(input: {}) { extensions { pkgName } } }".into()).await;
    assert!(
        fetched["data"]["fetchExtensions"]["extensions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|ext| ext["pkgName"] == pkg),
        "{fetched}"
    );

    let installed = run(format!(
        r#"mutation {{ updateExtension(input: {{ id: "{pkg}", patch: {{ install: true }} }}) {{ extension {{ isInstalled }} }} }}"#
    ))
    .await;
    assert!(installed["errors"].is_null(), "{installed}");
    assert_eq!(
        installed["data"]["updateExtension"]["extension"]["isInstalled"], true,
        "{installed}"
    );
    assert!(matches!(reg.get(1001).as_deref(), Some(HostSource::Jvm(_))));
    assert!(dir.join("tachiyomi-en.demo-v1.4.2.jar").is_file());
    assert!(!dir.join(format!("{pkg}.wasm")).exists());

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn store_extension_with_jar_url_prefers_jar_over_apk() {
    use std::collections::HashMap;

    use crate::extension::apk::fixture::{demo_source, fake_host_client};
    use crate::source::HostSource;

    let pkg = "eu.kanade.tachiyomi.extension.en.demo";
    let index_url = serve_signed_store(pkg, true).await;

    let dir = std::env::temp_dir().join(format!("pinned-jar-gql-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let inspect = serde_json::json!({
        "pkgName": pkg,
        "versionName": "1.4.2",
        "versionCode": 2,
        "label": "Tachiyomi: Demo",
        "reqFeatures": ["tachiyomi.extension"],
        "metaData": {
            "tachiyomi.extension.class": ".DemoSource"
        },
        "signatureHash": null
    });
    let sources = HashMap::from([(
        format!("{pkg}.DemoSource"),
        vec![demo_source(1001, "Demo", "en")],
    )]);
    let (client, _, log) = fake_host_client(dir.clone(), inspect, sources);
    let database = Arc::new(db::open(":memory:").await.unwrap());
    let reg = Arc::new(SourceRegistry::new());
    reg.set_extensions_dir(dir.clone());
    reg.set_host_client(client);
    let schema = build_schema(Arc::clone(&reg));
    let run = |query: String| {
        let (schema, database, reg) = (&schema, &database, &reg);
        async move { exec(schema, database, reg, admin_user(), &query).await }
    };

    let added = run(format!(
        r#"mutation {{ addExtensionStore(input: {{ indexUrl: "{index_url}" }}) {{ extensionStore {{ name }} }} }}"#
    ))
    .await;
    assert!(added["errors"].is_null(), "{added}");
    run("mutation { fetchExtensions(input: {}) { extensions { pkgName } } }".into()).await;

    let installed = run(format!(
        r#"mutation {{ updateExtension(input: {{ id: "{pkg}", patch: {{ install: true }} }}) {{ extension {{ isInstalled }} }} }}"#
    ))
    .await;
    assert!(installed["errors"].is_null(), "{installed}");
    assert_eq!(
        installed["data"]["updateExtension"]["extension"]["isInstalled"], true,
        "{installed}"
    );
    assert!(matches!(reg.get(1001).as_deref(), Some(HostSource::Jvm(_))));
    assert!(dir.join("tachiyomi-en.demo-v1.4.2.jar").is_file());
    assert!(!dir.join("tachiyomi-en.demo-v1.4.2.apk").exists());

    let methods: Vec<String> = log
        .lock()
        .unwrap()
        .iter()
        .map(|(method, _)| method.clone())
        .collect();
    assert!(methods.iter().any(|method| method == "jar.inspect"));
    assert!(methods.iter().any(|method| method == "jar.prepare"));
    assert!(!methods.iter().any(|method| method.starts_with("apk.")));

    let _ = std::fs::remove_dir_all(&dir);
}
