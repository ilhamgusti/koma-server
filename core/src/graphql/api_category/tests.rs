use std::fs;
use std::sync::Arc;

use crate::db::Database;
use async_graphql::{EmptySubscription, Request, Schema};
use serde_json::Value as JsonValue;

use crate::db;
use crate::graphql::api_category::{CategoryMutation, CategoryQuery, ImageCacheDirs};
use crate::graphql::auth::{UserPermission, UserRole, UserType};
use crate::graphql::context::{GraphQLContext, attach_request_data};

type TestSchema = Schema<CategoryQuery, CategoryMutation, EmptySubscription>;

async fn open_test_db() -> Arc<Database> {
    Arc::new(db::open(":memory:").await.unwrap())
}

fn admin_user() -> UserType {
    UserType::Admin {
        id: 1,
        roles: vec![UserRole::Admin],
    }
}

fn build_schema(dirs: Option<ImageCacheDirs>) -> TestSchema {
    let mut builder = Schema::build(
        CategoryQuery::default(),
        CategoryMutation::default(),
        EmptySubscription,
    );
    if let Some(dirs) = dirs {
        builder = builder.data(Arc::new(dirs));
    }
    builder.finish()
}

async fn exec(schema: &TestSchema, db: &Arc<Database>, user: UserType, query: &str) -> JsonValue {
    let ctx = GraphQLContext::new(Arc::clone(db), user);
    let req = attach_request_data(Request::new(query), ctx);
    let resp = schema.execute(req).await;
    serde_json::to_value(resp).unwrap()
}

#[tokio::test]
async fn category_and_categories_queries() {
    let db = open_test_db().await;
    let schema = build_schema(None);

    let unauth = exec(
        &schema,
        &db,
        UserType::Visitor,
        "{ category(id: 0) { id } }",
    )
    .await;
    assert_eq!(
        unauth["errors"][0]["message"],
        crate::graphql::auth::UNAUTHORIZED_MESSAGE
    );

    let missing = exec(&schema, &db, admin_user(), "{ category(id: 999) { id } }").await;
    assert!(
        missing["errors"][0]["message"]
            .as_str()
            .unwrap()
            .contains("Category not found")
    );

    let found = exec(
        &schema,
        &db,
        admin_user(),
        "{ category(id: 0) { id name order default isDefaultCategory } }",
    )
    .await;
    assert_eq!(found["data"]["category"]["id"], 0);
    assert_eq!(found["data"]["category"]["name"], "Default");
    assert_eq!(found["data"]["category"]["isDefaultCategory"], true);

    exec(
        &schema,
        &db,
        admin_user(),
        r#"mutation { createCategory(input: { name: "Action" }) { category { id } } }"#,
    )
    .await;
    exec(
        &schema,
        &db,
        admin_user(),
        r#"mutation { createCategory(input: { name: "Comedy" }) { category { id } } }"#,
    )
    .await;

    let list = exec(
        &schema,
        &db,
        admin_user(),
        r"{ categories(order: [{ by: NAME, byType: ASC }], first: 2) { totalCount nodes { name } pageInfo { hasNextPage hasPreviousPage startCursor endCursor } } }",
    )
    .await;
    assert_eq!(list["data"]["categories"]["totalCount"], 3);
    assert_eq!(list["data"]["categories"]["nodes"][0]["name"], "Action");
    assert_eq!(list["data"]["categories"]["nodes"][1]["name"], "Comedy");
    assert_eq!(list["data"]["categories"]["pageInfo"]["hasNextPage"], true);
    assert_eq!(
        list["data"]["categories"]["pageInfo"]["hasPreviousPage"],
        false
    );

    let end_cursor = list["data"]["categories"]["pageInfo"]["endCursor"]
        .as_str()
        .unwrap();
    let page2 = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r#"{{ categories(order: [{{ by: NAME, byType: ASC }}], after: "{end_cursor}", first: 2) {{ nodes {{ name }} pageInfo {{ hasNextPage hasPreviousPage }} }} }}"#
        ),
    )
    .await;
    assert_eq!(page2["data"]["categories"]["nodes"][0]["name"], "Default");
    assert_eq!(
        page2["data"]["categories"]["pageInfo"]["hasNextPage"],
        false
    );
    assert_eq!(
        page2["data"]["categories"]["pageInfo"]["hasPreviousPage"],
        true
    );

    let filtered = exec(
        &schema,
        &db,
        admin_user(),
        r#"{ categories(filter: { name: { equalTo: "Action" } }) { totalCount nodes { name } } }"#,
    )
    .await;
    assert_eq!(filtered["data"]["categories"]["totalCount"], 1);
    assert_eq!(filtered["data"]["categories"]["nodes"][0]["name"], "Action");

    let cond = exec(
        &schema,
        &db,
        admin_user(),
        r"{ categories(condition: { isDefaultCategory: true }) { totalCount nodes { name } } }",
    )
    .await;
    assert_eq!(cond["data"]["categories"]["totalCount"], 1);
    assert_eq!(cond["data"]["categories"]["nodes"][0]["name"], "Default");
}

async fn create_category(schema: &TestSchema, db: &Arc<Database>, name: &str) -> i64 {
    let created = exec(
        schema,
        db,
        admin_user(),
        &format!(
            r#"mutation {{ createCategory(input: {{ name: "{name}" }}) {{ category {{ id }} }} }}"#
        ),
    )
    .await;
    created["data"]["createCategory"]["category"]["id"]
        .as_i64()
        .unwrap()
}

#[tokio::test]
async fn category_create_and_update_mutations() {
    let db = open_test_db().await;
    let schema = build_schema(None);

    let bad_default = exec(
        &schema,
        &db,
        admin_user(),
        r#"mutation { createCategory(input: { name: "default" }) { category { id } } }"#,
    )
    .await;
    assert_eq!(
        bad_default["errors"][0]["message"],
        "'name' must not be Default"
    );

    let bad_order = exec(
        &schema,
        &db,
        admin_user(),
        r#"mutation { createCategory(input: { name: "Bad", order: 0 }) { category { id } } }"#,
    )
    .await;
    assert_eq!(
        bad_order["errors"][0]["message"],
        "'order' must not be <= 0"
    );

    let created = exec(
        &schema,
        &db,
        admin_user(),
        r#"mutation { createCategory(input: { clientMutationId: "c1", name: "SciFi", includeInUpdate: INCLUDE }) { clientMutationId category { id name order includeInUpdate } } }"#,
    )
    .await;
    assert_eq!(created["data"]["createCategory"]["clientMutationId"], "c1");
    assert_eq!(
        created["data"]["createCategory"]["category"]["name"],
        "SciFi"
    );
    assert_eq!(
        created["data"]["createCategory"]["category"]["includeInUpdate"],
        "INCLUDE"
    );
    let scifi_id = created["data"]["createCategory"]["category"]["id"]
        .as_i64()
        .unwrap();

    let dup = exec(
        &schema,
        &db,
        admin_user(),
        r#"mutation { createCategory(input: { name: "SciFi" }) { category { id } } }"#,
    )
    .await;
    assert_eq!(dup["errors"][0]["message"], "'name' must be unique");

    let updated = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r#"mutation {{ updateCategory(input: {{ clientMutationId: "u1", id: {scifi_id}, patch: {{ name: "Sci-Fi", includeInDownload: EXCLUDE }} }}) {{ clientMutationId category {{ name includeInDownload }} }} }}"#
        ),
    )
    .await;
    assert_eq!(updated["data"]["updateCategory"]["clientMutationId"], "u1");
    assert_eq!(
        updated["data"]["updateCategory"]["category"]["name"],
        "Sci-Fi"
    );
    assert_eq!(
        updated["data"]["updateCategory"]["category"]["includeInDownload"],
        "EXCLUDE"
    );

    let protect_default = exec(
        &schema,
        &db,
        admin_user(),
        r#"mutation { updateCategory(input: { id: 0, patch: { name: "Hacked" } }) { category { name } } }"#,
    )
    .await;
    assert_eq!(
        protect_default["data"]["updateCategory"]["category"]["name"],
        "Default"
    );
}

#[tokio::test]
async fn category_batch_order_and_delete_mutations() {
    let db = open_test_db().await;
    let schema = build_schema(None);
    let scifi_id = create_category(&schema, &db, "SciFi").await;
    let drama_id = create_category(&schema, &db, "Drama").await;

    let batch_updated = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r"mutation {{ updateCategories(input: {{ ids: [{scifi_id}, {drama_id}], patch: {{ includeInUpdate: EXCLUDE }} }}) {{ categories {{ id includeInUpdate }} }} }}"
        ),
    )
    .await;
    assert_eq!(
        batch_updated["data"]["updateCategories"]["categories"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let bad_pos = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r"mutation {{ updateCategoryOrder(input: {{ id: {drama_id}, position: 0 }}) {{ categories {{ id }} }} }}"
        ),
    )
    .await;
    assert_eq!(bad_pos["errors"][0]["message"], "'order' must not be <= 0");

    let reordered = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r#"mutation {{ updateCategoryOrder(input: {{ clientMutationId: "o1", id: {drama_id}, position: 1 }}) {{ clientMutationId categories {{ id name order }} }} }}"#
        ),
    )
    .await;
    assert_eq!(
        reordered["data"]["updateCategoryOrder"]["clientMutationId"],
        "o1"
    );
    assert_eq!(
        reordered["data"]["updateCategoryOrder"]["categories"][1]["id"],
        drama_id
    );

    let del_default = exec(
        &schema,
        &db,
        admin_user(),
        r"mutation { deleteCategory(input: { categoryId: 0 }) { category { id } mangas { id } } }",
    )
    .await;
    assert!(del_default["data"]["deleteCategory"]["category"].is_null());

    let del_drama = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r#"mutation {{ deleteCategory(input: {{ clientMutationId: "d1", categoryId: {drama_id} }}) {{ clientMutationId category {{ id name }} mangas {{ id }} }} }}"#
        ),
    )
    .await;
    assert_eq!(
        del_drama["data"]["deleteCategory"]["clientMutationId"],
        "d1"
    );
    assert_eq!(
        del_drama["data"]["deleteCategory"]["category"]["id"],
        drama_id
    );
}

#[tokio::test]
async fn category_meta_mutations() {
    let db = open_test_db().await;
    let schema = build_schema(None);
    let cat_id = create_category(&schema, &db, "Shonen").await;

    let set_meta = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r#"mutation {{ setCategoryMeta(input: {{ clientMutationId: "m1", meta: {{ categoryId: {cat_id}, key: "k1", value: "v1" }} }}) {{ clientMutationId meta {{ categoryId key value }} }} }}"#
        ),
    )
    .await;
    assert_eq!(set_meta["data"]["setCategoryMeta"]["meta"]["key"], "k1");

    let del_meta = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r#"mutation {{ deleteCategoryMeta(input: {{ categoryId: {cat_id}, key: "k1" }}) {{ meta {{ key value }} category {{ id }} }} }}"#
        ),
    )
    .await;
    assert_eq!(
        del_meta["data"]["deleteCategoryMeta"]["meta"]["value"],
        "v1"
    );
    assert_eq!(
        del_meta["data"]["deleteCategoryMeta"]["category"]["id"],
        cat_id
    );

    let set_metas = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r#"mutation {{ setCategoryMetas(input: {{ items: [{{ categoryIds: [{cat_id}], metas: [{{ key: "pre_a", value: "1" }}, {{ key: "pre_b", value: "2" }}, {{ key: "other", value: "3" }}] }}] }}) {{ metas {{ key value }} categories {{ id }} }} }}"#
        ),
    )
    .await;
    assert_eq!(
        set_metas["data"]["setCategoryMetas"]["metas"]
            .as_array()
            .unwrap()
            .len(),
        3
    );

    let bad_del_metas = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r"mutation {{ deleteCategoryMetas(input: {{ items: [{{ categoryIds: [{cat_id}] }}] }}) {{ metas {{ key }} }} }}"
        ),
    )
    .await;
    assert_eq!(
        bad_del_metas["errors"][0]["message"],
        "Either 'keys' or 'prefixes' must be provided for each item"
    );

    let del_metas = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r#"mutation {{ deleteCategoryMetas(input: {{ items: [{{ categoryIds: [{cat_id}], prefixes: ["pre_"] }}] }}) {{ metas {{ key }} categories {{ id }} }} }}"#
        ),
    )
    .await;
    assert_eq!(
        del_metas["data"]["deleteCategoryMetas"]["metas"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn manga_category_mutations() {
    let db = open_test_db().await;
    let schema = build_schema(None);
    let conn = db::connect(&db).await.unwrap();
    conn.execute(
        "INSERT INTO manga (id, url, title, source) VALUES (10, '/m/10', 'One Piece', 1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO manga (id, url, title, source) VALUES (11, '/m/11', 'Naruto', 1)",
        (),
    )
    .await
    .unwrap();
    let cat_id = create_category(&schema, &db, "Shonen").await;

    let add_manga = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r"mutation {{ updateMangaCategories(input: {{ id: 10, patch: {{ addToCategories: [{cat_id}] }} }}) {{ manga {{ id title }} }} }}"
        ),
    )
    .await;
    assert_eq!(
        add_manga["data"]["updateMangaCategories"]["manga"]["title"],
        "One Piece"
    );

    let missing_manga = exec(
        &schema,
        &db,
        admin_user(),
        r"mutation { updateMangaCategories(input: { id: 999, patch: { clearCategories: true } }) { manga { id } } }",
    )
    .await;
    assert!(
        missing_manga["errors"][0]["message"]
            .as_str()
            .unwrap()
            .contains("Manga not found")
    );

    let add_mangas = exec(
        &schema,
        &db,
        admin_user(),
        &format!(
            r"mutation {{ updateMangasCategories(input: {{ ids: [10, 11], patch: {{ clearCategories: true, addToCategories: [{cat_id}] }} }}) {{ mangas {{ id }} }} }}"
        ),
    )
    .await;
    assert_eq!(
        add_mangas["data"]["updateMangasCategories"]["mangas"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn global_meta_queries_and_mutations() {
    let db = open_test_db().await;
    let schema = build_schema(None);

    let set_one = exec(
        &schema,
        &db,
        admin_user(),
        r#"mutation { setGlobalMeta(input: { clientMutationId: "g1", meta: { key: "theme", value: "dark" } }) { clientMutationId meta { key value } } }"#,
    )
    .await;
    assert_eq!(set_one["data"]["setGlobalMeta"]["clientMutationId"], "g1");
    assert_eq!(set_one["data"]["setGlobalMeta"]["meta"]["value"], "dark");

    let get_one = exec(
        &schema,
        &db,
        admin_user(),
        r#"{ meta(key: "theme") { key value } }"#,
    )
    .await;
    assert_eq!(get_one["data"]["meta"]["value"], "dark");

    let missing = exec(
        &schema,
        &db,
        admin_user(),
        r#"{ meta(key: "nope") { key } }"#,
    )
    .await;
    assert!(
        missing["errors"][0]["message"]
            .as_str()
            .unwrap()
            .contains("GlobalMeta not found")
    );

    let set_many = exec(
        &schema,
        &db,
        admin_user(),
        r#"mutation { setGlobalMetas(input: { metas: [{ key: "ui_a", value: "1" }, { key: "ui_b", value: "2" }] }) { metas { key value } } }"#,
    )
    .await;
    assert_eq!(
        set_many["data"]["setGlobalMetas"]["metas"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let list = exec(
        &schema,
        &db,
        admin_user(),
        r"{ metas(order: [{ by: KEY, byType: ASC }], first: 2) { totalCount nodes { key value } pageInfo { hasNextPage hasPreviousPage endCursor } } }",
    )
    .await;
    assert_eq!(list["data"]["metas"]["totalCount"], 3);
    assert_eq!(list["data"]["metas"]["nodes"][0]["key"], "theme");
    assert_eq!(list["data"]["metas"]["pageInfo"]["hasNextPage"], true);

    let bad_del = exec(
        &schema,
        &db,
        admin_user(),
        r"mutation { deleteGlobalMetas(input: {}) { metas { key } } }",
    )
    .await;
    assert_eq!(
        bad_del["errors"][0]["message"],
        "Either 'keys' or 'prefixes' must be provided"
    );

    let del_prefix = exec(
        &schema,
        &db,
        admin_user(),
        r#"mutation { deleteGlobalMetas(input: { prefixes: ["ui_"] }) { metas { key } } }"#,
    )
    .await;
    assert_eq!(
        del_prefix["data"]["deleteGlobalMetas"]["metas"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    let del_one = exec(
        &schema,
        &db,
        admin_user(),
        r#"mutation { deleteGlobalMeta(input: { key: "theme" }) { meta { key value } } }"#,
    )
    .await;
    assert_eq!(del_one["data"]["deleteGlobalMeta"]["meta"]["value"], "dark");
}

#[tokio::test]
async fn clear_cached_images_mutation_and_permissions() {
    let db = open_test_db().await;
    let base =
        std::env::temp_dir().join(format!("suwayomi-gqlcategory-test-{}", std::process::id()));
    let dl = base.join("dl");
    let thumb = base.join("thumb");
    let pages = base.join("pages");
    fs::create_dir_all(&dl).unwrap();
    fs::create_dir_all(&thumb).unwrap();
    fs::create_dir_all(&pages).unwrap();
    fs::write(dl.join("a.jpg"), b"1").unwrap();
    fs::write(thumb.join("b.jpg"), b"2").unwrap();

    let dirs = ImageCacheDirs {
        thumbnail_downloads_root: dl.to_string_lossy().into_owned(),
        temp_thumbnail_cache_root: thumb.to_string_lossy().into_owned(),
        temp_manga_cache_root: pages.to_string_lossy().into_owned(),
    };
    let schema = build_schema(Some(dirs));

    let query = r#"mutation { clearCachedImages(input: { clientMutationId: "img1", downloadedThumbnails: true, cachedThumbnails: true, cachedPages: false }) { clientMutationId downloadedThumbnails cachedThumbnails cachedPages } }"#;

    let visitor = exec(&schema, &db, UserType::Visitor, query).await;
    assert_eq!(
        visitor["errors"][0]["message"],
        crate::graphql::auth::UNAUTHORIZED_MESSAGE
    );

    let denied_user = UserType::User {
        id: 2,
        permissions: vec![UserPermission::DownloadChapters],
        roles: vec![UserRole::User],
    };
    let forbidden = exec(&schema, &db, denied_user, query).await;
    assert_eq!(forbidden["errors"][0]["message"], "Forbidden");

    let ok = exec(&schema, &db, admin_user(), query).await;
    assert_eq!(ok["data"]["clearCachedImages"]["clientMutationId"], "img1");
    assert_eq!(
        ok["data"]["clearCachedImages"]["downloadedThumbnails"],
        true
    );
    assert_eq!(ok["data"]["clearCachedImages"]["cachedThumbnails"], true);
    assert!(ok["data"]["clearCachedImages"]["cachedPages"].is_null());
    assert!(!dl.exists());
    assert!(!thumb.exists());
    assert!(pages.exists());

    let _ = fs::remove_dir_all(&base);
}
