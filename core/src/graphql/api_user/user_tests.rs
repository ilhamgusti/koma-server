use std::sync::Arc;

use crate::db::Database;
use async_graphql::Request;
use serde_json::{Value, json};

use super::settings_types::{
    PartialSettingsTypeInput, duration_to_kotlin_str, partial_settings_to_map,
};
use super::test_support::{
    admin, config, database, request, run, schema, temp_dir, user_with, visitor,
};
use super::user_mutation::JwtSecret;
use crate::db;
use crate::graphql::auth::UserPermission;
use crate::graphql::duration::Duration;
use crate::user::bcrypt;

const SECRET: &str = "rust-port-secret-0123456789";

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

fn with_server(req: Request, dir: &std::path::Path) -> Request {
    req.data(config(dir))
        .data(Arc::new(JwtSecret(SECRET.to_owned())))
}

async fn seed_user(database: &Arc<Database>, username: &str, password: &str, role: &str) -> i32 {
    let conn = db::connect(database).await.unwrap();
    let hash = bcrypt::encrypt_password(password).unwrap();
    conn.execute(
        "INSERT INTO useraccount (username, password) VALUES (?1, ?2)",
        (username, hash.as_str()),
    )
    .await
    .unwrap();
    let mut rows = conn
        .query(
            "SELECT id FROM useraccount WHERE username = ?1",
            (username,),
        )
        .await
        .unwrap();
    let id = i32::try_from(rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()).unwrap();
    conn.execute(
        "INSERT INTO userroles (user_id, role) VALUES (?1, ?2)",
        (id, role),
    )
    .await
    .unwrap();
    id
}

#[tokio::test]
async fn user_query_returns_the_caller_or_the_requested_account() {
    let db = database().await;
    let response = run(&schema(), request(&db, admin(), "{ user { id username } }")).await;
    assert_eq!(
        response["data"]["user"],
        json!({"id": 1, "username": "admin"})
    );
    let response = run(&schema(), request(&db, admin(), "{ user(id: 77) { id } }")).await;
    assert_eq!(errors(&response), vec!["User not found: 77".to_owned()]);
    let response = run(&schema(), request(&db, visitor(), "{ user { id } }")).await;
    assert_eq!(errors(&response), vec!["Unauthorized".to_owned()]);
}

#[tokio::test]
async fn users_pages_accounts_and_needs_manage_users() {
    let db = database().await;
    seed_user(&db, "alice", "pw-alice", "USER").await;
    seed_user(&db, "bob", "pw-bob", "USER").await;
    let response = run(
        &schema(),
        request(
            &db,
            admin(),
            "{ users(first: 2) { totalCount nodes { id username } pageInfo { hasNextPage } } }",
        ),
    )
    .await;
    assert!(errors(&response).is_empty(), "{response}");
    assert_eq!(response["data"]["users"]["totalCount"], 3);
    assert_eq!(
        response["data"]["users"]["nodes"].as_array().unwrap().len(),
        2
    );
    assert_eq!(response["data"]["users"]["pageInfo"]["hasNextPage"], true);
    let response = run(
        &schema(),
        request(&db, user_with(2, vec![]), "{ users { totalCount } }"),
    )
    .await;
    assert_eq!(errors(&response), vec!["Forbidden".to_owned()]);
}

#[tokio::test]
async fn create_and_revoke_registration_codes_round_trip_through_user_codes() {
    let db = database().await;
    let response = run(
        &schema(),
        request(
            &db,
            admin(),
            "mutation { createRegistrationCode(input: { clientMutationId: \"c1\", permissions: [DOWNLOAD_CHAPTERS] }) { clientMutationId code expiresAt } }",
        ),
    )
    .await;
    assert!(errors(&response).is_empty(), "{response}");
    let code = response["data"]["createRegistrationCode"]["code"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        response["data"]["createRegistrationCode"]["clientMutationId"],
        "c1"
    );
    let listed = run(
        &schema(),
        request(&db, admin(), "{ userCodes { id purpose permissions } }"),
    )
    .await;
    let codes = listed["data"]["userCodes"].as_array().unwrap();
    assert_eq!(codes.len(), 1);
    let id = codes[0]["id"].as_i64().unwrap();
    assert_ne!(code, "");
    let revoked = run(
        &schema(),
        request(
            &db,
            admin(),
            &format!("mutation {{ revokeUserCode(input: {{ id: {id} }}) {{ clientMutationId }} }}"),
        ),
    )
    .await;
    assert!(errors(&revoked).is_empty(), "{revoked}");
    let after = run(&schema(), request(&db, admin(), "{ userCodes { id } }")).await;
    assert_eq!(after["data"]["userCodes"], json!([]));
    let forbidden = run(
        &schema(),
        request(&db, user_with(2, vec![]), "{ userCodes { id } }"),
    )
    .await;
    assert_eq!(errors(&forbidden), vec!["Forbidden".to_owned()]);
}

#[tokio::test]
async fn registration_code_redeem_creates_the_account_and_tokens() {
    let dir = temp_dir("redeem-registration");
    let db = database().await;
    let issued = run(
        &schema(),
        request(
            &db,
            admin(),
            "mutation { createRegistrationCode(input: {}) { code } }",
        ),
    )
    .await;
    let code = issued["data"]["createRegistrationCode"]["code"]
        .as_str()
        .unwrap()
        .to_owned();
    let redeem = format!(
        "mutation {{ redeemRegistrationCode(input: {{ code: \"{code}\", username: \"carol\", password: \"pw-carol\" }}) {{ user {{ id username }} accessToken refreshToken }} }}"
    );
    let response = run(
        &schema(),
        with_server(request(&db, visitor(), &redeem), &dir),
    )
    .await;
    assert!(errors(&response).is_empty(), "{response}");
    assert_eq!(
        response["data"]["redeemRegistrationCode"]["user"]["username"],
        "carol"
    );
    assert_ne!(
        response["data"]["redeemRegistrationCode"]["accessToken"]
            .as_str()
            .unwrap(),
        ""
    );
    let again = run(
        &schema(),
        with_server(request(&db, visitor(), &redeem), &dir),
    )
    .await;
    assert_ne!(errors(&again), Vec::<String>::new());
}

#[tokio::test]
async fn login_and_refresh_token_issue_and_renew_tokens() {
    let dir = temp_dir("login-refresh");
    let db = database().await;
    seed_user(&db, "dave", "pw-dave", "USER").await;
    let wrong = run(
        &schema(),
        with_server(
            request(&db, visitor(), "mutation { login(input: { username: \"dave\", password: \"nope\" }) { accessToken } }"),
            &dir,
        ),
    )
    .await;
    assert_eq!(
        errors(&wrong),
        vec!["Incorrect username or password.".to_owned()]
    );
    let ok = run(
        &schema(),
        with_server(
            request(
                &db,
                visitor(),
                "mutation { login(input: { clientMutationId: \"l1\", username: \"dave\", password: \"pw-dave\" }) { clientMutationId accessToken refreshToken } }",
            ),
            &dir,
        ),
    )
    .await;
    assert!(errors(&ok).is_empty(), "{ok}");
    assert_eq!(ok["data"]["login"]["clientMutationId"], "l1");
    let refresh = ok["data"]["login"]["refreshToken"]
        .as_str()
        .unwrap()
        .to_owned();
    let logged_in = run(
        &schema(),
        with_server(
            request(&db, user_with(2, vec![]), "mutation { login(input: { username: \"dave\", password: \"pw-dave\" }) { accessToken } }"),
            &dir,
        ),
    )
    .await;
    assert_eq!(
        errors(&logged_in),
        vec!["Cannot login while already logged-in".to_owned()]
    );
    let renewed = run(
        &schema(),
        with_server(
            request(
                &db,
                visitor(),
                &format!("mutation {{ refreshToken(input: {{ refreshToken: \"{refresh}\" }}) {{ accessToken }} }}"),
            ),
            &dir,
        ),
    )
    .await;
    assert!(errors(&renewed).is_empty(), "{renewed}");
    assert_ne!(
        renewed["data"]["refreshToken"]["accessToken"]
            .as_str()
            .unwrap(),
        ""
    );
}

#[tokio::test]
async fn register_creates_accounts_and_rejects_duplicates() {
    let dir = temp_dir("register");
    let db = database().await;
    let mutation = "mutation { register(input: { clientMutationId: \"r1\", username: \"erin\", password: \"pw\", userPermissions: [MANAGE_SETTINGS] }) { clientMutationId } }";
    let response = run(
        &schema(),
        with_server(request(&db, admin(), mutation), &dir),
    )
    .await;
    assert!(errors(&response).is_empty(), "{response}");
    assert_eq!(response["data"]["register"]["clientMutationId"], "r1");
    let duplicate = run(
        &schema(),
        with_server(request(&db, admin(), mutation), &dir),
    )
    .await;
    assert_eq!(
        errors(&duplicate),
        vec!["Username already exists".to_owned()]
    );
    let forbidden = run(
        &schema(),
        with_server(request(&db, user_with(2, vec![]), mutation), &dir),
    )
    .await;
    assert_eq!(errors(&forbidden), vec!["Forbidden".to_owned()]);
}

#[tokio::test]
async fn recovery_code_flow_resets_access_for_an_account() {
    let dir = temp_dir("recovery");
    let db = database().await;
    let target = seed_user(&db, "frank", "old-pw", "USER").await;
    let created = run(
        &schema(),
        with_server(
            request(
                &db,
                admin(),
                &format!("mutation {{ createRecoveryCode(input: {{ userId: {target} }}) {{ code expiresAt }} }}"),
            ),
            &dir,
        ),
    )
    .await;
    assert!(errors(&created).is_empty(), "{created}");
    let code = created["data"]["createRecoveryCode"]["code"]
        .as_str()
        .unwrap()
        .to_owned();
    let redeemed = run(
        &schema(),
        with_server(
            request(
                &db,
                visitor(),
                &format!("mutation {{ redeemRecoveryCode(input: {{ code: \"{code}\", newPassword: \"new-pw\" }}) {{ user {{ id username }} accessToken }} }}"),
            ),
            &dir,
        ),
    )
    .await;
    assert!(errors(&redeemed).is_empty(), "{redeemed}");
    assert_eq!(redeemed["data"]["redeemRecoveryCode"]["user"]["id"], target);
    let login_new = run(
        &schema(),
        with_server(
            request(&db, visitor(), "mutation { login(input: { username: \"frank\", password: \"new-pw\" }) { accessToken } }"),
            &dir,
        ),
    )
    .await;
    assert!(errors(&login_new).is_empty(), "{login_new}");
}

#[tokio::test]
async fn update_user_changes_permissions_and_guards_the_admin_and_roles() {
    let db = database().await;
    let target = seed_user(&db, "gina", "pw", "USER").await;
    let update = format!(
        "mutation {{ updateUser(input: {{ clientMutationId: \"u1\", userId: {target}, permissions: [MANAGE_SETTINGS], role: USER }}) {{ clientMutationId user {{ id username }} }} }}"
    );
    let response = run(&schema(), request(&db, admin(), &update)).await;
    assert!(errors(&response).is_empty(), "{response}");
    assert_eq!(response["data"]["updateUser"]["user"]["username"], "gina");
    let admin_guard = run(
        &schema(),
        request(
            &db,
            admin(),
            "mutation { updateUser(input: { userId: 1, permissions: [] }) { user { id } } }",
        ),
    )
    .await;
    assert_eq!(
        errors(&admin_guard),
        vec!["The built-in admin user cannot be modified".to_owned()]
    );
    let visitor_role = run(
        &schema(),
        request(
            &db,
            admin(),
            &format!("mutation {{ updateUser(input: {{ userId: {target}, role: VISITOR }}) {{ user {{ id }} }} }}"),
        ),
    )
    .await;
    assert_eq!(
        errors(&visitor_role),
        vec!["The VISITOR role cannot be granted".to_owned()]
    );
    let not_admin = run(
        &schema(),
        request(
            &db,
            user_with(2, vec![UserPermission::ManageUsers]),
            &format!("mutation {{ updateUser(input: {{ userId: {target}, role: ADMIN }}) {{ user {{ id }} }} }}"),
        ),
    )
    .await;
    assert_eq!(
        errors(&not_admin),
        vec!["Only ADMIN users can grant roles".to_owned()]
    );
    let forbidden = run(&schema(), request(&db, user_with(2, vec![]), &update)).await;
    assert_eq!(errors(&forbidden), vec!["Forbidden".to_owned()]);
}

#[tokio::test]
async fn update_user_role_change_drops_jwt_cache_entry() {
    let dir = temp_dir("role-change-cache");
    let config = Arc::new(
        crate::config::ServerConfig::open(&dir, std::collections::HashMap::new()).unwrap(),
    );
    let db = database().await;
    let target = seed_user(&db, "iris", "pw", "USER").await;
    let conn = db::connect(&db).await.unwrap();
    let secret = format!("role-secret-{}", uuid::Uuid::new_v4());
    let tokens = crate::user::jwt::generate_jwt(&conn, &config, &secret, i64::from(target))
        .await
        .unwrap();
    let verified =
        crate::user::jwt::verify_jwt(&conn, &config, &secret, &tokens.access_token).await;
    assert!(matches!(verified, crate::user::role::UserType::User { .. }));
    assert!(crate::user::jwt::is_cached(
        &config,
        &secret,
        &tokens.access_token
    ));

    let promote = format!(
        "mutation {{ updateUser(input: {{ userId: {target}, role: ADMIN }}) {{ user {{ id }} }} }}"
    );
    let response = run(&schema(), request(&db, admin(), &promote)).await;
    assert!(errors(&response).is_empty(), "{response}");
    assert!(!crate::user::jwt::is_cached(
        &config,
        &secret,
        &tokens.access_token
    ));
}

#[tokio::test]
async fn set_password_checks_the_old_password() {
    let dir = temp_dir("set-password");
    let db = database().await;
    let target = seed_user(&db, "hank", "old-pw", "USER").await;
    let wrong = run(
        &schema(),
        request(
            &db,
            user_with(target, vec![]),
            "mutation { setPassword(input: { newPassword: \"n\", oldPassword: \"bad\" }) { clientMutationId } }",
        ),
    )
    .await;
    assert_eq!(
        errors(&wrong),
        vec!["The old password is incorrect".to_owned()]
    );
    let ok = run(
        &schema(),
        request(
            &db,
            user_with(target, vec![]),
            "mutation { setPassword(input: { clientMutationId: \"p1\", newPassword: \"new-pw\", oldPassword: \"old-pw\" }) { clientMutationId } }",
        ),
    )
    .await;
    assert!(errors(&ok).is_empty(), "{ok}");
    assert_eq!(ok["data"]["setPassword"]["clientMutationId"], "p1");
    let admin_guard = run(
        &schema(),
        request(
            &db,
            admin(),
            "mutation { setPassword(input: { newPassword: \"n\", oldPassword: \"o\" }) { clientMutationId } }",
        ),
    )
    .await;
    assert_eq!(
        errors(&admin_guard),
        vec![
            "The built-in admin user's password is managed by the server auth settings".to_owned()
        ]
    );
    let _ = dir;
}

#[tokio::test]
async fn user_settings_round_trip_and_reset() {
    let db = database().await;
    let uid = seed_user(&db, "ivy", "pw", "USER").await;
    let before = run(
        &schema(),
        request(
            &db,
            user_with(uid, vec![]),
            "{ userSettings { updateMangas } }",
        ),
    )
    .await;
    assert!(before["data"]["userSettings"]["updateMangas"].is_boolean());
    let set = run(
        &schema(),
        request(
            &db,
            user_with(uid, vec![]),
            "mutation { setUserSettings(input: { clientMutationId: \"s1\", userSettings: { updateMangas: true } }) { clientMutationId userSettings { updateMangas } } }",
        ),
    )
    .await;
    assert!(errors(&set).is_empty(), "{set}");
    assert_eq!(
        set["data"]["setUserSettings"]["userSettings"]["updateMangas"],
        true
    );
    assert_eq!(set["data"]["setUserSettings"]["clientMutationId"], "s1");
    let reset = run(
        &schema(),
        request(
            &db,
            user_with(uid, vec![]),
            "mutation { resetUserSettings(input: {}) { userSettings { updateMangas } } }",
        ),
    )
    .await;
    assert!(errors(&reset).is_empty(), "{reset}");
    assert_eq!(
        reset["data"]["resetUserSettings"]["userSettings"]["updateMangas"],
        false
    );
    let anon = run(
        &schema(),
        request(&db, visitor(), "{ userSettings { updateMangas } }"),
    )
    .await;
    assert_eq!(errors(&anon), vec!["Unauthorized".to_owned()]);
}

#[tokio::test]
async fn server_settings_query_and_mutations_apply_to_config() {
    let dir = temp_dir("server-settings");
    let db = database().await;
    let uid = seed_user(&db, "jack", "pw", "USER").await;
    let read = run(
        &schema(),
        with_server(request(&db, admin(), "{ settings { ip port } }"), &dir),
    )
    .await;
    assert_eq!(
        read["data"]["settings"],
        json!({"ip": "0.0.0.0", "port": 4567})
    );
    let set = run(
        &schema(),
        with_server(
            request(
                &db,
                admin(),
                "mutation { setSettings(input: { clientMutationId: \"x1\", settings: { port: 4600 } }) { clientMutationId settings { port } } }",
            ),
            &dir,
        ),
    )
    .await;
    assert!(errors(&set).is_empty(), "{set}");
    assert_eq!(set["data"]["setSettings"]["settings"]["port"], 4600);
    assert_eq!(set["data"]["setSettings"]["clientMutationId"], "x1");
    let masked = run(
        &schema(),
        with_server(
            request(
                &db,
                user_with(uid, vec![]),
                "mutation { setSettings(input: { settings: { port: 4700 } }) { settings { port } } }",
            ),
            &dir,
        ),
    )
    .await;
    assert!(errors(&masked).is_empty(), "{masked}");
    assert_eq!(masked["data"]["setSettings"]["settings"]["port"], 4567);
    let reset = run(
        &schema(),
        with_server(
            request(
                &db,
                admin(),
                "mutation { resetSettings(input: { clientMutationId: \"x2\" }) { clientMutationId settings { port } } }",
            ),
            &dir,
        ),
    )
    .await;
    assert!(errors(&reset).is_empty(), "{reset}");
    assert_eq!(reset["data"]["resetSettings"]["settings"]["port"], 4567);
    let masked_reset = run(
        &schema(),
        with_server(
            request(
                &db,
                user_with(uid, vec![]),
                "mutation { resetSettings(input: {}) { settings { port } } }",
            ),
            &dir,
        ),
    )
    .await;
    assert!(errors(&masked_reset).is_empty(), "{masked_reset}");
}

#[tokio::test]
async fn set_settings_rejects_invalid_values_for_admins() {
    let dir = temp_dir("settings-validation");
    let db = database().await;
    let response = run(
        &schema(),
        with_server(
            request(
                &db,
                admin(),
                "mutation { setSettings(input: { settings: { port: 70000, excludeCompleted: false } }) { settings { port } } }",
            ),
            &dir,
        ),
    )
    .await;
    assert_eq!(errors(&response).len(), 1);
    assert!(errors(&response)[0].starts_with("Validation errors: "));
    let result = run(
        &schema(),
        request(&db, admin(), "{ userSettings { excludeCompleted } }"),
    )
    .await;
    assert_eq!(result["data"]["userSettings"]["excludeCompleted"], true);
}

#[tokio::test]
async fn failed_config_writes_roll_back_reader_settings() {
    let dir = tempfile::tempdir().unwrap();
    let db = database().await;
    let server = config(dir.path());
    let execute = |query| run_with_config(&db, &server, query);
    let set = "mutation { setSettings(input: { settings: { port: 4600, excludeCompleted: false } }) { settings { port } } }";
    let read = "{ userSettings { excludeCompleted } }";
    let file = server.file();
    let original = std::fs::read(file).unwrap();
    std::fs::write(file, [255]).unwrap();
    assert_eq!(errors(&execute(set).await).len(), 1);
    assert_eq!(
        execute(read).await["data"]["userSettings"]["excludeCompleted"],
        true
    );
    std::fs::write(file, original).unwrap();
    let applied = execute(set).await;
    assert!(errors(&applied).is_empty(), "{applied}");
    std::fs::remove_file(file).unwrap();
    std::fs::create_dir(file).unwrap();
    let reset = execute("mutation { resetSettings(input: {}) { settings { port } } }").await;
    assert_eq!(errors(&reset).len(), 1);
    assert_eq!(
        execute(read).await["data"]["userSettings"]["excludeCompleted"],
        false
    );
    assert_eq!(server.i64_value("port"), Some(4600));
}

async fn run_with_config(
    db: &Arc<Database>,
    server: &Arc<crate::config::ServerConfig>,
    query: &str,
) -> Value {
    run(
        &schema(),
        request(db, admin(), query).data(Arc::clone(server)),
    )
    .await
}

#[test]
fn duration_strings_match_kotlin_to_string() {
    let cases: [(Duration, &str); 25] = [
        (Duration::Finite(300_000_000_000), "5m"),
        (Duration::Finite(60 * 86_400_000_000_000), "60d"),
        (Duration::Finite(0), "0s"),
        (Duration::Finite(5_400_000_000_000), "1h 30m"),
        (Duration::Finite(1_500_000_000), "1.5s"),
        (Duration::Finite(300_000_000), "300ms"),
        (Duration::Finite(1_234_567), "1.234567ms"),
        (Duration::Finite(1_001_000_000), "1.001s"),
        (Duration::Finite(172_800_000_000_000), "2d"),
        (Duration::Finite(129_600_000_000_000), "1d 12h"),
        (Duration::Finite(-300_000_000_000), "-5m"),
        (Duration::Infinite(false), "Infinity"),
        (Duration::Infinite(true), "-Infinity"),
        (Duration::Finite(1_000_000_001), "1.000000001s"),
        (Duration::Finite(90_000_000_000), "1m 30s"),
        (Duration::Finite(1_000), "1us"),
        (Duration::Finite(999), "999ns"),
        (Duration::Finite(12_000_000_000_000), "3h 20m"),
        (Duration::Finite(5_415_000_000_000), "1h 30m 15s"),
        (Duration::Finite(185_400_000_000_000), "2d 3h 30m"),
        (Duration::Finite(3_630_000_000_000), "1h 0m 30s"),
        (Duration::Finite(59_999_000_000), "59.999s"),
        (Duration::Finite(61_500_000_000), "1m 1.5s"),
        (Duration::Finite(-5_400_000_000_000), "-(1h 30m)"),
        (Duration::Finite(4_500_000_000_000), "1h 15m"),
    ];
    for (duration, expected) in cases {
        assert_eq!(duration_to_kotlin_str(duration), expected);
    }
}

#[test]
fn partial_settings_map_only_the_fields_that_were_set() {
    let input = PartialSettingsTypeInput {
        port: Some(4600),
        jwt_token_expiry: Some(Duration::Finite(300_000_000_000)),
        ..Default::default()
    };
    let map = partial_settings_to_map(&input);
    assert_eq!(map.get("port"), Some(&Value::from(4600)));
    assert_eq!(
        map.get("jwtTokenExpiry"),
        Some(&Value::String("5m".to_owned()))
    );
    assert!(!map.contains_key("ip"));
    assert_eq!(map.len(), 2);
}
