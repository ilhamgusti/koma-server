use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::db::Connection;
use serde_json::{Value, json};

use super::backfill;
use super::bcrypt;
use super::code::{self, UserCodePurpose};
use super::jwt::{self, AuthMode, JwtTokens};
use super::meta;
use super::role::{UserPermission, UserRole, UserType, has_permission_for_user};
use super::session;
use super::settings::{self, SettingKind, UserSetting};
use crate::config::ServerConfig;

const BCRYPT: &str = include_str!("../../tests/fixtures/user/gen/out/bcrypt.txt");
const SETTINGS_ENCODE: &str = include_str!("../../tests/fixtures/user/gen/out/settings-encode.txt");
const SETTINGS_DECODE: &str = include_str!("../../tests/fixtures/user/gen/out/settings-decode.txt");
const BACKFILL: &str = include_str!("../../tests/fixtures/user/gen/out/backfill.json");
const JWT_ACCESS: &str = include_str!("../../tests/fixtures/user/gen/out/jwt-access.txt");
const JWT_ADMIN: &str = include_str!("../../tests/fixtures/user/gen/out/jwt-admin-access.txt");
const JWT_REFRESH: &str = include_str!("../../tests/fixtures/user/gen/out/jwt-refresh.txt");
const JWT_EXPIRED: &str = include_str!("../../tests/fixtures/user/gen/out/jwt-expired.txt");
const JWT_WRONG_AUDIENCE: &str =
    include_str!("../../tests/fixtures/user/gen/out/jwt-wrong-audience.txt");
const JWT_FOREIGN: &str = include_str!("../../tests/fixtures/user/gen/out/jwt-foreign-secret.txt");
const JWT_NO_VERSION: &str = include_str!("../../tests/fixtures/user/gen/out/jwt-no-version.txt");
const JWT_UNKNOWN_ROLE: &str =
    include_str!("../../tests/fixtures/user/gen/out/jwt-unknown-role.txt");
const SECRET: &str = "rust-port-secret-0123456789";

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("suwayomi-user-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn fresh(name: &str) -> (Connection, PathBuf) {
    let dir = temp_dir(name);
    let path = dir.join("database.db");
    let db = crate::db::open(path.to_str().unwrap()).await.unwrap();
    let conn = crate::db::connect(&db).await.unwrap();
    (conn, dir)
}

fn config(dir: &Path) -> ServerConfig {
    ServerConfig::open(dir, std::collections::HashMap::new()).unwrap()
}

fn decode_hex(text: &str) -> String {
    let bytes: Vec<u8> = (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect();
    String::from_utf8(bytes).unwrap()
}

fn fixture_map(text: &str) -> BTreeMap<String, String> {
    text.lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            let (name, value) = line.split_once('|').unwrap();
            (name.to_owned(), decode_hex(value))
        })
        .collect()
}

fn setting(name: &str) -> &'static UserSetting {
    settings::get(name).unwrap()
}

async fn set_value(conn: &Connection, user_id: i64, name: &str, value: Value) {
    settings::set(conn, user_id, setting(name), &value)
        .await
        .unwrap();
}

async fn value(conn: &Connection, user_id: i64, name: &str) -> Value {
    settings::value(conn, user_id, setting(name)).await.unwrap()
}

async fn count(conn: &Connection, sql: &str) -> i64 {
    let mut rows = conn.query(sql, ()).await.unwrap();
    match rows.next().await.unwrap() {
        Some(row) => row.get::<i64>(0).unwrap(),
        None => 0,
    }
}

async fn seed_user(conn: &Connection, id: i64, username: &str, version: i64) {
    conn.execute(
        "INSERT INTO useraccount (id, username, password, session_version) VALUES (?1, ?2, 'x', ?3)",
        (id, username, version),
    )
    .await
    .unwrap();
}

async fn seed_role(conn: &Connection, id: i64, role: UserRole) {
    conn.execute(
        "INSERT INTO userroles (user_id, role) VALUES (?1, ?2)",
        (id, role.name()),
    )
    .await
    .unwrap();
}

async fn seed_permission(conn: &Connection, id: i64, permission: UserPermission) {
    conn.execute(
        "INSERT INTO userpermissions (user_id, permission) VALUES (?1, ?2)",
        (id, permission.name()),
    )
    .await
    .unwrap();
}

fn canonical_conversions(value: &Value) -> String {
    value.as_object().map_or_else(String::default, |object| {
        object
            .iter()
            .map(|(mime, conversion)| {
                let conversion = conversion.as_object().unwrap();
                let target = conversion.get("target").unwrap().as_str().unwrap();
                let level = conversion.get("compressionLevel").map_or_else(
                    || "null".to_owned(),
                    |v| settings::kotlin_double(v.as_f64().unwrap()),
                );
                let call = conversion
                    .get("callTimeout")
                    .and_then(Value::as_str)
                    .unwrap_or("null");
                let connect = conversion
                    .get("connectTimeout")
                    .and_then(Value::as_str)
                    .unwrap_or("null");
                let headers = conversion.get("headers").map_or_else(
                    || "null".to_owned(),
                    |headers| {
                        headers
                            .as_object()
                            .unwrap()
                            .iter()
                            .map(|(name, header)| format!("{name}={}", header.as_str().unwrap()))
                            .collect::<Vec<_>>()
                            .join(",")
                    },
                );
                format!("{mime}>{target}>{level}>{call}>{connect}>{headers}")
            })
            .collect::<Vec<_>>()
            .join(";")
    })
}

#[tokio::test]
async fn kotlin_bcrypt_hashes_verify() {
    for line in BCRYPT.lines().filter(|line| !line.is_empty()) {
        let fields: Vec<&str> = line.split('|').collect();
        let password = decode_hex(fields[1]);
        let expected = fields[3] == "true";
        assert_eq!(
            bcrypt::verify(fields[2], &password).await,
            expected,
            "password {password:?} hash {}",
            fields[2]
        );
    }
}

#[tokio::test]
async fn rust_bcrypt_hash_verifies_in_kotlin_fixture() {
    let fixture = include_str!("../../tests/fixtures/user/gen/out/rust-bcrypt-hash.txt");
    let (hash, password) = fixture.trim().split_once('|').unwrap();
    assert!(bcrypt::verify(hash, &decode_hex(password)).await);
    assert!(hash.starts_with("$2b$12$"));
}

#[tokio::test]
async fn encrypt_password_round_trips() {
    let hash = bcrypt::encrypt_password("pässwörd-😀").unwrap();
    assert!(bcrypt::verify(&hash, "pässwörd-😀").await);
    assert!(!bcrypt::verify(&hash, "pässwörd").await);
}

#[test]
fn user_settings_encode_matches_kotlin() {
    let encoded = fixture_map(SETTINGS_ENCODE);
    let decoded = fixture_map(SETTINGS_DECODE);
    for (name, expected) in &encoded {
        let value = match name.as_str() {
            "double-08" | "double-tiny" | "double-negzero" | "double-big" => {
                Value::from(decoded[name].parse::<f64>().unwrap())
            }
            "map-empty" | "map-two" | "map-min" => continue,
            _ => Value::String(decoded[name].clone()),
        };
        let kind_name = name.split('-').next().unwrap();
        let setting = match kind_name {
            "string" => setting("syncYomiHost"),
            "duration" => setting("syncInterval"),
            "enum" => setting("opdsChapterSortOrder"),
            "double" => setting("koreaderSyncPercentageTolerance"),
            _ => unreachable!(),
        };
        assert_eq!(
            settings::encode(setting, &value).unwrap(),
            *expected,
            "{name}"
        );
    }
}

#[test]
fn user_settings_decode_matches_kotlin() {
    let encoded = fixture_map(SETTINGS_ENCODE);
    let decoded = fixture_map(SETTINGS_DECODE);
    for (name, canonical) in &decoded {
        let kind_name = name.split('-').next().unwrap();
        let setting = match kind_name {
            "string" => setting("syncYomiHost"),
            "duration" => setting("syncInterval"),
            "enum" => setting("opdsChapterSortOrder"),
            "double" => setting("koreaderSyncPercentageTolerance"),
            "map" => setting("serveConversions"),
            _ => unreachable!(),
        };
        let value = settings::decode(setting, &encoded[name]).unwrap();
        let rendered = match kind_name {
            "double" => settings::kotlin_double(value.as_f64().unwrap()),
            "map" => canonical_conversions(&value),
            _ => value.as_str().unwrap_or_default().to_owned(),
        };
        assert_eq!(&rendered, canonical, "{name}");
    }
    assert_eq!(encoded.len(), 17);
}

#[test]
fn defaults_match_the_original_config() {
    let defaults: BTreeMap<&str, Value> = settings::all()
        .values()
        .map(|s| (s.key, s.default_value()))
        .collect();
    assert_eq!(defaults.len(), 31);
    assert_eq!(defaults["excludeUnreadChapters"], json!(true));
    assert_eq!(defaults["autoDownloadNewChaptersLimit"], json!(0));
    assert_eq!(defaults["opdsItemsPerPage"], json!(100));
    assert_eq!(defaults["opdsChapterSortOrder"], json!("DESC"));
    assert_eq!(defaults["opdsCbzMimetype"], json!("MODERN"));
    assert_eq!(defaults["koreaderSyncChecksumMethod"], json!("BINARY"));
    assert_eq!(defaults["koreaderSyncStrategyForward"], json!("PROMPT"));
    assert_eq!(defaults["koreaderSyncStrategyBackward"], json!("DISABLED"));
    assert_eq!(
        defaults["koreaderSyncPercentageTolerance"],
        json!(0.000_000_000_000_001)
    );
    assert_eq!(defaults["serveConversions"], json!({}));
    assert_eq!(defaults["syncInterval"], json!("0s"));
    assert_eq!(defaults["syncDataManga"], json!(true));
    assert!(matches!(
        setting("serveConversions").kind,
        SettingKind::Conversions
    ));
}

#[test]
fn user_setting_validators_match_the_original() {
    assert_eq!(
        settings::validate("autoDownloadNewChaptersLimit", Some(&json!(-1))),
        Some("Value must be at least 0".to_owned())
    );
    assert_eq!(
        settings::validate("opdsItemsPerPage", Some(&json!(5))),
        Some("Value must be at least 10".to_owned())
    );
    assert_eq!(
        settings::validate("opdsItemsPerPage", Some(&json!(5001))),
        Some("Value must not exceed 5000".to_owned())
    );
    assert_eq!(
        settings::validate("opdsItemsPerPage", Some(&json!(10))),
        None
    );
    assert_eq!(
        settings::validate(
            "koreaderSyncPercentageTolerance",
            Some(&json!(0.000_000_000_000_000_1))
        ),
        Some("Value must be at least 0.000000000000001".to_owned())
    );
    assert_eq!(
        settings::validate("koreaderSyncPercentageTolerance", Some(&json!(1.5))),
        Some("Value must not exceed 1.0".to_owned())
    );
    assert_eq!(
        settings::validate("koreaderSyncPercentageTolerance", Some(&json!(1.0))),
        None
    );
    assert_eq!(
        settings::validate("excludeUnreadChapters", Some(&json!(false))),
        None
    );
    assert_eq!(settings::validate("notASetting", Some(&json!(1))), None);
    let errors = settings::validate_values(
        &BTreeMap::from([
            ("opdsItemsPerPage".to_owned(), json!(5)),
            ("syncYomiHost".to_owned(), Value::Null),
        ]),
        Some(false),
    );
    assert_eq!(
        errors,
        vec!["opdsItemsPerPage: Value must be at least 10".to_owned()]
    );
}

#[tokio::test]
async fn value_falls_back_to_default() {
    let (conn, _dir) = fresh("defaults").await;
    assert_eq!(value(&conn, 1, "opdsItemsPerPage").await, json!(100));
    assert_eq!(value(&conn, 1, "excludeUnreadChapters").await, json!(true));
}

#[tokio::test]
async fn set_creates_override() {
    let (conn, _dir) = fresh("override").await;
    seed_user(&conn, 2, "u2", 0).await;
    set_value(&conn, 2, "opdsItemsPerPage", json!(250)).await;
    assert_eq!(value(&conn, 2, "opdsItemsPerPage").await, json!(250));
    let mut rows = conn
        .query(
            "SELECT value FROM usersettings WHERE user_id = 2 AND key = 'opdsItemsPerPage'",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "250");
}

#[tokio::test]
async fn per_user_isolation() {
    let (conn, _dir) = fresh("isolation").await;
    seed_user(&conn, 2, "u2", 0).await;
    seed_user(&conn, 3, "u3", 0).await;
    set_value(&conn, 2, "opdsItemsPerPage", json!(250)).await;
    assert_eq!(value(&conn, 2, "opdsItemsPerPage").await, json!(250));
    assert_eq!(value(&conn, 3, "opdsItemsPerPage").await, json!(100));
}

#[tokio::test]
async fn reset_re_syncs_to_default() {
    let (conn, _dir) = fresh("reset").await;
    seed_user(&conn, 2, "u2", 0).await;
    set_value(&conn, 2, "opdsItemsPerPage", json!(250)).await;
    settings::reset(&conn, 2, setting("opdsItemsPerPage"))
        .await
        .unwrap();
    assert_eq!(value(&conn, 2, "opdsItemsPerPage").await, json!(100));
    assert_eq!(
        count(
            &conn,
            "SELECT count(*) FROM usersettings WHERE user_id = 2 AND key = 'opdsItemsPerPage'"
        )
        .await,
        0
    );
}

#[tokio::test]
async fn reset_all_clears_all_overrides() {
    let (conn, _dir) = fresh("resetall").await;
    seed_user(&conn, 2, "u2", 0).await;
    set_value(&conn, 2, "opdsItemsPerPage", json!(250)).await;
    set_value(&conn, 2, "excludeUnreadChapters", json!(false)).await;
    settings::reset_all(&conn, 2).await.unwrap();
    assert_eq!(value(&conn, 2, "opdsItemsPerPage").await, json!(100));
    assert_eq!(value(&conn, 2, "excludeUnreadChapters").await, json!(true));
    assert_eq!(
        count(&conn, "SELECT count(*) FROM usersettings WHERE user_id = 2").await,
        0
    );
}

#[tokio::test]
async fn set_rejects_invalid_value() {
    let (conn, _dir) = fresh("invalid").await;
    seed_user(&conn, 2, "u2", 0).await;
    let error = settings::set(&conn, 2, setting("opdsItemsPerPage"), &json!(5))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Invalid value for opdsItemsPerPage")
    );
    assert_eq!(value(&conn, 2, "opdsItemsPerPage").await, json!(100));
    assert_eq!(
        count(&conn, "SELECT count(*) FROM usersettings WHERE user_id = 2").await,
        0
    );
}

#[tokio::test]
async fn stored_value_that_fails_validation_falls_back_to_default() {
    let (conn, _dir) = fresh("stale").await;
    seed_user(&conn, 2, "u2", 0).await;
    conn.execute(
        "INSERT INTO usersettings (user_id, key, value) VALUES (2, 'opdsItemsPerPage', '5')",
        (),
    )
    .await
    .unwrap();
    assert_eq!(value(&conn, 2, "opdsItemsPerPage").await, json!(100));
}

#[tokio::test]
async fn primitive_and_enum_round_trip() {
    let (conn, _dir) = fresh("roundtrip").await;
    seed_user(&conn, 2, "u2", 0).await;
    set_value(&conn, 2, "excludeUnreadChapters", json!(false)).await;
    set_value(&conn, 2, "autoDownloadNewChaptersLimit", json!(42)).await;
    set_value(&conn, 2, "koreaderSyncPercentageTolerance", json!(0.5)).await;
    set_value(&conn, 2, "opdsChapterSortOrder", json!("ASC")).await;
    assert_eq!(value(&conn, 2, "excludeUnreadChapters").await, json!(false));
    assert_eq!(
        value(&conn, 2, "autoDownloadNewChaptersLimit").await,
        json!(42)
    );
    assert_eq!(
        value(&conn, 2, "koreaderSyncPercentageTolerance").await,
        json!(0.5)
    );
    assert_eq!(value(&conn, 2, "opdsChapterSortOrder").await, json!("ASC"));
    assert_eq!(
        settings::encode(setting("koreaderSyncPercentageTolerance"), &json!(0.5)).unwrap(),
        "0.5"
    );
}

#[tokio::test]
async fn serve_conversions_round_trip() {
    let (conn, _dir) = fresh("conversions").await;
    seed_user(&conn, 2, "u2", 0).await;
    let encoded = fixture_map(SETTINGS_ENCODE);
    let conversions = settings::decode(setting("serveConversions"), &encoded["map-two"]).unwrap();
    settings::set(&conn, 2, setting("serveConversions"), &conversions)
        .await
        .unwrap();
    let read = value(&conn, 2, "serveConversions").await;
    assert_eq!(read, conversions);
    assert_eq!(
        canonical_conversions(&read),
        fixture_map(SETTINGS_DECODE)["map-two"]
    );
}

fn backfill_config() -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("excludeUnreadChapters".to_owned(), json!(false)),
        ("opdsItemsPerPage".to_owned(), json!(250)),
        ("opdsChapterSortOrder".to_owned(), json!("ASC")),
        ("syncInterval".to_owned(), json!("12h")),
        ("syncYomiHost".to_owned(), json!("https://sync.example.com")),
        (
            "serveConversions".to_owned(),
            json!({"image/webp": {"target": "image/jpeg", "headers": {"X-Test": "value"}}}),
        ),
    ])
}

async fn assert_backfilled(conn: &Connection) {
    assert_eq!(value(conn, 1, "excludeUnreadChapters").await, json!(false));
    assert_eq!(value(conn, 1, "opdsItemsPerPage").await, json!(250));
    assert_eq!(value(conn, 1, "opdsChapterSortOrder").await, json!("ASC"));
    assert_eq!(value(conn, 1, "syncInterval").await, json!("12h"));
    assert_eq!(
        value(conn, 1, "syncYomiHost").await,
        json!("https://sync.example.com")
    );
    let conversions = value(conn, 1, "serveConversions").await;
    let webp = conversions.get("image/webp").unwrap();
    assert_eq!(webp.get("target").unwrap(), &json!("image/jpeg"));
    assert_eq!(webp.get("headers").unwrap(), &json!({"X-Test": "value"}));
    assert_eq!(
        count(conn, "SELECT count(*) FROM usersettings WHERE user_id = 1").await,
        6
    );
}

#[tokio::test]
async fn save_captures_user_set_values() {
    let (conn, dir) = fresh("backfill-save").await;
    backfill::save_user_settings_backfill_file(&dir, &backfill_config()).unwrap();
    let file = dir.join(backfill::USER_SETTINGS_BACKFILL_FILENAME);
    assert!(file.exists());
    let parsed: BTreeMap<String, Value> =
        serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    for key in backfill_config().keys() {
        assert!(parsed.contains_key(key), "{key} missing");
    }
    backfill::apply_user_settings_backfill_file(&dir, &conn)
        .await
        .unwrap();
    assert_backfilled(&conn).await;
    assert!(!file.exists());
}

#[tokio::test]
async fn save_skips_unset_settings() {
    let (_conn, dir) = fresh("backfill-skip").await;
    let config = BTreeMap::from([("opdsMarkAsReadOnDownload".to_owned(), json!(true))]);
    backfill::save_user_settings_backfill_file(&dir, &config).unwrap();
    let content =
        std::fs::read_to_string(dir.join(backfill::USER_SETTINGS_BACKFILL_FILENAME)).unwrap();
    assert!(content.contains("\"opdsMarkAsReadOnDownload\""));
    assert!(!content.contains("\"opdsSkipChapterMetadataFeed\""));
}

#[tokio::test]
async fn apply_without_file_is_noop() {
    let (conn, dir) = fresh("backfill-none").await;
    assert!(!dir.join(backfill::USER_SETTINGS_BACKFILL_FILENAME).exists());
    backfill::apply_user_settings_backfill_file(&dir, &conn)
        .await
        .unwrap();
    assert_eq!(value(&conn, 1, "opdsItemsPerPage").await, json!(100));
    assert_eq!(
        count(&conn, "SELECT count(*) FROM usersettings WHERE user_id = 1").await,
        0
    );
}

#[tokio::test]
async fn apply_is_idempotent() {
    let (conn, dir) = fresh("backfill-idempotent").await;
    let config = BTreeMap::from([
        ("excludeNotStarted".to_owned(), json!(false)),
        ("opdsItemsPerPage".to_owned(), json!(150)),
    ]);
    backfill::save_user_settings_backfill_file(&dir, &config).unwrap();
    backfill::apply_user_settings_backfill_file(&dir, &conn)
        .await
        .unwrap();
    backfill::apply_user_settings_backfill_file(&dir, &conn)
        .await
        .unwrap();
    assert_eq!(value(&conn, 1, "excludeNotStarted").await, json!(false));
    assert_eq!(value(&conn, 1, "opdsItemsPerPage").await, json!(150));
}

#[tokio::test]
async fn apply_kotlin_rendered_backfill_file() {
    let (conn, dir) = fresh("backfill-kotlin").await;
    std::fs::write(
        dir.join(backfill::USER_SETTINGS_BACKFILL_FILENAME),
        BACKFILL,
    )
    .unwrap();
    backfill::apply_user_settings_backfill_file(&dir, &conn)
        .await
        .unwrap();
    assert_eq!(value(&conn, 1, "excludeUnreadChapters").await, json!(false));
    assert_eq!(value(&conn, 1, "opdsItemsPerPage").await, json!(250));
    assert_eq!(value(&conn, 1, "opdsChapterSortOrder").await, json!("ASC"));
    assert_eq!(value(&conn, 1, "syncInterval").await, json!("12h"));
    assert_eq!(
        value(&conn, 1, "syncYomiHost").await,
        json!("https://sync.example.com/ünicode 😀")
    );
    let conversions = value(&conn, 1, "serveConversions").await;
    assert_eq!(conversions["image/webp"]["target"], json!("image/jpeg"));
    assert_eq!(
        conversions["image/webp"]["headers"]["X-Test"],
        json!("value")
    );
    assert_eq!(
        count(&conn, "SELECT count(*) FROM usersettings WHERE user_id = 1").await,
        6
    );
    assert!(!dir.join(backfill::USER_SETTINGS_BACKFILL_FILENAME).exists());
}

#[tokio::test]
async fn global_meta_modify_and_read() {
    let (conn, _dir) = fresh("meta").await;
    seed_user(&conn, 2, "u2", 0).await;
    meta::modify_meta(&conn, 2, "theme", "därk 😀")
        .await
        .unwrap();
    meta::modify_meta(&conn, 2, "theme", "light").await.unwrap();
    let mut more = BTreeMap::new();
    more.insert("empty".to_owned(), String::new());
    more.insert("paste".to_owned(), "a=b".to_owned());
    meta::modify_metas(&conn, 2, &more).await.unwrap();
    let read = meta::get_meta_map(&conn, 2).await.unwrap();
    assert_eq!(read.get("theme").unwrap(), "light");
    assert_eq!(read.get("empty").unwrap(), "");
    assert_eq!(read.get("paste").unwrap(), "a=b");
    assert_eq!(read.len(), 3);
    assert!(meta::get_meta_map(&conn, 3).await.unwrap().is_empty());
    meta::modify_metas(&conn, 2, &BTreeMap::new())
        .await
        .unwrap();
}

#[tokio::test]
async fn session_version_current_and_bump() {
    let (conn, _dir) = fresh("session").await;
    seed_user(&conn, 2, "u2", 4).await;
    assert_eq!(session::current(&conn, 2).await.unwrap(), 4);
    session::bump(&conn, 2).await.unwrap();
    assert_eq!(session::current(&conn, 2).await.unwrap(), 5);
    session::bump(&conn, 2).await.unwrap();
    assert_eq!(session::current(&conn, 2).await.unwrap(), 6);
    assert!(session::current(&conn, 99).await.is_err());
}

async fn seed_jwt_user(conn: &Connection) {
    seed_user(conn, 42, "jwtuser", 7).await;
    seed_role(conn, 42, UserRole::User).await;
    seed_permission(conn, 42, UserPermission::DownloadChapters).await;
    seed_permission(conn, 42, UserPermission::AccessNsfw).await;
}

#[tokio::test]
async fn kotlin_access_token_verifies() {
    let (conn, dir) = fresh("jwt-access").await;
    seed_jwt_user(&conn).await;
    let cfg = config(&dir);
    let user = jwt::verify_jwt(&conn, &cfg, SECRET, JWT_ACCESS.trim()).await;
    assert_eq!(
        user,
        UserType::User {
            id: 42,
            permissions: [UserPermission::DownloadChapters, UserPermission::AccessNsfw]
                .into_iter()
                .collect(),
            roles: [UserRole::User].into_iter().collect(),
        }
    );
}

#[tokio::test]
async fn kotlin_admin_token_verifies_as_admin() {
    let (conn, dir) = fresh("jwt-admin").await;
    let cfg = config(&dir);
    let user = jwt::verify_jwt(&conn, &cfg, SECRET, JWT_ADMIN.trim()).await;
    assert_eq!(
        user,
        UserType::Admin {
            id: 1,
            roles: [UserRole::Admin, UserRole::User].into_iter().collect(),
        }
    );
    assert!(user.is_admin());
    assert!(user.has_permission(UserPermission::ManageUsers));
}

#[tokio::test]
async fn invalid_tokens_resolve_to_visitor() {
    let (conn, dir) = fresh("jwt-invalid").await;
    seed_jwt_user(&conn).await;
    let cfg = config(&dir);
    for token in [
        JWT_EXPIRED,
        JWT_WRONG_AUDIENCE,
        JWT_FOREIGN,
        JWT_NO_VERSION,
        JWT_REFRESH,
        "not-a-token",
        "",
    ] {
        assert_eq!(
            jwt::verify_jwt(&conn, &cfg, SECRET, token.trim()).await,
            UserType::Visitor,
            "{token}"
        );
    }
}

#[tokio::test]
async fn unknown_claim_values_are_filtered() {
    let (conn, dir) = fresh("jwt-unknown").await;
    seed_jwt_user(&conn).await;
    let cfg = config(&dir);
    let user = jwt::verify_jwt(&conn, &cfg, SECRET, JWT_UNKNOWN_ROLE.trim()).await;
    assert_eq!(
        user,
        UserType::User {
            id: 42,
            permissions: [UserPermission::DownloadChapters].into_iter().collect(),
            roles: [UserRole::User].into_iter().collect(),
        }
    );
}

#[tokio::test]
async fn refresh_token_mints_a_new_access_token() {
    let (conn, dir) = fresh("jwt-refresh").await;
    seed_jwt_user(&conn).await;
    let cfg = config(&dir);
    let access = jwt::refresh_jwt(&conn, &cfg, SECRET, JWT_REFRESH.trim())
        .await
        .unwrap();
    let user = jwt::verify_jwt(&conn, &cfg, SECRET, &access).await;
    assert!(matches!(user, UserType::User { id: 42, .. }));
}

#[tokio::test]
async fn refresh_rejects_stale_access_and_wrong_audience() {
    let (conn, dir) = fresh("jwt-refresh-errors").await;
    seed_jwt_user(&conn).await;
    let cfg = config(&dir);
    assert!(
        jwt::refresh_jwt(&conn, &cfg, SECRET, JWT_ACCESS.trim())
            .await
            .unwrap_err()
            .to_string()
            .contains("Cannot use access token to refresh")
    );
    cfg.set("jwtAudience", &json!("different")).unwrap();
    assert!(
        jwt::refresh_jwt(&conn, &cfg, SECRET, JWT_REFRESH.trim())
            .await
            .unwrap_err()
            .to_string()
            .contains("different audience")
    );
}

#[tokio::test]
async fn refresh_rejects_a_bumped_session_version() {
    let (conn, dir) = fresh("jwt-refresh-stale").await;
    seed_jwt_user(&conn).await;
    let cfg = config(&dir);
    session::bump(&conn, 42).await.unwrap();
    assert!(
        jwt::refresh_jwt(&conn, &cfg, SECRET, JWT_REFRESH.trim())
            .await
            .unwrap_err()
            .to_string()
            .contains("password change")
    );
}

#[tokio::test]
async fn generated_tokens_round_trip() {
    let (conn, dir) = fresh("jwt-generate").await;
    seed_jwt_user(&conn).await;
    let cfg = config(&dir);
    let JwtTokens {
        access_token,
        refresh_token,
    } = jwt::generate_jwt(&conn, &cfg, SECRET, 42).await.unwrap();
    let access = jwt::verify_jwt(&conn, &cfg, SECRET, &access_token).await;
    let UserType::User {
        id,
        permissions,
        roles,
    } = access
    else {
        panic!("expected a user");
    };
    let mut permissions: Vec<_> = permissions.iter().collect();
    permissions.sort_by_key(|p| p.name());
    assert_eq!(id, 42);
    assert_eq!(
        permissions,
        vec![UserPermission::AccessNsfw, UserPermission::DownloadChapters]
    );
    assert_eq!(roles.iter().collect::<Vec<_>>(), vec![UserRole::User]);
    let refreshed = jwt::refresh_jwt(&conn, &cfg, SECRET, &refresh_token)
        .await
        .unwrap();
    assert!(matches!(
        jwt::verify_jwt(&conn, &cfg, SECRET, &refreshed).await,
        UserType::User { id: 42, .. }
    ));
    assert_eq!(
        jwt::verify_jwt(&conn, &cfg, SECRET, &refresh_token).await,
        UserType::Visitor
    );
}

#[tokio::test]
async fn stale_access_token_after_session_bump_resolves_to_visitor() {
    let (conn, dir) = fresh("jwt-stale").await;
    let cfg = config(&dir);
    let tokens = jwt::generate_jwt(&conn, &cfg, SECRET, 1).await.unwrap();
    session::bump(&conn, 1).await.unwrap();
    assert_eq!(
        jwt::verify_jwt(&conn, &cfg, SECRET, &tokens.access_token).await,
        UserType::Visitor
    );
}

#[tokio::test]
async fn user_context_parses_bearer_cookie_and_query() {
    let (conn, dir) = fresh("jwt-context").await;
    seed_jwt_user(&conn).await;
    let cfg = config(&dir);
    cfg.set("authMode", &json!("UI_LOGIN")).unwrap();
    let bearer = format!("Bearer {}", JWT_ACCESS.trim());
    let user =
        jwt::get_user_from_context(&conn, &cfg, SECRET, Some(&bearer), None, None, None).await;
    assert!(matches!(user, UserType::User { id: 42, .. }));
    let user = jwt::get_user_from_context(
        &conn,
        &cfg,
        SECRET,
        None,
        Some(JWT_ACCESS.trim()),
        None,
        None,
    )
    .await;
    assert!(matches!(user, UserType::User { id: 42, .. }));
    let user = jwt::get_user_from_context(
        &conn,
        &cfg,
        SECRET,
        None,
        None,
        Some(JWT_ACCESS.trim()),
        None,
    )
    .await;
    assert!(matches!(user, UserType::User { id: 42, .. }));
    let user = jwt::get_user_from_context(&conn, &cfg, SECRET, None, None, None, None).await;
    assert_eq!(user, UserType::Visitor);
}

#[tokio::test]
async fn non_ui_login_mode_resolves_to_admin_without_token() {
    let (conn, dir) = fresh("jwt-non-ui").await;
    let cfg = config(&dir);
    cfg.set("authMode", &json!("BASIC_AUTH")).unwrap();
    assert_eq!(
        jwt::get_user_from_context(&conn, &cfg, SECRET, None, None, None, None).await,
        UserType::admin(1)
    );
    assert_eq!(
        jwt::get_user_from_token(&conn, &cfg, SECRET, None).await,
        UserType::admin(1)
    );
}

#[tokio::test]
async fn simple_login_checks_the_session_username() {
    let (conn, dir) = fresh("jwt-simple").await;
    let cfg = config(&dir);
    cfg.set("authMode", &json!("SIMPLE_LOGIN")).unwrap();
    cfg.set("authUsername", &json!("bob")).unwrap();
    assert_eq!(
        jwt::get_user_from_context(&conn, &cfg, SECRET, None, None, None, Some("bob")).await,
        UserType::admin(1)
    );
    assert_eq!(
        jwt::get_user_from_context(&conn, &cfg, SECRET, None, None, None, Some("alice")).await,
        UserType::Visitor
    );
    assert_eq!(
        jwt::get_user_from_context(&conn, &cfg, SECRET, None, None, None, None).await,
        UserType::Visitor
    );
}

#[test]
fn token_from_request_precedence_matches_the_original() {
    assert_eq!(
        jwt::token_from_request(Some("Bearer abc"), Some("cookie"), Some("query")),
        Some("abc".to_owned())
    );
    assert_eq!(
        jwt::token_from_request(Some("raw"), Some("cookie"), Some("query")),
        Some("raw".to_owned())
    );
    assert_eq!(
        jwt::token_from_request(Some(""), Some("cookie"), Some("query")),
        Some(String::new())
    );
    assert_eq!(
        jwt::token_from_request(None, Some("cookie"), Some("query")),
        Some("cookie".to_owned())
    );
    assert_eq!(
        jwt::token_from_request(None, None, Some("query")),
        Some("query".to_owned())
    );
    assert_eq!(jwt::token_from_request(None, None, None), None);
}

#[test]
fn basic_fallback_requires_a_validated_request() {
    assert_eq!(
        jwt::require_user_with_basic_fallback(&UserType::Visitor, true).unwrap(),
        1
    );
    assert!(jwt::require_user_with_basic_fallback(&UserType::Visitor, false).is_err());
    assert_eq!(
        jwt::require_user_with_basic_fallback(
            &UserType::User {
                id: 5,
                permissions: super::role::PermissionMask::EMPTY,
                roles: super::role::RoleMask::USER,
            },
            false
        )
        .unwrap(),
        5
    );
}

#[tokio::test]
async fn jwt_cache_invalidates_on_expiry_logout_and_password_change() {
    let (conn, dir) = fresh("jwt-cache-invalidation").await;
    seed_jwt_user(&conn).await;
    let cfg = config(&dir);
    let secret = format!("cache-secret-{}", uuid::Uuid::new_v4());

    let tokens = jwt::generate_jwt(&conn, &cfg, &secret, 42).await.unwrap();
    assert!(matches!(
        jwt::verify_jwt(&conn, &cfg, &secret, &tokens.access_token).await,
        UserType::User { id: 42, .. }
    ));
    assert!(jwt::is_cached(&cfg, &secret, &tokens.access_token));

    session::bump(&conn, 42).await.unwrap();
    assert!(!jwt::is_cached(&cfg, &secret, &tokens.access_token));
    assert_eq!(
        jwt::verify_jwt(&conn, &cfg, &secret, &tokens.access_token).await,
        UserType::Visitor
    );

    let tokens_after_bump = jwt::generate_jwt(&conn, &cfg, &secret, 42).await.unwrap();
    assert!(matches!(
        jwt::verify_jwt(&conn, &cfg, &secret, &tokens_after_bump.access_token).await,
        UserType::User { id: 42, .. }
    ));
    assert!(jwt::is_cached(
        &cfg,
        &secret,
        &tokens_after_bump.access_token
    ));
    let recovery = code::create_recovery_code(&conn, 42, 1).await.unwrap();
    code::redeem_recovery_code(&conn, &recovery.code, "new-secret-pw")
        .await
        .unwrap();
    assert!(!jwt::is_cached(
        &cfg,
        &secret,
        &tokens_after_bump.access_token
    ));
    assert_eq!(
        jwt::verify_jwt(&conn, &cfg, &secret, &tokens_after_bump.access_token).await,
        UserType::Visitor
    );

    cfg.set("jwtTokenExpiry", &json!("1s")).unwrap();
    let short_lived = jwt::generate_jwt(&conn, &cfg, &secret, 42).await.unwrap();
    assert!(matches!(
        jwt::verify_jwt(&conn, &cfg, &secret, &short_lived.access_token).await,
        UserType::User { id: 42, .. }
    ));
    assert!(jwt::is_cached(&cfg, &secret, &short_lived.access_token));
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    assert_eq!(
        jwt::verify_jwt_cached(&cfg, &secret, &short_lived.access_token),
        None
    );
    assert_eq!(
        jwt::verify_jwt(&conn, &cfg, &secret, &short_lived.access_token).await,
        UserType::Visitor
    );
}

#[test]
fn auth_mode_parses_config_values() {
    assert_eq!(AuthMode::parse("NONE"), AuthMode::None);
    assert_eq!(AuthMode::parse("BASIC_AUTH"), AuthMode::BasicAuth);
    assert_eq!(AuthMode::parse("SIMPLE_LOGIN"), AuthMode::SimpleLogin);
    assert_eq!(AuthMode::parse("UI_LOGIN"), AuthMode::UiLogin);
    assert_eq!(AuthMode::parse("other"), AuthMode::None);
}

#[test]
fn generated_secrets_are_base64_of_32_bytes() {
    let secret = jwt::generate_secret();
    assert_eq!(secret.len(), 44);
    assert!(secret.ends_with('='));
    assert_ne!(jwt::generate_secret(), secret);
}

#[test]
fn code_generation_is_128_bit_uppercase_hex() {
    let code = code::generate_code();
    assert_eq!(code.len(), 32);
    assert!(code.chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(code.to_uppercase(), code);
    assert_ne!(code, code::generate_code());
}

async fn new_user(conn: &Connection, username: &str) -> i64 {
    code::create_user(conn, username, "password", None)
        .await
        .unwrap()
}

#[tokio::test]
async fn recovery_code_lifecycle() {
    let (conn, _dir) = fresh("code-recovery").await;
    let user_id = new_user(&conn, "recovery-user").await;
    let issued = code::create_recovery_code(&conn, user_id, 1).await.unwrap();
    assert_eq!(issued.code.len(), 32);
    let created = conn
        .query(
            "SELECT created_at FROM usercode WHERE user_id = ?1",
            (user_id,),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<i64>(0)
        .unwrap();
    assert_eq!(issued.expires_at - created, code::RECOVERY_TTL_SECONDS);
    let outstanding = code::list_outstanding_codes(&conn, Some(user_id))
        .await
        .unwrap();
    assert_eq!(outstanding.len(), 1);
    assert_eq!(outstanding[0].purpose, UserCodePurpose::Recovery);
    assert_eq!(outstanding[0].user, Some(user_id));
    assert_eq!(outstanding[0].permissions, None);
    let recovered = code::redeem_recovery_code(&conn, &issued.code, "nëw-password 😀")
        .await
        .unwrap();
    assert_eq!(recovered, user_id);
    assert_eq!(session::current(&conn, user_id).await.unwrap(), 1);
    let mut rows = conn
        .query("SELECT password FROM useraccount WHERE id = ?1", (user_id,))
        .await
        .unwrap();
    let hash = rows
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<String>(0)
        .unwrap();
    assert!(bcrypt::verify(&hash, "nëw-password 😀").await);
    assert!(
        code::redeem_recovery_code(&conn, &issued.code, "again")
            .await
            .is_err()
    );
    assert_eq!(
        code::list_outstanding_codes(&conn, Some(user_id))
            .await
            .unwrap(),
        Vec::new()
    );
}

#[tokio::test]
async fn recovery_rejects_admin_and_missing_users() {
    let (conn, _dir) = fresh("code-recovery-reject").await;
    assert!(
        code::create_recovery_code(&conn, 1, 1)
            .await
            .unwrap_err()
            .to_string()
            .contains("built-in admin")
    );
    assert!(
        code::create_recovery_code(&conn, 99, 1)
            .await
            .unwrap_err()
            .to_string()
            .contains("User not found")
    );
}

#[tokio::test]
async fn only_one_outstanding_recovery_code_per_user() {
    let (conn, _dir) = fresh("code-recovery-single").await;
    let user_id = new_user(&conn, "single").await;
    let first = code::create_recovery_code(&conn, user_id, 1).await.unwrap();
    let second = code::create_recovery_code(&conn, user_id, 1).await.unwrap();
    let outstanding = code::list_outstanding_codes(&conn, Some(user_id))
        .await
        .unwrap();
    assert_eq!(outstanding.len(), 1);
    assert!(
        code::redeem_recovery_code(&conn, &first.code, "x")
            .await
            .is_err()
    );
    assert_eq!(
        code::redeem_recovery_code(&conn, &second.code, "x")
            .await
            .unwrap(),
        user_id
    );
}

#[tokio::test]
async fn registration_code_with_permissions_creates_user() {
    let (conn, _dir) = fresh("code-registration").await;
    let issued =
        code::create_registration_code(&conn, 1, Some(&[UserPermission::DownloadChapters]))
            .await
            .unwrap();
    let mut rows = conn
        .query(
            "SELECT id, created_at, expires_at, has_permissions FROM usercode",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let code_id = row.get::<i64>(0).unwrap();
    assert_eq!(
        row.get::<i64>(2).unwrap() - row.get::<i64>(1).unwrap(),
        code::REGISTRATION_TTL_SECONDS
    );
    assert_eq!(row.get::<i64>(3).unwrap(), 1);
    let outstanding = code::list_outstanding_codes(&conn, None).await.unwrap();
    assert_eq!(
        outstanding[0].permissions,
        Some(vec![UserPermission::DownloadChapters])
    );
    let user_id = code::redeem_registration_code(&conn, &issued.code, "new-user", "pw")
        .await
        .unwrap();
    assert_eq!(user_id, 33);
    assert!(
        has_permission_for_user(&conn, user_id, UserPermission::DownloadChapters)
            .await
            .unwrap()
    );
    assert!(
        !has_permission_for_user(&conn, user_id, UserPermission::AccessNsfw)
            .await
            .unwrap()
    );
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM userpermissions WHERE user_id = {user_id}")
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM userroles WHERE user_id = {user_id} AND role = 'USER'")
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM category WHERE user_id = {user_id} AND is_default_category = 1 AND name = 'Default' AND is_default = 1")
        )
        .await,
        1
    );
    let audit = conn
        .query("SELECT user_id FROM usercode WHERE id = ?1", (code_id,))
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<Option<i64>>(0)
        .unwrap();
    assert_eq!(audit, Some(user_id));
}

#[tokio::test]
async fn registration_code_permission_sets() {
    let (conn, _dir) = fresh("code-registration-perms").await;
    let empty = code::create_registration_code(&conn, 1, Some(&[]))
        .await
        .unwrap();
    let empty_user = code::redeem_registration_code(&conn, &empty.code, "empty", "pw")
        .await
        .unwrap();
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM userpermissions WHERE user_id = {empty_user}")
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM usercode WHERE id = (SELECT max(id) FROM usercode) AND has_permissions = 1 AND user_id = {empty_user}")
        )
        .await,
        1
    );
    let default = code::create_registration_code(&conn, 1, None)
        .await
        .unwrap();
    let default_user = code::redeem_registration_code(&conn, &default.code, "default", "pw")
        .await
        .unwrap();
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM userpermissions WHERE user_id = {default_user}")
        )
        .await,
        4
    );
    for permission in UserPermission::default_permissions() {
        assert!(
            has_permission_for_user(&conn, default_user, permission)
                .await
                .unwrap()
        );
    }
}

#[tokio::test]
async fn registration_rejects_existing_username_case_insensitively() {
    let (conn, _dir) = fresh("code-registration-dup").await;
    new_user(&conn, "Alice").await;
    let issued = code::create_registration_code(&conn, 1, None)
        .await
        .unwrap();
    for name in ["alice", "ALICE", "Älice"] {
        let result = code::redeem_registration_code(&conn, &issued.code, name, "pw").await;
        if name == "Älice" {
            assert!(result.is_ok());
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("Username already exists")
            );
        }
    }
}

#[tokio::test]
async fn list_outstanding_skips_expired_and_consumed_codes() {
    let (conn, _dir) = fresh("code-list").await;
    let issued = code::create_registration_code(&conn, 1, None)
        .await
        .unwrap();
    assert_eq!(
        code::list_outstanding_codes(&conn, None)
            .await
            .unwrap()
            .len(),
        1
    );
    conn.execute("UPDATE usercode SET expires_at = 0", ())
        .await
        .unwrap();
    assert_eq!(
        code::list_outstanding_codes(&conn, None).await.unwrap(),
        Vec::new()
    );
    assert!(
        code::redeem_registration_code(&conn, &issued.code, "late", "pw")
            .await
            .is_err()
    );
    conn.execute("UPDATE usercode SET expires_at = 4102444800", ())
        .await
        .unwrap();
    assert_eq!(
        code::list_outstanding_codes(&conn, None)
            .await
            .unwrap()
            .len(),
        1
    );
    code::revoke_code(&conn, 1).await.unwrap();
    assert_eq!(
        code::list_outstanding_codes(&conn, None).await.unwrap(),
        Vec::new()
    );
    assert!(code::revoke_code(&conn, 1).await.is_err());
}

#[tokio::test]
async fn create_user_validates_username() {
    let (conn, _dir) = fresh("code-username").await;
    for blank in ["", " ", "\u{00A0}", "\t\n"] {
        assert!(
            code::create_user(&conn, blank, "pw", None)
                .await
                .unwrap_err()
                .to_string()
                .contains("blank")
        );
    }
    let long = "a".repeat(65);
    assert!(
        code::create_user(&conn, &long, "pw", None)
            .await
            .unwrap_err()
            .to_string()
            .contains("too long")
    );
    let exact = "a".repeat(64);
    assert!(code::create_user(&conn, &exact, "pw", None).await.is_ok());
    let emoji = "😀".repeat(32);
    assert!(code::create_user(&conn, &emoji, "pw", None).await.is_ok());
    let too_many = "😀".repeat(33);
    assert!(
        code::create_user(&conn, &too_many, "pw", None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn admin_role_bypasses_permission_checks() {
    let (conn, _dir) = fresh("code-admin-perm").await;
    assert!(
        has_permission_for_user(&conn, 1, UserPermission::ManageUsers)
            .await
            .unwrap()
    );
    let user_id = new_user(&conn, "perm-user").await;
    assert!(
        has_permission_for_user(&conn, user_id, UserPermission::DownloadChapters)
            .await
            .unwrap()
    );
    assert!(
        !has_permission_for_user(&conn, user_id, UserPermission::ManageCache)
            .await
            .unwrap()
    );
}

#[test]
fn global_settings_validators_match_the_original() {
    assert_eq!(
        settings::settings_validate("port", Some(&json!(4567))),
        None
    );
    assert!(settings::settings_validate("port", Some(&json!(0))).is_some());
    assert!(settings::settings_validate("port", Some(&json!(65_536))).is_some());
    assert!(settings::settings_validate("port", Some(&json!("4567"))).is_some());
    assert_eq!(
        settings::settings_validate("ip", Some(&json!("192.168.0.1"))),
        None
    );
    assert!(settings::settings_validate("ip", Some(&json!("999.1.1.1"))).is_some());
    assert_eq!(
        settings::settings_validate("backupTime", Some(&json!("23:59"))),
        None
    );
    assert!(settings::settings_validate("backupTime", Some(&json!("24:00"))).is_some());
    assert_eq!(
        settings::settings_validate("maxLogFileSize", Some(&json!("10MB"))),
        None
    );
    assert!(settings::settings_validate("maxLogFileSize", Some(&json!("10XB"))).is_some());
    assert_eq!(
        settings::settings_validate("webUISubpath", Some(&json!("/manga"))),
        None
    );
    assert!(settings::settings_validate("webUISubpath", Some(&json!("manga"))).is_some());
    assert_eq!(
        settings::settings_validate("jwtTokenExpiry", Some(&json!("5m"))),
        None
    );
    assert!(settings::settings_validate("jwtTokenExpiry", Some(&json!("-1s"))).is_some());
    assert_eq!(
        settings::settings_validate("databaseSchema", Some(&json!("public"))),
        None
    );
    assert!(settings::settings_validate("databaseSchema", Some(&json!(""))).is_some());
    assert_eq!(
        settings::settings_validate("downloadsPath", Some(&json!(""))),
        None
    );
    assert_eq!(
        settings::settings_validate("kcefEnabled", Some(&json!(false))),
        if cfg!(target_os = "macos") {
            Some("KCEF is not supported on MacOS".to_owned())
        } else {
            None
        }
    );
    assert_eq!(
        settings::settings_validate(
            "extensionStores",
            Some(&json!(["https://example.com/index.min.json"]))
        ),
        None
    );
    assert!(settings::settings_validate("extensionStores", Some(&json!([""]))).is_some());
    assert_eq!(
        settings::settings_validate("unknown", Some(&json!(1))),
        None
    );
}

#[tokio::test]
async fn network_changes_refresh_once_per_batch() {
    use crate::extension::apk::fixture::fake_host_client;
    use crate::source::SourceRegistry;
    use std::sync::atomic::Ordering;

    let (_conn, dir) = fresh("network-refresh").await;
    let cfg = config(&dir);
    let registry = SourceRegistry::new();
    let (host, spawns, _) = fake_host_client(dir, Value::Null, std::collections::HashMap::new());
    registry.set_host_client(host.clone());
    host.popular(42, 1).await.unwrap();
    let values = BTreeMap::from([
        ("flareSolverrEnabled".to_owned(), json!(true)),
        ("flareSolverrTimeout".to_owned(), json!(88)),
        ("socksProxyHost".to_owned(), json!("localhost")),
    ]);
    for _ in 0..2 {
        settings::with_host_refresh(&cfg, Some(&registry), || {
            settings::settings_update_all(&cfg, &values).unwrap();
        });
        assert!(host.is_running().await);
        assert_eq!(spawns.load(Ordering::SeqCst), 2);
    }
    settings::with_host_refresh(&cfg, Some(&registry), || cfg.set("port", &json!(5000))).unwrap();
    assert!(host.is_running().await);
    assert_eq!(spawns.load(Ordering::SeqCst), 2);
    settings::with_host_refresh(&cfg, Some(&registry), || cfg.reset()).unwrap();
    assert!(host.is_running().await);
    assert_eq!(spawns.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn settings_update_all_applies_valid_values_only() {
    let (conn, dir) = fresh("settings-update").await;
    let _ = conn;
    let cfg = config(&dir);
    let values = BTreeMap::from([
        ("port".to_owned(), json!(5000)),
        ("ip".to_owned(), json!("999.1.1.1")),
        ("downloadsPath".to_owned(), json!("/definitely/not/here")),
        ("unknownSetting".to_owned(), json!(1)),
    ]);
    settings::settings_update_all(&cfg, &values).unwrap();
    assert_eq!(cfg.get_json("port"), Some(json!(5000)));
    assert_eq!(cfg.get_json("ip"), Some(json!("0.0.0.0")));
    assert_eq!(cfg.get_json("downloadsPath"), Some(json!("")));
}

#[tokio::test]
async fn settings_compat_moves_values_to_the_user() {
    let (conn, _dir) = fresh("settings-compat").await;
    seed_user(&conn, 2, "u2", 0).await;
    assert!(settings::is_moved_to_user_setting("opdsItemsPerPage"));
    assert!(!settings::is_moved_to_user_setting("port"));
    let values = BTreeMap::from([
        ("opdsItemsPerPage".to_owned(), json!(250)),
        ("port".to_owned(), json!(1)),
    ]);
    settings::apply_moved_settings_to_user(&conn, 2, &values)
        .await
        .unwrap();
    assert_eq!(value(&conn, 2, "opdsItemsPerPage").await, json!(250));
    settings::reset_moved_user_settings(&conn, 2).await.unwrap();
    assert_eq!(value(&conn, 2, "opdsItemsPerPage").await, json!(100));
}

#[test]
fn as_map_skips_the_node_id() {
    let values = BTreeMap::from([
        ("id".to_owned(), json!(5)),
        ("port".to_owned(), json!(4567)),
    ]);
    let map = settings::as_map(&values);
    assert_eq!(map.len(), 1);
    assert_eq!(map.get("port"), Some(&json!(4567)));
}

#[tokio::test]
async fn rust_minted_token_matches_the_kotlin_verifiable_fixture() {
    let (conn, dir) = fresh("reverse-token").await;
    let cfg = config(&dir);
    let token = jwt::mint_access_token_at(&conn, &cfg, SECRET, 1, 4_000_000_000)
        .await
        .unwrap();
    assert_eq!(
        token.trim(),
        include_str!("../../tests/fixtures/user/gen/out/rust-access-token.txt").trim()
    );
    let user = jwt::verify_jwt(&conn, &cfg, SECRET, &token).await;
    assert!(user.is_admin());
    assert_eq!(user.require_user().unwrap(), 1);
}

#[test]
fn persisted_secret_is_stored_once_and_reused() {
    let dir = std::env::temp_dir().join(format!("suwayomi-jwt-secret-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let settings = dir.join("settings");
    let first = jwt::persisted_secret(&settings).unwrap();
    let second = jwt::persisted_secret(&settings).unwrap();
    assert_eq!(first, second);
    assert_eq!(first.len(), 44);
    let stored = std::fs::read_to_string(settings.join("jwt.xml")).unwrap();
    assert!(stored.contains(&format!("<entry key=\"jwt_key\">{first}</entry>")));
    std::fs::write(
        settings.join("jwt.xml"),
        "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"no\"?>\n<!DOCTYPE properties SYSTEM \"http://java.sun.com/dtd/properties.dtd\">\n<properties>\n<entry key=\"jwt_key\">bm90IDMyIGJ5dGVz</entry>\n</properties>\n",
    )
    .unwrap();
    let repaired = jwt::persisted_secret(&settings).unwrap();
    assert_ne!(repaired, "bm90IDMyIGJ5dGVz");
    assert_eq!(repaired.len(), 44);
    let _ = std::fs::remove_dir_all(&dir);
}
