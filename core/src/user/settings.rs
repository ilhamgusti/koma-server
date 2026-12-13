use std::collections::{BTreeMap, HashMap};
use std::sync::LazyLock;

use crate::db::Connection;
use hocon::HoconValue;
use serde_json::{Map, Value};

use super::{Error, Result};
use crate::config::ServerConfig;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SettingKind {
    Boolean,
    Integer,
    Double,
    Text,
    Enum(&'static [&'static str]),
    Duration,
    Conversions,
}

#[derive(Clone, Copy, Debug)]
pub struct UserSetting {
    pub key: &'static str,
    pub kind: SettingKind,
    pub default_json: &'static str,
    pub validator: Option<fn(&Value) -> Option<String>>,
}

impl UserSetting {
    #[must_use]
    pub fn default_value(&self) -> Value {
        serde_json::from_str(self.default_json).unwrap_or(Value::Null)
    }
}

const SORT_ORDER: &[&str] = &["ASC", "DESC"];
const CBZ_MEDIA_TYPE: &[&str] = &["MODERN", "LEGACY", "COMPATIBLE"];
const CHECKSUM_METHOD: &[&str] = &["BINARY", "FILENAME"];
const CONFLICT_STRATEGY: &[&str] = &["PROMPT", "KEEP_LOCAL", "KEEP_REMOTE", "DISABLED"];

static USER_SETTINGS: LazyLock<BTreeMap<&'static str, UserSetting>> = LazyLock::new(|| {
    let settings = [
        setting("excludeUnreadChapters", SettingKind::Boolean, "true", None),
        setting("excludeNotStarted", SettingKind::Boolean, "true", None),
        setting("excludeCompleted", SettingKind::Boolean, "true", None),
        setting("updateMangas", SettingKind::Boolean, "false", None),
        setting(
            "autoDownloadNewChapters",
            SettingKind::Boolean,
            "false",
            None,
        ),
        setting(
            "excludeEntryWithUnreadChapters",
            SettingKind::Boolean,
            "true",
            None,
        ),
        setting(
            "autoDownloadNewChaptersLimit",
            SettingKind::Integer,
            "0",
            Some(non_negative_int),
        ),
        setting(
            "autoDownloadIgnoreReUploads",
            SettingKind::Boolean,
            "false",
            None,
        ),
        setting(
            "opdsItemsPerPage",
            SettingKind::Integer,
            "100",
            Some(opds_items_per_page),
        ),
        setting(
            "opdsShowOnlyUnreadChapters",
            SettingKind::Boolean,
            "false",
            None,
        ),
        setting(
            "opdsShowOnlyDownloadedChapters",
            SettingKind::Boolean,
            "false",
            None,
        ),
        setting(
            "opdsChapterSortOrder",
            SettingKind::Enum(SORT_ORDER),
            "\"DESC\"",
            None,
        ),
        setting(
            "opdsMarkAsReadOnDownload",
            SettingKind::Boolean,
            "false",
            None,
        ),
        setting(
            "opdsEnablePageReadProgress",
            SettingKind::Boolean,
            "true",
            None,
        ),
        setting(
            "opdsUseBinaryFileSizes",
            SettingKind::Boolean,
            "false",
            None,
        ),
        setting(
            "opdsCbzMimetype",
            SettingKind::Enum(CBZ_MEDIA_TYPE),
            "\"MODERN\"",
            None,
        ),
        setting(
            "opdsSkipChapterMetadataFeed",
            SettingKind::Boolean,
            "false",
            None,
        ),
        setting(
            "koreaderSyncChecksumMethod",
            SettingKind::Enum(CHECKSUM_METHOD),
            "\"BINARY\"",
            None,
        ),
        setting(
            "koreaderSyncStrategyForward",
            SettingKind::Enum(CONFLICT_STRATEGY),
            "\"PROMPT\"",
            None,
        ),
        setting(
            "koreaderSyncStrategyBackward",
            SettingKind::Enum(CONFLICT_STRATEGY),
            "\"DISABLED\"",
            None,
        ),
        setting(
            "koreaderSyncPercentageTolerance",
            SettingKind::Double,
            "0.000000000000001",
            Some(percentage_tolerance),
        ),
        setting("serveConversions", SettingKind::Conversions, "{}", None),
        setting("syncYomiEnabled", SettingKind::Boolean, "false", None),
        setting("syncInterval", SettingKind::Duration, "\"0s\"", None),
        setting("syncYomiHost", SettingKind::Text, "\"\"", None),
        setting("syncYomiApiKey", SettingKind::Text, "\"\"", None),
        setting("syncDataManga", SettingKind::Boolean, "true", None),
        setting("syncDataChapters", SettingKind::Boolean, "true", None),
        setting("syncDataTracking", SettingKind::Boolean, "true", None),
        setting("syncDataHistory", SettingKind::Boolean, "true", None),
        setting("syncDataCategories", SettingKind::Boolean, "true", None),
    ];
    settings.into_iter().map(|s| (s.key, s)).collect()
});

const fn setting(
    key: &'static str,
    kind: SettingKind,
    default_json: &'static str,
    validator: Option<fn(&Value) -> Option<String>>,
) -> UserSetting {
    UserSetting {
        key,
        kind,
        default_json,
        validator,
    }
}

#[must_use]
pub fn all() -> &'static BTreeMap<&'static str, UserSetting> {
    &USER_SETTINGS
}

#[must_use]
pub fn get(key: &str) -> Option<&'static UserSetting> {
    USER_SETTINGS.get(key)
}

fn non_negative_int(value: &Value) -> Option<String> {
    match value.as_i64() {
        Some(n) if n >= 0 => None,
        _ => Some("Value must be at least 0".to_owned()),
    }
}

fn opds_items_per_page(value: &Value) -> Option<String> {
    match value.as_i64() {
        Some(n) if n < 10 => Some("Value must be at least 10".to_owned()),
        Some(n) if n > 5000 => Some("Value must not exceed 5000".to_owned()),
        Some(_) => None,
        None => Some("Value must be at least 10".to_owned()),
    }
}

fn percentage_tolerance(value: &Value) -> Option<String> {
    match value.as_f64() {
        Some(n) if n < 0.000_000_000_000_001 => {
            Some("Value must be at least 0.000000000000001".to_owned())
        }
        Some(n) if n > 1.0 => Some("Value must not exceed 1.0".to_owned()),
        Some(_) => None,
        None => Some("Value must be at least 0.000000000000001".to_owned()),
    }
}

#[must_use]
pub fn validate(name: &str, value: Option<&Value>) -> Option<String> {
    let setting = get(name)?;
    let validator = setting.validator?;
    let value = value?;
    validator(value)
}

#[must_use]
pub fn validate_values(values: &BTreeMap<String, Value>, ignore_null: Option<bool>) -> Vec<String> {
    values
        .iter()
        .filter(|(_, value)| ignore_null == Some(false) || !value.is_null())
        .filter_map(|(name, value)| {
            validate(name, Some(value)).map(|error| format!("{name}: {error}"))
        })
        .collect()
}

#[must_use]
pub fn as_map(values: &BTreeMap<String, Value>) -> BTreeMap<String, Value> {
    values
        .iter()
        .filter(|(name, _)| name.as_str() != "id")
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

pub fn encode(setting: &UserSetting, value: &Value) -> Result<String> {
    match setting.kind {
        SettingKind::Boolean => value
            .as_bool()
            .map(|b| b.to_string())
            .ok_or_else(|| Error::Decode("expected a boolean".to_owned())),
        SettingKind::Integer => value
            .as_i64()
            .map(|n| n.to_string())
            .ok_or_else(|| Error::Decode("expected an integer".to_owned())),
        SettingKind::Double => value
            .as_f64()
            .map(kotlin_double)
            .ok_or_else(|| Error::Decode("expected a double".to_owned())),
        SettingKind::Text => {
            let text = value
                .as_str()
                .ok_or_else(|| Error::Decode("expected a string".to_owned()))?;
            serde_json::to_string(text).map_err(|e| Error::Decode(e.to_string()))
        }
        SettingKind::Enum(names) => {
            let name = value
                .as_str()
                .ok_or_else(|| Error::Decode("expected an enum name".to_owned()))?;
            if names.contains(&name) {
                Ok(name.to_owned())
            } else {
                Err(Error::Decode(format!("unknown enum value {name}")))
            }
        }
        SettingKind::Duration => {
            let text = value
                .as_str()
                .ok_or_else(|| Error::Decode("expected a duration".to_owned()))?;
            let nanos = parse_duration_nanos(text)?;
            let canonical = duration_to_string(nanos);
            serde_json::to_string(&canonical).map_err(|e| Error::Decode(e.to_string()))
        }
        SettingKind::Conversions => encode_conversions(value),
    }
}

pub fn decode(setting: &UserSetting, raw: &str) -> Result<Value> {
    match setting.kind {
        SettingKind::Boolean => Ok(Value::Bool(raw.eq_ignore_ascii_case("true"))),
        SettingKind::Integer => raw
            .parse::<i64>()
            .map(Value::from)
            .map_err(|e| Error::Decode(e.to_string())),
        SettingKind::Double => raw
            .parse::<f64>()
            .map(Value::from)
            .map_err(|e| Error::Decode(e.to_string())),
        SettingKind::Text => {
            let value = parse_internal(raw)?;
            value
                .as_str()
                .map(|s| Value::String(s.to_owned()))
                .ok_or_else(|| Error::Decode("expected a string".to_owned()))
        }
        SettingKind::Enum(names) => {
            if names.contains(&raw) {
                Ok(Value::String(raw.to_owned()))
            } else {
                Err(Error::Decode(format!("unknown enum value {raw}")))
            }
        }
        SettingKind::Duration => {
            let value = parse_internal(raw)?;
            let text = value
                .as_str()
                .ok_or_else(|| Error::Decode("expected a duration string".to_owned()))?;
            let nanos = parse_duration_nanos(text)?;
            Ok(Value::String(duration_to_string(nanos)))
        }
        SettingKind::Conversions => {
            let value = parse_internal(raw)?;
            let object = value
                .as_object()
                .ok_or_else(|| Error::Decode("expected a conversions object".to_owned()))?;
            let mut out = Map::new();
            for (mime, conversion) in object {
                out.insert(mime.clone(), conversion_from_hocon(conversion)?);
            }
            Ok(Value::Object(out))
        }
    }
}

fn parse_internal(raw: &str) -> Result<HoconValue> {
    hocon::parse(&format!("internal={raw}"))
        .map_err(|e| Error::Decode(e.to_string()))?
        .get("internal")
        .cloned()
        .ok_or_else(|| Error::Decode("missing internal value".to_owned()))
}

fn conversion_from_hocon(value: &HoconValue) -> Result<Value> {
    let object = value
        .as_object()
        .ok_or_else(|| Error::Decode("expected a conversion object".to_owned()))?;
    let mut out = Map::new();
    let target = object
        .get("target")
        .and_then(HoconValue::as_str)
        .ok_or_else(|| Error::Decode("conversion is missing target".to_owned()))?;
    out.insert("target".to_owned(), Value::String(target.to_owned()));
    if let Some(level) = object.get("compressionLevel") {
        let level = level
            .as_f64()
            .ok_or_else(|| Error::Decode("invalid compressionLevel".to_owned()))?;
        out.insert("compressionLevel".to_owned(), Value::from(level));
    }
    for key in ["callTimeout", "connectTimeout"] {
        if let Some(timeout) = object.get(key) {
            let text = timeout
                .as_str()
                .ok_or_else(|| Error::Decode(format!("invalid {key}")))?;
            let nanos = parse_duration_nanos(text)?;
            out.insert(key.to_owned(), Value::String(duration_to_string(nanos)));
        }
    }
    if let Some(headers) = object.get("headers") {
        let headers = headers
            .as_object()
            .ok_or_else(|| Error::Decode("invalid headers".to_owned()))?;
        let mut map = Map::new();
        for (name, header) in headers {
            let header = header
                .as_str()
                .ok_or_else(|| Error::Decode("invalid header value".to_owned()))?;
            map.insert(name.clone(), Value::String(header.to_owned()));
        }
        out.insert("headers".to_owned(), Value::Object(map));
    }
    Ok(Value::Object(out))
}

fn conversion_from_json(value: &Value) -> Result<Value> {
    let object = value
        .as_object()
        .ok_or_else(|| Error::Decode("expected a conversion object".to_owned()))?;
    let mut out = Map::new();
    let target = object
        .get("target")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Decode("conversion is missing target".to_owned()))?;
    out.insert("target".to_owned(), Value::String(target.to_owned()));
    if let Some(level) = object.get("compressionLevel") {
        let level = level
            .as_f64()
            .ok_or_else(|| Error::Decode("invalid compressionLevel".to_owned()))?;
        out.insert("compressionLevel".to_owned(), Value::from(level));
    }
    for key in ["callTimeout", "connectTimeout"] {
        if let Some(timeout) = object.get(key) {
            let text = timeout
                .as_str()
                .ok_or_else(|| Error::Decode(format!("invalid {key}")))?;
            let nanos = parse_duration_nanos(text)?;
            out.insert(key.to_owned(), Value::String(duration_to_string(nanos)));
        }
    }
    if let Some(headers) = object.get("headers") {
        let headers = headers
            .as_object()
            .ok_or_else(|| Error::Decode("invalid headers".to_owned()))?;
        let mut map = Map::new();
        for (name, header) in headers {
            let header = header
                .as_str()
                .ok_or_else(|| Error::Decode("invalid header value".to_owned()))?;
            map.insert(name.clone(), Value::String(header.to_owned()));
        }
        out.insert("headers".to_owned(), Value::Object(map));
    }
    Ok(Value::Object(out))
}

fn encode_conversions(value: &Value) -> Result<String> {
    let object = value
        .as_object()
        .ok_or_else(|| Error::Decode("expected a conversions object".to_owned()))?;
    let mut out = Map::new();
    for (mime, conversion) in object {
        out.insert(mime.clone(), conversion_from_json(conversion)?);
    }
    serde_json::to_string(&Value::Object(out)).map_err(|e| Error::Decode(e.to_string()))
}

pub fn convert_from_config(setting: &UserSetting, value: &Value) -> Result<Value> {
    match setting.kind {
        SettingKind::Boolean => value
            .as_bool()
            .map(Value::Bool)
            .ok_or_else(|| Error::Decode("expected a boolean".to_owned())),
        SettingKind::Integer => value
            .as_i64()
            .map(Value::from)
            .ok_or_else(|| Error::Decode("expected an integer".to_owned())),
        SettingKind::Double => value
            .as_f64()
            .map(Value::from)
            .ok_or_else(|| Error::Decode("expected a double".to_owned())),
        SettingKind::Text => value
            .as_str()
            .map(|s| Value::String(s.to_owned()))
            .ok_or_else(|| Error::Decode("expected a string".to_owned())),
        SettingKind::Enum(names) => {
            let name = value
                .as_str()
                .ok_or_else(|| Error::Decode("expected an enum name".to_owned()))?;
            if names.contains(&name) {
                Ok(Value::String(name.to_owned()))
            } else {
                Err(Error::Decode(format!("unknown enum value {name}")))
            }
        }
        SettingKind::Duration => {
            let text = value
                .as_str()
                .ok_or_else(|| Error::Decode("expected a duration".to_owned()))?;
            let nanos = parse_duration_nanos(text)?;
            Ok(Value::String(duration_to_string(nanos)))
        }
        SettingKind::Conversions => {
            let object = value
                .as_object()
                .ok_or_else(|| Error::Decode("expected a conversions object".to_owned()))?;
            let mut out = Map::new();
            for (mime, conversion) in object {
                out.insert(mime.clone(), conversion_from_json(conversion)?);
            }
            Ok(Value::Object(out))
        }
    }
}

pub async fn read_stored(conn: &Connection, user_id: i64, key: &str) -> Result<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT value FROM usersettings WHERE user_id = ?1 AND key = ?2",
            (user_id, key),
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(row.get::<String>(0)?)),
        None => Ok(None),
    }
}

pub async fn load_all_raw(conn: &Connection, user_id: i64) -> Result<HashMap<String, String>> {
    let mut rows = conn
        .query(
            "SELECT key, value FROM usersettings WHERE user_id = ?1",
            (user_id,),
        )
        .await?;
    let mut map = HashMap::with_capacity(32);
    while let Some(row) = rows.next().await? {
        map.insert(row.get::<String>(0)?, row.get::<String>(1)?);
    }
    Ok(map)
}

pub fn value_from_raw<S: std::hash::BuildHasher>(
    raw_map: &HashMap<String, String, S>,
    setting: &UserSetting,
) -> Result<Value> {
    match raw_map.get(setting.key) {
        Some(raw) => {
            let decoded = decode(setting, raw)?;
            match setting.validator {
                Some(validate) if validate(&decoded).is_some() => Ok(setting.default_value()),
                _ => Ok(decoded),
            }
        }
        None => Ok(setting.default_value()),
    }
}

pub fn value_hocon_from_raw<S: std::hash::BuildHasher>(
    raw_map: &HashMap<String, String, S>,
    setting: &UserSetting,
) -> Result<HoconValue> {
    let raw = raw_map
        .get(setting.key)
        .map_or(setting.default_json, String::as_str);
    parse_internal(raw)
}

pub async fn value(conn: &Connection, user_id: i64, setting: &UserSetting) -> Result<Value> {
    match read_stored(conn, user_id, setting.key).await? {
        Some(raw) => {
            let decoded = decode(setting, &raw)?;
            match setting.validator {
                Some(validate) if validate(&decoded).is_some() => Ok(setting.default_value()),
                _ => Ok(decoded),
            }
        }
        None => Ok(setting.default_value()),
    }
}

pub async fn value_hocon(
    conn: &Connection,
    user_id: i64,
    setting: &UserSetting,
) -> Result<HoconValue> {
    let raw = match read_stored(conn, user_id, setting.key).await? {
        Some(raw) => raw,
        None => setting.default_json.to_owned(),
    };
    parse_internal(&raw)
}

pub async fn set(
    conn: &Connection,
    user_id: i64,
    setting: &UserSetting,
    value: &Value,
) -> Result<()> {
    if let Some(validate) = setting.validator
        && let Some(error) = validate(value)
    {
        return Err(Error::InvalidValue(format!(
            "Invalid value for {}: {error}",
            setting.key
        )));
    }
    let encoded = encode(setting, value)?;
    conn.execute(
        "INSERT INTO usersettings (user_id, key, value) VALUES (?1, ?2, ?3)
         ON CONFLICT (user_id, key) DO UPDATE SET value = excluded.value",
        (user_id, setting.key, encoded),
    )
    .await?;
    Ok(())
}

pub async fn reset(conn: &Connection, user_id: i64, setting: &UserSetting) -> Result<()> {
    conn.execute(
        "DELETE FROM usersettings WHERE user_id = ?1 AND key = ?2",
        (user_id, setting.key),
    )
    .await?;
    Ok(())
}

pub async fn reset_all(conn: &Connection, user_id: i64) -> Result<()> {
    conn.execute("DELETE FROM usersettings WHERE user_id = ?1", (user_id,))
        .await?;
    Ok(())
}

pub(crate) fn parse_duration_nanos(text: &str) -> Result<i128> {
    let text = text.trim();
    let (negative, body) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    if body.is_empty() || body.starts_with('P') {
        return Err(Error::Decode(format!("invalid duration {text}")));
    }
    let mut total: i128 = 0;
    for token in body.split_whitespace() {
        let split = token
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .ok_or_else(|| Error::Decode(format!("invalid duration {text}")))?;
        let (number, unit) = token.split_at(split);
        let (whole, frac) = match number.split_once('.') {
            Some((whole, frac)) => (whole, frac),
            None => (number, ""),
        };
        if whole.is_empty() || frac.len() > 18 || !frac.chars().all(|c| c.is_ascii_digit()) {
            return Err(Error::Decode(format!("invalid duration {text}")));
        }
        let whole = whole
            .parse::<i128>()
            .map_err(|_| Error::Decode(format!("invalid duration {text}")))?;
        let frac_len = frac.len();
        let frac = if frac.is_empty() {
            0
        } else {
            frac.parse::<i128>()
                .map_err(|_| Error::Decode(format!("invalid duration {text}")))?
        };
        let scale = 10_i128.pow(u32::try_from(frac_len).unwrap_or(0));
        let factor: i128 = match unit {
            "d" => 86_400_000_000_000,
            "h" => 3_600_000_000_000,
            "m" => 60_000_000_000,
            "s" => 1_000_000_000,
            "ms" => 1_000_000,
            "us" => 1_000,
            "ns" => 1,
            _ => return Err(Error::Decode(format!("invalid duration {text}"))),
        };
        total += whole * factor + frac * factor / scale;
    }
    Ok(if negative { -total } else { total })
}

pub(crate) fn duration_seconds(nanos: i128) -> i64 {
    i64::try_from(nanos / 1_000_000_000).unwrap_or(if nanos < 0 { i64::MIN } else { i64::MAX })
}

fn fraction(digits: &str) -> String {
    let trimmed = digits.trim_end_matches('0');
    if trimmed.is_empty() {
        "0".to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn duration_to_string(nanos: i128) -> String {
    if nanos == 0 {
        return "0s".to_owned();
    }
    let sign = if nanos < 0 { "-" } else { "" };
    let mut remaining = nanos.unsigned_abs();
    let days = remaining / 86_400_000_000_000;
    remaining %= 86_400_000_000_000;
    let hours = remaining / 3_600_000_000_000;
    remaining %= 3_600_000_000_000;
    let minutes = remaining / 60_000_000_000;
    remaining %= 60_000_000_000;
    if days == 0 && hours == 0 && minutes == 0 && remaining < 1_000_000_000 {
        return format!("{sign}{}s", sub_second(remaining));
    }
    let mut parts = Vec::new();
    if days > 0 {
        parts.push(format!("{days}d"));
    }
    if hours > 0 {
        parts.push(format!("{hours}h"));
    }
    if minutes > 0 {
        parts.push(format!("{minutes}m"));
    }
    if remaining > 0 {
        let seconds = remaining / 1_000_000_000;
        let sub = remaining % 1_000_000_000;
        if sub == 0 {
            parts.push(format!("{seconds}s"));
        } else {
            parts.push(format!("{seconds}.{}s", fraction(&format!("{sub:09}"))));
        }
    }
    format!("{sign}{}", parts.join(" "))
}

fn sub_second(nanos: u128) -> String {
    if nanos >= 1_000_000 {
        let whole = nanos / 1_000_000;
        let rest = nanos % 1_000_000;
        if rest == 0 {
            format!("{whole}ms")
        } else {
            format!("{whole}.{}ms", fraction(&format!("{rest:06}")))
        }
    } else if nanos >= 1_000 {
        let whole = nanos / 1_000;
        let rest = nanos % 1_000;
        if rest == 0 {
            format!("{whole}us")
        } else {
            format!("{whole}.{}us", fraction(&format!("{rest:03}")))
        }
    } else {
        format!("{nanos}ns")
    }
}

pub(crate) fn kotlin_double(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_owned();
    }
    if value.is_infinite() {
        return if value.is_sign_negative() {
            "-Infinity".to_owned()
        } else {
            "Infinity".to_owned()
        };
    }
    if value == 0.0 {
        return if value.is_sign_negative() {
            "-0.0".to_owned()
        } else {
            "0.0".to_owned()
        };
    }
    let sign = if value < 0.0 { "-" } else { "" };
    let rendered = format!("{:e}", value.abs());
    let (mantissa, exponent) = rendered.split_once('e').unwrap_or((rendered.as_str(), "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    if (-3..7).contains(&exponent) {
        if exponent >= 0 {
            let split = usize::try_from(exponent + 1).unwrap_or(1);
            if digits.len() <= split {
                let zeros = "0".repeat(split - digits.len());
                format!("{sign}{digits}{zeros}.0")
            } else {
                let (whole, frac) = digits.split_at(split);
                format!("{sign}{whole}.{frac}")
            }
        } else {
            let zeros = "0".repeat(usize::try_from(-exponent - 1).unwrap_or(0));
            format!("{sign}0.{zeros}{digits}")
        }
    } else {
        let first = &digits[0..1];
        let rest = if digits.len() > 1 { &digits[1..] } else { "0" };
        format!("{sign}{first}.{rest}E{exponent}")
    }
}

fn global_validator(name: &str) -> Option<fn(&Value) -> Option<String>> {
    match name {
        "ip" => Some(ip_address),
        "port" => Some(|v| int_range(v, 1, 65_535)),
        "socksProxyVersion" => Some(|v| int_range(v, 4, 5)),
        "electronPath" | "backupPath" | "localSourcePath" | "downloadsPath" => Some(path_exists),
        "webUIUpdateCheckInterval" => Some(|v| disableable_double_range(v, 0.0, 23.0)),
        "maxSourcesInParallel" => Some(|v| int_range(v, 1, 20)),
        "globalUpdateInterval" => Some(|v| disableable_double_range(v, 6.0, f64::INFINITY)),
        "maxLogFiles" => Some(|v| int_range(v, 0, i64::MAX)),
        "maxLogFileSize" | "maxLogFolderSize" => Some(logback_size),
        "backupTime" => Some(backup_time),
        "backupInterval" | "backupTTL" => Some(|v| disableable_int_range(v, 0)),
        "flareSolverrTimeout" | "flareSolverrSessionTtl" => Some(|v| int_range(v, 0, i64::MAX)),
        "jwtTokenExpiry" | "jwtRefreshExpiry" => Some(duration_non_negative),
        "webUISubpath" => Some(web_ui_subpath),
        "kcefEnabled" => Some(kcef_enabled),
        "hikariMaxPoolSize" => Some(|v| int_range(v, 1, i64::MAX)),
        "databaseSchema" => Some(|v| min_length(v, 1)),
        "extensionStores" => Some(extension_stores),
        _ => None,
    }
}

#[must_use]
pub fn settings_validate(name: &str, value: Option<&Value>) -> Option<String> {
    global_validator(name)?(value?)
}

#[must_use]
pub fn settings_validate_values(
    values: &BTreeMap<String, Value>,
    ignore_null: Option<bool>,
) -> Vec<String> {
    values
        .iter()
        .filter(|(_, value)| ignore_null == Some(false) || !value.is_null())
        .filter_map(|(name, value)| {
            settings_validate(name, Some(value)).map(|error| format!("{name}: {error}"))
        })
        .collect()
}

pub(crate) fn with_host_refresh<T>(
    config: &ServerConfig,
    sources: Option<&crate::source::SourceRegistry>,
    update: impl FnOnce() -> T,
) -> T {
    let Some(host) = sources.and_then(crate::source::SourceRegistry::host_client) else {
        return update();
    };
    let network = || {
        [
            "flareSolverrEnabled",
            "flareSolverrUrl",
            "flareSolverrTimeout",
            "flareSolverrSessionName",
            "flareSolverrSessionTtl",
            "flareSolverrAsResponseFallback",
            "socksProxyEnabled",
            "socksProxyVersion",
            "socksProxyHost",
            "socksProxyPort",
            "socksProxyUsername",
            "socksProxyPassword",
        ]
        .map(|key| config.get_json(key))
    };
    let before = network();
    let result = update();
    if before != network() {
        host.refresh();
    }
    result
}

pub fn settings_update_all(
    config: &ServerConfig,
    values: &BTreeMap<String, Value>,
) -> std::result::Result<(), crate::config::Error> {
    config.set_many(
        values
            .iter()
            .filter(|(name, value)| {
                !value.is_null()
                    && config.get(name).is_some()
                    && settings_validate(name, Some(value)).is_none()
            })
            .map(|(name, value)| (name.as_str(), value)),
    )
}

#[must_use]
pub fn is_moved_to_user_setting(name: &str) -> bool {
    get(name).is_some()
}

pub async fn apply_moved_settings_to_user(
    conn: &Connection,
    user_id: i64,
    values: &BTreeMap<String, Value>,
) -> Result<()> {
    let entries: Vec<(&UserSetting, &Value)> = values
        .iter()
        .filter(|(_, value)| !value.is_null())
        .filter_map(|(name, value)| get(name).map(|setting| (setting, value)))
        .collect();
    if entries.is_empty() {
        return Ok(());
    }
    crate::db::in_scope(conn, async |conn| {
        for (setting, value) in entries {
            set(conn, user_id, setting, value).await?;
        }
        Ok(())
    })
    .await
}

pub async fn reset_moved_user_settings(conn: &Connection, user_id: i64) -> Result<()> {
    reset_all(conn, user_id).await
}

fn ip_address(value: &Value) -> Option<String> {
    let text = value.as_str()?;
    let parts: Vec<&str> = text.split('.').collect();
    let valid = parts.len() == 4
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.len() <= 3
                && part.chars().all(|c| c.is_ascii_digit())
                && part.parse::<u16>().is_ok_and(|n| n <= 255)
        });
    if valid {
        None
    } else {
        Some(format!(
            "Value ({text}) must match pattern: ^((25[0-5]|(2[0-4]|1\\d|[0-9]|)\\d)\\.?\\b){{4}}$"
        ))
    }
}

fn int_range(value: &Value, min: i64, max: i64) -> Option<String> {
    let Some(n) = value.as_i64() else {
        return Some("Invalid value".to_owned());
    };
    if n < min {
        Some(format!("Value ({n}) must be at least {min}"))
    } else if n > max {
        Some(format!("Value ({n}) must not exceed {max}"))
    } else {
        None
    }
}

fn disableable_int_range(value: &Value, min: i64) -> Option<String> {
    let Some(n) = value.as_i64() else {
        return Some("Invalid value".to_owned());
    };
    if n == 0 || n >= min {
        None
    } else {
        Some(format!("Value ({n}) must be 0.0 or at least {min}"))
    }
}

fn disableable_double_range(value: &Value, min: f64, max: f64) -> Option<String> {
    let Some(n) = value.as_f64() else {
        return Some("Invalid value".to_owned());
    };
    if n == 0.0 || (n >= min && n <= max) {
        None
    } else if n < min {
        Some(format!(
            "Value ({}) must be 0.0 or at least {min}",
            kotlin_double(n)
        ))
    } else {
        Some(format!(
            "Value ({}) must be 0.0 or not exceed {max}",
            kotlin_double(n)
        ))
    }
}

fn path_exists(value: &Value) -> Option<String> {
    let text = value.as_str()?;
    if text.is_empty() || std::path::Path::new(text).exists() {
        None
    } else {
        Some(format!("Path does not exist: {text}"))
    }
}

fn logback_size(value: &Value) -> Option<String> {
    let text = value.as_str()?;
    let valid = text
        .strip_suffix("KB")
        .or_else(|| text.strip_suffix("MB"))
        .or_else(|| text.strip_suffix("GB"))
        .or_else(|| text.strip_suffix("kb"))
        .or_else(|| text.strip_suffix("mb"))
        .or_else(|| text.strip_suffix("gb"))
        .map_or(text, |number| number);
    if !valid.is_empty() && valid.chars().all(|c| c.is_ascii_digit()) {
        None
    } else {
        Some(format!(
            "Value ({text}) must match pattern: ^[0-9]+(|kb|KB|mb|MB|gb|GB)$"
        ))
    }
}

fn backup_time(value: &Value) -> Option<String> {
    let text = value.as_str()?;
    let valid = match text.split_once(':') {
        Some((hour, minute)) => {
            !hour.is_empty()
                && hour.len() <= 2
                && hour.chars().all(|c| c.is_ascii_digit())
                && hour.parse::<u8>().is_ok_and(|h| h <= 23)
                && minute.len() == 2
                && minute.chars().all(|c| c.is_ascii_digit())
                && minute.parse::<u8>().is_ok_and(|m| m <= 59)
        }
        None => false,
    };
    if valid {
        None
    } else {
        Some(format!(
            "Value ({text}) must match pattern: ^([0-1]?[0-9]|2[0-3]):[0-5][0-9]$"
        ))
    }
}

fn web_ui_subpath(value: &Value) -> Option<String> {
    let text = value.as_str()?;
    let valid = text.is_empty()
        || (text.starts_with('/')
            && text.split('/').skip(1).all(|part| {
                !part.is_empty()
                    && part
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
            }));
    if valid {
        None
    } else {
        Some(format!(
            "Value ({text}) must match pattern: ^(/[a-zA-Z0-9._-]+)*$"
        ))
    }
}

fn duration_non_negative(value: &Value) -> Option<String> {
    let text = value.as_str()?;
    match parse_duration_nanos(text) {
        Ok(nanos) if nanos >= 0 => None,
        _ => Some(format!("Value ({text}) must be at least 0s")),
    }
}

fn min_length(value: &Value, min: usize) -> Option<String> {
    let text = value.as_str()?;
    if text.chars().count() >= min {
        None
    } else {
        Some(format!(
            "Value ({text}) must have at least {min} characters"
        ))
    }
}

fn kcef_enabled(value: &Value) -> Option<String> {
    let _ = value.as_bool()?;
    if cfg!(target_os = "macos") {
        Some("KCEF is not supported on MacOS".to_owned())
    } else {
        None
    }
}

fn extension_stores(value: &Value) -> Option<String> {
    value.as_array()?.iter().find_map(|item| {
        if item.as_str().is_some_and(str::is_empty) {
            Some("Invalid item: Invalid store URL format".to_owned())
        } else {
            None
        }
    })
}
