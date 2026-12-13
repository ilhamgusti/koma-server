mod editor;
mod render;
mod upgrade;

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use arc_swap::ArcSwap;
use hocon::{Config, HoconError, HoconValue, ScalarValue};
use indexmap::IndexMap;
use serde_json::Value;

pub use editor::set_server_value;
pub use render::render;
pub use upgrade::to_json;

pub const REFERENCE: &str = include_str!("../assets/server-reference.conf");
pub const PREFIX: &str = "suwayomi.tachidesk.config.server.";

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Hocon(Box<HoconError>),
    Poisoned,
    ServerBlock,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "{error}"),
            Self::Hocon(error) => write!(formatter, "{error}"),
            Self::Poisoned => formatter.write_str("poisoned lock: another task failed inside"),
            Self::ServerBlock => formatter.write_str(
                "server.conf uses a server { } block, which this editor does not change",
            ),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Hocon(error) => Some(error.as_ref()),
            Self::Poisoned | Self::ServerBlock => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<HoconError> for Error {
    fn from(error: HoconError) -> Self {
        Self::Hocon(Box::new(error))
    }
}

impl From<Error> for String {
    fn from(error: Error) -> Self {
        error.to_string()
    }
}

pub fn system_properties<I: IntoIterator<Item = String>>(
    java_tool_options: Option<&str>,
    args: I,
) -> HashMap<String, String> {
    let tokens = java_tool_options
        .unwrap_or_default()
        .split_whitespace()
        .map(str::to_owned)
        .chain(args);
    tokens
        .filter_map(|t| t.strip_prefix("-D").map(str::to_owned))
        .map(|t| match t.split_once('=') {
            Some((k, v)) => (k.to_owned(), v.to_owned()),
            None => (t, String::new()),
        })
        .collect()
}

pub fn root_dir<S: std::hash::BuildHasher>(props: &HashMap<String, String, S>) -> PathBuf {
    props
        .get(&format!("{PREFIX}rootDir"))
        .map(PathBuf::from)
        .or_else(|| dirs::data_local_dir().map(|d| d.join("Tachidesk")))
        .unwrap_or_else(|| PathBuf::from("Tachidesk"))
}

pub fn file_values(root: &Path) -> Result<BTreeMap<String, Value>, Error> {
    let text = match fs::read_to_string(root.join("server.conf")) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(error) => return Err(error.into()),
    };
    Ok(server_values(&merged(&text)?)
        .iter()
        .map(|(key, value)| (key.clone(), to_json(value)))
        .collect())
}

fn parse_internal(raw: &str) -> HoconValue {
    hocon::parse(&format!("internal={raw}"))
        .ok()
        .and_then(|c| c.get("internal").cloned())
        .unwrap_or_else(|| HoconValue::Scalar(ScalarValue::string(raw.to_owned())))
}

static PARSED_REFERENCE: LazyLock<Result<Config, HoconError>> =
    LazyLock::new(|| hocon::parse(REFERENCE));

pub(crate) fn parsed_reference() -> Result<&'static Config, Error> {
    match &*PARSED_REFERENCE {
        Ok(config) => Ok(config),
        Err(_) => Err(hocon::parse(REFERENCE).err().map_or_else(
            || Error::Io(io::Error::other("reference config parse failed")),
            Error::from,
        )),
    }
}

fn merged_config(user: &Config) -> Result<HoconValue, Error> {
    let reference = parsed_reference()?;
    let all = user.with_fallback(reference);
    Ok(HoconValue::Object(
        all.keys()
            .into_iter()
            .filter_map(|k| all.get(k).map(|v| (k.to_owned(), v.clone())))
            .collect(),
    ))
}

fn merged(user_text: &str) -> Result<HoconValue, Error> {
    let user = hocon::parse(user_text)?;
    merged_config(&user)
}

fn server_values(root: &HoconValue) -> IndexMap<String, HoconValue> {
    root.as_object()
        .and_then(|m| m.get("server"))
        .and_then(HoconValue::as_object)
        .cloned()
        .unwrap_or_default()
}

fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
        }
        _ => a == b,
    }
}

#[derive(Clone)]
struct ConfigSnapshot {
    hocon: IndexMap<String, HoconValue>,
    json: HashMap<String, Value>,
}

impl ConfigSnapshot {
    fn from_hocon(hocon: IndexMap<String, HoconValue>) -> Self {
        let json = hocon
            .iter()
            .map(|(key, value)| (key.clone(), to_json(value)))
            .collect();
        Self { hocon, json }
    }
}

type ChangeListener = Box<dyn Fn(&ServerConfig, &str) + Send + Sync>;

pub struct ServerConfig {
    listener: std::sync::OnceLock<ChangeListener>,
    file: PathBuf,
    props: HashMap<String, (HoconValue, Value)>,
    snapshot: ArcSwap<ConfigSnapshot>,
    write_lock: Mutex<()>,
}

fn save_config(file: &Path, text: &str) -> io::Result<()> {
    let mut tmp = tempfile::NamedTempFile::new_in(file.parent().unwrap_or_else(|| Path::new(".")))?;
    tmp.write_all(text.as_bytes())?;
    tmp.as_file().sync_all()?;
    tmp.persist(file).map_err(|err| err.error)?;
    Ok(())
}

impl ServerConfig {
    pub fn open(root: &Path, props: HashMap<String, String>) -> Result<Self, Error> {
        fs::create_dir_all(root)?;
        let file = root.join("server.conf");
        let root_value = if file.exists() {
            let text = fs::read_to_string(&file)?;
            let parsed = hocon::parse(&text)?;
            if let Some(next) = upgrade::upgrade_parsed(&parsed)? {
                let upgraded = merged(&next)?;
                save_config(&file, &next)?;
                upgraded
            } else {
                merged_config(&parsed)?
            }
        } else {
            save_config(&file, REFERENCE)?;
            merged_config(parsed_reference()?)?
        };
        let snapshot = ConfigSnapshot::from_hocon(server_values(&root_value));
        let parsed_props = props
            .into_iter()
            .filter_map(|(key, raw)| {
                let stripped = key.strip_prefix(PREFIX)?.to_owned();
                let hocon = parse_internal(&raw);
                let json = to_json(&hocon);
                Some((stripped, (hocon, json)))
            })
            .collect();
        Ok(Self {
            file,
            props: parsed_props,
            snapshot: ArcSwap::from_pointee(snapshot),
            write_lock: Mutex::new(()),
            listener: std::sync::OnceLock::new(),
        })
    }

    pub fn file(&self) -> &Path {
        &self.file
    }

    pub fn get(&self, key: &str) -> Option<HoconValue> {
        if let Some((hocon, _)) = self.props.get(key) {
            return Some(hocon.clone());
        }
        self.snapshot.load().hocon.get(key).cloned()
    }

    pub fn get_json(&self, key: &str) -> Option<Value> {
        if let Some((_, json)) = self.props.get(key) {
            return Some(json.clone());
        }
        self.snapshot.load().json.get(key).cloned()
    }

    pub fn bool_value(&self, key: &str) -> Option<bool> {
        if let Some((_, json)) = self.props.get(key) {
            return json.as_bool();
        }
        self.snapshot.load().json.get(key).and_then(Value::as_bool)
    }

    pub fn i64_value(&self, key: &str) -> Option<i64> {
        if let Some((_, json)) = self.props.get(key) {
            return json.as_i64();
        }
        self.snapshot.load().json.get(key).and_then(Value::as_i64)
    }

    pub fn with_str<R>(&self, key: &str, f: impl FnOnce(&str) -> R) -> Option<R> {
        if let Some((_, json)) = self.props.get(key) {
            return json.as_str().map(f);
        }
        let guard = self.snapshot.load();
        guard.json.get(key).and_then(Value::as_str).map(f)
    }

    pub fn string_value(&self, key: &str) -> Option<String> {
        self.with_str(key, str::to_owned)
    }

    pub fn on_change(&self, listener: impl Fn(&Self, &str) + Send + Sync + 'static) {
        let _ = self.listener.set(Box::new(listener));
    }

    fn publish(&self, next: ConfigSnapshot) {
        let previous = self.snapshot.swap(Arc::new(next));
        if let Some(listener) = self.listener.get() {
            let current = self.snapshot.load();
            for key in current.json.keys().chain(
                previous
                    .json
                    .keys()
                    .filter(|key| !current.json.contains_key(*key)),
            ) {
                if current.json.get(key) != previous.json.get(key) && !self.props.contains_key(key)
                {
                    listener(self, key);
                }
            }
        }
    }

    pub fn set(&self, key: &str, value: &Value) -> Result<(), Error> {
        self.set_many([(key, value)])
    }

    pub fn set_many<'a>(
        &self,
        entries: impl IntoIterator<Item = (&'a str, &'a Value)>,
    ) -> Result<(), Error> {
        let _guard = self.write_lock.lock().map_err(|_| Error::Poisoned)?;
        let current = self.snapshot.load();
        let changes: IndexMap<_, _> = entries
            .into_iter()
            .filter(|(key, value)| !current.json.get(*key).is_some_and(|old| same(old, value)))
            .map(|(key, value)| (key.to_owned(), render(value)))
            .collect();
        if changes.is_empty() {
            return Ok(());
        }
        let text = fs::read_to_string(&self.file)?;
        let next_text = editor::set_server_values(&text, &changes).ok_or(Error::ServerBlock)?;
        let next = ConfigSnapshot::from_hocon(server_values(&merged(&next_text)?));
        save_config(&self.file, &next_text)?;
        self.publish(next);
        Ok(())
    }

    pub fn reset(&self) -> Result<(), Error> {
        let _guard = self.write_lock.lock().map_err(|_| Error::Poisoned)?;
        let next = ConfigSnapshot::from_hocon(server_values(&merged_config(parsed_reference()?)?));
        save_config(&self.file, REFERENCE)?;
        self.publish(next);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn temp(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("suwayomi-core-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn failed_read_keeps_file_and_reset_drops_extra_keys() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("server.conf");
        fs::write(
            &file,
            format!("{REFERENCE}\nserver.extensionPreferWasm = false\n"),
        )
        .unwrap();
        let cfg = ServerConfig::open(dir.path(), HashMap::new()).unwrap();
        assert_eq!(cfg.bool_value("extensionPreferWasm"), Some(false));
        fs::write(&file, [255]).unwrap();
        assert!(cfg.set("port", &json!(5000)).is_err());
        assert_eq!(fs::read(file).unwrap(), [255]);
        assert_eq!(cfg.i64_value("port"), Some(4567));
        cfg.reset().unwrap();
        assert_eq!(cfg.bool_value("extensionPreferWasm"), None);
    }

    #[test]
    fn first_start_writes_reference_and_reads_defaults() {
        let dir = temp("first");
        let cfg = ServerConfig::open(&dir, HashMap::new()).unwrap();
        assert_eq!(fs::read_to_string(cfg.file()).unwrap(), REFERENCE);
        assert_eq!(cfg.get_json("port"), Some(json!(4567)));
        assert_eq!(cfg.get_json("authMode"), Some(json!("NONE")));
    }

    #[test]
    fn set_writes_file_and_memory_and_skips_equal_values() {
        let dir = temp("set");
        let cfg = ServerConfig::open(&dir, HashMap::new()).unwrap();
        cfg.set("authMode", &json!("UI_LOGIN")).unwrap();
        cfg.set("webUIUpdateCheckInterval", &json!(23.0)).unwrap();
        let text = fs::read_to_string(cfg.file()).unwrap();
        assert!(text.contains("server.authMode = \"UI_LOGIN\" # default: NONE"));
        assert!(text.contains("server.webUIUpdateCheckInterval = 23.0 #"));
        assert_eq!(cfg.get_json("authMode"), Some(json!("UI_LOGIN")));
    }

    #[test]
    fn set_matches_the_original_file_byte_for_byte() {
        let dir = temp("jvm");
        let cfg = ServerConfig::open(&dir, HashMap::new()).unwrap();
        cfg.set("webUIFlavor", &json!("VUI")).unwrap();
        cfg.set("downloadAsCbz", &json!(true)).unwrap();
        cfg.set("globalUpdateInterval", &json!(24.0)).unwrap();
        cfg.set("webUIFlavor", &json!("VUI")).unwrap();
        assert_eq!(
            fs::read_to_string(cfg.file()).unwrap(),
            include_str!("../tests/fixtures/set-after.conf")
        );
    }

    #[test]
    fn system_properties_override_and_are_parsed_as_hocon() {
        let props = system_properties(
            Some("-Dsuwayomi.tachidesk.config.server.port=4599 -Xmx1g"),
            ["-Dsuwayomi.tachidesk.config.server.webUIInterface=electron".to_owned()],
        );
        let cfg = ServerConfig::open(&temp("props"), props).unwrap();
        assert_eq!(cfg.get_json("port"), Some(json!(4599)));
        assert_eq!(cfg.get_json("webUIInterface"), Some(json!("electron")));
    }
}
