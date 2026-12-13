use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

use quick_xml::Reader;
use quick_xml::escape::{EscapeError, unescape};
use quick_xml::events::attributes::AttrError;
use quick_xml::events::{BytesStart, Event};

const HEADER: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"no\"?>\n<!DOCTYPE properties SYSTEM \"http://java.sun.com/dtd/properties.dtd\">\n<properties>\n";
const FOOTER: &str = "</properties>\n";

#[derive(Debug)]
enum Error {
    Xml(quick_xml::Error),
    Attribute(AttrError),
    Escape(EscapeError),
    MissingKey,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Xml(error) => write!(formatter, "{error}"),
            Self::Attribute(error) => write!(formatter, "{error}"),
            Self::Escape(error) => write!(formatter, "{error}"),
            Self::MissingKey => formatter.write_str("settings entry without a key"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Xml(error) => Some(error),
            Self::Attribute(error) => Some(error),
            Self::Escape(error) => Some(error),
            Self::MissingKey => None,
        }
    }
}

impl From<Error> for io::Error {
    fn from(error: Error) -> Self {
        Self::new(io::ErrorKind::InvalidData, error.to_string())
    }
}

#[derive(Clone, Debug)]
pub struct SharedPrefs {
    path: PathBuf,
    values: BTreeMap<String, String>,
    dirty: bool,
}

impl SharedPrefs {
    pub fn open(path: PathBuf) -> io::Result<Self> {
        let values = match fs::read_to_string(&path) {
            Ok(xml) => parse(&xml)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
            Err(error) => return Err(error),
        };
        Ok(Self {
            path,
            values,
            dirty: false,
        })
    }

    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(String::as_str)
    }

    #[must_use]
    pub fn snapshot(&self) -> BTreeMap<String, String> {
        self.values.clone()
    }

    pub fn set(&mut self, key: &str, value: String) -> bool {
        if self
            .values
            .get(key)
            .is_some_and(|current| current == &value)
        {
            return false;
        }
        self.values.insert(key.to_owned(), value);
        self.dirty = true;
        true
    }

    pub fn remove(&mut self, key: &str) -> bool {
        if self.values.remove(key).is_some() {
            self.dirty = true;
            true
        } else {
            false
        }
    }

    pub fn save(&mut self) -> io::Result<()> {
        if !self.dirty {
            return Ok(());
        }
        if self.values.is_empty() {
            let result = match fs::remove_file(&self.path) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
                _ => Ok(()),
            };
            if result.is_ok() {
                self.dirty = false;
            }
            return result;
        }
        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;
        let mut temp = tempfile::NamedTempFile::new_in(parent)?;
        temp.write_all(self.to_xml().as_bytes())?;
        temp.persist(&self.path).map_err(|error| error.error)?;
        self.dirty = false;
        Ok(())
    }

    fn to_xml(&self) -> String {
        let estimated = HEADER.len()
            + FOOTER.len()
            + self
                .values
                .iter()
                .map(|(k, v)| k.len() + v.len() + 26)
                .sum::<usize>();
        let mut xml = String::with_capacity(estimated);
        xml.push_str(HEADER);
        for (key, value) in &self.values {
            xml.push_str("<entry key=\"");
            push_escaped(&mut xml, key);
            xml.push_str("\">");
            push_escaped(&mut xml, value);
            xml.push_str("</entry>\n");
        }
        xml.push_str(FOOTER);
        xml
    }
}

fn push_escaped(out: &mut String, text: &str) {
    let mut last = 0;
    for (idx, ch) in text.char_indices() {
        let replacement = match ch {
            '&' => "&amp;",
            '<' => "&lt;",
            '>' => "&gt;",
            '"' => "&quot;",
            '\'' => "&apos;",
            _ => continue,
        };
        if last < idx {
            out.push_str(&text[last..idx]);
        }
        out.push_str(replacement);
        last = idx + ch.len_utf8();
    }
    if last < text.len() {
        out.push_str(&text[last..]);
    }
}

fn parse(xml: &str) -> Result<BTreeMap<String, String>, Error> {
    let mut reader = Reader::from_str(xml);
    let mut values = BTreeMap::new();
    let mut current: Option<(String, String)> = None;
    loop {
        match reader.read_event().map_err(Error::Xml)? {
            Event::Start(element) if element.local_name().as_ref() == "entry" => {
                current = Some((entry_key(&element)?, String::new()));
            }
            Event::Empty(element) if element.local_name().as_ref() == "entry" => {
                values.insert(entry_key(&element)?, String::new());
            }
            Event::End(element) if element.local_name().as_ref() == "entry" => {
                if let Some((key, value)) = current.take() {
                    values.insert(key, value);
                }
            }
            Event::Text(text) => append(&mut current, &unescape(&text).map_err(Error::Escape)?),
            Event::GeneralRef(reference) => {
                let entity = format!("&{};", reference.as_ref());
                let decoded = unescape(&entity).map_err(Error::Escape)?;
                append(&mut current, &decoded);
            }
            Event::Eof => return Ok(values),
            _ => {}
        }
    }
}

fn append(current: &mut Option<(String, String)>, text: &str) {
    if let Some((_, value)) = current.as_mut() {
        value.push_str(text);
    }
}

fn entry_key(element: &BytesStart<'_>) -> Result<String, Error> {
    for attribute in element.attributes() {
        let attribute = attribute.map_err(Error::Attribute)?;
        if attribute.key.as_ref() == "key" {
            return Ok(unescape(&attribute.value)
                .map_err(Error::Escape)?
                .into_owned());
        }
    }
    Err(Error::MissingKey)
}

#[cfg(test)]
mod tests {
    use super::SharedPrefs;
    use crate::preferences::{FileStore, KeyValueStore};

    #[test]
    fn round_trips_java_properties_xml_with_entities() {
        let dir = std::env::temp_dir().join(format!("suwayomi-prefs-{}", std::process::id()));
        let path = dir.join("tracker.xml");
        let _ = std::fs::remove_dir_all(&dir);
        let mut prefs = SharedPrefs::open(path.clone()).unwrap();
        prefs.set("pref_mangasync_password_1_2", "a&b<c>\"d'".to_owned());
        prefs.set("track_token_expired_1_2", "true".to_owned());
        prefs.save().unwrap();

        let xml = std::fs::read_to_string(&path).unwrap();
        assert!(xml.starts_with("<?xml version=\"1.0\""));
        assert!(
            xml.contains("<!DOCTYPE properties SYSTEM \"http://java.sun.com/dtd/properties.dtd\">")
        );
        assert!(xml.contains("<entry key=\"track_token_expired_1_2\">true</entry>"));

        let reopened = SharedPrefs::open(path).unwrap();
        assert_eq!(
            reopened.get("pref_mangasync_password_1_2"),
            Some("a&b<c>\"d'")
        );
        assert_eq!(reopened.get("track_token_expired_1_2"), Some("true"));
        assert_eq!(reopened.get("missing"), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reads_a_kotlin_written_file_and_removes_it_when_empty() {
        let dir = std::env::temp_dir().join(format!("suwayomi-prefs-kt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("jwt.xml");
        std::fs::write(
            &path,
            "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"no\"?>\n<!DOCTYPE properties SYSTEM \"http://java.sun.com/dtd/properties.dtd\">\n<properties>\n<entry key=\"jwt_key\">c2VjcmV0</entry>\n<entry key=\"empty\"></entry>\n</properties>\n",
        )
        .unwrap();
        let mut prefs = SharedPrefs::open(path.clone()).unwrap();
        assert_eq!(prefs.get("jwt_key"), Some("c2VjcmV0"));
        assert_eq!(prefs.get("empty"), Some(""));
        prefs.remove("jwt_key");
        prefs.remove("empty");
        prefs.save().unwrap();
        assert!(!path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn tracker_store_keeps_credentials_and_flags_across_reopen() {
        let dir = std::env::temp_dir().join(format!("suwayomi-tracker-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("settings").join("tracker.xml");
        let store = FileStore::open(path.clone()).unwrap();
        store.put_string("pref_mangasync_username_1_2", "bob".to_owned());
        store.put_bool("track_token_expired_1_2", true);
        drop(store);
        let reopened = FileStore::open(path.clone()).unwrap();
        assert_eq!(
            reopened
                .get_string("pref_mangasync_username_1_2")
                .as_deref(),
            Some("bob")
        );
        assert_eq!(reopened.get_bool("track_token_expired_1_2"), Some(true));
        reopened.remove("pref_mangasync_username_1_2");
        reopened.put_bool("track_token_expired_1_2", false);
        drop(reopened);
        let last = FileStore::open(path).unwrap();
        assert_eq!(last.get_string("pref_mangasync_username_1_2"), None);
        assert_eq!(last.get_bool("track_token_expired_1_2"), Some(false));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dirty_check_skips_unchanged_save_and_batch_writes_once() {
        use crate::preferences::TrackerPreferences;
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!("suwayomi-prefs-batch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("tracker.xml");
        let mut prefs = SharedPrefs::open(path.clone()).unwrap();
        assert!(prefs.set("k", "v".to_owned()));
        assert!(!prefs.set("k", "v".to_owned()));
        prefs.save().unwrap();
        std::fs::remove_file(&path).unwrap();
        prefs.save().unwrap();
        assert!(!path.exists());

        let store = Arc::new(FileStore::open(path.clone()).unwrap());
        let tracker = TrackerPreferences::new(store);
        tracker.set_track_credentials(1, 2, "alice", "secret");
        assert_eq!(tracker.track_username(1, 2), "alice");
        assert_eq!(tracker.track_password(1, 2), "secret");
        assert!(!tracker.track_auth_expired(1, 2));
        let reopened = SharedPrefs::open(path).unwrap();
        assert_eq!(reopened.get("pref_mangasync_username_1_2"), Some("alice"));
        assert_eq!(reopened.get("pref_mangasync_password_1_2"), Some("secret"));
        assert_eq!(reopened.get("track_token_expired_1_2"), Some("false"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
