use reqwest::header::CONTENT_TYPE;
use serde::{Deserialize, Serialize};

use super::{Error, body, kotlin};
use crate::backup::{self, Backup, BackupFlags};

const DEVICE_NAME: &str = "Suwayomi Server";
pub const KOMA_DEVICE_NAME: &str = "Koma Server";
pub const KOMA_APP_NAME: &str = "Koma";
pub const KOMA_APP_VERSION: &str = env!("CARGO_PKG_VERSION");
const JSON_TYPE: &str = "application/json; charset=utf-8";
const OCTET_TYPE: &str = "application/octet-stream";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EventStatus {
    SyncStarted,
    SyncSuccess,
    SyncFailed,
    SyncError,
    SyncCancelled,
}

#[derive(Debug)]
pub struct Request {
    pub method: reqwest::Method,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub content_type: Option<&'static str>,
    pub body: Option<Vec<u8>>,
}

impl Request {
    pub fn into_builder(self, client: &reqwest::Client) -> reqwest::RequestBuilder {
        let mut builder = client.request(self.method, self.url);
        for (name, value) in self.headers {
            builder = builder.header(name, value);
        }
        if let Some(content_type) = self.content_type {
            builder = builder.header(CONTENT_TYPE, content_type);
        }
        match self.body {
            Some(bytes) => builder.body(bytes),
            None => builder,
        }
    }
}

#[derive(Debug)]
pub enum Pull {
    NotModified(String),
    Missing,
    Invalid,
    Remote(String, Box<Backup>),
}

#[derive(Debug)]
pub struct MergeReply {
    pub backup: Backup,
    pub cursor: i64,
    pub changed: bool,
    pub full_requested: bool,
}

#[derive(Serialize)]
struct EventBody<'a> {
    event: EventStatus,
    device_id: &'a str,
    #[serde(rename = "device_Name")]
    device_name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<&'a str>,
}

#[derive(Serialize)]
struct DeletedBody<'a> {
    #[serde(rename = "deletedChapters")]
    deleted_chapters: &'a [String],
}

fn base_headers(api_key: &str, device_id: &str) -> Vec<(String, String)> {
    vec![
        ("X-API-Token".to_owned(), api_key.to_owned()),
        ("X-Device-ID".to_owned(), device_id.to_owned()),
        ("X-Device-Name".to_owned(), DEVICE_NAME.to_owned()),
    ]
}

fn push_header(headers: &mut Vec<(String, String)>, name: &str, value: impl Into<String>) {
    headers.push((name.to_owned(), value.into()));
}

fn check_header(name: &str, value: &str) -> Result<(), Error> {
    let name_ok = !name.is_empty() && name.bytes().all(|byte| (0x21..0x7f).contains(&byte));
    let value_ok = value
        .bytes()
        .all(|byte| (byte >= 0x20 || byte == b'\t') && byte < 0x7f);
    if name_ok && value_ok {
        Ok(())
    } else {
        Err(Error::Header(name.to_owned()))
    }
}

fn build_request(
    method: reqwest::Method,
    url: String,
    headers: Vec<(String, String)>,
    body: Option<(&'static str, Vec<u8>)>,
) -> Result<Request, Error> {
    for (name, value) in &headers {
        check_header(name, value)?;
    }
    let (content_type, body) = body.map_or((None, None), |(kind, bytes)| (Some(kind), Some(bytes)));
    Ok(Request {
        method,
        url,
        headers,
        content_type,
        body,
    })
}

pub fn merge(
    host: &str,
    api_key: &str,
    device_id: &str,
    cursor: i64,
    full: bool,
    pending_deleted: &[String],
    backup: &Backup,
) -> Result<Request, Error> {
    let mut headers = base_headers(api_key, device_id);
    push_header(&mut headers, "X-Sync-Cursor", cursor.to_string());
    push_header(&mut headers, "X-Sync-Full", full.to_string());
    push_header(&mut headers, "Content-Encoding", "gzip");
    if !pending_deleted.is_empty() {
        push_header(
            &mut headers,
            "X-Sync-Deleted-Categories",
            pending_deleted.join(","),
        );
    }
    let payload = body::request_body(backup, true)?;
    build_request(
        reqwest::Method::POST,
        format!("{host}/api/sync/v2/merge"),
        headers,
        Some((OCTET_TYPE, payload)),
    )
}

pub fn pull(host: &str, api_key: &str, device_id: &str, last_etag: &str) -> Result<Request, Error> {
    let mut headers = base_headers(api_key, device_id);
    if !last_etag.is_empty() {
        push_header(&mut headers, "If-None-Match", last_etag);
    }
    build_request(
        reqwest::Method::GET,
        format!("{host}/api/sync/content"),
        headers,
        None,
    )
}

pub fn push(
    host: &str,
    api_key: &str,
    device_id: &str,
    etag: &str,
    backup: &Backup,
) -> Result<Request, Error> {
    body::ensure_not_empty(backup)?;
    let mut headers = base_headers(api_key, device_id);
    push_header(&mut headers, "Content-Encoding", "gzip");
    if !etag.is_empty() {
        push_header(&mut headers, "If-Match", etag);
    }
    let payload = body::request_body(backup, true)?;
    build_request(
        reqwest::Method::PUT,
        format!("{host}/api/sync/content"),
        headers,
        Some((OCTET_TYPE, payload)),
    )
}

pub fn deleted_chapters_json(keys: &[String]) -> Result<Vec<u8>, Error> {
    Ok(serde_json::to_vec(&DeletedBody {
        deleted_chapters: keys,
    })?)
}

pub fn deletions(
    host: &str,
    api_key: &str,
    device_id: &str,
    sent: &[String],
) -> Result<Option<Request>, Error> {
    if sent.is_empty() {
        return Ok(None);
    }
    let payload = deleted_chapters_json(sent)?;
    build_request(
        reqwest::Method::POST,
        format!("{host}/api/sync/v2/deletions"),
        base_headers(api_key, device_id),
        Some((JSON_TYPE, payload)),
    )
    .map(Some)
}

pub fn event(
    host: &str,
    api_key: &str,
    device_id: &str,
    status: EventStatus,
    message: Option<&str>,
) -> Result<Request, Error> {
    let payload = serde_json::to_vec(&EventBody {
        event: status,
        device_id,
        device_name: DEVICE_NAME,
        message,
    })?;
    build_request(
        reqwest::Method::POST,
        format!("{host}/api/sync/event"),
        base_headers(api_key, device_id),
        Some((JSON_TYPE, payload)),
    )
}

pub fn probe(host: &str, api_key: &str, device_id: &str) -> Result<Request, Error> {
    build_request(
        reqwest::Method::GET,
        format!("{host}/api/sync/v2/capabilities"),
        base_headers(api_key, device_id),
        None,
    )
}

#[must_use]
pub fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .rev()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn decode_remote(bytes: &[u8]) -> Result<Backup, Error> {
    backup::decode_raw(bytes)
        .map_err(|error| Error::Content(format!("Bad content responded from server: {error}")))
}

pub fn merge_reply(
    status: u16,
    headers: &[(String, String)],
    body: &[u8],
) -> Result<MergeReply, Error> {
    if !(200..300).contains(&status) {
        return Err(Error::Failed(format!(
            "Failed to sync: {status} {}",
            String::from_utf8_lossy(body)
        )));
    }
    let backup = decode_remote(body)?;
    let cursor = header(headers, "X-Sync-Cursor")
        .and_then(kotlin::java_long)
        .ok_or(Error::MissingCursor)?;
    Ok(MergeReply {
        backup,
        cursor,
        changed: header(headers, "X-Sync-Changed").is_none_or(kotlin::java_bool),
        full_requested: header(headers, "X-Sync-Full-Requested").is_some_and(kotlin::java_bool),
    })
}

pub fn pull_reply(
    status: u16,
    last_etag: &str,
    headers: &[(String, String)],
    body: &[u8],
) -> Result<Pull, Error> {
    match status {
        304 if last_etag.is_empty() => Err(Error::NotModifiedWithoutETag),
        304 => Ok(Pull::NotModified(last_etag.to_owned())),
        404 => Ok(Pull::Missing),
        200..=299 => {
            let etag = header(headers, "ETag")
                .filter(|value| !value.is_empty())
                .ok_or(Error::MissingETag)?;
            Ok(match decode_remote(body) {
                Ok(backup) => Pull::Remote(etag.to_owned(), Box::new(backup)),
                Err(_) => Pull::Invalid,
            })
        }
        _ => Err(Error::Failed(format!(
            "Failed to download sync data: {}",
            String::from_utf8_lossy(body)
        ))),
    }
}

pub fn push_reply(status: u16, headers: &[(String, String)]) -> Result<Option<String>, Error> {
    if !(200..300).contains(&status) {
        return Ok(None);
    }
    let etag = header(headers, "ETag")
        .filter(|value| !value.is_empty())
        .ok_or(Error::MissingETag)?;
    Ok(Some(etag.to_owned()))
}

pub fn probe_reply(status: u16) -> Result<bool, Error> {
    match status {
        200 => Ok(true),
        404 => Ok(false),
        other => Err(Error::Probe(other)),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClientIdentity<'a> {
    pub host: &'a str,
    pub api_key: &'a str,
    pub device_id: &'a str,
    pub device_name: &'a str,
    pub app_name: &'a str,
    pub app_version: &'a str,
}

impl<'a> ClientIdentity<'a> {
    #[must_use]
    pub const fn koma(host: &'a str, api_key: &'a str, device_id: &'a str) -> Self {
        Self {
            host,
            api_key,
            device_id,
            device_name: KOMA_DEVICE_NAME,
            app_name: KOMA_APP_NAME,
            app_version: KOMA_APP_VERSION,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FullSyncCapabilities {
    #[serde(default)]
    pub parts: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KnownFieldsCapabilities {
    #[serde(default)]
    pub kinds: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capabilities {
    #[serde(default)]
    pub features: Vec<String>,
    #[serde(default, rename = "fullSync")]
    pub full_sync: Option<FullSyncCapabilities>,
    #[serde(default, rename = "knownFields")]
    pub known_fields: Option<KnownFieldsCapabilities>,
}

impl Capabilities {
    #[must_use]
    pub fn has_feature(&self, feature: &str) -> bool {
        self.features.iter().any(|item| item == feature)
    }

    #[must_use]
    pub fn suggested_parts(&self) -> u32 {
        if !self.has_feature("parts") {
            return 1;
        }
        self.full_sync
            .as_ref()
            .map_or(1, |full| full.parts.clamp(1, 1024))
    }

    #[must_use]
    pub fn should_upload_tracking(&self, flags: BackupFlags) -> bool {
        if !flags.include_manga || !flags.include_tracking {
            return false;
        }
        if self.has_feature("tracker-unlinks") {
            return true;
        }
        !(self.has_feature("known-fields") || self.has_feature("keeps-unstated-lists"))
    }

    #[must_use]
    pub fn known_fields_header(&self, flags: BackupFlags) -> Option<String> {
        if !self.has_feature("known-fields") {
            return None;
        }
        let kinds = self
            .known_fields
            .as_ref()
            .map_or(&[][..], |entry| entry.kinds.as_slice());
        if kinds.is_empty() {
            return None;
        }
        let mut sections = Vec::new();
        for kind in kinds {
            match kind.as_str() {
                "manga" if flags.include_manga => {
                    let mut fields = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 13, 14];
                    if flags.include_chapters {
                        fields.push(16);
                    }
                    if flags.include_categories {
                        fields.push(17);
                    }
                    if flags.include_tracking && self.has_feature("tracker-unlinks") {
                        fields.push(18);
                    }
                    fields.extend([100, 101, 103]);
                    if flags.include_history {
                        fields.push(104);
                    }
                    fields.extend([105, 106, 109, 111, 112]);
                    if let Some(formatted) = format_id_ranges(&fields) {
                        sections.push(format!("manga={formatted}"));
                    }
                }
                "chapter" if flags.include_manga && flags.include_chapters => {
                    sections.push("chapter=1-13".to_owned());
                }
                "history" if flags.include_manga && flags.include_history => {
                    sections.push("history=1,2".to_owned());
                }
                _ => {}
            }
        }
        (!sections.is_empty()).then(|| sections.join(";"))
    }

    #[must_use]
    pub fn known_trackers_header(&self, flags: BackupFlags, tracker_ids: &[i32]) -> Option<String> {
        if !flags.include_manga || !flags.include_tracking || !self.has_feature("tracker-unlinks") {
            return None;
        }
        format_id_ranges(tracker_ids)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionItem {
    pub kind: String,
    pub key: String,
    pub at: i64,
}

#[derive(Serialize)]
struct DeletionsV2Body<'a> {
    items: &'a [DeletionItem],
}

#[derive(Clone, Copy, Debug)]
pub struct MergeV2Options<'a> {
    pub cursor: i64,
    pub full: bool,
    pub part: Option<(u32, u32)>,
    pub deleted_categories: &'a [String],
    pub known_fields: Option<&'a str>,
    pub known_trackers: Option<&'a str>,
}

#[derive(Debug)]
pub struct MergeV2Reply {
    pub backup: Backup,
    pub cursor: i64,
    pub changed: bool,
    pub full_requested: bool,
    pub part: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PushV1Outcome {
    Accepted(String),
    PreconditionFailed,
}

#[must_use]
pub fn normalize_host(host: &str) -> String {
    host.trim().trim_end_matches('/').to_owned()
}

#[must_use]
pub fn format_id_ranges(ids: &[i32]) -> Option<String> {
    let mut sorted: Vec<i32> = ids.iter().copied().filter(|&id| id > 0).collect();
    if sorted.is_empty() {
        return None;
    }
    sorted.sort_unstable();
    sorted.dedup();
    let mut parts = Vec::new();
    let mut start = sorted[0];
    let mut end = sorted[0];
    for id in sorted.into_iter().skip(1) {
        if id != end.saturating_add(1) {
            push_range(&mut parts, start, end);
            start = id;
        }
        end = id;
    }
    push_range(&mut parts, start, end);
    Some(parts.join(","))
}

fn push_range(parts: &mut Vec<String>, start: i32, end: i32) {
    if start == end {
        parts.push(start.to_string());
    } else if start + 1 == end {
        parts.push(start.to_string());
        parts.push(end.to_string());
    } else {
        parts.push(format!("{start}-{end}"));
    }
}

#[must_use]
pub const fn is_unauthorized_status(status: u16) -> bool {
    status == 401 || status == 403
}

#[must_use]
pub const fn is_retryable_status(status: u16) -> bool {
    (status >= 500 && status <= 599) || status == 408 || status == 429
}

fn identity_headers(identity: &ClientIdentity<'_>) -> Vec<(String, String)> {
    let mut headers = vec![
        ("X-API-Token".to_owned(), identity.api_key.to_owned()),
        ("X-Device-ID".to_owned(), identity.device_id.to_owned()),
        ("X-Device-Name".to_owned(), identity.device_name.to_owned()),
    ];
    if !identity.app_name.is_empty() {
        push_header(&mut headers, "X-App-Name", identity.app_name);
    }
    if !identity.app_version.is_empty() {
        push_header(&mut headers, "X-App-Version", identity.app_version);
    }
    headers
}

pub fn probe_v2(identity: &ClientIdentity<'_>) -> Result<Request, Error> {
    build_request(
        reqwest::Method::GET,
        format!("{}/api/sync/v2/capabilities", identity.host),
        identity_headers(identity),
        None,
    )
}

pub fn probe_v2_reply(status: u16, body: &[u8]) -> Result<Option<Capabilities>, Error> {
    match status {
        200 => {
            if body.is_empty() {
                return Ok(Some(Capabilities::default()));
            }
            let caps = serde_json::from_slice::<Capabilities>(body).unwrap_or_default();
            Ok(Some(caps))
        }
        404 => Ok(None),
        code if is_unauthorized_status(code) => Err(Error::Unauthorized(code)),
        other => Err(Error::HttpStatus {
            status: other,
            body: String::from_utf8_lossy(body).into_owned(),
        }),
    }
}

pub fn merge_v2(
    identity: &ClientIdentity<'_>,
    options: &MergeV2Options<'_>,
    backup: &Backup,
) -> Result<Request, Error> {
    let mut headers = identity_headers(identity);
    push_header(&mut headers, "X-Sync-Cursor", options.cursor.to_string());
    push_header(&mut headers, "X-Sync-Full", options.full.to_string());
    push_header(&mut headers, "Content-Encoding", "gzip");
    if let Some((index, count)) = options.part {
        push_header(&mut headers, "X-Sync-Part", format!("{index}/{count}"));
    }
    if !options.deleted_categories.is_empty() {
        push_header(
            &mut headers,
            "X-Sync-Deleted-Categories",
            options.deleted_categories.join(","),
        );
    }
    if let Some(known_fields) = options.known_fields {
        push_header(&mut headers, "X-Sync-Known-Fields", known_fields);
    }
    if let Some(known_trackers) = options.known_trackers {
        push_header(&mut headers, "X-Sync-Known-Trackers", known_trackers);
    }
    let payload = body::request_body(backup, true)?;
    build_request(
        reqwest::Method::POST,
        format!("{}/api/sync/v2/merge", identity.host),
        headers,
        Some((OCTET_TYPE, payload)),
    )
}

pub fn merge_v2_reply(
    status: u16,
    headers: &[(String, String)],
    body: &[u8],
) -> Result<MergeV2Reply, Error> {
    if is_unauthorized_status(status) {
        return Err(Error::Unauthorized(status));
    }
    if !(200..300).contains(&status) {
        return Err(Error::HttpStatus {
            status,
            body: String::from_utf8_lossy(body).into_owned(),
        });
    }
    let backup = decode_remote(body)?;
    let cursor = header(headers, "X-Sync-Cursor")
        .and_then(kotlin::java_long)
        .ok_or(Error::MissingCursor)?;
    Ok(MergeV2Reply {
        backup,
        cursor,
        changed: header(headers, "X-Sync-Changed").is_none_or(kotlin::java_bool),
        full_requested: header(headers, "X-Sync-Full-Requested").is_some_and(kotlin::java_bool),
        part: header(headers, "X-Sync-Part").map(str::to_owned),
    })
}

pub fn deletions_v2(
    identity: &ClientIdentity<'_>,
    items: &[DeletionItem],
) -> Result<Option<Request>, Error> {
    if items.is_empty() {
        return Ok(None);
    }
    let payload = serde_json::to_vec(&DeletionsV2Body { items })?;
    build_request(
        reqwest::Method::POST,
        format!("{}/api/sync/v2/deletions", identity.host),
        identity_headers(identity),
        Some((JSON_TYPE, payload)),
    )
    .map(Some)
}

pub fn pull_v1(identity: &ClientIdentity<'_>, last_etag: &str) -> Result<Request, Error> {
    let mut headers = identity_headers(identity);
    if !last_etag.is_empty() {
        push_header(&mut headers, "If-None-Match", last_etag);
    }
    build_request(
        reqwest::Method::GET,
        format!("{}/api/sync/content", identity.host),
        headers,
        None,
    )
}

pub fn pull_v1_reply(
    status: u16,
    last_etag: &str,
    headers: &[(String, String)],
    body: &[u8],
) -> Result<Pull, Error> {
    if is_unauthorized_status(status) {
        return Err(Error::Unauthorized(status));
    }
    match status {
        304 if last_etag.is_empty() => Err(Error::NotModifiedWithoutETag),
        304 => Ok(Pull::NotModified(last_etag.to_owned())),
        404 => Ok(Pull::Missing),
        200..=299 => {
            let etag = header(headers, "ETag")
                .filter(|value| !value.is_empty())
                .ok_or(Error::MissingETag)?;
            Ok(match decode_remote(body) {
                Ok(backup) => Pull::Remote(etag.to_owned(), Box::new(backup)),
                Err(_) => Pull::Invalid,
            })
        }
        other => Err(Error::HttpStatus {
            status: other,
            body: String::from_utf8_lossy(body).into_owned(),
        }),
    }
}

pub fn push_v1(
    identity: &ClientIdentity<'_>,
    etag: &str,
    backup: &Backup,
) -> Result<Request, Error> {
    body::ensure_not_empty(backup)?;
    let mut headers = identity_headers(identity);
    push_header(&mut headers, "Content-Encoding", "gzip");
    if !etag.is_empty() {
        push_header(&mut headers, "If-Match", etag);
    }
    let payload = body::request_body(backup, true)?;
    build_request(
        reqwest::Method::PUT,
        format!("{}/api/sync/content", identity.host),
        headers,
        Some((OCTET_TYPE, payload)),
    )
}

pub fn push_v1_reply(
    status: u16,
    headers: &[(String, String)],
    body: &[u8],
) -> Result<PushV1Outcome, Error> {
    if is_unauthorized_status(status) {
        return Err(Error::Unauthorized(status));
    }
    if status == 412 {
        return Ok(PushV1Outcome::PreconditionFailed);
    }
    if !(200..300).contains(&status) {
        return Err(Error::HttpStatus {
            status,
            body: String::from_utf8_lossy(body).into_owned(),
        });
    }
    let etag = header(headers, "ETag")
        .filter(|value| !value.is_empty())
        .ok_or(Error::MissingETag)?;
    Ok(PushV1Outcome::Accepted(etag.to_owned()))
}

pub fn event_v2(
    identity: &ClientIdentity<'_>,
    status: EventStatus,
    message: Option<&str>,
) -> Result<Request, Error> {
    let payload = serde_json::to_vec(&EventBody {
        event: status,
        device_id: identity.device_id,
        device_name: identity.device_name,
        message,
    })?;
    build_request(
        reqwest::Method::POST,
        format!("{}/api/sync/event", identity.host),
        identity_headers(identity),
        Some((JSON_TYPE, payload)),
    )
}
