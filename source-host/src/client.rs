use std::ffi::OsString;
use std::future::Future;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::process::{Child, Command};
use tokio::sync::{Semaphore, broadcast, mpsc, oneshot};

use super::ProgressTx;
use super::client_actor::{self, CAPACITY, Registration, Rpc, disconnected};
use super::error::SourceError;
use super::types::{
    Fetched, Filter, FilterChange, MangaUpdate, MangasPage, Notification, Page, PrefValue,
    Preference, SChapter, SManga, SourceInfo, Urls,
};

pub type SpawnFuture = Pin<Box<dyn Future<Output = std::io::Result<HostIo>> + Send>>;
pub type SpawnFn = Arc<dyn Fn() -> SpawnFuture + Send + Sync>;

pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_mins(10);

pub struct HostIo {
    pub stdin: Box<dyn AsyncWrite + Unpin + Send>,
    pub stdout: Box<dyn AsyncRead + Unpin + Send>,
    pub child: Option<Child>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionLoad {
    pub jar_path: String,
    pub class_name: String,
}

struct Inner {
    spawn: SpawnFn,
    idle_timeout: Duration,
    commands: OnceLock<mpsc::UnboundedSender<client_actor::Command>>,
    notifications: broadcast::Sender<Notification>,
    slots: Semaphore,
    next_id: AtomicU64,
}

struct CancelCall<'a> {
    commands: &'a mpsc::UnboundedSender<client_actor::Command>,
    id: Option<u64>,
}

impl Drop for CancelCall<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            let _ = self.commands.send(client_actor::Command::Cancel(id));
        }
    }
}

#[derive(Clone)]
pub struct HostClient {
    inner: Arc<Inner>,
}

impl HostClient {
    #[must_use]
    pub fn new(program: impl Into<OsString>, args: Vec<OsString>) -> Self {
        let program = program.into();
        let spawn: SpawnFn = Arc::new(move || {
            let program = program.clone();
            let args = args.clone();
            Box::pin(async move { spawn_process(program, args) })
        });
        Self::from_spawner(spawn)
    }

    #[must_use]
    pub fn from_spawner(spawn: SpawnFn) -> Self {
        Self::with_spawner_and_idle(spawn, DEFAULT_IDLE_TIMEOUT)
    }

    #[must_use]
    pub fn with_idle_timeout(self, idle_timeout: Duration) -> Self {
        Self::with_spawner_and_idle(Arc::clone(&self.inner.spawn), idle_timeout)
    }

    fn with_spawner_and_idle(spawn: SpawnFn, idle_timeout: Duration) -> Self {
        let (notifications, _) = broadcast::channel(64);
        Self {
            inner: Arc::new(Inner {
                spawn,
                idle_timeout,
                commands: OnceLock::new(),
                notifications,
                slots: Semaphore::new(CAPACITY),
                next_id: AtomicU64::new(0),
            }),
        }
    }

    fn commands(&self) -> &mpsc::UnboundedSender<client_actor::Command> {
        self.inner.commands.get_or_init(|| {
            let (sender, receiver) = mpsc::unbounded_channel();
            tokio::spawn(client_actor::run(
                Arc::clone(&self.inner.spawn),
                receiver,
                self.inner.notifications.clone(),
                self.inner.idle_timeout,
            ));
            sender
        })
    }

    pub fn remember(&self, extension: ExtensionLoad) {
        let _ = self
            .commands()
            .send(client_actor::Command::Remember(extension));
    }

    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<Notification> {
        self.inner.notifications.subscribe()
    }

    pub fn refresh(&self) {
        if let Some(commands) = self.inner.commands.get() {
            let _ = commands.send(client_actor::Command::Refresh);
        }
    }

    pub async fn is_running(&self) -> bool {
        let Some(commands) = self.inner.commands.get() else {
            return false;
        };
        let (reply, receiver) = oneshot::channel();
        commands.send(client_actor::Command::Running(reply)).is_ok()
            && receiver.await.unwrap_or(false)
    }

    pub async fn load_extension(
        &self,
        jar_path: String,
        class_name: String,
    ) -> Result<Vec<SourceInfo>, SourceError> {
        let params = json!({ "jarPath": jar_path, "className": class_name });
        let registration = Registration::Load(ExtensionLoad {
            jar_path,
            class_name,
        });
        let value = self
            .call_value("ext.load", params, None, Some(registration))
            .await?;
        decode(value)
    }

    pub async fn unload_extension(
        &self,
        jar_path: String,
        source_ids: Vec<i64>,
    ) -> Result<(), SourceError> {
        let params = json!({ "jarPath": jar_path, "sourceIds": source_ids });
        self.call_value(
            "ext.unload",
            params,
            None,
            Some(Registration::Unload(jar_path)),
        )
        .await?;
        Ok(())
    }

    pub async fn call<P, R>(&self, method: &str, params: P) -> Result<R, SourceError>
    where
        P: Serialize,
        R: DeserializeOwned,
    {
        self.call_with_progress(method, params, None).await
    }

    pub async fn call_with_progress<P, R>(
        &self,
        method: &str,
        params: P,
        progress: Option<ProgressTx>,
    ) -> Result<R, SourceError>
    where
        P: Serialize,
        R: DeserializeOwned,
    {
        let params =
            serde_json::to_value(params).map_err(|error| SourceError::Other(error.to_string()))?;
        let value = self.call_value(method, params, progress, None).await?;
        decode(value)
    }

    async fn call_value(
        &self,
        method: &str,
        params: Value,
        progress: Option<ProgressTx>,
        registration: Option<Registration>,
    ) -> Result<Value, SourceError> {
        let _slot = self
            .inner
            .slots
            .acquire()
            .await
            .map_err(|_| disconnected())?;
        let commands = self.commands();
        for _ in 0..2 {
            let id = self
                .inner
                .next_id
                .fetch_add(2, Ordering::Relaxed)
                .wrapping_add(2);
            let (reply, receiver) = oneshot::channel();
            commands
                .send(client_actor::Command::Call(Rpc {
                    id,
                    method: method.to_owned(),
                    params: params.clone(),
                    registration: registration.clone(),
                    reply,
                    progress: progress.clone(),
                }))
                .map_err(|_| disconnected())?;
            let mut cancel = CancelCall {
                commands,
                id: Some(id),
            };
            let result = receiver.await;
            cancel.id = None;
            if let Ok(result) = result {
                return result;
            }
        }
        Err(disconnected())
    }
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T, SourceError> {
    serde_json::from_value(value).map_err(|error| SourceError::Other(error.to_string()))
}

pub fn spawn_process(program: OsString, args: Vec<OsString>) -> std::io::Result<HostIo> {
    let mut command = Command::new(program);
    command
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    let mut child = command.spawn()?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| std::io::Error::other("extension host stdin unavailable"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| std::io::Error::other("extension host stdout unavailable"))?;
    Ok(HostIo {
        stdin: Box::new(stdin),
        stdout: Box::new(stdout),
        child: Some(child),
    })
}

impl std::fmt::Debug for HostClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("HostClient").finish_non_exhaustive()
    }
}

impl HostClient {
    pub async fn popular(&self, source_id: i64, page: i32) -> Result<MangasPage, SourceError> {
        self.call(
            "source.popular",
            json!({ "sourceId": source_id, "page": page }),
        )
        .await
    }

    pub async fn latest(&self, source_id: i64, page: i32) -> Result<MangasPage, SourceError> {
        self.call(
            "source.latest",
            json!({ "sourceId": source_id, "page": page }),
        )
        .await
    }

    pub async fn search(
        &self,
        source_id: i64,
        page: i32,
        query: &str,
        filters: &[FilterChange],
    ) -> Result<MangasPage, SourceError> {
        self.call(
            "source.search",
            json!({
                "sourceId": source_id,
                "page": page,
                "query": query,
                "filters": filters,
            }),
        )
        .await
    }

    pub async fn filters(&self, source_id: i64) -> Result<Vec<Filter>, SourceError> {
        self.call("source.filters", json!({ "sourceId": source_id }))
            .await
    }

    pub async fn manga_update(
        &self,
        source_id: i64,
        manga: &SManga,
        chapters: &[SChapter],
        fetch_details: bool,
        fetch_chapters: bool,
    ) -> Result<MangaUpdate, SourceError> {
        self.call(
            "source.mangaUpdate",
            json!({
                "sourceId": source_id,
                "manga": manga,
                "chapters": chapters,
                "fetchDetails": fetch_details,
                "fetchChapters": fetch_chapters,
            }),
        )
        .await
    }

    pub async fn prepare_chapters(
        &self,
        source_id: i64,
        manga: &SManga,
        chapters: &[SChapter],
    ) -> Result<Vec<SChapter>, SourceError> {
        self.call(
            "source.prepareChapters",
            json!({ "sourceId": source_id, "manga": manga, "chapters": chapters }),
        )
        .await
    }

    pub async fn urls(
        &self,
        source_id: i64,
        manga: Option<&SManga>,
        chapters: &[SChapter],
    ) -> Result<Urls, SourceError> {
        let mut params = serde_json::Map::new();
        params.insert("sourceId".to_owned(), json!(source_id));
        if let Some(manga) = manga {
            params.insert(
                "manga".to_owned(),
                serde_json::to_value(manga)
                    .map_err(|error| SourceError::Other(error.to_string()))?,
            );
        }
        params.insert(
            "chapters".to_owned(),
            serde_json::to_value(chapters)
                .map_err(|error| SourceError::Other(error.to_string()))?,
        );
        self.call("source.urls", Value::Object(params)).await
    }

    pub async fn page_list(
        &self,
        source_id: i64,
        chapter: &SChapter,
    ) -> Result<Vec<Page>, SourceError> {
        self.call(
            "source.pageList",
            json!({ "sourceId": source_id, "chapter": chapter }),
        )
        .await
    }

    pub async fn image_url(&self, source_id: i64, page: &Page) -> Result<String, SourceError> {
        self.call(
            "source.imageUrl",
            json!({ "sourceId": source_id, "page": page }),
        )
        .await
    }

    pub async fn fetch_image(
        &self,
        source_id: i64,
        page: &Page,
        progress: Option<ProgressTx>,
    ) -> Result<Fetched, SourceError> {
        let scratch = scratch_dir().await?;
        let dest = scratch.path().join("image.tmp");
        let written = self
            .call_with_progress(
                "source.fetchImage",
                json!({ "sourceId": source_id, "page": page, "destPath": dest }),
                progress,
            )
            .await;
        read_back(&dest, written).await
    }

    pub async fn fetch_thumbnail(&self, source_id: i64, url: &str) -> Result<Fetched, SourceError> {
        let scratch = scratch_dir().await?;
        let dest = scratch.path().join("image.tmp");
        let written = self
            .call(
                "source.fetchThumbnail",
                json!({ "sourceId": source_id, "url": url, "destPath": dest }),
            )
            .await;
        read_back(&dest, written).await
    }

    pub async fn preferences(&self, source_id: i64) -> Result<Vec<Preference>, SourceError> {
        self.call("source.preferences", json!({ "sourceId": source_id }))
            .await
    }

    pub async fn set_preference(
        &self,
        source_id: i64,
        position: usize,
        value: PrefValue,
    ) -> Result<Vec<Preference>, SourceError> {
        self.call(
            "source.setPreference",
            json!({ "sourceId": source_id, "position": position, "value": value }),
        )
        .await
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Written {
    content_type: String,
}

async fn scratch_dir() -> Result<tempfile::TempDir, SourceError> {
    tokio::task::spawn_blocking(|| tempfile::Builder::new().prefix("suwayomi-").tempdir())
        .await
        .map_err(|_| local_io_error())?
        .map_err(|_| local_io_error())
}

async fn read_back(
    dest: &std::path::Path,
    written: Result<Written, SourceError>,
) -> Result<Fetched, SourceError> {
    let content_type = written?.content_type;
    let body = tokio::fs::read(dest).await.map_err(|_| local_io_error())?;
    Ok(Fetched { content_type, body })
}

fn local_io_error() -> SourceError {
    SourceError::Io {
        host_unreachable: false,
    }
}
