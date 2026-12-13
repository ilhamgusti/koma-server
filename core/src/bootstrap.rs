use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::db::Database;
use axum::Router;
use tokio_util::sync::CancellationToken;

use crate::backup::import::BackupImporter;
use crate::config::{self, ServerConfig};
use crate::db;
use crate::download::{ChapterLayout, DownloadConfig, DownloadQueue};
use crate::graphql::api_category::ImageCacheDirs;
use crate::graphql::api_track::{
    DynTransport, KoreaderSyncRuntime, ReqwestDynTransport, SyncStates,
};
use crate::graphql::api_user::info_query::ServerUpdateSource;
use crate::graphql::api_user::info_webui::WebUiControl;
use crate::graphql::api_user::user_mutation::JwtSecret;
use crate::graphql::api_user::webview_mutation::CacheDir;
use crate::graphql::http::{GraphQLState, TemporaryFileStorage, graphql_router_for_state};
use crate::graphql::schema::{AppSchema, schema_builder};
use crate::h2migrate;
use crate::lifecycle::TaskScope;
use crate::local::LocalSource;
use crate::opds::builder::prefetch::shutdown_prefetch;
use crate::opds::controller::{OpdsDeps, opds_router};
use crate::opds::i18n::Localization;
use crate::pages::thumbnail::Dirs;
use crate::rest::{RestDeps, RestPaths, rest_router};
use crate::server::{ServerDeps, SessionStore, SharedWebRoot, server_router, wrap};
use crate::shared_prefs::SharedPrefs;
use crate::source::{HostClient, SourceRegistry};
use crate::syncyomi::{SyncPrefsStore, SyncRuntime};
use crate::track::http::HttpClient;
use crate::track::manager::Trackers;
use crate::track::preferences::{FileStore, TrackerPreferences};
use crate::update::{UpdateConfig, Updater};
use crate::user::backfill;
use crate::user::jwt::persisted_secret;
use crate::webui::{WebInterface, WebUiClient, WebUiPaths};

pub type Overrides = HashMap<String, String>;

const DATABASE_FILE: &str = "database.turso.db";
const H2_FILE: &str = "database.mv.db";
const DEFAULT_PORT: u16 = 4567;
const BACKFILL_SAVED: u32 = 4;
const MIGRATIONS_DONE: u32 = 5;
const SESSION_IDLE: Duration = Duration::from_mins(30);

#[derive(Debug)]
pub struct BootError(String);

impl fmt::Display for BootError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for BootError {}

fn fail(step: &str, error: impl fmt::Display) -> BootError {
    BootError(format!("{step}: {error}"))
}

pub struct ShutdownControl {
    http_token: CancellationToken,
    bg: TaskScope,
    backup: Arc<BackupImporter>,
    downloads: Arc<DownloadQueue>,
    updater: Arc<Updater>,
    sync_runtime: Arc<SyncRuntime>,
    koreader: Arc<KoreaderSyncRuntime>,
    database: Arc<Database>,
}

impl ShutdownControl {
    #[must_use]
    pub fn http_token(&self) -> CancellationToken {
        self.http_token.clone()
    }

    pub async fn drain_background(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let remaining = || deadline.saturating_duration_since(Instant::now());
        self.backup.cancel();
        self.updater.shutdown();
        self.sync_runtime.shutdown();
        shutdown_prefetch();
        let _ = tokio::time::timeout(remaining(), self.koreader.flush_and_shutdown()).await;
        let _ = tokio::time::timeout(remaining(), self.downloads.stop()).await;
        let _ = self.bg.drain(remaining()).await;
    }

    pub async fn shutdown(self, bg_timeout: Duration) {
        self.http_token.cancel();
        self.drain_background(bg_timeout).await;
        self.database.shutdown().await;
    }
}

struct DeferredStart {
    config: Arc<ServerConfig>,
    bg: TaskScope,
    downloads: Arc<DownloadQueue>,
    updater: Arc<Updater>,
    sync_runtime: Arc<SyncRuntime>,
    web_ui: Arc<WebInterface>,
    web_ui_sync: bool,
    global_update_interval: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BrowserLaunch {
    Browser(String),
    Electron { path: String, url: String },
}

#[must_use]
pub fn browser_launch(config: &ServerConfig) -> Option<BrowserLaunch> {
    if !flag(config, "initialOpenInBrowserEnabled") || !flag(config, "webUIEnabled") {
        return None;
    }
    let raw_ip = text(config, "ip");
    let host = match raw_ip.trim() {
        "" | "0.0.0.0" => "127.0.0.1",
        other => other,
    };
    let port = integer(config, "port")
        .and_then(|value| u16::try_from(value).ok())
        .unwrap_or(DEFAULT_PORT);
    let raw_subpath = text(config, "webUISubpath");
    let subpath = raw_subpath.trim().trim_matches('/');
    let url = if subpath.is_empty() {
        format!("http://{host}:{port}")
    } else {
        format!("http://{host}:{port}/{subpath}/")
    };
    if text(config, "webUIInterface")
        .trim()
        .eq_ignore_ascii_case("ELECTRON")
    {
        Some(BrowserLaunch::Electron {
            path: text(config, "electronPath"),
            url,
        })
    } else {
        Some(BrowserLaunch::Browser(url))
    }
}

pub struct Running {
    pub router: Router,
    pub downloads: Arc<DownloadQueue>,
    pub port: u16,
    pub database: Arc<Database>,
    pub shutdown: ShutdownControl,
    pub browser_launch: Option<BrowserLaunch>,
    deferred: Option<DeferredStart>,
}

impl Running {
    pub fn start_background(&mut self) {
        let Some(deferred) = self.deferred.take() else {
            return;
        };
        deferred
            .updater
            .schedule_update_task(deferred.global_update_interval);
        deferred.sync_runtime.start_scheduler();
        crate::backup::automatic::schedule(
            &deferred.bg,
            Arc::clone(&self.database),
            deferred.config,
        );
        let downloads = Arc::clone(&deferred.downloads);
        let token = deferred.bg.token().clone();
        deferred.bg.spawn(async move {
            tokio::select! {
                () = token.cancelled() => {}
                result = downloads.restore_and_resume_downloads() => {
                    if let Err(error) = result {
                        eprintln!("resuming downloads: {error}");
                    }
                    if !token.is_cancelled() {
                        downloads.start().await;
                    }
                }
            }
        });
        if deferred.web_ui_sync {
            deferred.web_ui.spawn_background_sync();
        }
    }
}

#[must_use]
pub fn process_overrides() -> Overrides {
    config::system_properties(
        std::env::var("JAVA_TOOL_OPTIONS").ok().as_deref(),
        std::env::args(),
    )
}

fn text(config: &ServerConfig, key: &str) -> String {
    config
        .get_json(key)
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_default()
}

fn number(config: &ServerConfig, key: &str) -> f64 {
    config
        .get_json(key)
        .and_then(|value| value.as_f64())
        .unwrap_or_default()
}

fn integer(config: &ServerConfig, key: &str) -> Option<u64> {
    config.get_json(key).and_then(|value| value.as_u64())
}

fn flag(config: &ServerConfig, key: &str) -> bool {
    config
        .get_json(key)
        .and_then(|value| value.as_bool())
        .unwrap_or_default()
}

fn path_setting(config: &ServerConfig, key: &str, fallback: PathBuf) -> PathBuf {
    let value = text(config, key);
    if value.trim().is_empty() {
        fallback
    } else {
        PathBuf::from(value)
    }
}

struct Layout {
    root: PathBuf,
    downloads: PathBuf,
    local: PathBuf,
    backups: PathBuf,
    extensions: PathBuf,
    cache: PathBuf,
    thumbnails_temp: PathBuf,
    manga_cache_temp: PathBuf,
    settings: PathBuf,
    web_ui_root: PathBuf,
    web_ui_serve: PathBuf,
}

impl Layout {
    fn new(root: &Path, config: &ServerConfig) -> Self {
        let temp = std::env::temp_dir().join("Tachidesk");
        Self {
            root: root.to_path_buf(),
            downloads: path_setting(config, "downloadsPath", root.join("downloads")),
            local: path_setting(config, "localSourcePath", root.join("local")),
            backups: path_setting(config, "backupPath", root.join("backups")),
            extensions: root.join("extensions"),
            cache: root.join("cache"),
            thumbnails_temp: temp.join("thumbnails"),
            manga_cache_temp: temp.join("manga-cache"),
            settings: root.join("settings"),
            web_ui_root: root.join("webUI"),
            web_ui_serve: temp.join("webUI-serve"),
        }
    }

    fn create_dirs(&self) -> Result<(), BootError> {
        let dirs = [
            &self.root,
            &self.downloads,
            &self.local,
            &self.backups,
            &self.extensions,
            &self.cache,
            &self.thumbnails_temp,
            &self.manga_cache_temp,
            &self.settings,
        ];
        for dir in dirs {
            fs::create_dir_all(dir).map_err(|error| fail("creating directories", error))?;
        }
        fs::create_dir_all(self.extensions.join("icon"))
            .map_err(|error| fail("creating directories", error))
    }

    fn thumbnail_downloads(&self) -> PathBuf {
        self.downloads.join("thumbnails")
    }

    fn chapter_layout(&self, sources: &Arc<SourceRegistry>) -> ChapterLayout {
        ChapterLayout {
            downloads: self.downloads.join("mangas"),
            cache: self.manga_cache_temp.clone(),
            sources: Arc::clone(sources),
        }
    }

    fn queue_file(&self) -> PathBuf {
        self.root.join("download-queue.json")
    }
}

async fn open_database(
    root: &Path,
    admin: &h2migrate::AdminCredentials,
) -> Result<Database, BootError> {
    let turso = root.join(DATABASE_FILE);
    let h2 = root.join(H2_FILE);
    if !turso.exists() && h2.exists() {
        let jar = installed_h2_jar().ok_or_else(|| {
            fail(
                "H2 migration",
                format!(
                    "found H2 database at {}, but no Suwayomi-Server or h2 jar was found next to this executable or in bin/ (place the jar there or set H2_JAR)",
                    h2.display()
                ),
            )
        })?;
        h2migrate::migrate(&h2, &jar, &turso, admin)
            .await
            .map_err(|error| fail("H2 migration", error))?;
    }
    let path = turso
        .to_str()
        .ok_or_else(|| fail("database path", "not UTF-8"))?;
    db::open(path)
        .await
        .map_err(|error| fail("opening the database", error))
}

fn installed_h2_jar() -> Option<PathBuf> {
    for var in ["H2_JAR", "SERVER_JAR"] {
        if let Some(value) = std::env::var_os(var) {
            let path = PathBuf::from(value);
            if path.is_file() {
                return Some(path);
            }
        }
    }
    let exe = std::env::current_exe().ok()?;
    find_installed_h2_jar(exe.parent()?)
}

fn find_installed_h2_jar(exe_dir: &Path) -> Option<PathBuf> {
    h2migrate::find_server_jar(exe_dir)
        .or_else(|| h2migrate::find_server_jar(&exe_dir.join("bin")))
        .or_else(|| h2migrate::find_h2_jar(exe_dir))
        .or_else(|| h2migrate::find_h2_jar(&exe_dir.join("bin")))
}

struct ParallelBoot {
    localization: Localization,
    tracker_store: FileStore,
    jwt: String,
    files: TemporaryFileStorage,
}

async fn spawn_boot<T, E>(
    step: &'static str,
    work: impl FnOnce() -> Result<T, E> + Send + 'static,
) -> Result<T, BootError>
where
    T: Send + 'static,
    E: fmt::Display + Send + 'static,
{
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| fail(step, error))?
        .map_err(|error| fail(step, error))
}

struct Services {
    db: Arc<Database>,
    config: Arc<ServerConfig>,
    jwt: Arc<JwtSecret>,
    sources: Arc<SourceRegistry>,
    downloads: Arc<DownloadQueue>,
    download_config: Arc<DownloadConfig>,
    updater: Arc<Updater>,
    trackers: Arc<Trackers>,
    web_ui: Arc<WebInterface>,
    web_ui_sync: bool,
    web_root: SharedWebRoot,
    sync: Arc<SyncStates>,
    sync_runtime: Arc<SyncRuntime>,
    koreader: Arc<KoreaderSyncRuntime>,
    backup: Arc<BackupImporter>,
    server_update: Arc<ServerUpdateSource>,
    image_dirs: Arc<ImageCacheDirs>,
    cache_dir: Arc<CacheDir>,
    files: TemporaryFileStorage,
    sessions: Arc<SessionStore>,
    localization: Arc<Localization>,
    http: reqwest::Client,
    layout: Layout,
    http_token: CancellationToken,
    bg: TaskScope,
}

fn build_download_config(
    config: &ServerConfig,
    layout: &Layout,
    sources: &Arc<SourceRegistry>,
) -> Arc<DownloadConfig> {
    Arc::new(DownloadConfig {
        max_sources_in_parallel: integer(config, "maxSourcesInParallel")
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(6)
            .max(1),
        download_as_cbz: flag(config, "downloadAsCbz"),
        downloads_root: layout.downloads.clone(),
        queue_file: layout.queue_file(),
        layout: layout.chapter_layout(sources),
    })
}

fn bind_runtime_settings(
    config: &ServerConfig,
    downloads: &Arc<DownloadQueue>,
    updater: &Arc<Updater>,
) {
    let downloads = Arc::downgrade(downloads);
    let updater = Arc::downgrade(updater);
    config.on_change(move |config, key| {
        let (Some(downloads), Some(updater)) = (downloads.upgrade(), updater.upgrade()) else {
            return;
        };
        match key {
            "downloadAsCbz" => downloads.set_download_as_cbz(flag(config, key)),
            "maxSourcesInParallel" => {
                let max = integer(config, key)
                    .and_then(|n| usize::try_from(n).ok())
                    .unwrap_or(6)
                    .clamp(1, 20);
                drop(downloads.request_max_sources(max));
                updater.set_max_sources_in_parallel(max);
            }
            "globalUpdateInterval" => updater.schedule_update_task(number(config, key)),
            _ => {}
        }
    });
}

async fn setup_web_ui(
    config: Arc<ServerConfig>,
    layout: &Layout,
    http: reqwest::Client,
    bg: TaskScope,
) -> (Arc<WebInterface>, bool, SharedWebRoot) {
    let web_ui = Arc::new(WebInterface::with_scope(
        config,
        WebUiPaths {
            web_ui_root: layout.web_ui_root.clone(),
            web_ui_serve: layout.web_ui_serve.clone(),
            tmp_dir: std::env::temp_dir(),
            bundled_zip: None,
            prefs_file: Some(layout.settings.join("webUI.json")),
        },
        WebUiClient::with_client(http),
        bg,
    ));
    let web_ui_sync = match web_ui.prepare_web_ui().await {
        Ok(needs_sync) => needs_sync,
        Err(error) => {
            eprintln!("WebUI setup failed: {error}");
            false
        }
    };
    let web_root = web_ui.web_root();
    (web_ui, web_ui_sync, web_root)
}

fn build_sync_runtime(
    db: &Database,
    http: reqwest::Client,
    backup: &Arc<BackupImporter>,
    trackers: &Arc<Trackers>,
    settings_dir: &Path,
    bg: &TaskScope,
) -> Result<Arc<SyncRuntime>, BootError> {
    let sync_prefs = Arc::new(
        SyncPrefsStore::open(settings_dir.join("sync.xml"))
            .map_err(|error| fail("sync preferences", error))?,
    );
    Ok(Arc::new(SyncRuntime::new(
        db.clone(),
        http,
        Arc::clone(backup),
        Arc::clone(trackers),
        sync_prefs,
        bg,
    )))
}

fn attach_sync_hooks(sync_runtime: &Arc<SyncRuntime>, updater: &Updater, backup: &BackupImporter) {
    updater.attach_sync_runtime(Arc::clone(sync_runtime));
    let sync_for_backup = Arc::downgrade(sync_runtime);
    backup.attach_user_settings_listener(Arc::new(move |user_id| {
        if let Some(sync_runtime) = sync_for_backup.upgrade() {
            sync_runtime.notify_user_settings_changed(user_id);
        }
    }));
}

fn build_image_cache_dirs(layout: &Layout) -> Arc<ImageCacheDirs> {
    Arc::new(ImageCacheDirs {
        thumbnail_downloads_root: layout.thumbnail_downloads().to_string_lossy().into_owned(),
        temp_thumbnail_cache_root: layout.thumbnails_temp.to_string_lossy().into_owned(),
        temp_manga_cache_root: layout.manga_cache_temp.to_string_lossy().into_owned(),
    })
}

impl Services {
    async fn build(
        db: Arc<Database>,
        config: Arc<ServerConfig>,
        layout: Layout,
        sources: Arc<SourceRegistry>,
        boot: ParallelBoot,
        http_token: CancellationToken,
        bg: TaskScope,
    ) -> Result<Self, BootError> {
        let http = suwayomi_source_host::shared_http_client()
            .map_err(|error| fail("HTTP client", error))?
            .clone();
        let download_config = build_download_config(&config, &layout, &sources);
        let downloads = Arc::new(DownloadQueue::with_scope(
            db.as_ref().clone(),
            Arc::clone(&sources),
            (*download_config).clone(),
            &bg,
        ));
        let updater = Arc::new(Updater::with_options_and_scope(
            db.as_ref().clone(),
            Arc::clone(&sources),
            UpdateConfig {
                global_update_interval_hours: number(&config, "globalUpdateInterval"),
                max_sources_in_parallel: download_config.max_sources_in_parallel,
            },
            Arc::new(
                crate::update::model::UpdateTimes::open(&layout.settings)
                    .map_err(|e| fail("loading update times", e))?,
            ),
            Some(crate::download::automatic::callback(
                &bg,
                &downloads,
                db.as_ref(),
            )),
            &bg,
        ));
        bind_runtime_settings(&config, &downloads, &updater);
        let preferences = TrackerPreferences::new(Arc::new(boot.tracker_store));
        let koreader = Arc::new(KoreaderSyncRuntime::with_scope(
            Arc::clone(&config),
            Arc::new(ReqwestDynTransport::new(http.clone())) as Arc<dyn DynTransport>,
            layout.downloads.clone(),
            std::env::consts::OS,
            bg.clone(),
        ));
        let (web_ui, web_ui_sync, web_root) =
            setup_web_ui(Arc::clone(&config), &layout, http.clone(), bg.clone()).await;
        let backup = Arc::new(BackupImporter::with_scope(&bg).with_sources(Arc::clone(&sources)));
        let trackers = Arc::new(Trackers::new(
            HttpClient::with_client(http.clone()),
            preferences,
        ));
        let sync_runtime = build_sync_runtime(
            db.as_ref(),
            http.clone(),
            &backup,
            &trackers,
            &layout.settings,
            &bg,
        )?;
        attach_sync_hooks(&sync_runtime, &updater, &backup);
        let sync = sync_runtime.sync_states();
        let image_dirs = build_image_cache_dirs(&layout);
        let cache_dir = Arc::new(CacheDir(layout.cache.clone()));
        Ok(Self {
            web_ui,
            web_ui_sync,
            web_root,
            jwt: Arc::new(JwtSecret(boot.jwt)),
            sync,
            sync_runtime,
            backup,
            server_update: Arc::new(ServerUpdateSource::github(http.clone())),
            image_dirs,
            cache_dir,
            files: boot.files,
            sessions: Arc::new(SessionStore::new(SESSION_IDLE)),
            localization: Arc::new(boot.localization),
            trackers,
            db,
            config,
            sources,
            downloads,
            download_config,
            updater,
            koreader,
            http,
            layout,
            http_token,
            bg,
        })
    }

    fn schema(&self) -> AppSchema {
        let web_ui: Arc<dyn WebUiControl> = Arc::clone(&self.web_ui) as Arc<dyn WebUiControl>;
        schema_builder()
            .data(Arc::clone(&self.downloads))
            .data(Arc::clone(&self.updater))
            .data(Arc::clone(&self.trackers))
            .data(Arc::clone(&self.sources))
            .data(Arc::clone(&self.config))
            .data(Arc::clone(&self.koreader))
            .data(Arc::clone(&self.jwt))
            .data(Arc::clone(&self.sync))
            .data(Arc::clone(&self.sync_runtime))
            .data(Arc::clone(&self.image_dirs))
            .data(Arc::clone(&self.backup))
            .data(Arc::clone(&self.server_update))
            .data(Arc::clone(&self.cache_dir))
            .data(web_ui)
            .data(Arc::new(self.files.clone()))
            .data(Arc::new(self.download_config.layout.clone()))
            .data(self.bg.clone())
            .finish()
    }

    fn server_deps(&self) -> ServerDeps {
        ServerDeps {
            db: Arc::clone(&self.db),
            config: Arc::clone(&self.config),
            jwt_secret: Arc::from(self.jwt.0.as_str()),
            localization: Arc::clone(&self.localization),
            sessions: Arc::clone(&self.sessions),
            web_root: Arc::clone(&self.web_root),
        }
    }

    fn rest_deps(&self) -> RestDeps {
        RestDeps {
            db: Arc::clone(&self.db),
            config: Arc::clone(&self.config),
            jwt_secret: Arc::from(self.jwt.0.as_str()),
            sources: Arc::clone(&self.sources),
            http: self.http.clone(),
            localization: Arc::clone(&self.localization),
            paths: Arc::new(RestPaths {
                thumbnails: Dirs {
                    downloads: self
                        .layout
                        .thumbnail_downloads()
                        .to_string_lossy()
                        .into_owned(),
                    cache: self.layout.thumbnails_temp.to_string_lossy().into_owned(),
                },
                extension_icons: self
                    .layout
                    .extensions
                    .join("icon")
                    .to_string_lossy()
                    .into_owned(),
                downloads_root: self.layout.downloads.to_string_lossy().into_owned(),
                chapters: self.download_config.layout.clone(),
            }),
            tasks: self.bg.clone(),
        }
    }

    fn api(&self) -> Router {
        let graphql = graphql_router_for_state(GraphQLState {
            schema: self.schema(),
            db: Arc::clone(&self.db),
            config: Arc::clone(&self.config),
            jwt_secret: self.jwt.0.clone(),
            file_storage: self.files.clone(),
            sources: Some(Arc::clone(&self.sources)),
            trackers: Some(Arc::clone(&self.trackers)),
            shutdown: self.http_token.clone(),
        });
        let opds = opds_router(OpdsDeps {
            db: Arc::clone(&self.db),
            config: Arc::clone(&self.config),
            jwt_secret: self.jwt.0.clone(),
            download: Arc::clone(&self.download_config),
            registry: Arc::clone(&self.sources),
            koreader: Arc::clone(&self.koreader),
        });
        let server = self.server_deps();
        let routes = graphql
            .merge(rest_router(self.rest_deps()).reset_fallback())
            .merge(Router::new().nest("/api/opds/v1.2", opds.reset_fallback()))
            .merge(server_router(server.clone()));
        wrap(routes, server)
    }

    fn into_running(self) -> Running {
        let port = integer(&self.config, "port")
            .and_then(|value| u16::try_from(value).ok())
            .unwrap_or(DEFAULT_PORT);
        let router = nested(self.api(), &text(&self.config, "webUISubpath"));
        let browser_launch = browser_launch(&self.config);
        let global_update_interval = number(&self.config, "globalUpdateInterval");
        let shutdown = ShutdownControl {
            http_token: self.http_token,
            bg: self.bg.clone(),
            backup: Arc::clone(&self.backup),
            downloads: Arc::clone(&self.downloads),
            updater: Arc::clone(&self.updater),
            sync_runtime: Arc::clone(&self.sync_runtime),
            koreader: Arc::clone(&self.koreader),
            database: Arc::clone(&self.db),
        };
        let deferred = DeferredStart {
            config: Arc::clone(&self.config),
            bg: self.bg,
            downloads: Arc::clone(&self.downloads),
            updater: Arc::clone(&self.updater),
            sync_runtime: Arc::clone(&self.sync_runtime),
            web_ui: Arc::clone(&self.web_ui),
            web_ui_sync: self.web_ui_sync,
            global_update_interval,
        };
        Running {
            router,
            downloads: self.downloads,
            port,
            database: self.db,
            shutdown,
            browser_launch,
            deferred: Some(deferred),
        }
    }
}

fn jvm_host_client(root: &Path, config: &ServerConfig) -> HostClient {
    let bin_dir = root.join("bin");
    let root_dir = root.to_path_buf();
    let java_override = {
        let raw = text(config, "extensionHostJava");
        let trimmed = raw.trim();
        (!trimmed.is_empty()).then(|| PathBuf::from(trimmed))
    };
    let idle_timeout = config
        .get_json("extensionHostIdleMinutes")
        .and_then(|value| value.as_f64())
        .and_then(|minutes| Duration::try_from_secs_f64(minutes * 60.0).ok())
        .unwrap_or(suwayomi_source_host::DEFAULT_IDLE_TIMEOUT);
    let spawn: suwayomi_source_host::SpawnFn = Arc::new(move || {
        let bin_dir = bin_dir.clone();
        let root_dir = root_dir.clone();
        let java_override = java_override.clone();
        Box::pin(async move {
            let runtime = suwayomi_source_host::ensure_runtime(&bin_dir, java_override.as_deref())
                .await
                .map_err(std::io::Error::other)?;
            let mut classpath = std::ffi::OsString::new();
            let sep = if cfg!(windows) { ";" } else { ":" };
            for (index, jar) in runtime.classpath.iter().enumerate() {
                if index > 0 {
                    classpath.push(sep);
                }
                classpath.push(jar.as_os_str());
            }
            let args = vec![
                std::ffi::OsString::from("-cp"),
                classpath,
                std::ffi::OsString::from("suwayomi.tachidesk.host.MainKt"),
                root_dir.into_os_string(),
            ];
            suwayomi_source_host::spawn_process(runtime.java.into_os_string(), args)
        })
    });
    HostClient::from_spawner(spawn).with_idle_timeout(idle_timeout)
}

async fn local_registry(
    layout: &Layout,
    config: Arc<ServerConfig>,
) -> Result<(SourceRegistry, crate::source::WasmExtensions), BootError> {
    let registry = SourceRegistry::new();
    registry.register(
        LocalSource::ID,
        Arc::new(crate::source::HostSource::Local(Box::new(
            LocalSource::new(layout.local.clone()),
        ))),
    );
    registry.set_extensions_dir(layout.extensions.clone());
    registry.set_host_client(jvm_host_client(&layout.root, &config));
    registry.set_config(config);
    let extensions = crate::source::load_wasm_extensions(&registry, &layout.extensions)
        .await
        .map_err(|error| fail("wasm extensions", error))?;
    Ok((registry, extensions))
}

fn nested(router: Router, subpath: &str) -> Router {
    let trimmed = subpath.trim().trim_matches('/');
    if trimmed.is_empty() {
        router
    } else {
        Router::new().nest(&format!("/{trimmed}"), router)
    }
}

fn migrations(root: &Path) -> Result<(SharedPrefs, u32), BootError> {
    let prefs = SharedPrefs::open(root.join("settings").join("migrations.xml"))
        .map_err(|error| fail("settings/migrations.xml", error))?;
    let version = prefs
        .get("version")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    Ok((prefs, version))
}

fn save_backfill(root: &Path) -> Result<(), BootError> {
    let values = config::file_values(root).map_err(|error| fail("server.conf", error))?;
    fs::create_dir_all(root).map_err(|error| fail("data directory", error))?;
    backfill::save_user_settings_backfill_file(root, &values)
        .map_err(|error| fail("saving the user settings backfill", error))
}

async fn apply_backfill(
    root: &Path,
    db: &Database,
    mut prefs: SharedPrefs,
) -> Result<(), BootError> {
    backfill::apply_user_settings_backfill_file(root, &conn(db).await?)
        .await
        .map_err(|error| fail("applying the user settings backfill", error))?;
    prefs.set("version", MIGRATIONS_DONE.to_string());
    prefs
        .save()
        .map_err(|error| fail("settings/migrations.xml", error))
}

fn spawn_extension_store_sync(
    bg: &TaskScope,
    db: Arc<Database>,
    config: Arc<ServerConfig>,
    sources: Arc<SourceRegistry>,
) {
    let token = bg.token().clone();
    bg.spawn(async move {
        let connection = db.connection();
        tokio::select! {
            () = token.cancelled() => {}
            () = async {
                if let Err(error) = crate::extension::sync::prefs_to_db(
                    &connection,
                    &config,
                    Some(&sources),
                    false,
                )
                .await
                {
                    eprintln!("Warning: syncing extension stores from config: {error}");
                }
                if let Err(error) = crate::extension::sync::db_to_prefs(&connection, &config).await
                {
                    eprintln!("Warning: syncing extension stores to config: {error}");
                }
                crate::extension::replace_apks_with_wasm(&connection, &sources, &config).await;
            } => {}
        }
    });
}

async fn register_extensions(
    db: &Database,
    registry: &SourceRegistry,
    extensions_dir: &Path,
    extensions: crate::source::WasmExtensions,
) -> Result<(), BootError> {
    let wasm_pkgs: std::collections::HashSet<String> = extensions
        .iter()
        .map(|(_, manifest)| manifest.pkg.clone())
        .collect();
    db::persist_wasm_extensions(&db.connection(), extensions)
        .await
        .map_err(|error| fail("wasm extensions", error))?;
    crate::extension::apk::register_installed(
        &db.connection(),
        registry,
        extensions_dir,
        &wasm_pkgs,
    )
    .await
    .map_err(|error| fail("apk extensions", error))
}

pub async fn start(settings: Overrides) -> Result<Running, BootError> {
    let root = config::root_dir(&settings);
    let (migration_prefs, version) = migrations(&root)?;
    if version < BACKFILL_SAVED {
        save_backfill(&root)?;
    }
    let config =
        Arc::new(ServerConfig::open(&root, settings).map_err(|error| fail("server.conf", error))?);
    let layout = Layout::new(&root, &config);
    layout.create_dirs()?;
    let tracker_path = layout.settings.join("tracker.xml");
    let jwt_dir = layout.settings.clone();
    let admin = h2migrate::AdminCredentials {
        username: text(&config, "authUsername"),
        password: text(&config, "authPassword"),
    };
    let (db, (registry, extensions), localization, tracker_store, jwt, files) = tokio::try_join!(
        open_database(&root, &admin),
        local_registry(&layout, Arc::clone(&config)),
        spawn_boot("localization", Localization::initialize),
        spawn_boot("tracker preferences", move || FileStore::open(tracker_path)),
        spawn_boot("JWT secret", move || persisted_secret(&jwt_dir)),
        spawn_boot("temporary files", TemporaryFileStorage::new),
    )?;
    let db = Arc::new(db);
    if version < MIGRATIONS_DONE {
        apply_backfill(&root, &db, migration_prefs).await?;
    }
    register_extensions(&db, &registry, &layout.extensions, extensions).await?;
    let sources = Arc::new(registry);
    let http_token = CancellationToken::new();
    let bg = TaskScope::new();
    spawn_extension_store_sync(
        &bg,
        Arc::clone(&db),
        Arc::clone(&config),
        Arc::clone(&sources),
    );
    let boot = ParallelBoot {
        localization,
        tracker_store,
        jwt,
        files,
    };
    let services = Services::build(db, config, layout, sources, boot, http_token, bg).await?;
    Ok(services.into_running())
}

async fn conn(db: &Database) -> Result<crate::db::Connection, BootError> {
    db::connect(db)
        .await
        .map_err(|error| fail("connecting to the database", error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn start_builds_one_router_on_the_default_port() {
        let root = std::env::temp_dir().join(format!("suwayomi-boot-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let mut settings = Overrides::new();
        settings.insert(
            format!("{}rootDir", config::PREFIX),
            root.to_string_lossy().into_owned(),
        );
        let running = start(settings).await.unwrap();
        assert_eq!(running.port, DEFAULT_PORT);
        assert!(root.join("server.conf").exists());
        assert!(root.join(DATABASE_FILE).exists());
    }

    fn settings_for(root: &Path) -> Overrides {
        let mut settings = Overrides::new();
        settings.insert(
            format!("{}rootDir", config::PREFIX),
            root.to_string_lossy().into_owned(),
        );
        settings.insert(
            format!("{}webUIEnabled", config::PREFIX),
            "false".to_owned(),
        );
        settings
    }

    #[tokio::test]
    async fn start_moves_old_global_settings_into_user_settings() {
        let root =
            std::env::temp_dir().join(format!("suwayomi-boot-backfill-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let old = config::REFERENCE.replace(
            "server.kcefEnabled",
            "server.opdsItemsPerPage = 50\nserver.autoDownloadNewChapters = true\nserver.kcefEnabled",
        );
        fs::write(root.join("server.conf"), old).unwrap();
        start(settings_for(&root)).await.unwrap();
        let upgraded = fs::read_to_string(root.join("server.conf")).unwrap();
        assert!(!upgraded.contains("opdsItemsPerPage"));
        let db = open_database(&root, &h2migrate::AdminCredentials::default())
            .await
            .unwrap();
        let conn = db::connect(&db).await.unwrap();
        let mut rows = conn
            .query(
                "SELECT key, value FROM usersettings WHERE user_id = 1 ORDER BY key",
                (),
            )
            .await
            .unwrap();
        let mut stored = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            stored.push((row.get::<String>(0).unwrap(), row.get::<String>(1).unwrap()));
        }
        assert_eq!(
            stored,
            vec![
                ("autoDownloadNewChapters".to_owned(), "true".to_owned()),
                ("opdsItemsPerPage".to_owned(), "50".to_owned()),
            ]
        );
        let prefs = fs::read_to_string(root.join("settings").join("migrations.xml")).unwrap();
        assert!(prefs.contains("<entry key=\"version\">5</entry>"));
        assert!(
            !root
                .join(backfill::USER_SETTINGS_BACKFILL_FILENAME)
                .exists()
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn start_stores_the_jwt_secret_in_settings() {
        let root = std::env::temp_dir().join(format!("suwayomi-boot-jwt-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        start(settings_for(&root)).await.unwrap();
        let stored = fs::read_to_string(root.join("settings").join("jwt.xml")).unwrap();
        assert!(stored.contains("<entry key=\"jwt_key\">"));
        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn fetch_chapter_pages_reaches_the_chapter_layout() {
        use axum::body::Body;
        use axum::http::Request as HttpRequest;
        use tower::ServiceExt;

        let root =
            std::env::temp_dir().join(format!("suwayomi-boot-layout-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let config = Arc::new(ServerConfig::open(&root, settings_for(&root)).unwrap());
        let layout = Layout::new(&root, &config);
        layout.create_dirs().unwrap();
        let db = Arc::new(
            open_database(&root, &h2migrate::AdminCredentials::default())
                .await
                .unwrap(),
        );
        let conn = db::connect(&db).await.unwrap();
        conn.execute(
            "INSERT INTO manga (id, url, title, initialized, source) VALUES (10, '/m/10', 'Manga Ten', 1, 0)",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO chapter (id, url, name, date_upload, chapter_number, manga, source_order, fetched_at, is_downloaded, page_count) VALUES (101, '/c/101', 'Ch 1', 0, 1.0, 10, 1, 0, 0, -1)",
            (),
        )
        .await
        .unwrap();
        let boot = ParallelBoot {
            localization: Localization::initialize().unwrap(),
            tracker_store: FileStore::open(layout.settings.join("tracker.xml")).unwrap(),
            jwt: persisted_secret(&layout.settings).unwrap(),
            files: TemporaryFileStorage::new().unwrap(),
        };
        let services = Services::build(
            db,
            config,
            layout,
            Arc::new(SourceRegistry::new()),
            boot,
            CancellationToken::new(),
            TaskScope::new(),
        )
        .await
        .unwrap();
        let query = "mutation { fetchChapterPages(input: { clientMutationId: \"t\", chapterId: 101 }) { clientMutationId } }";
        let request = HttpRequest::post("/api/graphql")
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({ "query": query }).to_string(),
            ))
            .unwrap();
        let response = services.api().oneshot(request).await.unwrap();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&bytes).into_owned();
        assert!(text.contains("Missing source 0"), "{text}");
        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn settings_mutations_reconfigure_running_downloads() {
        use axum::body::{Body, to_bytes};
        use axum::http::Request;
        use tower::ServiceExt;
        let root = tempfile::tempdir().unwrap();
        let running = start(settings_for(root.path())).await.unwrap();
        for (query, expected) in [
            (
                "mutation { setSettings(input: { settings: { downloadAsCbz: true, maxSourcesInParallel: 2, globalUpdateInterval: 0 } }) { settings { downloadAsCbz } } }",
                true,
            ),
            (
                "mutation { resetSettings(input: {}) { settings { downloadAsCbz } } }",
                false,
            ),
        ] {
            let request = Request::post("/api/graphql")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::json!({"query":query}).to_string()))
                .unwrap();
            let response = running.router.clone().oneshot(request).await.unwrap();
            let body = to_bytes(response.into_body(), 65536).await.unwrap();
            let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert!(value.get("errors").is_none(), "{value}");
            assert_eq!(running.downloads.download_as_cbz(), expected);
        }
        running.shutdown.shutdown(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn running_start_background_and_shutdown_drains_cleanly() {
        let root =
            std::env::temp_dir().join(format!("suwayomi-boot-shutdown-{}", uuid::Uuid::new_v4()));
        let _ = fs::remove_dir_all(&root);
        let mut running = start(settings_for(&root)).await.unwrap();
        running.start_background();
        let db = Arc::clone(&running.database);
        tokio::time::timeout(
            Duration::from_secs(5),
            running.shutdown.shutdown(Duration::from_secs(2)),
        )
        .await
        .expect("3-phase shutdown should finish promptly");
        let after = db.connection().execute("SELECT 1", ()).await;
        assert!(after.is_err());
        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn open_database_fails_without_creating_turso_when_h2_exists_and_migration_fails() {
        let root =
            std::env::temp_dir().join(format!("suwayomi-boot-h2-fail-{}", uuid::Uuid::new_v4()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let h2 = root.join(H2_FILE);
        fs::write(&h2, b"stub-h2-contents").unwrap();

        let Err(err) = open_database(&root, &h2migrate::AdminCredentials::default()).await else {
            panic!("expected H2 migration failure");
        };
        assert!(err.to_string().contains("H2 migration"), "{err}");
        assert!(!root.join(DATABASE_FILE).exists());
        assert_eq!(fs::read(&h2).unwrap(), b"stub-h2-contents");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn find_installed_h2_jar_checks_bin_subdir_and_standalone_h2() {
        let root =
            std::env::temp_dir().join(format!("suwayomi-boot-jar-bin-{}", uuid::Uuid::new_v4()));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        fs::create_dir_all(&bin).unwrap();
        let h2_jar = bin.join("h2-2.4.240.jar");
        fs::write(&h2_jar, b"").unwrap();
        assert_eq!(find_installed_h2_jar(&root), Some(h2_jar));

        let server_jar = bin.join("Suwayomi-Server.jar");
        fs::write(&server_jar, b"").unwrap();
        assert_eq!(find_installed_h2_jar(&root), Some(server_jar));
        let _ = fs::remove_dir_all(&root);
    }

    fn config_with(name: &str, pairs: &[(&str, &str)]) -> (PathBuf, ServerConfig) {
        let root = std::env::temp_dir().join(format!(
            "suwayomi-browser-launch-{name}-{}",
            uuid::Uuid::new_v4()
        ));
        let mut settings = Overrides::new();
        settings.insert(
            format!("{}rootDir", config::PREFIX),
            root.to_string_lossy().into_owned(),
        );
        for (key, value) in pairs {
            settings.insert(format!("{}{key}", config::PREFIX), (*value).to_owned());
        }
        let cfg = ServerConfig::open(&root, settings).unwrap();
        (root, cfg)
    }

    #[test]
    fn browser_launch_disabled_returns_none() {
        let (root, cfg) = config_with("disabled", &[("initialOpenInBrowserEnabled", "false")]);
        assert_eq!(browser_launch(&cfg), None);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn browser_launch_webui_disabled_returns_none() {
        let (root, cfg) = config_with("webui-off", &[("webUIEnabled", "false")]);
        assert_eq!(browser_launch(&cfg), None);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn browser_launch_rewrites_unspecified_ip_to_loopback() {
        let (root, cfg) = config_with("default", &[]);
        assert_eq!(
            browser_launch(&cfg),
            Some(BrowserLaunch::Browser("http://127.0.0.1:4567".to_owned()))
        );
        let _ = fs::remove_dir_all(&root);

        let (root_custom, cfg_custom) =
            config_with("custom-ip", &[("ip", "192.168.1.10"), ("port", "8080")]);
        assert_eq!(
            browser_launch(&cfg_custom),
            Some(BrowserLaunch::Browser(
                "http://192.168.1.10:8080".to_owned()
            ))
        );
        let _ = fs::remove_dir_all(&root_custom);
    }

    #[test]
    fn browser_launch_appends_subpath() {
        let (root, cfg) = config_with("subpath", &[("webUISubpath", "/manga")]);
        assert_eq!(
            browser_launch(&cfg),
            Some(BrowserLaunch::Browser(
                "http://127.0.0.1:4567/manga/".to_owned()
            ))
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn browser_launch_electron_variant() {
        let (root, cfg) = config_with(
            "electron",
            &[
                ("webUIInterface", "ELECTRON"),
                ("electronPath", "/usr/bin/electron"),
            ],
        );
        assert_eq!(
            browser_launch(&cfg),
            Some(BrowserLaunch::Electron {
                path: "/usr/bin/electron".to_owned(),
                url: "http://127.0.0.1:4567".to_owned(),
            })
        );
        let _ = fs::remove_dir_all(&root);
    }
}
