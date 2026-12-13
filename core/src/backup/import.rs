use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use prost::bytes::Bytes;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

use crate::config::ServerConfig;
use crate::db::Connection;
use crate::lifecycle::TaskScope;
use crate::source::SourceRegistry;
use crate::track::Trackers;
use crate::user::role::{UserPermission, has_permission_for_user};

use super::handlers::{category, extension, global_meta, manga, settings, source, user_settings};
use super::validator::{ValidationResult, validate_backup};
use super::{Backup, BackupFlags, Error, Result, SyncRestoreMode, decode, decode_raw};

const RESTORE_CHUNK_SIZE: usize = 64;
const ACTOR_QUEUE_CAPACITY: usize = 32;
const MAX_HISTORY_ENTRIES: usize = 32;
const HISTORY_TTL: Duration = Duration::from_secs(3600);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BackupRestoreState {
    Idle,
    Success,
    Failure,
    RestoringCategories {
        current: i32,
        total_manga: i32,
    },
    RestoringMeta {
        current: i32,
        total_manga: i32,
    },
    RestoringSettings {
        current: i32,
        total_manga: i32,
    },
    RestoringUserSettings {
        current: i32,
        total_manga: i32,
    },
    RestoringManga {
        current: i32,
        total_manga: i32,
        title: String,
    },
}

impl BackupRestoreState {
    fn is_terminal(&self) -> bool {
        matches!(self, Self::Success | Self::Failure)
    }
}

struct JobEntry {
    tx: watch::Sender<BackupRestoreState>,
    finished_at: Option<Instant>,
}

struct StateStore {
    entries: Mutex<HashMap<String, JobEntry>>,
}

impl StateStore {
    fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
        }
    }

    fn evict_stale(map: &mut HashMap<String, JobEntry>, now: Instant) {
        map.retain(|_, entry| {
            entry
                .finished_at
                .is_none_or(|done| now.saturating_duration_since(done) < HISTORY_TTL)
        });
        let completed = map.values().filter(|e| e.finished_at.is_some()).count();
        if completed <= MAX_HISTORY_ENTRIES {
            return;
        }
        let mut finished: Vec<(String, Instant)> = map
            .iter()
            .filter_map(|(id, entry)| entry.finished_at.map(|ts| (id.clone(), ts)))
            .collect();
        finished.sort_by_key(|(_, ts)| *ts);
        let to_remove = completed - MAX_HISTORY_ENTRIES;
        for (id, _) in finished.into_iter().take(to_remove) {
            map.remove(&id);
        }
    }

    fn register(&self, id: &str) {
        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        Self::evict_stale(&mut map, Instant::now());
        let (tx, _) = watch::channel(BackupRestoreState::Idle);
        map.insert(
            id.to_owned(),
            JobEntry {
                tx,
                finished_at: None,
            },
        );
    }

    fn update(&self, id: &str, state: BackupRestoreState) {
        let terminal = state.is_terminal();
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = map.get_mut(id) {
            entry.tx.send_replace(state);
            if terminal {
                entry.finished_at = Some(now);
            }
        } else {
            let (tx, _) = watch::channel(state);
            map.insert(
                id.to_owned(),
                JobEntry {
                    tx,
                    finished_at: terminal.then_some(now),
                },
            );
        }
        if terminal {
            Self::evict_stale(&mut map, now);
        }
    }

    fn state(&self, id: &str) -> Option<BackupRestoreState> {
        let map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        map.get(id).map(|entry| entry.tx.borrow().clone())
    }

    fn subscribe(&self, id: &str) -> Option<watch::Receiver<BackupRestoreState>> {
        let map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        map.get(id).map(|entry| entry.tx.subscribe())
    }

    fn remove(&self, id: &str) {
        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        map.remove(id);
    }
}

struct QueuedRestore {
    conn: Connection,
    user_id: i32,
    restore_id: String,
    bytes: Bytes,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
    tracker_manager: Option<Arc<Trackers>>,
    config: Option<Arc<ServerConfig>>,
    sources: Option<Arc<SourceRegistry>>,
    started_tx: Option<oneshot::Sender<BackupRestoreState>>,
}

enum BackupCommand {
    RestoreBytes(QueuedRestore),
    AcquireTurn {
        permit_tx: oneshot::Sender<oneshot::Sender<()>>,
    },
}

struct Actor {
    sender: mpsc::Sender<BackupCommand>,
    finished: CancellationToken,
}

type UserSettingsRestoredListener = Arc<dyn Fn(i32) + Send + Sync>;
type UserSettingsRestoredSlot = Arc<OnceLock<UserSettingsRestoredListener>>;

pub struct BackupImporter {
    states: Arc<StateStore>,
    scope: TaskScope,
    sources: Option<Arc<SourceRegistry>>,
    on_user_settings_restored: UserSettingsRestoredSlot,
    actor: OnceLock<Actor>,
}

impl Default for BackupImporter {
    fn default() -> Self {
        Self::new()
    }
}

impl BackupImporter {
    #[must_use]
    pub fn new() -> Self {
        Self::in_scope(TaskScope::new())
    }

    #[must_use]
    pub fn with_cancellation(cancel: CancellationToken) -> Self {
        Self::in_scope(TaskScope::with_token(cancel))
    }

    #[must_use]
    pub(crate) fn with_scope(scope: &TaskScope) -> Self {
        let importer = Self::in_scope(scope.child());
        importer.actor();
        importer
    }

    #[must_use]
    pub fn with_sources(mut self, sources: Arc<SourceRegistry>) -> Self {
        self.sources = Some(sources);
        self
    }

    fn in_scope(scope: TaskScope) -> Self {
        Self {
            states: Arc::new(StateStore::new()),
            scope,
            sources: None,
            on_user_settings_restored: Arc::new(OnceLock::new()),
            actor: OnceLock::new(),
        }
    }

    pub fn attach_user_settings_listener(&self, listener: Arc<dyn Fn(i32) + Send + Sync>) {
        let _ = self.on_user_settings_restored.set(listener);
    }

    fn actor(&self) -> &Actor {
        self.actor.get_or_init(|| {
            let (sender, rx) = mpsc::channel(ACTOR_QUEUE_CAPACITY);
            let finished = CancellationToken::new();
            let on_exit = finished.clone().drop_guard();
            let states = Arc::clone(&self.states);
            let cancel = self.cancellation_token();
            let listener = Arc::clone(&self.on_user_settings_restored);
            self.scope.spawn(async move {
                let _on_exit = on_exit;
                run_actor(states, cancel, listener, rx).await;
            });
            Actor { sender, finished }
        })
    }

    pub fn cancel(&self) {
        self.scope.cancel();
    }

    #[must_use]
    pub fn cancellation_token(&self) -> CancellationToken {
        self.scope.token().clone()
    }

    pub async fn shutdown(&self) {
        self.cancel();
        if let Some(actor) = self.actor.get() {
            actor.finished.cancelled().await;
        }
    }

    #[must_use]
    pub fn subscribe_restore(&self, id: &str) -> Option<watch::Receiver<BackupRestoreState>> {
        self.states.subscribe(id)
    }

    #[must_use]
    pub fn get_restore_state(&self, id: &str) -> Option<BackupRestoreState> {
        self.states.state(id)
    }

    pub fn remove_restore_state(&self, id: &str) {
        self.states.remove(id);
    }

    async fn acquire_turn(&self) -> Option<oneshot::Sender<()>> {
        let tx = &self.actor().sender;
        let (permit_tx, permit_rx) = oneshot::channel();
        tx.send(BackupCommand::AcquireTurn { permit_tx })
            .await
            .ok()?;
        permit_rx.await.ok()
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors ProtoBackupImport.restore parameters plus owned db connection"
    )]
    pub async fn start_restore_bytes(
        &self,
        conn: Connection,
        user_id: i32,
        restore_id: String,
        bytes: impl Into<Bytes>,
        flags: BackupFlags,
        sync_mode: SyncRestoreMode,
        tracker_manager: Option<Arc<Trackers>>,
        config: Option<Arc<ServerConfig>>,
    ) -> Option<BackupRestoreState> {
        self.states.register(&restore_id);
        let (started_tx, started_rx) = oneshot::channel();
        let job = QueuedRestore {
            conn,
            user_id,
            restore_id: restore_id.clone(),
            bytes: bytes.into(),
            flags,
            sync_mode,
            tracker_manager,
            config,
            sources: self.sources.clone(),
            started_tx: Some(started_tx),
        };
        if self
            .actor()
            .sender
            .send(BackupCommand::RestoreBytes(job))
            .await
            .is_err()
        {
            self.states.update(&restore_id, BackupRestoreState::Failure);
            return Some(BackupRestoreState::Failure);
        }
        started_rx.await.ok()
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors ProtoBackupImport.restore parameters plus db connection"
    )]
    pub async fn restore_bytes(
        &self,
        conn: &Connection,
        user_id: i32,
        restore_id: &str,
        bytes: &[u8],
        flags: BackupFlags,
        sync_mode: SyncRestoreMode,
        tracker_manager: Option<&Trackers>,
        config: Option<&ServerConfig>,
    ) -> ValidationResult {
        self.states.register(restore_id);
        let Some(release) = self.acquire_turn().await else {
            self.states.update(restore_id, BackupRestoreState::Failure);
            return ValidationResult::default();
        };
        let result = execute_restore_bytes(
            &self.states,
            self.scope.token(),
            RestoreEnv {
                conn,
                tracker_manager,
                config,
                sources: self.sources.as_deref(),
                on_user_settings_restored: self.on_user_settings_restored.get().map(Arc::as_ref),
            },
            user_id,
            restore_id,
            Bytes::copy_from_slice(bytes),
            flags,
            sync_mode,
            None,
        )
        .await;
        let _ = release.send(());
        result
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors ProtoBackupImport.restore parameters plus db connection"
    )]
    pub async fn restore_backup(
        &self,
        conn: &Connection,
        user_id: i32,
        restore_id: &str,
        backup: &Backup,
        flags: BackupFlags,
        sync_mode: SyncRestoreMode,
        tracker_manager: Option<&Trackers>,
        config: Option<&ServerConfig>,
    ) -> ValidationResult {
        self.states.register(restore_id);
        let Some(release) = self.acquire_turn().await else {
            self.states.update(restore_id, BackupRestoreState::Failure);
            return ValidationResult::default();
        };
        let result = run_restore(
            &self.states,
            self.scope.token(),
            RestoreEnv {
                conn,
                tracker_manager,
                config,
                sources: self.sources.as_deref(),
                on_user_settings_restored: self.on_user_settings_restored.get().map(Arc::as_ref),
            },
            user_id,
            restore_id,
            backup,
            flags,
            sync_mode,
            None,
        )
        .await;
        let _ = release.send(());
        result
    }
}

async fn run_actor(
    states: Arc<StateStore>,
    cancel: CancellationToken,
    on_user_settings_restored: UserSettingsRestoredSlot,
    mut rx: mpsc::Receiver<BackupCommand>,
) {
    while let Some(cmd) = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        cmd = rx.recv() => cmd,
    } {
        match cmd {
            BackupCommand::RestoreBytes(job) => {
                let _ = execute_restore_bytes(
                    &states,
                    &cancel,
                    RestoreEnv {
                        conn: &job.conn,
                        tracker_manager: job.tracker_manager.as_deref(),
                        config: job.config.as_deref(),
                        sources: job.sources.as_deref(),
                        on_user_settings_restored: on_user_settings_restored.get().map(Arc::as_ref),
                    },
                    job.user_id,
                    &job.restore_id,
                    job.bytes,
                    job.flags,
                    job.sync_mode,
                    job.started_tx,
                )
                .await;
            }
            BackupCommand::AcquireTurn { permit_tx } => {
                let (release_tx, release_rx) = oneshot::channel();
                if permit_tx.send(release_tx).is_ok() {
                    let _ = release_rx.await;
                }
            }
        }
    }
    rx.close();
    while let Some(cmd) = rx.recv().await {
        if let BackupCommand::RestoreBytes(job) = cmd {
            states.update(&job.restore_id, BackupRestoreState::Failure);
            if let Some(tx) = job.started_tx {
                let _ = tx.send(BackupRestoreState::Failure);
            }
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "decodes backup off-thread and runs restore inside actor turn"
)]
async fn execute_restore_bytes(
    states: &StateStore,
    cancel: &CancellationToken,
    env: RestoreEnv<'_>,
    user_id: i32,
    restore_id: &str,
    bytes: Bytes,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
    mut started_tx: Option<oneshot::Sender<BackupRestoreState>>,
) -> ValidationResult {
    let is_sync = sync_mode.is_sync();
    let decoded = tokio::task::spawn_blocking(move || {
        if is_sync {
            decode_raw(&bytes)
        } else {
            decode(&bytes)
        }
    })
    .await
    .map_err(|err| Error::Invalid(format!("backup decode task failed: {err}")))
    .and_then(|res| res);

    if let Ok(backup) = decoded {
        run_restore(
            states, cancel, env, user_id, restore_id, &backup, flags, sync_mode, started_tx,
        )
        .await
    } else {
        states.update(restore_id, BackupRestoreState::Failure);
        if let Some(tx) = started_tx.take() {
            let _ = tx.send(BackupRestoreState::Failure);
        }
        if sync_mode.is_sync() {
            let _ = clear_syncing_flags(env.conn, user_id).await;
        }
        ValidationResult::default()
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "executes restore with state updates and oneshot start signal"
)]
async fn run_restore(
    states: &StateStore,
    cancel: &CancellationToken,
    env: RestoreEnv<'_>,
    user_id: i32,
    restore_id: &str,
    backup: &Backup,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
    mut started_tx: Option<oneshot::Sender<BackupRestoreState>>,
) -> ValidationResult {
    let conn = env.conn;
    let result =
        perform_restore_with_progress(env, user_id, backup, flags, sync_mode, cancel, |state| {
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            states.update(restore_id, state.clone());
            if let Some(tx) = started_tx.take() {
                let _ = tx.send(state);
            }
            Ok(())
        })
        .await;
    if sync_mode.is_sync() {
        let _ = clear_syncing_flags(conn, user_id).await;
    }
    if let Ok((_, errors)) = &result
        && !errors.is_empty()
    {
        eprintln!(
            "Backup restore {restore_id} failed for {} titles",
            errors.len()
        );
    }
    if let Ok((validation, errors)) = result
        && errors.is_empty()
        && !cancel.is_cancelled()
    {
        crate::db::maintain(conn).await;
        states.update(restore_id, BackupRestoreState::Success);
        if let Some(tx) = started_tx.take() {
            let _ = tx.send(BackupRestoreState::Success);
        }
        validation
    } else {
        states.update(restore_id, BackupRestoreState::Failure);
        if let Some(tx) = started_tx.take() {
            let _ = tx.send(BackupRestoreState::Failure);
        }
        ValidationResult::default()
    }
}

struct RestoreEnv<'a> {
    conn: &'a Connection,
    tracker_manager: Option<&'a Trackers>,
    config: Option<&'a ServerConfig>,
    sources: Option<&'a SourceRegistry>,
    on_user_settings_restored: Option<&'a (dyn Fn(i32) + Send + Sync)>,
}

pub async fn clear_syncing_flags(conn: &Connection, user_id: i32) -> Result<()> {
    conn.execute(
        "UPDATE mangauser SET is_syncing = 0 WHERE is_syncing = 1 AND user_id = ?1",
        (user_id,),
    )
    .await?;
    conn.execute(
        "UPDATE chapteruser SET is_syncing = 0 WHERE is_syncing = 1 AND user_id = ?1",
        (user_id,),
    )
    .await?;
    conn.execute(
        "UPDATE category SET is_syncing = 0 WHERE is_syncing = 1 AND user_id = ?1",
        (user_id,),
    )
    .await?;
    Ok(())
}

pub async fn perform_restore(
    conn: &Connection,
    user_id: i32,
    backup: &Backup,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
    tracker_manager: Option<&Trackers>,
    config: Option<&ServerConfig>,
) -> Result<(ValidationResult, Vec<String>)> {
    let cancel = CancellationToken::new();
    let result = perform_restore_with_progress(
        RestoreEnv {
            conn,
            tracker_manager,
            config,
            sources: None,
            on_user_settings_restored: None,
        },
        user_id,
        backup,
        flags,
        sync_mode,
        &cancel,
        |_| Ok(()),
    )
    .await;
    if sync_mode.is_sync() {
        let _ = clear_syncing_flags(conn, user_id).await;
    }
    result
}

async fn sync_restored_stores(
    env: &RestoreEnv<'_>,
    config: &ServerConfig,
    server_settings: Option<&super::BackupServerSettings>,
) {
    let has_stores = server_settings
        .is_some_and(|s| !s.extension_stores.is_empty() || !s.extension_repos.is_empty());
    if !has_stores {
        return;
    }
    if let Err(error) =
        crate::extension::sync::prefs_to_db(env.conn, config, env.sources, true).await
    {
        eprintln!("Warning: backup restore could not sync extension stores: {error}");
    }
}

async fn perform_restore_with_progress(
    env: RestoreEnv<'_>,
    user_id: i32,
    backup: &Backup,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
    cancel: &CancellationToken,
    mut on_state: impl FnMut(BackupRestoreState) -> Result<()>,
) -> Result<(ValidationResult, Vec<String>)> {
    let mut validation = validate_backup(env.conn, user_id, backup, env.tracker_manager).await?;
    let can_manage_settings =
        has_permission_for_user(env.conn, i64::from(user_id), UserPermission::ManageSettings)
            .await?;

    let restore_categories = i32::from(flags.include_categories);
    let restore_meta = i32::from(flags.include_client_data);
    let restore_settings = i32::from(flags.include_server_settings && can_manage_settings);
    let restore_user_settings = i32::from(flags.include_user_settings);
    let base = restore_categories + restore_meta + restore_settings + restore_user_settings;
    let mangas = if flags.include_manga {
        backup.backup_manga.as_slice()
    } else {
        &[]
    };
    let restore_amount = base + i32::try_from(mangas.len()).unwrap_or(0);

    if flags.include_server_settings && can_manage_settings {
        on_state(BackupRestoreState::RestoringSettings {
            current: restore_settings,
            total_manga: restore_amount,
        })?;
        if let Some(config) = env.config {
            crate::user::settings::with_host_refresh(config, env.sources, || {
                settings::restore(config, backup.server_settings.as_deref())
            })
            .map_err(|err| Error::Invalid(err.to_string()))?;
            sync_restored_stores(&env, config, backup.server_settings.as_deref()).await;
        }
    }

    if flags.include_user_settings {
        on_state(BackupRestoreState::RestoringUserSettings {
            current: restore_settings,
            total_manga: restore_amount,
        })?;
        crate::db::in_scope(env.conn, async |conn| {
            user_settings::restore(
                conn,
                user_id,
                backup.user_settings.as_deref(),
                backup.server_settings.as_deref(),
            )
            .await
        })
        .await?;
        if let Some(listener) = env.on_user_settings_restored {
            listener(user_id);
        }
    }

    let category_mapping = if flags.include_categories {
        on_state(BackupRestoreState::RestoringCategories {
            current: restore_settings + restore_categories,
            total_manga: restore_amount,
        })?;
        crate::db::in_scope(env.conn, async |conn| {
            category::restore(conn, user_id, &backup.backup_categories, sync_mode).await
        })
        .await?
    } else {
        HashMap::new()
    };

    if flags.include_client_data {
        on_state(BackupRestoreState::RestoringMeta {
            current: restore_settings + restore_categories + restore_meta,
            total_manga: restore_amount,
        })?;
        crate::db::in_scope(env.conn, async |conn| {
            global_meta::restore(conn, user_id, &backup.meta).await?;
            source::restore(conn, user_id, &backup.backup_sources).await
        })
        .await?;
    }

    restore_extensions(&env, user_id, backup, flags, sync_mode, &mut validation).await?;

    let source_mapping = backup.source_map();
    let mut errors = Vec::new();
    if !mangas.is_empty() {
        restore_manga_chunks(
            env,
            user_id,
            mangas,
            &category_mapping,
            &source_mapping,
            flags,
            sync_mode,
            base,
            restore_amount,
            cancel,
            &mut errors,
            &mut on_state,
        )
        .await?;
    }
    Ok((validation, errors))
}

async fn restore_extensions(
    env: &RestoreEnv<'_>,
    user_id: i32,
    backup: &Backup,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
    validation: &mut ValidationResult,
) -> Result<()> {
    if !sync_mode.is_sync()
        && flags.include_manga
        && !validation.missing_source_ids.is_empty()
        && let Some(registry) = env.sources
        && has_permission_for_user(
            env.conn,
            i64::from(user_id),
            UserPermission::ManageExtensionStores,
        )
        .await?
        && extension::restore_missing(env.conn, registry, &validation.missing_source_ids).await > 0
    {
        *validation = validate_backup(env.conn, user_id, backup, env.tracker_manager).await?;
    }

    if let (Some(registry), Some(config)) = (env.sources, env.config) {
        crate::extension::replace_apks_with_wasm(env.conn, registry, config).await;
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "runs chunked manga restore transactions with progress reporting"
)]
async fn restore_manga_chunks(
    env: RestoreEnv<'_>,
    user_id: i32,
    mangas: &[super::BackupManga],
    category_mapping: &HashMap<i32, i32>,
    source_mapping: &HashMap<i64, String>,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
    base: i32,
    restore_amount: i32,
    cancel: &CancellationToken,
    errors: &mut Vec<String>,
    on_state: &mut impl FnMut(BackupRestoreState) -> Result<()>,
) -> Result<()> {
    let mut existing_manga = manga::preload_existing_manga(env.conn, user_id).await?;
    let default_category_id = if flags.include_categories {
        manga::load_default_category_id(env.conn, user_id).await?
    } else {
        None
    };
    let batch_ctx = manga::BatchRestoreContext {
        user_id,
        category_mapping,
        source_mapping,
        default_category_id,
        flags,
        sync_mode,
        tracker_manager: env.tracker_manager,
    };
    for (chunk_idx, chunk) in mangas.chunks(RESTORE_CHUNK_SIZE).enumerate() {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let chunk_start = chunk_idx * RESTORE_CHUNK_SIZE;
        crate::db::in_scope(env.conn, async |conn| {
            for (offset, backup_manga) in chunk.iter().enumerate() {
                if cancel.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let current = i32::try_from(chunk_start + offset + 1).unwrap_or(0) + base;
                on_state(BackupRestoreState::RestoringManga {
                    current,
                    total_manga: restore_amount,
                    title: backup_manga.title.clone().unwrap_or_default(),
                })?;
                manga::restore_in_batch(
                    conn,
                    &batch_ctx,
                    backup_manga,
                    &mut existing_manga,
                    errors,
                )
                .await;
            }
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            Ok(())
        })
        .await?;
    }
    Ok(())
}
