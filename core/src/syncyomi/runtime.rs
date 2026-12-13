use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio::time::Instant;

use crate::backup::handlers::{category, manga, source};
use crate::backup::{
    Backup, BackupCategory, BackupChapter, BackupDeletedItem, BackupFlags, BackupImporter,
    BackupManga, BackupRestoreState, BackupSource, SyncRestoreMode, clear_syncing_flags,
};
use crate::db::{Connection, DbPool, in_scope};
use crate::graphql::api_track::SyncStates;
use crate::graphql::long_as_string::LongString;
use crate::graphql::types::{StartSyncResult, SyncState, SyncStatus};
use crate::library::{DEFAULT_CATEGORY_NAME, get_category_list, normalize_categories_raw};
use crate::lifecycle::TaskScope;
use crate::track::Trackers;
use crate::user::settings as user_settings;

use super::delta::{
    changed_since_with_history, chapter_tombstone_key, has_newer_history, part_for_manga,
    to_wire_category_orders, tracker_unlink_key,
};
use super::merge::merge_sync_data;
use super::protocol::{
    Capabilities, ClientIdentity, EventStatus, MergeV2Options, MergeV2Reply, Pull, PushV1Outcome,
    Request, deletions_v2, event_v2, is_retryable_status, is_unauthorized_status, merge_v2,
    merge_v2_reply, normalize_host, probe_v2, probe_v2_reply, pull_v1, pull_v1_reply, push_v1,
    push_v1_reply,
};
use super::state::{ProbedProtocol, SYNC_SCHEMA, SyncPrefsStore, V2Commit};
use super::tombstones::{apply_deletions, reapply_pending_tracker_unlinks};
use super::{Error, kotlin};

const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const FULL_SYNC_INTERVAL: Duration = Duration::from_hours(24);
const NEW_USER_CHECK_INTERVAL: Duration = Duration::from_secs(60);
const DEFAULT_RETRY_BASE: Duration = Duration::from_secs(1);
const MAX_HTTP_ATTEMPTS: usize = 3;
const MAX_V1_CONFLICT_ATTEMPTS: usize = 3;

#[derive(Clone, Debug)]
struct UserSyncConfig {
    enabled: bool,
    interval: Duration,
    host: String,
    api_key: String,
    flags: BackupFlags,
}

#[derive(Debug)]
struct HttpResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

enum SchedulerCommand {
    RefreshUser(i32),
}

struct ScheduledEntry {
    interval: Duration,
    next_fire: Instant,
}

struct SyncInner {
    db: DbPool,
    http: reqwest::Client,
    backup: Arc<BackupImporter>,
    trackers: Arc<Trackers>,
    prefs: Arc<SyncPrefsStore>,
    states: Arc<SyncStates>,
    user_mutexes: Mutex<HashMap<i32, Arc<AsyncMutex<()>>>>,
    scheduler_tx: Mutex<Option<mpsc::UnboundedSender<SchedulerCommand>>>,
    scope: TaskScope,
    retry_base_delay: Duration,
    full_sync_interval: Duration,
}

#[derive(Clone)]
pub struct SyncRuntime {
    inner: Arc<SyncInner>,
}

impl SyncRuntime {
    pub fn new(
        db: DbPool,
        http: reqwest::Client,
        backup: Arc<BackupImporter>,
        trackers: Arc<Trackers>,
        prefs: Arc<SyncPrefsStore>,
        scope: &TaskScope,
    ) -> Self {
        Self::with_timing(
            db,
            http,
            backup,
            trackers,
            prefs,
            scope,
            DEFAULT_RETRY_BASE,
            FULL_SYNC_INTERVAL,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "configures runtime dependencies and test timing overrides"
    )]
    pub fn with_timing(
        db: DbPool,
        http: reqwest::Client,
        backup: Arc<BackupImporter>,
        trackers: Arc<Trackers>,
        prefs: Arc<SyncPrefsStore>,
        scope: &TaskScope,
        retry_base_delay: Duration,
        full_sync_interval: Duration,
    ) -> Self {
        let child_scope = scope.child();
        let inner = Arc::new_cyclic(|weak| {
            let weak_for_start = Weak::clone(weak);
            let states = Arc::new(SyncStates::with_async_starter(Arc::new(move |user_id| {
                let weak_inner = Weak::clone(&weak_for_start);
                Box::pin(async move {
                    let Some(inner) = weak_inner.upgrade() else {
                        return StartSyncResult::SyncDisabled;
                    };
                    let runtime = Self { inner };
                    runtime.start_sync(user_id, false).await
                })
            })));
            SyncInner {
                db,
                http,
                backup,
                trackers,
                prefs,
                states,
                user_mutexes: Mutex::new(HashMap::new()),
                scheduler_tx: Mutex::new(None),
                scope: child_scope,
                retry_base_delay,
                full_sync_interval,
            }
        });
        Self { inner }
    }

    #[must_use]
    pub fn sync_states(&self) -> Arc<SyncStates> {
        Arc::clone(&self.inner.states)
    }

    #[must_use]
    pub fn prefs(&self) -> &Arc<SyncPrefsStore> {
        &self.inner.prefs
    }

    pub fn shutdown(&self) {
        if let Ok(mut guard) = self.inner.scheduler_tx.lock() {
            *guard = None;
        }
        self.inner.scope.cancel();
    }

    pub fn start_scheduler(&self) {
        let (tx, rx) = mpsc::unbounded_channel();
        {
            let mut guard = self
                .inner
                .scheduler_tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if guard.is_some() {
                return;
            }
            *guard = Some(tx);
        }
        let runtime = self.clone();
        self.inner.scope.spawn(async move {
            runtime.run_scheduler(rx).await;
        });
    }

    pub fn notify_user_settings_changed(&self, user_id: i32) {
        let tx = self
            .inner
            .scheduler_tx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(sender) = tx {
            let _ = sender.send(SchedulerCommand::RefreshUser(user_id));
        }
    }

    pub async fn start_sync(&self, user_id: i32, _periodic: bool) -> StartSyncResult {
        let conn = self.inner.db.connection();
        let Ok(config) = load_user_sync_config(&conn, user_id).await else {
            return StartSyncResult::SyncDisabled;
        };
        if !config.enabled {
            return StartSyncResult::SyncDisabled;
        }
        let mutex = self.user_mutex(user_id);
        let Ok(guard) = mutex.try_lock_owned() else {
            return StartSyncResult::SyncInProgress;
        };
        let start_ms = now_epoch_millis();
        self.set_state(user_id, status_running(SyncState::Started, start_ms, None));
        let runtime = self.clone();
        self.inner.scope.spawn(async move {
            let _guard = guard;
            runtime.run_sync_guarded(user_id, config, start_ms).await;
        });
        StartSyncResult::Success
    }

    pub async fn ensure_sync(&self, user_id: i32) {
        let conn = self.inner.db.connection();
        let Ok(config) = load_user_sync_config(&conn, user_id).await else {
            return;
        };
        if !config.enabled {
            return;
        }
        let mutex = self.user_mutex(user_id);
        if let Ok(guard) = Arc::clone(&mutex).try_lock_owned() {
            let start_ms = now_epoch_millis();
            self.set_state(user_id, status_running(SyncState::Started, start_ms, None));
            self.run_sync_guarded(user_id, config, start_ms).await;
            drop(guard);
        } else {
            let _guard = mutex.lock_owned().await;
        }
    }

    pub async fn record_category_deleted(&self, user_id: i32, uid: i64) {
        if uid == 0 {
            return;
        }
        let conn = self.inner.db.connection();
        if is_sync_enabled(&conn, user_id).await {
            let _ = self.inner.prefs.remember_deleted_category(user_id, uid);
        }
    }

    pub async fn record_chapter_list_change(
        &self,
        source_id: i64,
        manga_url: &str,
        removed_urls: &[String],
        added_urls: &[String],
    ) {
        if removed_urls.is_empty() && added_urls.is_empty() {
            return;
        }
        let removed_keys: Vec<String> = removed_urls
            .iter()
            .map(|url| chapter_tombstone_key(source_id, manga_url, url))
            .collect();
        let added_keys: Vec<String> = added_urls
            .iter()
            .map(|url| chapter_tombstone_key(source_id, manga_url, url))
            .collect();
        let conn = self.inner.db.connection();
        let Ok(user_ids) = list_user_ids(&conn).await else {
            return;
        };
        let now_secs = now_epoch_seconds();
        for user_id in user_ids {
            let enabled = is_sync_enabled(&conn, user_id).await;
            let removed = if enabled {
                removed_keys.as_slice()
            } else {
                &[]
            };
            let _ = self.inner.prefs.record_chapter_list_change(
                user_id,
                removed,
                &added_keys,
                now_secs,
            );
        }
    }

    pub async fn record_tracker_unlinked(
        &self,
        user_id: i32,
        source_id: i64,
        manga_url: &str,
        tracker_id: i32,
    ) {
        let conn = self.inner.db.connection();
        if !is_sync_enabled(&conn, user_id).await {
            return;
        }
        let key = tracker_unlink_key(source_id, manga_url, tracker_id);
        let _ = self
            .inner
            .prefs
            .remember_tracker_unlink(user_id, key, now_epoch_seconds());
    }

    pub fn cancel_tracker_unlink(
        &self,
        user_id: i32,
        source_id: i64,
        manga_url: &str,
        tracker_id: i32,
    ) {
        let key = tracker_unlink_key(source_id, manga_url, tracker_id);
        let _ = self.inner.prefs.cancel_tracker_unlink(user_id, &key);
    }

    fn user_mutex(&self, user_id: i32) -> Arc<AsyncMutex<()>> {
        let mut guard = self
            .inner
            .user_mutexes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Arc::clone(
            guard
                .entry(user_id)
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }

    fn set_state(&self, user_id: i32, status: SyncStatus) {
        self.inner.states.set_sync_state(user_id, Some(status));
    }

    async fn run_scheduler(self, mut cmd_rx: mpsc::UnboundedReceiver<SchedulerCommand>) {
        let token = self.inner.scope.token().clone();
        let mut schedules: HashMap<i32, ScheduledEntry> = HashMap::new();
        self.refresh_all_users(&mut schedules).await;
        let mut next_user_check = Instant::now() + NEW_USER_CHECK_INTERVAL;

        loop {
            let next_sync = schedules
                .iter()
                .min_by_key(|(_, entry)| entry.next_fire)
                .map(|(&user_id, entry)| (user_id, entry.next_fire));
            let wake_at = next_sync.map_or(next_user_check, |(_, at)| at.min(next_user_check));

            tokio::select! {
                () = token.cancelled() => break,
                maybe_cmd = cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else {
                        break;
                    };
                    match cmd {
                        SchedulerCommand::RefreshUser(user_id) => {
                            self.refresh_single_user(&mut schedules, user_id).await;
                        }
                    }
                }
                () = tokio::time::sleep_until(wake_at) => {
                    let now = Instant::now();
                    if now >= next_user_check {
                        self.refresh_all_users(&mut schedules).await;
                        next_user_check = now + NEW_USER_CHECK_INTERVAL;
                    }
                    let due: Vec<i32> = schedules
                        .iter()
                        .filter(|(_, entry)| entry.next_fire <= now)
                        .map(|(&user_id, _)| user_id)
                        .collect();
                    for user_id in due {
                        let now_ms = now_epoch_millis();
                        let _ = self.inner.prefs.set_last_scheduled_sync_ms(user_id, now_ms);
                        if let Some(entry) = schedules.get_mut(&user_id) {
                            entry.next_fire = now + entry.interval;
                        }
                        let _ = self.start_sync(user_id, true).await;
                    }
                }
            }
        }
    }

    async fn refresh_all_users(&self, schedules: &mut HashMap<i32, ScheduledEntry>) {
        let conn = self.inner.db.connection();
        let Ok(user_ids) = list_user_ids(&conn).await else {
            return;
        };
        let live: HashSet<i32> = user_ids.iter().copied().collect();
        for user_id in user_ids {
            self.refresh_single_user(schedules, user_id).await;
        }
        let stale: Vec<i32> = schedules
            .keys()
            .copied()
            .filter(|id| !live.contains(id))
            .collect();
        for user_id in stale {
            schedules.remove(&user_id);
            if let Ok(mut guard) = self.inner.user_mutexes.lock() {
                guard.remove(&user_id);
            }
            self.inner.states.set_sync_state(user_id, None);
            let _ = self.inner.prefs.remove_user(user_id);
        }
    }

    async fn refresh_single_user(
        &self,
        schedules: &mut HashMap<i32, ScheduledEntry>,
        user_id: i32,
    ) {
        let conn = self.inner.db.connection();
        let Ok(config) = load_user_sync_config(&conn, user_id).await else {
            return;
        };
        let host = normalize_host(&config.host);
        if !host.is_empty() || !config.api_key.is_empty() {
            let _ = self
                .inner
                .prefs
                .ensure_endpoint(user_id, &host, &config.api_key);
        }
        if !config.enabled || config.interval.is_zero() {
            schedules.remove(&user_id);
            let _ = self.inner.prefs.clear_last_scheduled_sync(user_id);
            return;
        }
        if let Some(existing) = schedules.get(&user_id)
            && existing.interval == config.interval
        {
            return;
        }
        let now_ms = now_epoch_millis();
        let delay = if let Some(last_ms) = self.inner.prefs.last_scheduled_sync_ms(user_id) {
            let elapsed_ms = u64::try_from(now_ms.saturating_sub(last_ms)).unwrap_or(0);
            config
                .interval
                .saturating_sub(Duration::from_millis(elapsed_ms))
        } else {
            let _ = self.inner.prefs.set_last_scheduled_sync_ms(user_id, now_ms);
            config.interval
        };
        schedules.insert(
            user_id,
            ScheduledEntry {
                interval: config.interval,
                next_fire: Instant::now() + delay,
            },
        );
    }

    async fn run_sync_guarded(&self, user_id: i32, config: UserSyncConfig, start_ms: i64) {
        let result = self.execute_sync(user_id, &config, start_ms).await;
        let conn = self.inner.db.connection();
        let _ = clear_syncing_flags(&conn, user_id).await;

        match result {
            Ok(()) => {
                self.set_state(
                    user_id,
                    SyncStatus {
                        state: SyncState::Success,
                        start_date: LongString(start_ms),
                        end_date: Some(LongString(now_epoch_millis())),
                        backup_restore_id: None,
                        error_message: None,
                    },
                );
            }
            Err(error) => {
                self.set_state(
                    user_id,
                    SyncStatus {
                        state: SyncState::Error,
                        start_date: LongString(start_ms),
                        end_date: Some(LongString(now_epoch_millis())),
                        backup_restore_id: None,
                        error_message: Some(error.to_string()),
                    },
                );
            }
        }
    }

    async fn execute_sync(
        &self,
        user_id: i32,
        config: &UserSyncConfig,
        start_ms: i64,
    ) -> Result<(), Error> {
        let host = normalize_host(&config.host);
        if host.is_empty() || config.api_key.is_empty() {
            return Err(Error::Failed(
                "SyncYomi host or API key is not configured".to_owned(),
            ));
        }
        self.inner
            .prefs
            .ensure_endpoint(user_id, &host, &config.api_key)?;
        let device_id = self.inner.prefs.device_id(user_id)?;
        let identity = ClientIdentity::koma(&host, &config.api_key, &device_id);
        let conn = self.inner.db.connection();
        clear_syncing_flags(&conn, user_id).await?;

        self.report_event(&identity, EventStatus::SyncStarted, None)
            .await;

        let outcome = self
            .execute_protocol_sync(&conn, user_id, config, &identity, start_ms)
            .await;

        match &outcome {
            Ok(()) => {
                self.report_event(&identity, EventStatus::SyncSuccess, None)
                    .await;
            }
            Err(Error::Cancelled) => {
                self.report_event(&identity, EventStatus::SyncCancelled, Some("cancelled"))
                    .await;
            }
            Err(error) => {
                let message = error.to_string();
                self.report_event(&identity, EventStatus::SyncError, Some(&message))
                    .await;
            }
        }
        outcome
    }

    async fn execute_protocol_sync(
        &self,
        conn: &Connection,
        user_id: i32,
        config: &UserSyncConfig,
        identity: &ClientIdentity<'_>,
        start_ms: i64,
    ) -> Result<(), Error> {
        let protocol = self.resolve_protocol(user_id, identity).await?;
        let converge = self.inner.prefs.sync_schema(user_id) < SYNC_SCHEMA;
        let sync_mode = if converge {
            SyncRestoreMode::Converge
        } else {
            SyncRestoreMode::Adopt
        };
        let start_secs = start_ms / 1000;

        match protocol {
            ProbedProtocol::V2(caps) => {
                self.execute_v2(
                    conn, user_id, config, identity, &caps, converge, sync_mode, start_ms,
                    start_secs,
                )
                .await
            }
            ProbedProtocol::V1 => {
                self.execute_v1(
                    conn, user_id, config, identity, converge, sync_mode, start_ms, start_secs,
                )
                .await
            }
        }
    }

    async fn resolve_protocol(
        &self,
        user_id: i32,
        identity: &ClientIdentity<'_>,
    ) -> Result<ProbedProtocol, Error> {
        if let Some(cached) = self.inner.prefs.probed_protocol(user_id, identity.host) {
            return Ok(cached);
        }
        let response = self.send_with_retry(|| probe_v2(identity)).await?;
        let protocol = match probe_v2_reply(response.status, &response.body)? {
            Some(caps) => ProbedProtocol::V2(caps),
            None => ProbedProtocol::V1,
        };
        self.inner
            .prefs
            .save_probed_protocol(user_id, identity.host, &protocol)?;
        Ok(protocol)
    }

    async fn build_local_backup(
        &self,
        conn: &Connection,
        user_id: i32,
        flags: BackupFlags,
        full: bool,
        start_ms: i64,
    ) -> Result<Backup, Error> {
        self.set_state(
            user_id,
            status_running(SyncState::CreatingBackup, start_ms, None),
        );
        let last_pushed = self.inner.prefs.last_pushed_at(user_id);
        let since = (!full).then_some(last_pushed);
        let removed_since = (last_pushed > 0).then_some(last_pushed);
        let mut mangas = manga::backup(conn, user_id, flags, since, removed_since).await?;
        if let Some(since_ts) = since {
            mangas = changed_since_with_history(mangas, since_ts);
        }
        let mut categories = if flags.include_categories {
            category::backup(conn, user_id, flags)
                .await?
                .into_iter()
                .filter(|cat| {
                    !cat.name
                        .as_deref()
                        .unwrap_or("")
                        .eq_ignore_ascii_case(DEFAULT_CATEGORY_NAME)
                })
                .collect()
        } else {
            Vec::new()
        };
        to_wire_category_orders(&mut categories, &mut mangas);
        let sources = source::backup(conn, user_id, &mangas, flags).await?;
        Ok(Backup {
            backup_manga: mangas,
            backup_categories: categories,
            backup_sources: sources,
            meta: Vec::new(),
            server_settings: None,
            user_settings: None,
            deletions: Vec::new(),
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "orchestrates v2 deletion submission, merge, restore, and cursor commit"
    )]
    async fn execute_v2(
        &self,
        conn: &Connection,
        user_id: i32,
        config: &UserSyncConfig,
        identity: &ClientIdentity<'_>,
        caps: &Capabilities,
        converge: bool,
        sync_mode: SyncRestoreMode,
        start_ms: i64,
        start_secs: i64,
    ) -> Result<(), Error> {
        self.submit_v2_deletions(user_id, config.flags, identity, caps)
            .await?;

        let cursor = self.inner.prefs.sync_cursor(user_id);
        let full = converge || self.needs_full_sync_v2(user_id, start_ms);
        let mut upload_flags = config.flags;
        if !caps.should_upload_tracking(config.flags) {
            upload_flags.include_tracking = false;
        }
        let local_backup = self
            .build_local_backup(conn, user_id, upload_flags, full, start_ms)
            .await?;

        let deleted_categories = if config.flags.include_categories {
            self.inner.prefs.pending_deleted_categories(user_id)
        } else {
            Vec::new()
        };
        let known_fields = caps.known_fields_header(config.flags);
        let tracker_ids: Vec<i32> = self
            .inner
            .trackers
            .services()
            .iter()
            .map(|tracker| tracker.id())
            .collect();
        let known_trackers = caps.known_trackers_header(config.flags, &tracker_ids);

        let merge_options = MergeV2Options {
            cursor,
            full,
            part: None,
            deleted_categories: &deleted_categories,
            known_fields: known_fields.as_deref(),
            known_trackers: known_trackers.as_deref(),
        };
        let reply = self
            .run_v2_merge(
                user_id,
                identity,
                caps,
                &local_backup,
                &merge_options,
                start_ms,
            )
            .await?;

        if reply.changed || !reply.backup.deletions.is_empty() {
            apply_deletions(conn, user_id, &reply.backup.deletions, config.flags).await?;
            self.restore_remote(
                conn,
                user_id,
                &local_backup,
                &reply.backup,
                config.flags,
                sync_mode,
                converge,
                start_ms,
            )
            .await?;
            let remaining_unlinks = self.inner.prefs.pending_tracker_unlinks(user_id);
            if config.flags.include_tracking && !remaining_unlinks.is_empty() {
                reapply_pending_tracker_unlinks(conn, user_id, &remaining_unlinks).await?;
            }
        }

        self.inner.prefs.commit_v2_success(
            user_id,
            &V2Commit {
                cursor: reply.cursor,
                full_requested: reply.full_requested,
                full_sync_start_ms: full.then_some(start_ms),
                sent_deleted_categories: &deleted_categories,
                now_ms: now_epoch_millis(),
                pushed_at_secs: start_secs,
                mark_schema: converge,
            },
        )
    }

    fn needs_full_sync_v2(&self, user_id: i32, now_ms: i64) -> bool {
        if self.inner.prefs.sync_cursor(user_id) == 0
            || self.inner.prefs.full_sync_requested(user_id)
        {
            return true;
        }
        let last_full = self.inner.prefs.last_full_sync_ms(user_id);
        let interval_ms =
            i64::try_from(self.inner.full_sync_interval.as_millis()).unwrap_or(i64::MAX);
        last_full == 0 || now_ms.saturating_sub(last_full) > interval_ms
    }

    async fn submit_v2_deletions(
        &self,
        user_id: i32,
        flags: BackupFlags,
        identity: &ClientIdentity<'_>,
        caps: &Capabilities,
    ) -> Result<(), Error> {
        let chapter_items = if flags.include_chapters {
            self.inner.prefs.pending_deleted_chapters(user_id)
        } else {
            Vec::new()
        };
        let tracker_items = if flags.include_tracking && caps.has_feature("tracker-unlinks") {
            self.inner.prefs.pending_tracker_unlinks(user_id)
        } else {
            Vec::new()
        };
        let mut combined = Vec::with_capacity(chapter_items.len() + tracker_items.len());
        combined.extend(chapter_items.iter().cloned());
        combined.extend(tracker_items.iter().cloned());
        if combined.is_empty() {
            return Ok(());
        }
        let response = self
            .send_with_retry(|| {
                deletions_v2(identity, &combined)?
                    .ok_or_else(|| Error::Failed("empty deletions batch".to_owned()))
            })
            .await?;
        if is_unauthorized_status(response.status) {
            return Err(Error::Unauthorized(response.status));
        }
        if (200..300).contains(&response.status) {
            self.inner
                .prefs
                .clear_deleted_chapters(user_id, &chapter_items)?;
            self.inner
                .prefs
                .clear_tracker_unlinks(user_id, &tracker_items)?;
            return Ok(());
        }
        if response.status == 404 && tracker_items.is_empty() {
            return Ok(());
        }
        Err(Error::HttpStatus {
            status: response.status,
            body: String::from_utf8_lossy(&response.body).into_owned(),
        })
    }

    async fn run_v2_merge(
        &self,
        user_id: i32,
        identity: &ClientIdentity<'_>,
        caps: &Capabilities,
        local_backup: &Backup,
        options: &MergeV2Options<'_>,
        start_ms: i64,
    ) -> Result<MergeV2Reply, Error> {
        let parts = if options.full {
            caps.suggested_parts()
        } else {
            1
        };
        if parts > 1
            && let Some(reply) = self
                .run_v2_merge_multipart(user_id, identity, local_backup, options, parts, start_ms)
                .await?
        {
            return Ok(reply);
        }
        self.send_v2_merge_request(user_id, identity, options, local_backup, start_ms)
            .await
    }

    async fn run_v2_merge_multipart(
        &self,
        user_id: i32,
        identity: &ClientIdentity<'_>,
        local_backup: &Backup,
        base_options: &MergeV2Options<'_>,
        parts: u32,
        start_ms: i64,
    ) -> Result<Option<MergeV2Reply>, Error> {
        let buckets = partition_mangas(&local_backup.backup_manga, parts);
        let mut min_cursor: Option<i64> = None;
        let mut any_changed = false;
        let mut any_full_requested = false;
        let mut merged_mangas = Vec::new();
        let mut merged_categories = Vec::new();
        let mut merged_sources = Vec::new();
        let mut merged_deletions = Vec::new();

        for (index, bucket) in buckets.into_iter().enumerate() {
            let part_index = u32::try_from(index).unwrap_or(0);
            let part_backup = Backup {
                backup_manga: bucket,
                backup_categories: local_backup.backup_categories.clone(),
                backup_sources: if part_index == 0 {
                    local_backup.backup_sources.clone()
                } else {
                    Vec::new()
                },
                ..Backup::default()
            };
            let options = MergeV2Options {
                full: true,
                part: Some((part_index, parts)),
                ..*base_options
            };
            let reply = self
                .send_v2_merge_request(user_id, identity, &options, &part_backup, start_ms)
                .await?;
            let expected = format!("{part_index}/{parts}");
            match reply.part.as_deref() {
                None if part_index == 0 => return Ok(None),
                Some(actual) if actual == expected => {}
                actual => {
                    return Err(Error::Failed(format!(
                        "Invalid X-Sync-Part header: expected {expected}, got {}",
                        actual.unwrap_or("<missing>")
                    )));
                }
            }
            min_cursor = Some(min_cursor.map_or(reply.cursor, |current| current.min(reply.cursor)));
            any_changed |= reply.changed;
            any_full_requested |= reply.full_requested;
            merged_mangas.extend(reply.backup.backup_manga);
            merged_categories = reply.backup.backup_categories;
            merged_sources.extend(reply.backup.backup_sources);
            merged_deletions.extend(reply.backup.deletions);
        }

        Ok(Some(MergeV2Reply {
            backup: Backup {
                backup_manga: merged_mangas,
                backup_categories: merged_categories,
                backup_sources: dedup_sources(merged_sources),
                deletions: dedup_deletions(merged_deletions),
                ..Backup::default()
            },
            cursor: min_cursor.unwrap_or(base_options.cursor),
            changed: any_changed,
            full_requested: any_full_requested,
            part: None,
        }))
    }

    async fn send_v2_merge_request(
        &self,
        user_id: i32,
        identity: &ClientIdentity<'_>,
        options: &MergeV2Options<'_>,
        backup: &Backup,
        start_ms: i64,
    ) -> Result<MergeV2Reply, Error> {
        self.set_state(
            user_id,
            status_running(SyncState::Uploading, start_ms, None),
        );
        let response = self
            .send_with_retry(|| merge_v2(identity, options, backup))
            .await?;
        self.set_state(
            user_id,
            status_running(SyncState::Downloading, start_ms, None),
        );
        merge_v2_reply(response.status, &response.headers, &response.body)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "orchestrates v1 pull, merge, 412 retry, first-sync parity, and restore"
    )]
    async fn execute_v1(
        &self,
        conn: &Connection,
        user_id: i32,
        config: &UserSyncConfig,
        identity: &ClientIdentity<'_>,
        converge: bool,
        sync_mode: SyncRestoreMode,
        start_ms: i64,
        start_secs: i64,
    ) -> Result<(), Error> {
        let local_backup = self
            .build_local_backup(conn, user_id, config.flags, true, start_ms)
            .await?;
        let last_sync_ms = self.inner.prefs.last_sync_timestamp_ms(user_id);
        let mut current_etag = self.inner.prefs.last_etag(user_id);

        let mut merged_backup: Option<Backup> = None;
        let mut changed = false;
        let mut new_etag: Option<String> = None;

        for attempt in 0..MAX_V1_CONFLICT_ATTEMPTS {
            self.set_state(
                user_id,
                status_running(SyncState::Downloading, start_ms, None),
            );
            let pull_resp = self
                .send_with_retry(|| pull_v1(identity, &current_etag))
                .await?;
            let pulled = pull_v1_reply(
                pull_resp.status,
                &current_etag,
                &pull_resp.headers,
                &pull_resp.body,
            )?;

            let (upload_backup, upload_etag, has_remote) = match pulled {
                Pull::Remote(etag, remote) => {
                    self.set_state(user_id, status_running(SyncState::Merging, start_ms, None));
                    let merged = merge_sync_data(
                        Some(&local_backup),
                        Some(&remote),
                        last_sync_ms,
                        config.flags.include_chapters,
                    );
                    (merged, etag, true)
                }
                Pull::NotModified(etag) => (local_backup.clone(), etag, false),
                Pull::Missing | Pull::Invalid => (local_backup.clone(), String::new(), false),
            };

            self.set_state(
                user_id,
                status_running(SyncState::Uploading, start_ms, None),
            );
            let push_resp = self
                .send_with_retry(|| push_v1(identity, &upload_etag, &upload_backup))
                .await?;
            match push_v1_reply(push_resp.status, &push_resp.headers, &push_resp.body)? {
                PushV1Outcome::Accepted(accepted_etag) => {
                    merged_backup = Some(upload_backup);
                    changed = has_remote;
                    new_etag = Some(accepted_etag);
                    break;
                }
                PushV1Outcome::PreconditionFailed => {
                    current_etag.clear();
                    if attempt + 1 >= MAX_V1_CONFLICT_ATTEMPTS {
                        return Err(Error::Failed(
                            "SyncYomi v1 conflict persisted after retries (412)".to_owned(),
                        ));
                    }
                }
            }
        }

        let Some(remote_backup) = merged_backup else {
            return Err(Error::Failed("Failed to push sync data".to_owned()));
        };

        if changed {
            if remote_backup.backup_manga.is_empty()
                && remote_backup.backup_categories.is_empty()
                && remote_backup.backup_sources.is_empty()
            {
                return Err(Error::Failed("No data found on remote server.".to_owned()));
            }
            let library_empty = is_library_empty(conn, user_id).await?;
            if last_sync_ms != 0 || library_empty {
                self.restore_remote(
                    conn,
                    user_id,
                    &local_backup,
                    &remote_backup,
                    config.flags,
                    sync_mode,
                    converge,
                    start_ms,
                )
                .await?;
            }
        }

        self.inner.prefs.commit_v1_success(
            user_id,
            new_etag.as_deref(),
            now_epoch_millis(),
            start_secs,
            converge,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "filters remote diff, deletes absent categories, and executes backup restore"
    )]
    async fn restore_remote(
        &self,
        conn: &Connection,
        user_id: i32,
        local_backup: &Backup,
        remote_backup: &Backup,
        flags: BackupFlags,
        sync_mode: SyncRestoreMode,
        converge: bool,
        start_ms: i64,
    ) -> Result<(), Error> {
        let (filtered_favorites, non_favorites) = if flags.include_manga {
            filter_favorites_and_non_favorites(conn, user_id, remote_backup, flags, converge)
                .await?
        } else {
            (Vec::new(), Vec::new())
        };
        if flags.include_manga {
            update_non_favorites(conn, user_id, &non_favorites).await?;
        }
        clear_syncing_flags(conn, user_id).await?;

        let merged_sources = if remote_backup.backup_sources.is_empty() {
            local_backup.backup_sources.clone()
        } else {
            remote_backup.backup_sources.clone()
        };
        let has_manga_changes = !filtered_favorites.is_empty();
        let has_category_changes = flags.include_categories
            && remote_backup.backup_categories != local_backup.backup_categories;
        let has_source_changes = remote_backup.backup_sources != local_backup.backup_sources;

        if !has_manga_changes && !has_category_changes && !has_source_changes {
            return Ok(());
        }

        if flags.include_categories {
            delete_absent_categories(
                conn,
                user_id,
                &local_backup.backup_categories,
                &remote_backup.backup_categories,
            )
            .await?;
        }

        let restore_payload = Backup {
            backup_manga: filtered_favorites,
            backup_categories: remote_backup.backup_categories.clone(),
            backup_sources: merged_sources,
            meta: Vec::new(),
            server_settings: None,
            user_settings: None,
            deletions: Vec::new(),
        };
        let restore_id = uuid::Uuid::new_v4().to_string();
        self.set_state(
            user_id,
            status_running(SyncState::Restoring, start_ms, Some(restore_id.clone())),
        );
        let _ = self
            .inner
            .backup
            .restore_backup(
                conn,
                user_id,
                &restore_id,
                &restore_payload,
                flags,
                sync_mode,
                Some(self.inner.trackers.as_ref()),
                None,
            )
            .await;
        if self.inner.backup.get_restore_state(&restore_id) != Some(BackupRestoreState::Success) {
            return Err(Error::RestoreFailed);
        }
        Ok(())
    }

    async fn send_with_retry<F>(&self, mut build: F) -> Result<HttpResponse, Error>
    where
        F: FnMut() -> Result<Request, Error>,
    {
        let mut last_error: Option<Error> = None;
        for attempt in 0..MAX_HTTP_ATTEMPTS {
            if self.inner.scope.token().is_cancelled() {
                return Err(Error::Cancelled);
            }
            let request = build()?;
            let builder = request.into_builder(&self.inner.http).timeout(HTTP_TIMEOUT);
            match builder.send().await {
                Ok(response) => {
                    let status = response.status().as_u16();
                    let headers = response
                        .headers()
                        .iter()
                        .filter_map(|(name, value)| {
                            value
                                .to_str()
                                .ok()
                                .map(|val| (name.as_str().to_owned(), val.to_owned()))
                        })
                        .collect();
                    let body = response
                        .bytes()
                        .await
                        .map_err(|err| Error::Transport(err.to_string()))?
                        .to_vec();
                    if is_retryable_status(status) && attempt + 1 < MAX_HTTP_ATTEMPTS {
                        last_error = Some(Error::HttpStatus {
                            status,
                            body: String::from_utf8_lossy(&body).into_owned(),
                        });
                        self.retry_sleep(attempt).await?;
                        continue;
                    }
                    return Ok(HttpResponse {
                        status,
                        headers,
                        body,
                    });
                }
                Err(error) => {
                    last_error = Some(Error::Transport(error.to_string()));
                    if attempt + 1 < MAX_HTTP_ATTEMPTS {
                        self.retry_sleep(attempt).await?;
                    }
                }
            }
        }
        Err(last_error.unwrap_or_else(|| Error::Transport("request failed".to_owned())))
    }

    async fn retry_sleep(&self, attempt: usize) -> Result<(), Error> {
        let factor = 1_u32
            .checked_shl(u32::try_from(attempt).unwrap_or(0))
            .unwrap_or(1);
        let delay = self.inner.retry_base_delay.saturating_mul(factor);
        tokio::select! {
            () = self.inner.scope.token().cancelled() => Err(Error::Cancelled),
            () = tokio::time::sleep(delay) => Ok(()),
        }
    }

    async fn report_event(
        &self,
        identity: &ClientIdentity<'_>,
        status: EventStatus,
        message: Option<&str>,
    ) {
        let Ok(request) = event_v2(identity, status, message) else {
            return;
        };
        let _ = request
            .into_builder(&self.inner.http)
            .timeout(HTTP_TIMEOUT)
            .send()
            .await;
    }
}

fn status_running(state: SyncState, start_ms: i64, restore_id: Option<String>) -> SyncStatus {
    SyncStatus {
        state,
        start_date: LongString(start_ms),
        end_date: None,
        backup_restore_id: restore_id,
        error_message: None,
    }
}

fn now_epoch_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
        })
}

fn now_epoch_seconds() -> i64 {
    now_epoch_millis() / 1000
}

fn partition_mangas(mangas: &[BackupManga], parts: u32) -> Vec<Vec<BackupManga>> {
    let count = usize::try_from(parts.max(1)).unwrap_or(1);
    let mut buckets: Vec<Vec<BackupManga>> = (0..count).map(|_| Vec::new()).collect();
    for manga in mangas {
        let source_id = manga.source.unwrap_or(0);
        let url = manga.url.as_deref().unwrap_or("");
        let bucket_idx = usize::try_from(part_for_manga(source_id, url, parts)).unwrap_or(0);
        if let Some(bucket) = buckets.get_mut(bucket_idx) {
            bucket.push(manga.clone());
        }
    }
    buckets
}

fn dedup_sources(sources: Vec<BackupSource>) -> Vec<BackupSource> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for source in sources {
        if seen.insert(source.source_id.unwrap_or(0)) {
            out.push(source);
        }
    }
    out
}

fn dedup_deletions(deletions: Vec<BackupDeletedItem>) -> Vec<BackupDeletedItem> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in deletions {
        if seen.insert((item.kind.clone(), item.key.clone())) {
            out.push(item);
        }
    }
    out
}

async fn list_user_ids(conn: &Connection) -> Result<Vec<i32>, Error> {
    let mut rows = conn
        .query("SELECT id FROM useraccount", ())
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let mut ids = Vec::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    {
        if let Ok(raw) = row.get::<i64>(0)
            && let Ok(id) = i32::try_from(raw)
        {
            ids.push(id);
        }
    }
    Ok(ids)
}

async fn is_sync_enabled(conn: &Connection, user_id: i32) -> bool {
    let Some(setting) = user_settings::get("syncYomiEnabled") else {
        return false;
    };
    user_settings::value(conn, i64::from(user_id), setting)
        .await
        .ok()
        .and_then(|val| val.as_bool())
        .unwrap_or(false)
}

async fn load_user_sync_config(conn: &Connection, user_id: i32) -> Result<UserSyncConfig, Error> {
    let uid = i64::from(user_id);
    let enabled = read_bool(conn, uid, "syncYomiEnabled", false).await?;
    let interval_raw = read_text(conn, uid, "syncInterval").await?;
    let interval = parse_interval_duration(&interval_raw);
    let host = read_text(conn, uid, "syncYomiHost").await?;
    let api_key = read_text(conn, uid, "syncYomiApiKey").await?;
    let flags = BackupFlags {
        include_manga: read_bool(conn, uid, "syncDataManga", true).await?,
        include_categories: read_bool(conn, uid, "syncDataCategories", true).await?,
        include_chapters: read_bool(conn, uid, "syncDataChapters", true).await?,
        include_tracking: read_bool(conn, uid, "syncDataTracking", true).await?,
        include_history: read_bool(conn, uid, "syncDataHistory", true).await?,
        include_client_data: false,
        include_server_settings: false,
        include_user_settings: false,
    };
    Ok(UserSyncConfig {
        enabled,
        interval,
        host,
        api_key,
        flags,
    })
}

async fn read_bool(
    conn: &Connection,
    user_id: i64,
    key: &str,
    default: bool,
) -> Result<bool, Error> {
    let Some(setting) = user_settings::get(key) else {
        return Ok(default);
    };
    let value = user_settings::value(conn, user_id, setting)
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    Ok(value.as_bool().unwrap_or(default))
}

async fn read_text(conn: &Connection, user_id: i64, key: &str) -> Result<String, Error> {
    let Some(setting) = user_settings::get(key) else {
        return Ok(String::new());
    };
    let value = user_settings::value(conn, user_id, setting)
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    Ok(value.as_str().unwrap_or("").to_owned())
}

fn parse_interval_duration(raw: &str) -> Duration {
    let Ok(nanos) = user_settings::parse_duration_nanos(raw) else {
        return Duration::ZERO;
    };
    if nanos <= 0 {
        return Duration::ZERO;
    }
    let millis = u64::try_from(nanos / 1_000_000).unwrap_or(u64::MAX);
    Duration::from_millis(millis)
}

async fn is_library_empty(conn: &Connection, user_id: i32) -> Result<bool, Error> {
    let mut rows = conn
        .query(
            "SELECT EXISTS(SELECT 1 FROM mangauser WHERE user_id = ?1 AND in_library = 1)",
            (user_id,),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let has_any = rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
        .is_some_and(|row| row.get::<i64>(0).unwrap_or(0) != 0);
    Ok(!has_any)
}

async fn filter_favorites_and_non_favorites(
    conn: &Connection,
    user_id: i32,
    backup: &Backup,
    flags: BackupFlags,
    restore_all: bool,
) -> Result<(Vec<BackupManga>, Vec<BackupManga>), Error> {
    let mut favorites = Vec::new();
    let mut non_favorites = Vec::new();

    for remote in &backup.backup_manga {
        let favorite = remote.favorite.unwrap_or(true);
        if !favorite {
            non_favorites.push(remote.clone());
            continue;
        }
        if restore_all {
            favorites.push(remote.clone());
            continue;
        }
        let local_id = find_manga_id(
            conn,
            remote.source.unwrap_or(0),
            remote.url.as_deref().unwrap_or(""),
        )
        .await?;
        let needs_restore = match local_id {
            None => true,
            Some(manga_id) => is_manga_different(conn, user_id, manga_id, remote, flags).await?,
        };
        if needs_restore {
            favorites.push(remote.clone());
        }
    }
    Ok((favorites, non_favorites))
}

async fn find_manga_id(
    conn: &Connection,
    source_id: i64,
    manga_url: &str,
) -> Result<Option<i32>, Error> {
    let mut rows = conn
        .query(
            "SELECT id FROM manga WHERE source = ?1 AND url = ?2 LIMIT 1",
            (source_id, manga_url),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    else {
        return Ok(None);
    };
    let id = row
        .get::<i64>(0)
        .map_err(|err| Error::Storage(err.to_string()))?;
    Ok(i32::try_from(id).ok())
}

async fn is_manga_different(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    remote: &BackupManga,
    flags: BackupFlags,
) -> Result<bool, Error> {
    let mut ver_rows = conn
        .query(
            "SELECT version, in_library FROM mangauser WHERE user_id = ?1 AND manga = ?2 LIMIT 1",
            (user_id, manga_id),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let (local_version, local_in_library) = match ver_rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    {
        Some(row) => (
            row.get::<i64>(0).unwrap_or(0),
            row.get::<i64>(1).unwrap_or(0) != 0,
        ),
        None => (0, false),
    };
    drop(ver_rows);

    if local_version != remote.version || local_in_library != remote.favorite.unwrap_or(true) {
        return Ok(true);
    }

    if (flags.include_chapters || flags.include_history)
        && are_chapters_or_history_different(conn, user_id, manga_id, remote, flags).await?
    {
        return Ok(true);
    }

    if flags.include_categories
        && are_manga_categories_different(conn, user_id, manga_id, &remote.categories).await?
    {
        return Ok(true);
    }

    if flags.include_tracking
        && !remote.tracking.is_empty()
        && is_manga_tracking_different(conn, user_id, manga_id, remote).await?
    {
        return Ok(true);
    }

    Ok(false)
}

async fn are_chapters_or_history_different(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    remote: &BackupManga,
    flags: BackupFlags,
) -> Result<bool, Error> {
    let mut ch_rows = conn
        .query(
            "SELECT c.url, COALESCE(cu.version, 0), COALESCE(cu.last_read_at, 0) \
             FROM chapter c \
             LEFT JOIN chapteruser cu ON cu.chapter = c.id AND cu.user_id = ?1 \
             WHERE c.manga = ?2",
            (user_id, manga_id),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let mut local_versions = HashMap::new();
    let mut local_last_read = BTreeMap::new();
    while let Some(row) = ch_rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    {
        let url = row.get::<String>(0).unwrap_or_default();
        let version = row.get::<i64>(1).unwrap_or(0);
        let last_read_at = row.get::<i64>(2).unwrap_or(0);
        local_versions.insert(url.clone(), version);
        local_last_read.insert(url, last_read_at);
    }
    if flags.include_chapters && are_chapters_different(&local_versions, &remote.chapters) {
        return Ok(true);
    }
    Ok(flags.include_history && has_newer_history(&local_last_read, remote))
}

async fn are_manga_categories_different(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    remote_categories: &[i32],
) -> Result<bool, Error> {
    let mut cat_rows = conn
        .query(
            "SELECT c.sort_order FROM categorymanga cm \
             INNER JOIN category c ON c.id = cm.category AND c.user_id = ?1 \
             WHERE cm.user_id = ?1 AND cm.manga = ?2",
            (user_id, manga_id),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let mut local_cats = HashSet::new();
    while let Some(row) = cat_rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    {
        if let Ok(order) = row.get::<i64>(0)
            && let Ok(order_i32) = i32::try_from(order)
        {
            local_cats.insert(order_i32);
        }
    }
    let remote_cats: HashSet<i32> = remote_categories.iter().copied().collect();
    Ok(local_cats != remote_cats)
}

async fn is_manga_tracking_different(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    remote: &BackupManga,
) -> Result<bool, Error> {
    let mut track_rows = conn
        .query(
            "SELECT sync_id, remote_id, status, last_chapter_read, score \
             FROM trackrecord WHERE user_id = ?1 AND manga_id = ?2",
            (user_id, manga_id),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let mut local_tracks: HashMap<i32, (i64, i32, i32, i32)> = HashMap::new();
    while let Some(row) = track_rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    {
        let sync_id = i32::try_from(row.get::<i64>(0).unwrap_or(0)).unwrap_or(0);
        let remote_id = row.get::<i64>(1).unwrap_or(0);
        let status = i32::try_from(row.get::<i64>(2).unwrap_or(0)).unwrap_or(0);
        #[expect(
            clippy::cast_possible_truncation,
            reason = "tracks are serialized as float32 in BackupTracking"
        )]
        let last_ch = (row.get::<f64>(3).unwrap_or(0.0) as f32)
            .to_bits()
            .cast_signed();
        #[expect(
            clippy::cast_possible_truncation,
            reason = "scores are serialized as float32 in BackupTracking"
        )]
        let score = (row.get::<f64>(4).unwrap_or(0.0) as f32)
            .to_bits()
            .cast_signed();
        local_tracks.insert(sync_id, (remote_id, status, last_ch, score));
    }
    for track in &remote.tracking {
        let sync_id = track.sync_id.unwrap_or(0);
        let remote_id = match track.media_id.unwrap_or(0) {
            0 => i64::from(track.media_id_int.unwrap_or(0)),
            other => other,
        };
        let status = track.status.unwrap_or(0);
        let last_ch = track
            .last_chapter_read
            .unwrap_or(0.0)
            .to_bits()
            .cast_signed();
        let score = track.score.unwrap_or(0.0).to_bits().cast_signed();
        if local_tracks.get(&sync_id) != Some(&(remote_id, status, last_ch, score)) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn are_chapters_different(
    local_versions: &HashMap<String, i64>,
    remote_chapters: &[BackupChapter],
) -> bool {
    let mut remote_map = HashMap::with_capacity(remote_chapters.len());
    for chapter in remote_chapters {
        remote_map.insert(chapter.url.as_deref().unwrap_or(""), chapter.version);
    }
    if local_versions.len() != remote_map.len() {
        return true;
    }
    for (url, &local_ver) in local_versions {
        if remote_map.get(url.as_str()).copied() != Some(local_ver) {
            return true;
        }
    }
    false
}

async fn update_non_favorites(
    conn: &Connection,
    user_id: i32,
    non_favorites: &[BackupManga],
) -> Result<(), Error> {
    for remote in non_favorites {
        let Some(manga_id) = find_manga_id(
            conn,
            remote.source.unwrap_or(0),
            remote.url.as_deref().unwrap_or(""),
        )
        .await?
        else {
            continue;
        };
        let mut rows = conn
            .query(
                "SELECT in_library, version FROM mangauser WHERE user_id = ?1 AND manga = ?2 LIMIT 1",
                (user_id, manga_id),
            )
            .await
            .map_err(|err| Error::Storage(err.to_string()))?;
        let (in_library, local_version) = match rows
            .next()
            .await
            .map_err(|err| Error::Storage(err.to_string()))?
        {
            Some(row) => (
                row.get::<i64>(0).unwrap_or(0) != 0,
                row.get::<i64>(1).unwrap_or(0),
            ),
            None => (false, 0),
        };
        drop(rows);
        let remote_fav = remote.favorite.unwrap_or(false);
        if in_library != remote_fav && remote.version >= local_version {
            conn.execute(
                "INSERT INTO mangauser (manga, user_id, in_library, in_library_at, version, last_modified_at, is_syncing) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1) \
                 ON CONFLICT (manga, user_id) DO UPDATE SET \
                 in_library = excluded.in_library, in_library_at = excluded.in_library_at, \
                 version = excluded.version, last_modified_at = excluded.last_modified_at, \
                 is_syncing = 1",
                (
                    manga_id,
                    user_id,
                    i64::from(remote_fav),
                    kotlin::seconds_of_millis(remote.date_added),
                    remote.version,
                    remote.last_modified_at,
                ),
            )
            .await
            .map_err(|err| Error::Storage(err.to_string()))?;
        }
    }
    Ok(())
}

async fn delete_absent_categories(
    conn: &Connection,
    user_id: i32,
    local_categories: &[BackupCategory],
    remote_categories: &[BackupCategory],
) -> Result<(), Error> {
    if local_categories.is_empty() {
        return Ok(());
    }
    let merged_uids: HashSet<i64> = remote_categories
        .iter()
        .filter_map(|cat| cat.uid)
        .filter(|&uid| uid != 0)
        .collect();
    let merged_names: HashSet<&str> = remote_categories
        .iter()
        .filter_map(|cat| cat.name.as_deref())
        .collect();
    let snapshot: HashSet<(i64, &str, i64, i64)> = local_categories
        .iter()
        .map(|cat| {
            (
                cat.uid.unwrap_or(0),
                cat.name.as_deref().unwrap_or(""),
                cat.version.unwrap_or(0),
                cat.last_modified_at.unwrap_or(0),
            )
        })
        .collect();
    in_scope(conn, async |conn| {
        let current_categories = get_category_list(conn, user_id, true)
            .await
            .map_err(|err| turso::Error::Error(err.to_string()))?;
        let to_delete: Vec<i32> = current_categories
            .into_iter()
            .filter(|cat| !cat.is_default_category)
            .filter(|cat| {
                !merged_uids.contains(&cat.uid) && !merged_names.contains(cat.name.as_str())
            })
            .filter(|cat| {
                snapshot.contains(&(
                    cat.uid,
                    cat.name.as_str(),
                    cat.version,
                    cat.last_modified_at,
                ))
            })
            .map(|cat| cat.id)
            .collect();
        if to_delete.is_empty() {
            return Ok::<(), turso::Error>(());
        }
        for &cat_id in &to_delete {
            conn.execute(
                "UPDATE mangauser SET is_syncing = 1 WHERE user_id = ?1 \
                 AND manga IN (SELECT manga FROM categorymanga WHERE category = ?2 AND user_id = ?1)",
                (user_id, cat_id),
            )
            .await?;
        }
        conn.execute(
            "UPDATE category SET is_syncing = 1 WHERE user_id = ?1",
            (user_id,),
        )
        .await?;
        for &cat_id in &to_delete {
            conn.execute(
                "DELETE FROM category WHERE id = ?1 AND user_id = ?2",
                (cat_id, user_id),
            )
            .await?;
        }
        normalize_categories_raw(conn, user_id)
            .await
            .map_err(|err| turso::Error::Error(err.to_string()))?;
        clear_syncing_flags(conn, user_id)
            .await
            .map_err(|err| turso::Error::Error(err.to_string()))?;
        Ok::<(), turso::Error>(())
    })
    .await
    .map_err(|err| Error::Storage(err.to_string()))
}
