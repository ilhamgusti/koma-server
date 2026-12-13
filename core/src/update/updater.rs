use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use indexmap::IndexMap;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::chapter::update_chapter_list_database;
use crate::db::{Connection, DbPool};
use crate::library::{
    Category, Manga, get_category_list, get_category_manga_list, get_mangas_categories,
};
use crate::lifecycle::TaskScope;
use crate::manga::{fetch_manga_and_chapters, update_manga_details};
use crate::source::SourceRegistry;
use crate::syncyomi::SyncRuntime;
use crate::user::settings as user_settings;

use super::filter::{
    compute_schedule_timing, filter_mangas, merge_category_status_maps, partition_categories,
};
use super::model::{
    CategoryUpdateJob, CategoryUpdateStatus, DownloadAfterUpdateCallback, JobStatus,
    MemoryTimestampStore, SkipRules, TimestampStore, UpdateConfig, UpdateJob, UpdateStatus,
    UpdateUpdates,
};
use super::{Error, Result, now_epoch_millis};

const MAX_PERMITS: usize = 20;
const BROADCAST_CAPACITY: usize = 64;
const MAX_IN_FLIGHT_PER_SOURCE: usize = 3;
const SOURCE_RATE_INTERVAL: Duration = Duration::from_millis(333);
const SOURCE_RATE_BURST: u32 = 3;
const DEBOUNCE_INTERVAL: Duration = Duration::from_secs(1);

struct SourceRateLimiter {
    next_allowed: Instant,
}

impl SourceRateLimiter {
    fn new(now: Instant) -> Self {
        Self { next_allowed: now }
    }

    fn try_acquire(&mut self, now: Instant) -> Option<Instant> {
        let burst_window = SOURCE_RATE_INTERVAL * (SOURCE_RATE_BURST - 1);
        if let Some(earliest) = self.next_allowed.checked_sub(burst_window)
            && now < earliest
        {
            return Some(earliest);
        }
        let base = self.next_allowed.max(now);
        self.next_allowed = base + SOURCE_RATE_INTERVAL;
        None
    }
}

struct WorkerJob {
    job: UpdateJob,
    should_update_manga: Option<bool>,
}

struct JobCompletion {
    epoch: u64,
    source_id: String,
    job: UpdateJob,
    outcome: JobOutcome,
}

enum JobOutcome {
    Complete,
    Failed,
    Cancelled,
}

struct PreparedCategoryBatch {
    categories_to_update: Vec<Category>,
    update_status_categories: HashMap<CategoryUpdateStatus, Vec<Category>>,
    skipped_mangas: Vec<Arc<Manga>>,
    worker_jobs: Vec<WorkerJob>,
}

struct AutoFetchBatch {
    epoch: u64,
    batches: Vec<PreparedCategoryBatch>,
}

enum ActorCommand {
    BeginCategoryEnqueue {
        clear: bool,
        reply: oneshot::Sender<u64>,
    },
    CommitCategoryEnqueue {
        expected_epoch: u64,
        clear: bool,
        batch: PreparedCategoryBatch,
        reply: oneshot::Sender<()>,
    },
    EnqueueMangas {
        mangas: Vec<Manga>,
        user_id: Option<i32>,
        reply: oneshot::Sender<()>,
    },
    Reset,
    SetMaxSourcesInParallel(usize),
    ScheduleAutoUpdate {
        first_fire: Instant,
        next_after_first: Option<Instant>,
        period: Duration,
    },
    DescheduleAutoUpdate,
    #[cfg(test)]
    InspectResources(oneshot::Sender<(usize, usize, usize, usize)>),
}

#[derive(Default)]
struct UpdaterSnapshot {
    is_running: bool,
    categories: HashMap<CategoryUpdateStatus, Vec<Category>>,
    jobs: Vec<UpdateJob>,
    skipped_mangas: Vec<Arc<Manga>>,
    pending_categories: Vec<CategoryUpdateJob>,
    pending_mangas: Vec<UpdateJob>,
    total_jobs: usize,
    finished_jobs: usize,
    skipped_categories_count: usize,
    skipped_mangas_count: usize,
}

impl UpdaterSnapshot {
    fn status_deprecated(&self) -> UpdateStatus {
        UpdateStatus::from_jobs(
            self.categories.clone(),
            &self.jobs,
            self.skipped_mangas.clone(),
            self.is_running,
        )
    }

    fn full_status(&self) -> UpdateUpdates {
        let categories = self
            .categories
            .get(&CategoryUpdateStatus::Updating)
            .map_or_else(Vec::new, |cats| {
                cats.iter()
                    .cloned()
                    .map(|category| CategoryUpdateJob {
                        category,
                        status: CategoryUpdateStatus::Updating,
                    })
                    .collect()
            });
        UpdateUpdates {
            is_running: self.is_running,
            category_updates: categories,
            manga_updates: self.jobs.clone(),
            total_jobs: self.total_jobs,
            finished_jobs: self.finished_jobs,
            skipped_categories_count: self.skipped_categories_count,
            skipped_mangas_count: self.skipped_mangas_count,
            initial: None,
        }
    }

    fn pending_updates(&self, add_initial: bool) -> UpdateUpdates {
        let initial = add_initial.then(|| Box::new(self.full_status()));
        UpdateUpdates {
            is_running: self.is_running,
            category_updates: self.pending_categories.clone(),
            manga_updates: self.pending_mangas.clone(),
            total_jobs: self.total_jobs,
            finished_jobs: self.finished_jobs,
            skipped_categories_count: self.skipped_categories_count,
            skipped_mangas_count: self.skipped_mangas_count,
            initial,
        }
    }
}

struct UpdaterHandle {
    db: DbPool,
    timestamps: Arc<dyn TimestampStore>,
    sync_runtime: Arc<OnceLock<Arc<SyncRuntime>>>,
    cmd_tx: mpsc::UnboundedSender<ActorCommand>,
    snapshot_rx: watch::Receiver<Arc<UpdaterSnapshot>>,
    status_tx: watch::Sender<Arc<UpdateStatus>>,
    updates_tx: broadcast::Sender<Arc<UpdateUpdates>>,
    scope: TaskScope,
}

#[derive(Clone)]
pub struct Updater {
    inner: Arc<UpdaterHandle>,
}

impl Updater {
    #[must_use]
    pub fn new(db: DbPool, registry: Arc<SourceRegistry>, config: UpdateConfig) -> Self {
        Self::with_scope(db, registry, config, &TaskScope::new())
    }

    #[must_use]
    pub fn with_scope(
        db: DbPool,
        registry: Arc<SourceRegistry>,
        config: UpdateConfig,
        scope: &TaskScope,
    ) -> Self {
        Self::with_options_and_scope(
            db,
            registry,
            config,
            Arc::new(MemoryTimestampStore::default()),
            None,
            scope,
        )
    }

    #[must_use]
    pub fn with_options(
        db: DbPool,
        registry: Arc<SourceRegistry>,
        config: UpdateConfig,
        timestamps: Arc<dyn TimestampStore>,
        on_new_chapters: Option<DownloadAfterUpdateCallback>,
    ) -> Self {
        Self::with_options_and_scope(
            db,
            registry,
            config,
            timestamps,
            on_new_chapters,
            &TaskScope::new(),
        )
    }

    #[must_use]
    pub fn with_options_and_scope(
        db: DbPool,
        registry: Arc<SourceRegistry>,
        config: UpdateConfig,
        timestamps: Arc<dyn TimestampStore>,
        on_new_chapters: Option<DownloadAfterUpdateCallback>,
        scope: &TaskScope,
    ) -> Self {
        let clamped_max = config.max_sources_in_parallel.clamp(1, MAX_PERMITS);
        let (updates_tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        let (status_tx, _) = watch::channel(Arc::new(UpdateStatus::default()));
        let (snapshot_tx, snapshot_rx) = watch::channel(Arc::new(UpdaterSnapshot::default()));
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let child_scope = scope.child();
        let sync_runtime = Arc::new(OnceLock::new());

        let actor = UpdaterActor::new(ActorInit {
            cmd_rx,
            db: db.clone(),
            registry,
            timestamps: Arc::clone(&timestamps),
            on_new_chapters,
            sync_runtime: Arc::clone(&sync_runtime),
            max_sources_in_parallel: clamped_max,
            snapshot_tx,
            status_tx: status_tx.clone(),
            updates_tx: updates_tx.clone(),
            shutdown: child_scope.token().clone(),
        });
        child_scope.spawn(actor.run());

        Self {
            inner: Arc::new(UpdaterHandle {
                db,
                timestamps,
                sync_runtime,
                cmd_tx,
                snapshot_rx,
                status_tx,
                updates_tx,
                scope: child_scope,
            }),
        }
    }

    pub fn attach_sync_runtime(&self, sync: Arc<SyncRuntime>) {
        let _ = self.inner.sync_runtime.set(sync);
    }

    pub fn shutdown(&self) {
        self.deschedule_update_task();
        self.reset();
        self.inner.scope.cancel();
    }

    #[must_use]
    pub fn last_update_timestamp(&self) -> i64 {
        self.inner.timestamps.last_update()
    }

    pub fn save_last_update_timestamp(&self) {
        self.inner.timestamps.set_last_update(now_epoch_millis());
    }

    #[must_use]
    pub fn last_automated_update_timestamp(&self) -> i64 {
        self.inner.timestamps.last_automated_update()
    }

    pub fn save_last_automated_update_timestamp(&self) {
        self.inner
            .timestamps
            .set_last_automated_update(now_epoch_millis());
    }

    pub fn delete_last_automated_update_timestamp(&self) {
        self.inner.timestamps.delete_last_automated_update();
    }

    #[must_use]
    pub fn subscribe_updates(&self) -> (UpdateUpdates, broadcast::Receiver<Arc<UpdateUpdates>>) {
        let rx = self.inner.updates_tx.subscribe();
        let initial = self.inner.snapshot_rx.borrow().pending_updates(true);
        (initial, rx)
    }

    #[must_use]
    pub fn subscribe_status(&self) -> (Arc<UpdateStatus>, watch::Receiver<Arc<UpdateStatus>>) {
        let rx = self.inner.status_tx.subscribe();
        let initial = Arc::new(self.status_deprecated());
        (initial, rx)
    }

    #[must_use]
    pub fn status(&self) -> UpdateUpdates {
        self.inner.snapshot_rx.borrow().full_status()
    }

    #[must_use]
    pub fn status_deprecated(&self) -> UpdateStatus {
        self.inner.snapshot_rx.borrow().status_deprecated()
    }

    pub fn set_max_sources_in_parallel(&self, new_max: usize) {
        let clamped = new_max.clamp(1, MAX_PERMITS);
        let _ = self
            .inner
            .cmd_tx
            .send(ActorCommand::SetMaxSourcesInParallel(clamped));
    }

    pub async fn add_categories_to_update_queue(
        &self,
        user_id: i32,
        categories: Vec<Category>,
        clear: Option<bool>,
        force_all: bool,
        automated_update: bool,
    ) -> Result<()> {
        if let Some(sync) = self.inner.sync_runtime.get() {
            sync.ensure_sync(user_id).await;
        }
        self.save_last_update_timestamp();
        let clear_flag = clear == Some(true);
        let (begin_tx, begin_rx) = oneshot::channel();
        if self
            .inner
            .cmd_tx
            .send(ActorCommand::BeginCategoryEnqueue {
                clear: clear_flag,
                reply: begin_tx,
            })
            .is_err()
        {
            return Ok(());
        }
        let Ok(expected_epoch) = begin_rx.await else {
            return Ok(());
        };

        let conn = self.inner.db.connection();
        let auto_wants = if automated_update {
            Some(load_mangas_wanting_metadata_update(&conn).await?)
        } else {
            None
        };
        let batch = prepare_category_batch(
            &conn,
            user_id,
            &categories,
            force_all,
            automated_update,
            auto_wants.as_ref(),
        )
        .await?;

        let (commit_tx, commit_rx) = oneshot::channel();
        let _ = self.inner.cmd_tx.send(ActorCommand::CommitCategoryEnqueue {
            expected_epoch,
            clear: clear_flag,
            batch,
            reply: commit_tx,
        });
        let _ = commit_rx.await;
        Ok(())
    }

    pub async fn add_mangas_to_queue(&self, mangas: Vec<Manga>, user_id: Option<i32>) {
        let (reply, done) = oneshot::channel();
        if self
            .inner
            .cmd_tx
            .send(ActorCommand::EnqueueMangas {
                mangas,
                user_id,
                reply,
            })
            .is_ok()
        {
            let _ = done.await;
        }
    }

    pub fn reset(&self) {
        let _ = self.inner.cmd_tx.send(ActorCommand::Reset);
    }

    pub fn deschedule_update_task(&self) {
        let _ = self.inner.cmd_tx.send(ActorCommand::DescheduleAutoUpdate);
    }

    #[cfg(test)]
    pub(super) async fn idle_resource_counts(&self) -> (usize, usize, usize, usize) {
        let (tx, rx) = oneshot::channel();
        let _ = self.inner.cmd_tx.send(ActorCommand::InspectResources(tx));
        rx.await
            .unwrap_or((usize::MAX, usize::MAX, usize::MAX, usize::MAX))
    }

    pub fn schedule_update_task(&self, interval_hours: f64) {
        self.deschedule_update_task();

        let last_automated = self.last_automated_update_timestamp();
        let now_ms = now_epoch_millis();
        let Some(timing) = compute_schedule_timing(interval_hours, last_automated, now_ms) else {
            return;
        };

        if timing.save_initial_timestamp {
            self.save_last_automated_update_timestamp();
        }

        let delay =
            Duration::from_millis(u64::try_from(timing.time_to_next_execution_ms).unwrap_or(0));
        let period = Duration::from_millis(u64::try_from(timing.interval_ms).unwrap_or(1));
        let now = Instant::now();

        let (first_fire, next_after_first) = if timing.trigger_immediately {
            let next_delay = if delay.is_zero() { period } else { delay };
            (now, Some(now + next_delay))
        } else {
            (now + delay, None)
        };

        let _ = self.inner.cmd_tx.send(ActorCommand::ScheduleAutoUpdate {
            first_fire,
            next_after_first,
            period,
        });
    }
}

struct ActorInit {
    cmd_rx: mpsc::UnboundedReceiver<ActorCommand>,
    db: DbPool,
    registry: Arc<SourceRegistry>,
    timestamps: Arc<dyn TimestampStore>,
    on_new_chapters: Option<DownloadAfterUpdateCallback>,
    sync_runtime: Arc<OnceLock<Arc<SyncRuntime>>>,
    max_sources_in_parallel: usize,
    snapshot_tx: watch::Sender<Arc<UpdaterSnapshot>>,
    status_tx: watch::Sender<Arc<UpdateStatus>>,
    updates_tx: broadcast::Sender<Arc<UpdateUpdates>>,
    shutdown: CancellationToken,
}

struct UpdaterActor {
    cmd_rx: mpsc::UnboundedReceiver<ActorCommand>,
    db: DbPool,
    registry: Arc<SourceRegistry>,
    timestamps: Arc<dyn TimestampStore>,
    on_new_chapters: Option<DownloadAfterUpdateCallback>,
    sync_runtime: Arc<OnceLock<Arc<SyncRuntime>>>,
    epoch: u64,
    epoch_token: CancellationToken,
    shutdown: CancellationToken,
    tracker: IndexMap<i32, UpdateJob>,
    active_jobs: usize,
    finished_jobs: usize,
    manga_updates: IndexMap<i32, UpdateJob>,
    category_updates: IndexMap<i32, CategoryUpdateJob>,
    update_status_categories: HashMap<CategoryUpdateStatus, Vec<Category>>,
    update_status_skipped_mangas: Vec<Arc<Manga>>,
    per_source_queues: IndexMap<String, VecDeque<WorkerJob>>,
    source_semaphores: HashMap<String, Arc<Semaphore>>,
    source_limiters: HashMap<String, SourceRateLimiter>,
    dispatch_cursor: usize,
    in_flight: JoinSet<JobCompletion>,
    auto_fetch_tasks: JoinSet<AutoFetchBatch>,
    max_sources_in_parallel: usize,
    debounce_deadline: Option<Instant>,
    pending_running_override: Option<bool>,
    rate_retry_deadline: Option<Instant>,
    next_auto_update: Option<AutoSchedule>,
    snapshot_tx: watch::Sender<Arc<UpdaterSnapshot>>,
    status_tx: watch::Sender<Arc<UpdateStatus>>,
    updates_tx: broadcast::Sender<Arc<UpdateUpdates>>,
}

struct AutoSchedule {
    next_fire: Instant,
    next_after_first: Option<Instant>,
    period: Duration,
}

impl UpdaterActor {
    fn new(init: ActorInit) -> Self {
        Self {
            cmd_rx: init.cmd_rx,
            db: init.db,
            registry: init.registry,
            timestamps: init.timestamps,
            on_new_chapters: init.on_new_chapters,
            sync_runtime: init.sync_runtime,
            epoch: 0,
            epoch_token: CancellationToken::new(),
            shutdown: init.shutdown,
            tracker: IndexMap::new(),
            active_jobs: 0,
            finished_jobs: 0,
            manga_updates: IndexMap::new(),
            category_updates: IndexMap::new(),
            update_status_categories: HashMap::new(),
            update_status_skipped_mangas: Vec::new(),
            per_source_queues: IndexMap::new(),
            source_semaphores: HashMap::new(),
            source_limiters: HashMap::new(),
            dispatch_cursor: 0,
            in_flight: JoinSet::new(),
            auto_fetch_tasks: JoinSet::new(),
            max_sources_in_parallel: init.max_sources_in_parallel,
            debounce_deadline: None,
            pending_running_override: None,
            rate_retry_deadline: None,
            next_auto_update: None,
            snapshot_tx: init.snapshot_tx,
            status_tx: init.status_tx,
            updates_tx: init.updates_tx,
        }
    }

    async fn run(mut self) {
        loop {
            tokio::select! {
                () = self.shutdown.cancelled() => {
                    self.epoch_token.cancel();
                    self.in_flight.abort_all();
                    self.auto_fetch_tasks.abort_all();
                    break;
                }
                maybe_cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else {
                        self.epoch_token.cancel();
                        break;
                    };
                    self.handle_command(cmd);
                }
                Some(joined) = self.in_flight.join_next(), if !self.in_flight.is_empty() => {
                    if let Ok(completion) = joined {
                        self.handle_job_completion(&completion);
                    }
                    self.dispatch_ready_jobs();
                }
                Some(joined) = self.auto_fetch_tasks.join_next(), if !self.auto_fetch_tasks.is_empty() => {
                    if let Ok(batch) = joined {
                        self.handle_auto_fetch_batch(batch);
                    }
                }
                () = sleep_until_opt(self.debounce_deadline), if self.debounce_deadline.is_some() => {
                    self.debounce_deadline = None;
                    let running_override = self.pending_running_override.take();
                    self.flush_status(running_override);
                }
                () = sleep_until_opt(self.rate_retry_deadline), if self.rate_retry_deadline.is_some() => {
                    self.rate_retry_deadline = None;
                    self.dispatch_ready_jobs();
                }
                () = sleep_until_opt(self.next_auto_update.as_ref().map(|s| s.next_fire)), if self.next_auto_update.is_some() => {
                    self.handle_auto_update_tick();
                }
            }
        }
    }

    fn is_running(&self) -> bool {
        self.active_jobs > 0
    }

    fn set_tracker_job(&mut self, job: UpdateJob) {
        let new_status = job.status;
        if let Some(prev) = self.tracker.insert(job.manga.id, job) {
            self.adjust_counters(prev.status, -1);
        }
        self.adjust_counters(new_status, 1);
    }

    fn adjust_counters(&mut self, status: JobStatus, delta: isize) {
        match status {
            JobStatus::Pending | JobStatus::Running => {
                self.active_jobs = self.active_jobs.saturating_add_signed(delta);
            }
            JobStatus::Complete | JobStatus::Failed => {
                self.finished_jobs = self.finished_jobs.saturating_add_signed(delta);
            }
            JobStatus::Skipped => {}
        }
    }

    fn handle_command(&mut self, cmd: ActorCommand) {
        match cmd {
            ActorCommand::BeginCategoryEnqueue { clear, reply } => {
                if clear {
                    self.reset_state();
                }
                let _ = reply.send(self.epoch);
            }
            ActorCommand::CommitCategoryEnqueue {
                expected_epoch,
                clear,
                batch,
                reply,
            } => {
                if expected_epoch == self.epoch {
                    self.apply_category_batch(clear, batch);
                }
                let _ = reply.send(());
            }
            ActorCommand::EnqueueMangas {
                mangas,
                user_id,
                reply,
            } => {
                self.enqueue_raw_mangas(mangas, user_id);
                let _ = reply.send(());
            }
            ActorCommand::Reset => {
                self.reset_state();
            }
            ActorCommand::SetMaxSourcesInParallel(new_max) => {
                self.max_sources_in_parallel = new_max.clamp(1, MAX_PERMITS);
                self.dispatch_ready_jobs();
            }
            ActorCommand::ScheduleAutoUpdate {
                first_fire,
                next_after_first,
                period,
            } => {
                self.next_auto_update = Some(AutoSchedule {
                    next_fire: first_fire,
                    next_after_first,
                    period,
                });
            }
            ActorCommand::DescheduleAutoUpdate => {
                self.next_auto_update = None;
            }
            #[cfg(test)]
            ActorCommand::InspectResources(reply) => {
                let _ = reply.send((
                    self.per_source_queues.len(),
                    self.source_semaphores.len(),
                    self.source_limiters.len(),
                    self.in_flight.len(),
                ));
            }
        }
    }

    fn reset_state(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
        self.epoch_token.cancel();
        self.epoch_token = CancellationToken::new();
        self.per_source_queues.clear();
        self.tracker.clear();
        self.active_jobs = 0;
        self.finished_jobs = 0;
        self.manga_updates.clear();
        self.category_updates.clear();
        self.update_status_categories.clear();
        self.update_status_skipped_mangas.clear();
        self.debounce_deadline = None;
        self.pending_running_override = None;
        self.rate_retry_deadline = None;
        self.flush_status(Some(false));
    }

    fn apply_category_batch(&mut self, clear: bool, batch: PreparedCategoryBatch) {
        self.merge_category_metadata(
            clear,
            &batch.update_status_categories,
            &batch.skipped_mangas,
        );

        if batch.worker_jobs.is_empty() {
            self.flush_status(None);
            return;
        }

        let category_jobs: Vec<CategoryUpdateJob> = batch
            .categories_to_update
            .into_iter()
            .map(|category| CategoryUpdateJob {
                category,
                status: CategoryUpdateStatus::Updating,
            })
            .collect();
        let manga_jobs: Vec<UpdateJob> = batch.worker_jobs.iter().map(|w| w.job.clone()).collect();

        for job in batch.worker_jobs {
            self.set_tracker_job(job.job.clone());
            self.per_source_queues
                .entry(job.job.manga.source_id.to_string())
                .or_default()
                .push_back(job);
        }

        self.queue_status_update(category_jobs, manga_jobs, Some(true));
        self.publish_snapshot();
        self.dispatch_ready_jobs();
    }

    fn enqueue_raw_mangas(&mut self, mangas: Vec<Manga>, user_id: Option<i32>) {
        if mangas.is_empty() {
            return;
        }
        for manga in mangas {
            let manga_arc = Arc::new(manga);
            let should_update = (!manga_arc.initialized).then_some(true);
            let job = UpdateJob::pending(manga_arc, user_id);
            self.set_tracker_job(job.clone());
            self.per_source_queues
                .entry(job.manga.source_id.to_string())
                .or_default()
                .push_back(WorkerJob {
                    job,
                    should_update_manga: should_update,
                });
        }
        self.publish_snapshot();
        self.dispatch_ready_jobs();
    }

    fn merge_category_metadata(
        &mut self,
        clear: bool,
        new_categories: &HashMap<CategoryUpdateStatus, Vec<Category>>,
        skipped_mangas: &[Arc<Manga>],
    ) {
        if clear {
            self.update_status_categories.clone_from(new_categories);
            self.update_status_skipped_mangas = skipped_mangas.to_vec();
        } else {
            self.update_status_categories =
                merge_category_status_maps(&self.update_status_categories, new_categories);
            let mut seen: HashSet<i32> = self
                .update_status_skipped_mangas
                .iter()
                .map(|manga| manga.id)
                .collect();
            for manga in skipped_mangas {
                if seen.insert(manga.id) {
                    self.update_status_skipped_mangas.push(Arc::clone(manga));
                }
            }
        }
    }

    fn handle_auto_update_tick(&mut self) {
        if let Some(schedule) = self.next_auto_update.as_mut() {
            if let Some(next_after) = schedule.next_after_first.take() {
                schedule.next_fire = next_after;
            } else {
                schedule.next_fire = Instant::now() + schedule.period;
            }
        }
        self.timestamps
            .set_last_automated_update(now_epoch_millis());
        if self.is_running() {
            return;
        }
        let db = self.db.clone();
        let sync_runtime = Arc::clone(&self.sync_runtime);
        let epoch = self.epoch;
        self.auto_fetch_tasks.spawn(async move {
            let batches = fetch_auto_update_batches(&db, &sync_runtime).await;
            AutoFetchBatch { epoch, batches }
        });
    }

    fn handle_auto_fetch_batch(&mut self, batch: AutoFetchBatch) {
        if batch.epoch != self.epoch || self.is_running() {
            return;
        }
        self.timestamps.set_last_update(now_epoch_millis());
        self.reset_state();
        for prepared in batch.batches {
            self.apply_category_batch(false, prepared);
        }
    }

    fn dispatch_ready_jobs(&mut self) {
        let now = Instant::now();
        let mut earliest_retry: Option<Instant> = None;

        while self.in_flight.len() < self.max_sources_in_parallel
            && !self.per_source_queues.is_empty()
        {
            let Some((source_id, worker_job, permit)) =
                self.take_next_dispatchable(now, &mut earliest_retry)
            else {
                break;
            };
            self.spawn_worker_job(source_id, worker_job, permit);
        }

        self.rate_retry_deadline = earliest_retry;
    }

    fn take_next_dispatchable(
        &mut self,
        now: Instant,
        earliest_retry: &mut Option<Instant>,
    ) -> Option<(String, WorkerJob, OwnedSemaphorePermit)> {
        let source_count = self.per_source_queues.len();
        for offset in 0..source_count {
            let idx = (self.dispatch_cursor + offset) % source_count;
            let Some((source_key, queue)) = self.per_source_queues.get_index(idx) else {
                continue;
            };
            if queue.is_empty() {
                continue;
            }
            let source_id = source_key.clone();
            let sem = self
                .source_semaphores
                .entry(source_id.clone())
                .or_insert_with(|| Arc::new(Semaphore::new(MAX_IN_FLIGHT_PER_SOURCE)));
            let Ok(permit) = Arc::clone(sem).try_acquire_owned() else {
                continue;
            };
            let limiter = self
                .source_limiters
                .entry(source_id.clone())
                .or_insert_with(|| SourceRateLimiter::new(now));
            if let Some(retry_at) = limiter.try_acquire(now) {
                *earliest_retry = Some(match *earliest_retry {
                    Some(existing) => existing.min(retry_at),
                    None => retry_at,
                });
                drop(permit);
                continue;
            }
            let Some(worker_job) = self
                .per_source_queues
                .get_mut(&source_id)
                .and_then(VecDeque::pop_front)
            else {
                drop(permit);
                continue;
            };
            if self
                .per_source_queues
                .get(&source_id)
                .is_some_and(VecDeque::is_empty)
            {
                self.per_source_queues.swap_remove(&source_id);
            }
            if self.per_source_queues.is_empty() {
                self.dispatch_cursor = 0;
            } else {
                self.dispatch_cursor = (idx + 1) % self.per_source_queues.len();
            }
            return Some((source_id, worker_job, permit));
        }
        None
    }

    fn spawn_worker_job(
        &mut self,
        source_id: String,
        worker_job: WorkerJob,
        permit: OwnedSemaphorePermit,
    ) {
        let running_job = worker_job.job.with_status(JobStatus::Running);
        self.set_tracker_job(running_job.clone());
        self.queue_status_update(Vec::new(), vec![running_job], None);

        let db = self.db.clone();
        let registry = Arc::clone(&self.registry);
        let on_new_chapters = self.on_new_chapters.clone();
        let epoch = self.epoch;
        let token = self.epoch_token.clone();

        let sync_runtime = Arc::clone(&self.sync_runtime);
        self.in_flight.spawn(async move {
            let _permit = permit;
            let outcome = run_single_job(
                &db,
                &registry,
                &worker_job,
                on_new_chapters.as_ref(),
                sync_runtime.get().map(Arc::as_ref),
                &token,
            )
            .await;
            JobCompletion {
                epoch,
                source_id,
                job: worker_job.job,
                outcome,
            }
        });
    }

    fn handle_job_completion(&mut self, completion: &JobCompletion) {
        self.cleanup_idle_source(&completion.source_id);

        if completion.epoch != self.epoch {
            return;
        }
        let final_status = match completion.outcome {
            JobOutcome::Complete => JobStatus::Complete,
            JobOutcome::Failed => JobStatus::Failed,
            JobOutcome::Cancelled => return,
        };

        let final_job = completion.job.with_status(final_status);
        self.set_tracker_job(final_job.clone());
        let was_last_job = !self.is_running();

        if was_last_job {
            self.manga_updates.insert(final_job.manga.id, final_job);
            self.flush_status(Some(true));
            self.schedule_debounce(Some(false));
        } else {
            self.queue_status_update(Vec::new(), vec![final_job], None);
        }
    }

    fn cleanup_idle_source(&mut self, source_id: &str) {
        let has_queued = self
            .per_source_queues
            .get(source_id)
            .is_some_and(|q| !q.is_empty());
        if has_queued {
            return;
        }
        self.per_source_queues.swap_remove(source_id);
        let idle_sem = self
            .source_semaphores
            .get(source_id)
            .is_some_and(|sem| sem.available_permits() == MAX_IN_FLIGHT_PER_SOURCE);
        if idle_sem {
            self.source_semaphores.remove(source_id);
        }
        if self.in_flight.is_empty() && self.per_source_queues.is_empty() {
            self.source_semaphores.clear();
            self.source_limiters.clear();
        }
    }

    fn queue_status_update(
        &mut self,
        category_updates: Vec<CategoryUpdateJob>,
        manga_updates: Vec<UpdateJob>,
        running_override: Option<bool>,
    ) {
        for job in manga_updates {
            self.manga_updates.insert(job.manga.id, job);
        }
        for job in category_updates {
            self.category_updates.insert(job.category.id, job);
        }
        self.schedule_debounce(running_override);
    }

    fn schedule_debounce(&mut self, running_override: Option<bool>) {
        if running_override.is_some() {
            self.pending_running_override = running_override;
        }
        if self.debounce_deadline.is_none() {
            self.debounce_deadline = Some(Instant::now() + DEBOUNCE_INTERVAL);
        }
    }

    fn flush_status(&mut self, running_override: Option<bool>) {
        let effective_running = running_override.unwrap_or_else(|| self.is_running());
        let has_status_subs = self.status_tx.receiver_count() > 0;
        let has_updates_subs = self.updates_tx.receiver_count() > 0;

        let status = has_status_subs.then(|| {
            Arc::new(UpdateStatus::from_job_iter(
                self.update_status_categories.clone(),
                self.tracker.values(),
                self.update_status_skipped_mangas.clone(),
                effective_running,
            ))
        });

        let updates = if has_updates_subs {
            let categories: Vec<CategoryUpdateJob> = self
                .category_updates
                .drain(..)
                .map(|(_, job)| job)
                .collect();
            let mangas: Vec<UpdateJob> = self.manga_updates.drain(..).map(|(_, job)| job).collect();
            Some(Arc::new(UpdateUpdates {
                is_running: effective_running,
                category_updates: categories,
                manga_updates: mangas,
                total_jobs: self.tracker.len(),
                finished_jobs: self.finished_jobs,
                skipped_categories_count: self
                    .update_status_categories
                    .get(&CategoryUpdateStatus::Skipped)
                    .map_or(0, Vec::len),
                skipped_mangas_count: self.update_status_skipped_mangas.len(),
                initial: None,
            }))
        } else {
            self.category_updates.clear();
            self.manga_updates.clear();
            None
        };

        self.publish_snapshot();

        if let Some(status) = status {
            let _ = self.status_tx.send(status);
        }
        if let Some(updates) = updates {
            let _ = self.updates_tx.send(updates);
        }
    }

    fn publish_snapshot(&self) {
        let skipped_categories_count = self
            .update_status_categories
            .get(&CategoryUpdateStatus::Skipped)
            .map_or(0, Vec::len);
        let snapshot = UpdaterSnapshot {
            is_running: self.is_running(),
            categories: self.update_status_categories.clone(),
            jobs: self.tracker.values().cloned().collect(),
            skipped_mangas: self.update_status_skipped_mangas.clone(),
            pending_categories: self.category_updates.values().cloned().collect(),
            pending_mangas: self.manga_updates.values().cloned().collect(),
            total_jobs: self.tracker.len(),
            finished_jobs: self.finished_jobs,
            skipped_categories_count,
            skipped_mangas_count: self.update_status_skipped_mangas.len(),
        };
        let _ = self.snapshot_tx.send(Arc::new(snapshot));
    }
}

async fn sleep_until_opt(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

async fn fetch_auto_update_batches(
    db: &DbPool,
    sync_runtime: &OnceLock<Arc<SyncRuntime>>,
) -> Vec<PreparedCategoryBatch> {
    let conn = db.connection();
    let Ok(user_ids) = list_user_ids(&conn).await else {
        return Vec::new();
    };
    if let Some(sync) = sync_runtime.get() {
        for &user_id in &user_ids {
            sync.ensure_sync(user_id).await;
        }
    }
    let auto_wants = load_mangas_wanting_metadata_update(&conn)
        .await
        .unwrap_or_default();
    let mut batches = Vec::new();
    for user_id in user_ids {
        let Ok(categories) = get_category_list(&conn, user_id, true).await else {
            continue;
        };
        if let Ok(batch) =
            prepare_category_batch(&conn, user_id, &categories, false, true, Some(&auto_wants))
                .await
        {
            batches.push(batch);
        }
    }
    batches
}

async fn prepare_category_batch(
    conn: &Connection,
    user_id: i32,
    categories: &[Category],
    force_all: bool,
    automated_update: bool,
    auto_wants_update: Option<&HashSet<i32>>,
) -> Result<PreparedCategoryBatch> {
    let (categories_to_update, skipped_categories, excluded_categories) =
        partition_categories(categories, force_all);
    let mut update_status_categories = HashMap::new();
    update_status_categories.insert(CategoryUpdateStatus::Updating, categories_to_update.clone());
    update_status_categories.insert(CategoryUpdateStatus::Skipped, skipped_categories);

    let mut seen_manga_ids = HashSet::new();
    let mut all_mangas = Vec::new();
    for category in &categories_to_update {
        let list = get_category_manga_list(conn, user_id, category.id).await?;
        for manga in list {
            if seen_manga_ids.insert(manga.id) {
                all_mangas.push(manga);
            }
        }
    }

    let manga_ids: Vec<i32> = all_mangas.iter().map(|manga| manga.id).collect();
    let mangas_to_categories = get_mangas_categories(conn, user_id, &manga_ids).await?;
    let rules = load_skip_rules(conn, user_id).await?;
    let (mangas_to_update, skipped_mangas) = filter_mangas(
        &all_mangas,
        &mangas_to_categories,
        &excluded_categories,
        rules,
        force_all,
    );

    let job_user_id = (!automated_update).then_some(user_id);
    let worker_jobs = mangas_to_update
        .into_iter()
        .map(|manga| {
            let manga_arc = Arc::new(manga);
            let should_update = if !manga_arc.initialized {
                true
            } else if automated_update {
                auto_wants_update.is_some_and(|set| set.contains(&manga_arc.id))
            } else {
                rules.update_mangas
            };
            WorkerJob {
                job: UpdateJob::pending(manga_arc, job_user_id),
                should_update_manga: Some(should_update),
            }
        })
        .collect();

    Ok(PreparedCategoryBatch {
        categories_to_update,
        update_status_categories,
        skipped_mangas: skipped_mangas.into_iter().map(Arc::new).collect(),
        worker_jobs,
    })
}

async fn run_single_job(
    db: &DbPool,
    registry: &SourceRegistry,
    worker_job: &WorkerJob,
    on_new_chapters: Option<&DownloadAfterUpdateCallback>,
    sync_runtime: Option<&SyncRuntime>,
    token: &CancellationToken,
) -> JobOutcome {
    if token.is_cancelled() {
        return JobOutcome::Cancelled;
    }

    let conn = db.connection();
    let update_manga = match worker_job.should_update_manga {
        Some(flag) => flag,
        None => resolve_should_update_manga(&conn, &worker_job.job).await,
    };

    let result = match worker_job.job.manga.source_id.parse::<i64>() {
        Ok(source_id) => {
            update_manga_and_chapters_with_source(
                &conn,
                registry,
                worker_job.job.manga.id,
                source_id,
                update_manga,
                true,
                on_new_chapters,
                sync_runtime,
                Some(token),
            )
            .await
        }
        Err(_) => {
            update_manga_and_chapters_with_sync(
                &conn,
                registry,
                worker_job.job.manga.id,
                update_manga,
                true,
                on_new_chapters,
                sync_runtime,
            )
            .await
        }
    };

    if token.is_cancelled() {
        return JobOutcome::Cancelled;
    }

    match result {
        Ok(()) => JobOutcome::Complete,
        Err(_) => JobOutcome::Failed,
    }
}

async fn resolve_should_update_manga(conn: &Connection, job: &UpdateJob) -> bool {
    if !job.manga.initialized {
        return true;
    }
    match job.user_id {
        Some(user_id) => read_bool_setting(conn, i64::from(user_id), "updateMangas", false)
            .await
            .unwrap_or(false),
        None => any_user_wants_manga_update(conn, job.manga.id)
            .await
            .unwrap_or(false),
    }
}

async fn list_user_ids(conn: &Connection) -> Result<Vec<i32>> {
    let mut rows = conn.query("SELECT id FROM useraccount", ()).await?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next().await? {
        let id = row.get::<i64>(0)?;
        if let Ok(id_i32) = i32::try_from(id) {
            ids.push(id_i32);
        }
    }
    Ok(ids)
}

async fn load_mangas_wanting_metadata_update(conn: &Connection) -> Result<HashSet<i32>> {
    let mut rows = conn
        .query(
            "SELECT DISTINCT mu.manga FROM mangauser mu \
             INNER JOIN usersettings us \
                 ON us.user_id = mu.user_id AND us.key = 'updateMangas' \
             WHERE mu.in_library = 1 AND us.value = 'true'",
            (),
        )
        .await?;
    let mut ids = HashSet::new();
    while let Some(row) = rows.next().await? {
        let id = row.get::<i64>(0)?;
        if let Ok(id_i32) = i32::try_from(id) {
            ids.insert(id_i32);
        }
    }
    Ok(ids)
}

pub async fn any_user_wants_manga_update(conn: &Connection, manga_id: i32) -> Result<bool> {
    let mut rows = conn
        .query(
            "SELECT COUNT(*) FROM mangauser mu \
             LEFT JOIN usersettings us ON mu.user_id = us.user_id AND us.key = 'updateMangas' \
             WHERE mu.manga = ? AND mu.in_library = 1 AND us.value = 'true'",
            (manga_id,),
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(row.get::<i64>(0)? > 0),
        None => Ok(false),
    }
}

pub async fn load_skip_rules(conn: &Connection, user_id: i32) -> Result<SkipRules> {
    let uid = i64::from(user_id);
    Ok(SkipRules {
        exclude_unread_chapters: read_bool_setting(conn, uid, "excludeUnreadChapters", true)
            .await?,
        exclude_not_started: read_bool_setting(conn, uid, "excludeNotStarted", true).await?,
        exclude_completed: read_bool_setting(conn, uid, "excludeCompleted", true).await?,
        update_mangas: read_bool_setting(conn, uid, "updateMangas", false).await?,
    })
}

async fn read_bool_setting(
    conn: &Connection,
    user_id: i64,
    key: &str,
    default_value: bool,
) -> Result<bool> {
    let Some(setting) = user_settings::get(key) else {
        return Ok(default_value);
    };
    let val = user_settings::value(conn, user_id, setting).await?;
    Ok(val.as_bool().unwrap_or(default_value))
}

pub async fn update_manga_and_chapters(
    conn: &Connection,
    registry: &SourceRegistry,
    manga_id: i32,
    update_manga: bool,
    update_chapters: bool,
    on_new_chapters: Option<&DownloadAfterUpdateCallback>,
) -> Result<()> {
    update_manga_and_chapters_with_sync(
        conn,
        registry,
        manga_id,
        update_manga,
        update_chapters,
        on_new_chapters,
        None,
    )
    .await
}

pub async fn update_manga_and_chapters_with_sync(
    conn: &Connection,
    registry: &SourceRegistry,
    manga_id: i32,
    update_manga: bool,
    update_chapters: bool,
    on_new_chapters: Option<&DownloadAfterUpdateCallback>,
    sync_runtime: Option<&SyncRuntime>,
) -> Result<()> {
    let mut rows = conn
        .query("SELECT source FROM manga WHERE id = ?", (manga_id,))
        .await?;
    let source_id = match rows.next().await? {
        Some(row) => row.get::<i64>(0)?,
        None => return Err(Error::Invalid(format!("manga {manga_id} not found"))),
    };
    drop(rows);

    update_manga_and_chapters_with_source(
        conn,
        registry,
        manga_id,
        source_id,
        update_manga,
        update_chapters,
        on_new_chapters,
        sync_runtime,
        None,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper forwarding update parameters and cancellation token"
)]
async fn update_manga_and_chapters_with_source(
    conn: &Connection,
    registry: &SourceRegistry,
    manga_id: i32,
    source_id: i64,
    update_manga: bool,
    update_chapters: bool,
    on_new_chapters: Option<&DownloadAfterUpdateCallback>,
    sync_runtime: Option<&SyncRuntime>,
    cancel: Option<&CancellationToken>,
) -> Result<()> {
    let source = registry
        .or_null(source_id)
        .ok_or_else(|| Error::Invalid(format!("Missing source {source_id}")))?;

    let fetch_fut = fetch_manga_and_chapters(
        conn,
        manga_id,
        source.as_ref(),
        update_manga,
        update_chapters,
    );
    let manga_update = match cancel {
        Some(token) => tokio::select! {
            biased;
            () = token.cancelled() => return Ok(()),
            res = fetch_fut => res?,
        },
        None => fetch_fut.await?,
    };

    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Ok(());
    }

    if update_manga {
        update_manga_details(conn, manga_id, source.as_ref(), &manga_update.manga).await?;
    }

    if update_chapters {
        let chapter_result = update_chapter_list_database(
            conn,
            manga_id,
            manga_update.chapters,
            source.as_ref(),
            |_, _| true,
        )
        .await?;
        if let Some(sync) = sync_runtime
            && (!chapter_result.removed_chapter_urls.is_empty()
                || !chapter_result.added_chapter_urls.is_empty())
        {
            sync.record_chapter_list_change(
                source_id,
                &manga_update.manga.url,
                &chapter_result.removed_chapter_urls,
                &chapter_result.added_chapter_urls,
            )
            .await;
        }
        if let Some(callback) = on_new_chapters
            && !chapter_result.inserted_chapter_ids.is_empty()
        {
            callback(
                manga_id,
                chapter_result.inserted_chapter_ids,
                chapter_result.prev_latest_chapter_number,
            );
        }
    }

    Ok(())
}
