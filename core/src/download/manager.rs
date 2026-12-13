use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::time::Sleep;
use tokio_util::sync::CancellationToken;
use turso::Value;

use crate::chapter::Chapter;
use crate::db::{Connection, DbPool, in_scope};
use crate::lifecycle::TaskScope;
use crate::source::SourceRegistry;

use super::downloader::{MAX_RETRIES, WorkerEnv, WorkerMsg, spawn_worker};
use super::model::{
    ChapterDownloadReorder, DownloadChapter, DownloadQueueItem, DownloadState, DownloadStatus,
    DownloadUpdate, DownloadUpdateType, DownloadUpdates, MangaSummary, OldDownloadStatus, Status,
};
use super::persistence::{load_download_queue, save_download_queue};
use super::{DownloadConfig, Error, Result};

const BROADCAST_CAPACITY: usize = 64;
const START_DELAY: Duration = Duration::from_secs(1);
const SQL_CHUNK_SIZE: usize = 500;
const UPSERT_CHUNK_SIZE: usize = 250;

type SaveReply = oneshot::Sender<Result<()>>;
type PersistReq = (Vec<i32>, SaveReply);

struct ActiveWorker {
    id: u64,
    token: CancellationToken,
    stopping: bool,
}

enum WaiterAction {
    Stop(oneshot::Sender<()>),
    Clear(SaveReply),
    ReduceMax(oneshot::Sender<()>),
}

struct PendingWaiter {
    worker_ids: HashSet<u64>,
    action: WaiterAction,
}

enum DownloadCmd {
    Enqueue {
        rows: Vec<(i32, i32, i32, i64)>,
        reply: SaveReply,
    },
    Dequeue {
        chapter_ids: Vec<i32>,
        reply: oneshot::Sender<Result<Vec<i32>>>,
    },
    Reorder {
        reorders: Vec<ChapterDownloadReorder>,
        reply: oneshot::Sender<Result<()>>,
    },
    ReorderByIndex {
        chapter_index: i32,
        manga_id: i32,
        to: i32,
        reply: oneshot::Sender<Result<()>>,
    },
    Start {
        reply: oneshot::Sender<()>,
    },
    Stop {
        reply: oneshot::Sender<()>,
    },
    Clear {
        reply: SaveReply,
    },
    SetMaxSources {
        max: usize,
        reply: oneshot::Sender<()>,
    },
}

struct DownloadActor {
    queue: Vec<DownloadQueueItem>,
    active_workers: HashMap<i64, ActiveWorker>,
    next_worker_id: u64,
    pending_waiters: Vec<PendingWaiter>,
    delayed_start: Option<Pin<Box<Sleep>>>,
    restart_after_drain: bool,
    max_sources_in_parallel: usize,
    status_tx: watch::Sender<Arc<DownloadStatus>>,
    updates_tx: broadcast::Sender<Arc<DownloadUpdates>>,
    persist_tx: mpsc::UnboundedSender<PersistReq>,
    worker_env: WorkerEnv,
    cmd_rx: mpsc::UnboundedReceiver<DownloadCmd>,
    worker_rx: mpsc::UnboundedReceiver<WorkerMsg>,
    shutdown: CancellationToken,
}

impl DownloadActor {
    async fn run(mut self) {
        loop {
            tokio::select! {
                () = self.shutdown.cancelled() => {
                    self.delayed_start = None;
                    self.cancel_all_workers();
                    break;
                }
                maybe_cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else {
                        self.cancel_all_workers();
                        break;
                    };
                    self.handle_cmd(cmd);
                }
                Some(msg) = self.worker_rx.recv() => {
                    self.handle_worker_msg(msg);
                }
                () = wait_delayed_start(&mut self.delayed_start) => {
                    self.delayed_start = None;
                    self.refresh_downloaders();
                }
            }
        }
    }

    fn current_status(&self) -> Status {
        if self.active_workers.values().any(|worker| !worker.stopping) {
            Status::Started
        } else {
            Status::Stopped
        }
    }

    fn publish_status(&self) {
        let snapshot = Arc::new(DownloadStatus {
            status: self.current_status(),
            queue: self.queue.clone(),
        });
        let _ = self.status_tx.send_replace(snapshot);
    }

    fn emit_updates(&self, updates: Vec<DownloadUpdate>) {
        if self.updates_tx.receiver_count() > 0 {
            let payload = Arc::new(DownloadUpdates {
                status: self.current_status(),
                updates,
                initial: None,
            });
            let _ = self.updates_tx.send(payload);
        }
    }

    fn persist_queue(&self, done: SaveReply) {
        let ids: Vec<i32> = self.queue.iter().map(|item| item.chapter_id).collect();
        let _ = self.persist_tx.send((ids, done));
    }

    fn cancel_all_workers(&mut self) -> HashSet<u64> {
        let mut ids = HashSet::new();
        for worker in self.active_workers.values_mut() {
            worker.stopping = true;
            worker.token.cancel();
            ids.insert(worker.id);
        }
        ids
    }

    fn reset_downloading_for_source(&mut self, source_id: Option<i64>) {
        for item in &mut self.queue {
            if item.state == DownloadState::Downloading
                && source_id.is_none_or(|target| item.source_id == target)
            {
                item.state = DownloadState::Queued;
            }
        }
    }

    fn refresh_downloaders(&mut self) {
        let active_count = self.active_workers.len();
        if active_count >= self.max_sources_in_parallel {
            return;
        }
        let slots = self.max_sources_in_parallel.saturating_sub(active_count);
        let mut seen: HashSet<i64> = self.active_workers.keys().copied().collect();
        let mut to_start = Vec::new();
        for item in &self.queue {
            if item.state != DownloadState::Error && seen.insert(item.source_id) {
                to_start.push(item.source_id);
                if to_start.len() >= slots {
                    break;
                }
            }
        }
        for source_id in to_start {
            self.next_worker_id = self.next_worker_id.wrapping_add(1);
            let worker_id = self.next_worker_id;
            let token = CancellationToken::new();
            self.active_workers.insert(
                source_id,
                ActiveWorker {
                    id: worker_id,
                    token: token.clone(),
                    stopping: false,
                },
            );
            spawn_worker(source_id, worker_id, token, self.worker_env.clone());
        }
        self.publish_status();
        self.emit_updates(Vec::new());
    }

    fn handle_cmd(&mut self, cmd: DownloadCmd) {
        match cmd {
            DownloadCmd::Enqueue { rows, reply } => self.handle_enqueue(rows, reply),
            DownloadCmd::Dequeue { chapter_ids, reply } => self.handle_dequeue(&chapter_ids, reply),
            DownloadCmd::Reorder { reorders, reply } => self.handle_reorder(&reorders, reply),
            DownloadCmd::ReorderByIndex {
                chapter_index,
                manga_id,
                to,
                reply,
            } => {
                let chapter_id = self
                    .queue
                    .iter()
                    .find(|item| item.manga_id == manga_id && item.chapter_index == chapter_index)
                    .map(|item| item.chapter_id);
                if let Some(id) = chapter_id {
                    self.handle_reorder(&[ChapterDownloadReorder { chapter_id: id, to }], reply);
                } else {
                    let _ = reply.send(Ok(()));
                }
            }
            DownloadCmd::Start { reply } => {
                if self.active_workers.values().any(|worker| worker.stopping) {
                    self.restart_after_drain = true;
                }
                self.refresh_downloaders();
                let _ = reply.send(());
            }
            DownloadCmd::Stop { reply } => self.handle_stop(reply),
            DownloadCmd::Clear { reply } => self.handle_clear(reply),
            DownloadCmd::SetMaxSources { max, reply } => self.handle_set_max_sources(max, reply),
        }
    }

    fn handle_enqueue(&mut self, rows: Vec<(i32, i32, i32, i64)>, reply: SaveReply) {
        let initial_size = self.queue.len();
        let mut index_by_id: HashMap<i32, usize> = self
            .queue
            .iter()
            .enumerate()
            .map(|(idx, item)| (item.chapter_id, idx))
            .collect();
        let mut added = Vec::new();
        for (chapter_id, chapter_index, manga_id, source_id) in rows {
            if let Some(&pos) = index_by_id.get(&chapter_id) {
                if let Some(existing) = self.queue.get_mut(pos)
                    && existing.state == DownloadState::Error
                {
                    existing.state = DownloadState::Queued;
                    existing.progress = 0.0;
                    existing.error_message = None;
                    added.push(existing.clone());
                }
            } else {
                let page_count = i32::try_from(self.queue.len()).unwrap_or(i32::MAX);
                let item = DownloadQueueItem::new(
                    chapter_id,
                    chapter_index,
                    manga_id,
                    source_id,
                    page_count,
                );
                index_by_id.insert(chapter_id, self.queue.len());
                self.queue.push(item.clone());
                added.push(item);
            }
        }
        if added.is_empty() {
            self.persist_queue(reply);
            return;
        }
        if self.delayed_start.is_none() {
            self.delayed_start = Some(Box::pin(tokio::time::sleep(START_DELAY)));
        }
        self.publish_status();
        if self.updates_tx.receiver_count() > 0 {
            let updates = added
                .into_iter()
                .enumerate()
                .map(|(offset, item)| DownloadUpdate {
                    update_type: DownloadUpdateType::Queued,
                    download_queue_item: item,
                    position: i32::try_from(initial_size + offset).unwrap_or(i32::MAX),
                })
                .collect();
            self.emit_updates(updates);
        }
        self.persist_queue(reply);
    }

    fn handle_dequeue(&mut self, chapter_ids: &[i32], reply: oneshot::Sender<Result<Vec<i32>>>) {
        let id_set: HashSet<i32> = chapter_ids.iter().copied().collect();
        let mut removed = Vec::new();
        self.queue.retain(|item| {
            if id_set.contains(&item.chapter_id) {
                removed.push(item.clone());
                false
            } else {
                true
            }
        });
        let removed_ids: Vec<i32> = removed.iter().map(|item| item.chapter_id).collect();
        self.publish_status();
        if self.updates_tx.receiver_count() > 0 {
            let updates = removed
                .into_iter()
                .map(|item| DownloadUpdate {
                    update_type: DownloadUpdateType::Dequeued,
                    download_queue_item: item,
                    position: -1,
                })
                .collect();
            self.emit_updates(updates);
        }
        let (persist_tx, persist_rx) = oneshot::channel();
        self.persist_queue(persist_tx);
        tokio::spawn(async move {
            let saved = persist_rx.await.unwrap_or(Err(Error::StopDownload));
            let _ = reply.send(saved.map(|()| removed_ids));
        });
    }

    fn handle_reorder(
        &mut self,
        reorders: &[ChapterDownloadReorder],
        reply: oneshot::Sender<Result<()>>,
    ) {
        let mut moves = Vec::with_capacity(reorders.len());
        for &reorder in reorders {
            let Ok(target) = usize::try_from(reorder.to) else {
                let _ = reply.send(Err(Error::Invalid(
                    "'to' must be over or equal to 0".to_owned(),
                )));
                return;
            };
            if !self
                .queue
                .iter()
                .any(|item| item.chapter_id == reorder.chapter_id)
            {
                continue;
            }
            if target >= self.queue.len() {
                let _ = reply.send(Err(Error::Invalid(format!(
                    "'to' index {} out of bounds for queue length {}",
                    reorder.to,
                    self.queue.len()
                ))));
                return;
            }
            moves.push((reorder, target));
        }
        let mut updates = Vec::with_capacity(moves.len());
        for (reorder, target) in moves {
            let Some(pos) = self
                .queue
                .iter()
                .position(|item| item.chapter_id == reorder.chapter_id)
            else {
                continue;
            };
            let item = self.queue.remove(pos);
            self.queue.insert(target, item.clone());
            updates.push(DownloadUpdate {
                update_type: DownloadUpdateType::Position,
                download_queue_item: item,
                position: reorder.to,
            });
        }
        self.publish_status();
        self.emit_updates(updates);
        self.persist_queue(reply);
    }

    fn handle_stop(&mut self, reply: oneshot::Sender<()>) {
        self.delayed_start = None;
        self.restart_after_drain = false;
        let worker_ids = self.cancel_all_workers();
        if worker_ids.is_empty() {
            self.reset_downloading_for_source(None);
            self.publish_status();
            self.emit_updates(Vec::new());
            let _ = reply.send(());
        } else {
            self.pending_waiters.push(PendingWaiter {
                worker_ids,
                action: WaiterAction::Stop(reply),
            });
        }
    }

    fn handle_clear(&mut self, reply: SaveReply) {
        self.delayed_start = None;
        self.restart_after_drain = false;
        let worker_ids = self.cancel_all_workers();
        if worker_ids.is_empty() {
            self.finish_clear(reply);
        } else {
            self.pending_waiters.push(PendingWaiter {
                worker_ids,
                action: WaiterAction::Clear(reply),
            });
        }
    }

    fn finish_clear(&mut self, reply: SaveReply) {
        let removed: Vec<DownloadUpdate> = if self.updates_tx.receiver_count() > 0 {
            self.queue
                .drain(..)
                .map(|item| DownloadUpdate {
                    update_type: DownloadUpdateType::Dequeued,
                    download_queue_item: item,
                    position: -1,
                })
                .collect()
        } else {
            self.queue.clear();
            Vec::new()
        };
        self.publish_status();
        self.emit_updates(removed);
        self.persist_queue(reply);
    }

    fn handle_set_max_sources(&mut self, max: usize, reply: oneshot::Sender<()>) {
        self.max_sources_in_parallel = max;
        let running: Vec<i64> = self
            .active_workers
            .iter()
            .filter(|(_, worker)| !worker.stopping)
            .map(|(&source_id, _)| source_id)
            .collect();
        if running.len() > max {
            let excess = running.len() - max;
            let mut worker_ids = HashSet::new();
            for source_id in running.into_iter().take(excess) {
                if let Some(worker) = self.active_workers.get_mut(&source_id) {
                    worker.stopping = true;
                    worker.token.cancel();
                    worker_ids.insert(worker.id);
                }
            }
            if worker_ids.is_empty() {
                self.publish_status();
                let _ = reply.send(());
            } else {
                self.pending_waiters.push(PendingWaiter {
                    worker_ids,
                    action: WaiterAction::ReduceMax(reply),
                });
            }
        } else {
            self.refresh_downloaders();
            let _ = reply.send(());
        }
    }

    fn handle_worker_msg(&mut self, msg: WorkerMsg) {
        match msg {
            WorkerMsg::NextItem { source_id, reply } => {
                let next = self
                    .queue
                    .iter()
                    .find(|item| {
                        item.source_id == source_id
                            && (item.state == DownloadState::Queued
                                || item.state == DownloadState::Finished
                                || (item.state == DownloadState::Error && item.tries < MAX_RETRIES))
                    })
                    .cloned();
                let _ = reply.send(next);
            }
            WorkerMsg::StartItem {
                source_id,
                chapter_id,
                reply,
            } => self.handle_worker_start_item(source_id, chapter_id, reply),
            WorkerMsg::SetPageCount {
                chapter_id,
                page_count,
            } => {
                if let Some(item) = self
                    .queue
                    .iter_mut()
                    .find(|entry| entry.chapter_id == chapter_id)
                {
                    item.page_count = page_count;
                }
            }
            WorkerMsg::Step {
                source_id,
                chapter_id,
                progress,
                immediate,
                reply,
            } => self.handle_worker_step(source_id, chapter_id, progress, immediate, reply),
            WorkerMsg::Finish { chapter_id, reply } => {
                self.handle_worker_finish(chapter_id, reply);
            }
            WorkerMsg::Stopped {
                source_id,
                chapter_id,
            } => {
                self.reset_downloading_for_source(Some(source_id));
                self.publish_status();
                self.emit_single_item(DownloadUpdateType::Stopped, chapter_id);
            }
            WorkerMsg::Paused { chapter_id } => {
                if let Some(item) = self
                    .queue
                    .iter_mut()
                    .find(|entry| entry.chapter_id == chapter_id)
                {
                    item.state = DownloadState::Queued;
                }
                self.publish_status();
                self.emit_single_item(DownloadUpdateType::Paused, chapter_id);
            }
            WorkerMsg::Empty {
                chapter_id,
                message,
            } => {
                if let Some(item) = self
                    .queue
                    .iter_mut()
                    .find(|entry| entry.chapter_id == chapter_id)
                {
                    item.tries = MAX_RETRIES;
                    item.error_message = Some(message);
                    item.state = DownloadState::Error;
                }
                self.publish_status();
                self.emit_single_item(DownloadUpdateType::Error, chapter_id);
            }
            WorkerMsg::Failed {
                chapter_id,
                message,
            } => self.handle_worker_failed(chapter_id, message),
            WorkerMsg::Exited {
                source_id,
                worker_id,
                cancelled,
            } => self.handle_worker_exited(source_id, worker_id, cancelled),
        }
    }

    fn handle_worker_start_item(
        &mut self,
        source_id: i64,
        chapter_id: i32,
        reply: oneshot::Sender<Result<()>>,
    ) {
        if let Some(item) = self
            .queue
            .iter_mut()
            .find(|entry| entry.chapter_id == chapter_id)
        {
            item.state = DownloadState::Downloading;
            item.error_message = None;
        }
        self.publish_status();
        self.emit_single_item(DownloadUpdateType::Progress, chapter_id);
        let _ = reply.send(self.check_item_position(source_id, chapter_id));
    }

    fn handle_worker_step(
        &mut self,
        source_id: i64,
        chapter_id: i32,
        progress: f32,
        immediate: bool,
        reply: oneshot::Sender<Result<()>>,
    ) {
        if let Some(item) = self
            .queue
            .iter_mut()
            .find(|entry| entry.chapter_id == chapter_id)
        {
            item.progress = progress;
        }
        if immediate && self.status_tx.receiver_count() > 0 {
            self.publish_status();
        }
        self.emit_single_item(DownloadUpdateType::Progress, chapter_id);
        let _ = reply.send(self.check_item_position(source_id, chapter_id));
    }

    fn handle_worker_finish(&mut self, chapter_id: i32, reply: SaveReply) {
        if let Some(item) = self
            .queue
            .iter_mut()
            .find(|entry| entry.chapter_id == chapter_id)
        {
            item.state = DownloadState::Finished;
        }
        self.emit_single_item(DownloadUpdateType::Finished, chapter_id);
        self.queue.retain(|item| item.chapter_id != chapter_id);
        self.publish_status();
        self.persist_queue(reply);
    }

    fn handle_worker_failed(&mut self, chapter_id: i32, message: String) {
        let mut failed_permanently = false;
        if let Some(item) = self
            .queue
            .iter_mut()
            .find(|entry| entry.chapter_id == chapter_id)
        {
            item.tries += 1;
            item.error_message = Some(message);
            if item.tries >= MAX_RETRIES {
                item.state = DownloadState::Error;
                failed_permanently = true;
            } else {
                item.state = DownloadState::Queued;
            }
        }
        self.publish_status();
        if failed_permanently {
            self.emit_single_item(DownloadUpdateType::Error, chapter_id);
        }
    }

    fn handle_worker_exited(&mut self, source_id: i64, worker_id: u64, cancelled: bool) {
        let was_stopping = self
            .active_workers
            .get(&source_id)
            .is_some_and(|worker| worker.id == worker_id && worker.stopping);
        if self
            .active_workers
            .get(&source_id)
            .is_some_and(|worker| worker.id == worker_id)
        {
            self.active_workers.remove(&source_id);
        }
        if cancelled || was_stopping {
            self.reset_downloading_for_source(Some(source_id));
        }

        let mut ready = Vec::new();
        let mut remaining = Vec::new();
        for mut waiter in self.pending_waiters.drain(..) {
            waiter.worker_ids.remove(&worker_id);
            if waiter.worker_ids.is_empty() {
                ready.push(waiter.action);
            } else {
                remaining.push(waiter);
            }
        }
        self.pending_waiters = remaining;

        for action in ready {
            match action {
                WaiterAction::Stop(reply) => {
                    self.reset_downloading_for_source(None);
                    self.publish_status();
                    self.emit_updates(Vec::new());
                    let _ = reply.send(());
                }
                WaiterAction::Clear(reply) => self.finish_clear(reply),
                WaiterAction::ReduceMax(reply) => {
                    self.publish_status();
                    let _ = reply.send(());
                }
            }
        }

        if (!cancelled && !was_stopping) || self.restart_after_drain {
            self.restart_after_drain = false;
            self.refresh_downloaders();
        } else {
            self.publish_status();
        }
    }

    fn check_item_position(&self, source_id: i64, chapter_id: i32) -> Result<()> {
        let first_non_error = self
            .queue
            .iter()
            .find(|item| item.source_id == source_id && item.state != DownloadState::Error)
            .map(|item| item.chapter_id);
        if first_non_error != Some(chapter_id) {
            if self.queue.iter().any(|item| item.chapter_id == chapter_id) {
                return Err(Error::PauseDownload);
            }
            return Err(Error::StopDownload);
        }
        Ok(())
    }

    fn emit_single_item(&self, update_type: DownloadUpdateType, chapter_id: i32) {
        if self.updates_tx.receiver_count() == 0 {
            return;
        }
        let maybe_update = self
            .queue
            .iter()
            .position(|item| item.chapter_id == chapter_id)
            .and_then(|pos| {
                self.queue.get(pos).map(|item| DownloadUpdate {
                    update_type,
                    download_queue_item: item.clone(),
                    position: i32::try_from(pos).unwrap_or(i32::MAX),
                })
            });
        if let Some(update) = maybe_update {
            self.emit_updates(vec![update]);
        }
    }
}

async fn wait_delayed_start(slot: &mut Option<Pin<Box<Sleep>>>) {
    if let Some(sleep) = slot {
        sleep.as_mut().await;
    } else {
        std::future::pending::<()>().await;
    }
}

fn spawn_persister(queue_file: PathBuf, scope: &TaskScope) -> mpsc::UnboundedSender<PersistReq> {
    let (tx, mut rx) = mpsc::unbounded_channel::<PersistReq>();
    scope.spawn(async move {
        while let Some((ids, done)) = rx.recv().await {
            let path = queue_file.clone();
            let result = tokio::task::spawn_blocking(move || save_download_queue(&path, &ids))
                .await
                .unwrap_or_else(|error| Err(Error::Io(error.to_string())));
            let _ = done.send(result);
        }
    });
    tx
}

#[derive(Clone)]
pub struct DownloadQueue {
    cmd_tx: mpsc::UnboundedSender<DownloadCmd>,
    status_tx: watch::Sender<Arc<DownloadStatus>>,
    updates_tx: broadcast::Sender<Arc<DownloadUpdates>>,
    download_as_cbz: Arc<AtomicBool>,
    downloads_root: PathBuf,
    queue_file: PathBuf,
    db: DbPool,
}

impl DownloadQueue {
    #[must_use]
    pub fn new(db: DbPool, sources: Arc<SourceRegistry>, config: DownloadConfig) -> Self {
        Self::with_scope(db, sources, config, &TaskScope::new())
    }

    #[must_use]
    pub fn with_scope(
        db: DbPool,
        sources: Arc<SourceRegistry>,
        config: DownloadConfig,
        scope: &TaskScope,
    ) -> Self {
        let initial_status = Arc::new(DownloadStatus {
            status: Status::Stopped,
            queue: Vec::new(),
        });
        let (status_tx, _) = watch::channel(initial_status);
        let (updates_tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (worker_tx, worker_rx) = mpsc::unbounded_channel();
        let download_as_cbz = Arc::new(AtomicBool::new(config.download_as_cbz));
        let persist_tx = spawn_persister(config.queue_file.clone(), scope);

        let actor = DownloadActor {
            queue: Vec::new(),
            active_workers: HashMap::new(),
            next_worker_id: 0,
            pending_waiters: Vec::new(),
            delayed_start: None,
            restart_after_drain: false,
            max_sources_in_parallel: config.max_sources_in_parallel,
            status_tx: status_tx.clone(),
            updates_tx: updates_tx.clone(),
            persist_tx,
            worker_env: WorkerEnv {
                db: db.clone(),
                sources,
                layout: config.layout,
                download_as_cbz: Arc::clone(&download_as_cbz),
                worker_tx,
            },
            cmd_rx,
            worker_rx,
            shutdown: scope.token().clone(),
        };
        scope.spawn(actor.run());

        Self {
            cmd_tx,
            status_tx,
            updates_tx,
            download_as_cbz,
            downloads_root: config.downloads_root,
            queue_file: config.queue_file,
            db,
        }
    }

    #[must_use]
    pub fn subscribe_status(&self) -> watch::Receiver<Arc<DownloadStatus>> {
        self.status_tx.subscribe()
    }

    #[must_use]
    pub fn subscribe_updates(&self) -> broadcast::Receiver<Arc<DownloadUpdates>> {
        self.updates_tx.subscribe()
    }

    #[must_use]
    pub fn status(&self) -> DownloadStatus {
        (**self.status_tx.borrow()).clone()
    }

    #[must_use]
    pub fn get_download_updates(&self, add_initial: bool) -> DownloadUpdates {
        let snapshot = self.status_tx.borrow();
        DownloadUpdates {
            status: snapshot.status,
            updates: Vec::new(),
            initial: add_initial.then(|| snapshot.queue.clone()),
        }
    }

    #[must_use]
    pub fn downloads_root(&self) -> &PathBuf {
        &self.downloads_root
    }

    #[must_use]
    pub fn download_as_cbz(&self) -> bool {
        self.download_as_cbz.load(Ordering::SeqCst)
    }

    pub fn set_download_as_cbz(&self, download_as_cbz: bool) {
        self.download_as_cbz
            .store(download_as_cbz, Ordering::SeqCst);
    }

    pub(crate) fn request_max_sources(&self, max: usize) -> oneshot::Receiver<()> {
        let (reply, rx) = oneshot::channel();
        let _ = self.cmd_tx.send(DownloadCmd::SetMaxSources { max, reply });
        rx
    }

    pub async fn set_max_sources_in_parallel(&self, max: usize) {
        let _ = self.request_max_sources(max).await;
    }

    pub async fn get_old_status(&self, status: &DownloadStatus) -> Result<OldDownloadStatus> {
        let manga_ids: Vec<i32> =
            unique_preserving_order(&status.queue.iter().map(|i| i.manga_id).collect::<Vec<_>>());
        let chapter_ids: Vec<i32> = unique_preserving_order(
            &status
                .queue
                .iter()
                .map(|i| i.chapter_id)
                .collect::<Vec<_>>(),
        );
        let conn = self.db.connection();
        let mangas = fetch_manga_summaries_batch(&conn, &manga_ids).await?;
        let chapters = fetch_chapters_basic_batch(&conn, &chapter_ids).await?;

        let queue = status
            .queue
            .iter()
            .filter_map(|item| {
                let chapter = chapters.get(&item.chapter_id)?.clone();
                let manga = mangas.get(&item.manga_id)?.clone();
                Some(DownloadChapter {
                    chapter_index: item.chapter_index,
                    manga_id: item.manga_id,
                    chapter: Box::new(chapter),
                    manga: Box::new(manga),
                    state: item.state,
                    progress: item.progress,
                    tries: item.tries,
                    error_message: item.error_message.clone(),
                })
            })
            .collect();

        Ok(OldDownloadStatus {
            status: status.status,
            queue,
        })
    }

    pub async fn restore_and_resume_downloads(&self) -> Result<()> {
        let path = self.queue_file.clone();
        let ids = tokio::task::spawn_blocking(move || load_download_queue(&path))
            .await
            .map_err(|error| Error::Io(error.to_string()))?;
        self.enqueue_rows(&ids, true).await
    }

    pub async fn enqueue_for_user(&self, user_id: i32, chapter_ids: &[i32]) -> Result<Vec<i32>> {
        if chapter_ids.is_empty() {
            return Ok(Vec::new());
        }
        let unique_ids = unique_preserving_order(chapter_ids);
        let conn = self.db.connection();
        let is_downloaded_by_id = fetch_chapter_downloaded_flags(&conn, &unique_ids).await?;

        let existing_ids: Vec<i32> = unique_ids
            .into_iter()
            .filter(|id| is_downloaded_by_id.contains_key(id))
            .collect();
        if existing_ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut to_enqueue = Vec::new();
        let mut already_downloaded = Vec::new();
        for &chapter_id in &existing_ids {
            if is_downloaded_by_id.get(&chapter_id) == Some(&false) {
                to_enqueue.push(chapter_id);
            } else {
                already_downloaded.push(chapter_id);
            }
        }

        in_scope(&conn, async |conn| {
            upsert_download_requests_batch(conn, user_id, &existing_ids).await?;
            if !already_downloaded.is_empty() {
                mark_user_chapters_downloaded_batch(conn, user_id, &already_downloaded).await?;
            }
            Ok::<_, Error>(())
        })
        .await?;

        self.enqueue(&to_enqueue).await?;
        Ok(to_enqueue)
    }

    pub async fn enqueue(&self, chapter_ids: &[i32]) -> Result<()> {
        self.enqueue_rows(chapter_ids, false).await
    }

    async fn enqueue_rows(&self, chapter_ids: &[i32], restoring: bool) -> Result<()> {
        if chapter_ids.is_empty() {
            return Ok(());
        }
        let unique_ids = unique_preserving_order(chapter_ids);
        let conn = self.db.connection();
        let mut rows_data = fetch_enqueue_rows_batch(&conn, &unique_ids).await?;
        if restoring {
            let order: HashMap<_, _> = unique_ids
                .into_iter()
                .enumerate()
                .map(|(index, id)| (id, index))
                .collect();
            rows_data.sort_by_key(|row| order.get(&row.0).copied());
        } else {
            rows_data.sort_by_key(|&(_, index, manga_id, _)| (manga_id, index));
        }
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(DownloadCmd::Enqueue {
                rows: rows_data,
                reply: tx,
            })
            .map_err(|_| Error::StopDownload)?;
        rx.await.map_err(|_| Error::StopDownload)?
    }

    pub async fn dequeue_for_user(&self, user_id: i32, chapter_ids: &[i32]) -> Result<Vec<i32>> {
        if chapter_ids.is_empty() {
            return Ok(Vec::new());
        }
        let unique_ids = unique_preserving_order(chapter_ids);
        let conn = self.db.connection();
        in_scope(&conn, async |conn| {
            clear_download_requests_batch(conn, user_id, &unique_ids).await
        })
        .await?;

        let still_requested = fetch_still_requested_batch(&conn, &unique_ids).await?;
        let without_request: Vec<i32> = unique_ids
            .into_iter()
            .filter(|id| !still_requested.contains(id))
            .collect();
        if without_request.is_empty() {
            return Ok(Vec::new());
        }
        self.dequeue(&without_request).await
    }

    pub async fn dequeue(&self, chapter_ids: &[i32]) -> Result<Vec<i32>> {
        if chapter_ids.is_empty() {
            return Ok(Vec::new());
        }
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(DownloadCmd::Dequeue {
                chapter_ids: chapter_ids.to_vec(),
                reply: tx,
            })
            .map_err(|_| Error::StopDownload)?;
        rx.await.map_err(|_| Error::StopDownload)?
    }

    pub async fn reorder_by_index(&self, chapter_index: i32, manga_id: i32, to: i32) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(DownloadCmd::ReorderByIndex {
                chapter_index,
                manga_id,
                to,
                reply: tx,
            })
            .map_err(|_| Error::StopDownload)?;
        rx.await.map_err(|_| Error::StopDownload)?
    }

    pub async fn reorder_by_id(&self, chapter_id: i32, to: i32) -> Result<()> {
        self.reorder(&[ChapterDownloadReorder { chapter_id, to }])
            .await
    }

    pub async fn reorder(&self, reorders: &[ChapterDownloadReorder]) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(DownloadCmd::Reorder {
                reorders: reorders.to_vec(),
                reply: tx,
            })
            .map_err(|_| Error::StopDownload)?;
        rx.await.map_err(|_| Error::StopDownload)?
    }

    pub async fn start(&self) {
        let (tx, rx) = oneshot::channel();
        if self.cmd_tx.send(DownloadCmd::Start { reply: tx }).is_ok() {
            let _ = rx.await;
        }
    }

    pub async fn stop(&self) {
        let (tx, rx) = oneshot::channel();
        if self.cmd_tx.send(DownloadCmd::Stop { reply: tx }).is_ok() {
            let _ = rx.await;
        }
    }

    pub async fn clear(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(DownloadCmd::Clear { reply: tx })
            .map_err(|_| Error::StopDownload)?;
        rx.await.map_err(|_| Error::StopDownload)?
    }
}

fn unique_preserving_order(ids: &[i32]) -> Vec<i32> {
    let mut seen = HashSet::with_capacity(ids.len());
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        if seen.insert(id) {
            out.push(id);
        }
    }
    out
}

fn placeholders(count: usize) -> String {
    let mut out = String::with_capacity(count.saturating_mul(3));
    for idx in 0..count {
        if idx > 0 {
            out.push_str(", ");
        }
        out.push('?');
    }
    out
}

async fn fetch_chapter_downloaded_flags(
    conn: &Connection,
    chapter_ids: &[i32],
) -> Result<HashMap<i32, bool>> {
    let mut flags = HashMap::with_capacity(chapter_ids.len());
    for chunk in chapter_ids.chunks(SQL_CHUNK_SIZE) {
        let sql = format!(
            "SELECT id, is_downloaded FROM chapter WHERE id IN ({})",
            placeholders(chunk.len())
        );
        let params: Vec<Value> = chunk
            .iter()
            .map(|&id| Value::Integer(i64::from(id)))
            .collect();
        let mut rows = conn.query(&sql, turso::params_from_iter(params)).await?;
        while let Some(row) = rows.next().await? {
            let id = i32::try_from(row.get::<i64>(0)?)
                .map_err(|_| Error::Invalid("chapter id overflow".to_owned()))?;
            flags.insert(id, row.get::<i64>(1)? != 0);
        }
    }
    Ok(flags)
}

async fn upsert_download_requests_batch(
    conn: &Connection,
    user_id: i32,
    chapter_ids: &[i32],
) -> Result<()> {
    for chunk in chapter_ids.chunks(UPSERT_CHUNK_SIZE) {
        let mut values = String::with_capacity(chunk.len() * 12);
        let mut params = Vec::with_capacity(chunk.len() * 2);
        for (idx, &chapter_id) in chunk.iter().enumerate() {
            if idx > 0 {
                values.push_str(", ");
            }
            values.push_str("(?, ?, 1)");
            params.push(Value::Integer(i64::from(chapter_id)));
            params.push(Value::Integer(i64::from(user_id)));
        }
        let sql = format!(
            "INSERT INTO chapteruser (chapter, user_id, is_download_requested) VALUES {values} \
             ON CONFLICT(chapter, user_id) DO UPDATE SET is_download_requested = 1"
        );
        conn.execute(&sql, turso::params_from_iter(params)).await?;
    }
    Ok(())
}

async fn mark_user_chapters_downloaded_batch(
    conn: &Connection,
    user_id: i32,
    chapter_ids: &[i32],
) -> Result<()> {
    for chunk in chapter_ids.chunks(SQL_CHUNK_SIZE) {
        let sql = format!(
            "UPDATE chapteruser SET is_downloaded = 1 WHERE user_id = ? AND chapter IN ({})",
            placeholders(chunk.len())
        );
        let mut params = Vec::with_capacity(chunk.len() + 1);
        params.push(Value::Integer(i64::from(user_id)));
        params.extend(chunk.iter().map(|&id| Value::Integer(i64::from(id))));
        conn.execute(&sql, turso::params_from_iter(params)).await?;
    }
    Ok(())
}

async fn clear_download_requests_batch(
    conn: &Connection,
    user_id: i32,
    chapter_ids: &[i32],
) -> Result<()> {
    for chunk in chapter_ids.chunks(SQL_CHUNK_SIZE) {
        let sql = format!(
            "UPDATE chapteruser SET is_download_requested = 0 WHERE user_id = ? AND chapter IN ({})",
            placeholders(chunk.len())
        );
        let mut params = Vec::with_capacity(chunk.len() + 1);
        params.push(Value::Integer(i64::from(user_id)));
        params.extend(chunk.iter().map(|&id| Value::Integer(i64::from(id))));
        conn.execute(&sql, turso::params_from_iter(params)).await?;
    }
    Ok(())
}

async fn fetch_still_requested_batch(
    conn: &Connection,
    chapter_ids: &[i32],
) -> Result<HashSet<i32>> {
    let mut requested = HashSet::new();
    for chunk in chapter_ids.chunks(SQL_CHUNK_SIZE) {
        let sql = format!(
            "SELECT DISTINCT chapter FROM chapteruser WHERE is_download_requested = 1 AND chapter IN ({})",
            placeholders(chunk.len())
        );
        let params: Vec<Value> = chunk
            .iter()
            .map(|&id| Value::Integer(i64::from(id)))
            .collect();
        let mut rows = conn.query(&sql, turso::params_from_iter(params)).await?;
        while let Some(row) = rows.next().await? {
            let id = i32::try_from(row.get::<i64>(0)?)
                .map_err(|_| Error::Invalid("chapter id overflow".to_owned()))?;
            requested.insert(id);
        }
    }
    Ok(requested)
}

async fn fetch_enqueue_rows_batch(
    conn: &Connection,
    chapter_ids: &[i32],
) -> Result<Vec<(i32, i32, i32, i64)>> {
    let mut rows_data = Vec::with_capacity(chapter_ids.len());
    for chunk in chapter_ids.chunks(SQL_CHUNK_SIZE) {
        let sql = format!(
            "SELECT c.id, c.source_order, c.manga, m.source \
             FROM chapter c INNER JOIN manga m ON c.manga = m.id \
             WHERE c.id IN ({})",
            placeholders(chunk.len())
        );
        let params: Vec<Value> = chunk
            .iter()
            .map(|&id| Value::Integer(i64::from(id)))
            .collect();
        let mut rows = conn.query(&sql, turso::params_from_iter(params)).await?;
        while let Some(row) = rows.next().await? {
            let id = i32::try_from(row.get::<i64>(0)?)
                .map_err(|_| Error::Invalid("chapter id overflow".to_owned()))?;
            let index = i32::try_from(row.get::<i64>(1)?)
                .map_err(|_| Error::Invalid("chapter index overflow".to_owned()))?;
            let manga_id = i32::try_from(row.get::<i64>(2)?)
                .map_err(|_| Error::Invalid("manga id overflow".to_owned()))?;
            let source_id = row.get::<i64>(3)?;
            rows_data.push((id, index, manga_id, source_id));
        }
    }
    Ok(rows_data)
}

async fn fetch_manga_summaries_batch(
    conn: &Connection,
    manga_ids: &[i32],
) -> Result<HashMap<i32, MangaSummary>> {
    let mut mangas = HashMap::with_capacity(manga_ids.len());
    for chunk in manga_ids.chunks(SQL_CHUNK_SIZE) {
        let sql = format!(
            "SELECT id, source, url, title, thumbnail_url, initialized, artist, author, description, status \
             FROM manga WHERE id IN ({})",
            placeholders(chunk.len())
        );
        let params: Vec<Value> = chunk
            .iter()
            .map(|&id| Value::Integer(i64::from(id)))
            .collect();
        let mut rows = conn.query(&sql, turso::params_from_iter(params)).await?;
        while let Some(row) = rows.next().await? {
            let id = i32::try_from(row.get::<i64>(0)?)
                .map_err(|_| Error::Invalid("manga id overflow".to_owned()))?;
            mangas.insert(
                id,
                MangaSummary {
                    id,
                    source_id: row.get::<i64>(1)?.to_string(),
                    url: row.get::<String>(2)?,
                    title: row.get::<String>(3)?,
                    thumbnail_url: row.get::<Option<String>>(4)?,
                    initialized: row.get::<i64>(5)? != 0,
                    artist: row.get::<Option<String>>(6)?,
                    author: row.get::<Option<String>>(7)?,
                    description: row.get::<Option<String>>(8)?,
                    status: i32::try_from(row.get::<i64>(9)?)
                        .map_err(|_| Error::Invalid("manga status overflow".to_owned()))?,
                },
            );
        }
    }
    Ok(mangas)
}

async fn fetch_chapters_basic_batch(
    conn: &Connection,
    chapter_ids: &[i32],
) -> Result<HashMap<i32, Chapter>> {
    let mut chapters = HashMap::with_capacity(chapter_ids.len());
    for chunk in chapter_ids.chunks(SQL_CHUNK_SIZE) {
        let sql = format!(
            "SELECT id, url, name, date_upload, chapter_number, scanlator, manga, source_order, \
             fetched_at, real_url, is_downloaded, page_count FROM chapter WHERE id IN ({})",
            placeholders(chunk.len())
        );
        let params: Vec<Value> = chunk
            .iter()
            .map(|&id| Value::Integer(i64::from(id)))
            .collect();
        let mut rows = conn.query(&sql, turso::params_from_iter(params)).await?;
        while let Some(row) = rows.next().await? {
            let id = i32::try_from(row.get::<i64>(0)?)
                .map_err(|_| Error::Invalid("chapter id overflow".to_owned()))?;
            #[expect(
                clippy::cast_possible_truncation,
                reason = "chapter_number is stored as REAL/f64 in SQLite and represents Kotlin Float"
            )]
            let chapter_number = row.get::<f64>(4)? as f32;
            chapters.insert(
                id,
                Chapter {
                    id,
                    url: row.get::<String>(1)?.into_boxed_str(),
                    name: row.get::<String>(2)?.into_boxed_str(),
                    upload_date: row.get::<i64>(3)?,
                    chapter_number,
                    scanlator: row.get::<Option<String>>(5)?.map(Arc::from),
                    manga_id: i32::try_from(row.get::<i64>(6)?)
                        .map_err(|_| Error::Invalid("manga id overflow".to_owned()))?,
                    read: false,
                    bookmarked: false,
                    last_page_read: 0,
                    last_read_at: 0,
                    index: i32::try_from(row.get::<i64>(7)?)
                        .map_err(|_| Error::Invalid("chapter index overflow".to_owned()))?,
                    fetched_at: row.get::<i64>(8)?,
                    real_url: row.get::<Option<String>>(9)?.map(String::into_boxed_str),
                    downloaded: row.get::<i64>(10)? != 0,
                    page_count: i32::try_from(row.get::<i64>(11)?)
                        .map_err(|_| Error::Invalid("page count overflow".to_owned()))?,
                    last_modified_at: 0,
                    version: 0,
                    memo: None,
                },
            );
        }
    }
    Ok(chapters)
}
