use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::chapter::download_ready::get_chapter_download_ready_by_id;
use crate::db::{Connection, DbPool, in_scope};
use crate::pages::LOCAL_SOURCE_ID;
use crate::pages::page::Context as PageContext;
use crate::source::SourceRegistry;

use super::model::{DownloadQueueItem, DownloadState};
use super::provider::download_chapter_files_cancellable;
use super::{ChapterLayout, Error, Result};

pub const MAX_RETRIES: i32 = 3;

#[derive(Clone)]
pub(crate) struct WorkerEnv {
    pub(crate) db: DbPool,
    pub(crate) sources: Arc<SourceRegistry>,
    pub(crate) layout: ChapterLayout,
    pub(crate) download_as_cbz: Arc<AtomicBool>,
    pub(crate) worker_tx: mpsc::UnboundedSender<WorkerMsg>,
}

pub(crate) enum WorkerMsg {
    NextItem {
        source_id: i64,
        reply: oneshot::Sender<Option<DownloadQueueItem>>,
    },
    StartItem {
        source_id: i64,
        chapter_id: i32,
        reply: oneshot::Sender<Result<()>>,
    },
    SetPageCount {
        chapter_id: i32,
        page_count: i32,
    },
    Step {
        source_id: i64,
        chapter_id: i32,
        progress: f32,
        immediate: bool,
        reply: oneshot::Sender<Result<()>>,
    },
    Finish {
        chapter_id: i32,
        reply: oneshot::Sender<Result<()>>,
    },
    Stopped {
        source_id: i64,
        chapter_id: i32,
    },
    Paused {
        chapter_id: i32,
    },
    Empty {
        chapter_id: i32,
        message: String,
    },
    Failed {
        chapter_id: i32,
        message: String,
    },
    Exited {
        source_id: i64,
        worker_id: u64,
        cancelled: bool,
    },
}

struct WorkerExitGuard {
    source_id: i64,
    worker_id: u64,
    cancelled: bool,
    worker_tx: mpsc::UnboundedSender<WorkerMsg>,
}

impl Drop for WorkerExitGuard {
    fn drop(&mut self) {
        let _ = self.worker_tx.send(WorkerMsg::Exited {
            source_id: self.source_id,
            worker_id: self.worker_id,
            cancelled: self.cancelled,
        });
    }
}

pub(crate) fn spawn_worker(
    source_id: i64,
    worker_id: u64,
    token: CancellationToken,
    env: WorkerEnv,
) {
    tokio::spawn(async move {
        let mut guard = WorkerExitGuard {
            source_id,
            worker_id,
            cancelled: false,
            worker_tx: env.worker_tx.clone(),
        };
        guard.cancelled = run_loop(source_id, &env, &token).await;
    });
}

async fn request_next_item(env: &WorkerEnv, source_id: i64) -> Option<DownloadQueueItem> {
    let (tx, rx) = oneshot::channel();
    env.worker_tx
        .send(WorkerMsg::NextItem {
            source_id,
            reply: tx,
        })
        .ok()?;
    rx.await.ok().flatten()
}

async fn request_start_item(env: &WorkerEnv, source_id: i64, chapter_id: i32) -> Result<()> {
    let (tx, rx) = oneshot::channel();
    env.worker_tx
        .send(WorkerMsg::StartItem {
            source_id,
            chapter_id,
            reply: tx,
        })
        .map_err(|_| Error::StopDownload)?;
    rx.await.map_err(|_| Error::StopDownload)?
}

async fn request_step(
    env: &WorkerEnv,
    source_id: i64,
    chapter_id: i32,
    progress: f32,
    immediate: bool,
    token: &CancellationToken,
) -> Result<()> {
    if token.is_cancelled() {
        return Err(Error::StopDownload);
    }
    let (tx, rx) = oneshot::channel();
    env.worker_tx
        .send(WorkerMsg::Step {
            source_id,
            chapter_id,
            progress,
            immediate,
            reply: tx,
        })
        .map_err(|_| Error::StopDownload)?;
    tokio::select! {
        biased;
        () = token.cancelled() => Err(Error::StopDownload),
        res = rx => res.map_err(|_| Error::StopDownload)?,
    }
}

async fn request_finish(env: &WorkerEnv, chapter_id: i32) {
    let (tx, rx) = oneshot::channel();
    if env
        .worker_tx
        .send(WorkerMsg::Finish {
            chapter_id,
            reply: tx,
        })
        .is_ok()
        && let Ok(Err(error)) = rx.await
    {
        eprintln!("Saving finished download {chapter_id}: {error}");
    }
}

pub(crate) async fn mark_chapter_downloaded(conn: &Connection, chapter_id: i32) -> Result<()> {
    in_scope(conn, async |conn| {
        let updated = conn
            .execute(
                "UPDATE chapteruser SET is_downloaded = 1 WHERE chapter = ? AND is_download_requested = 1",
                (chapter_id,),
            )
            .await?;
        if updated > 0 {
            conn.execute(
                "UPDATE chapter SET is_downloaded = 1 WHERE id = ?",
                (chapter_id,),
            )
            .await?;
        }
        Ok(())
    })
    .await
}

async fn execute_download_item(
    env: &WorkerEnv,
    source_id: i64,
    item: &DownloadQueueItem,
    token: &CancellationToken,
) -> Result<()> {
    let chapter_id = item.chapter_id;
    let manga_id = item.manga_id;
    let conn = env.db.connection();
    let paths = env
        .layout
        .resolve(&conn, manga_id, chapter_id)
        .await?
        .ok_or_else(|| Error::NotFound(format!("chapter {chapter_id} not found")))?;
    let download_as_cbz = env.download_as_cbz.load(Ordering::SeqCst);

    let source = env
        .sources
        .get(source_id)
        .ok_or_else(|| Error::NotFound(format!("source {source_id} not found")))?;

    let chapter = tokio::select! {
        biased;
        () = token.cancelled() => return Err(Error::StopDownload),
        res = get_chapter_download_ready_by_id(
            &conn,
            chapter_id,
            &paths,
            download_as_cbz,
            source.as_ref(),
        ) => res?,
    };

    if chapter.page_count <= 0 {
        return Err(Error::EmptyChapter);
    }

    let page_count = chapter.page_count;
    let _ = env.worker_tx.send(WorkerMsg::SetPageCount {
        chapter_id,
        page_count,
    });

    let page_ctx = PageContext {
        conn: &conn,
        sources: &env.sources,
        paths: &paths,
        download_as_cbz,
    };
    download_chapter_files_cancellable(
        &page_ctx,
        manga_id,
        chapter_id,
        page_count,
        token.clone(),
        |progress, immediate| {
            let env = env.clone();
            let token = token.clone();
            async move { request_step(&env, source_id, chapter_id, progress, immediate, &token).await }
        },
    )
    .await?;

    if token.is_cancelled() {
        return Err(Error::StopDownload);
    }
    mark_chapter_downloaded(&conn, chapter_id).await?;
    Ok(())
}

async fn run_loop(source_id: i64, env: &WorkerEnv, token: &CancellationToken) -> bool {
    while !token.is_cancelled() {
        let Some(item) = request_next_item(env, source_id).await else {
            break;
        };

        if source_id == LOCAL_SOURCE_ID {
            request_finish(env, item.chapter_id).await;
            continue;
        }

        if item.state == DownloadState::Finished {
            request_finish(env, item.chapter_id).await;
            break;
        }

        let result = match request_start_item(env, source_id, item.chapter_id).await {
            Ok(()) => execute_download_item(env, source_id, &item, token).await,
            Err(error) => Err(error),
        };

        match result {
            Ok(()) => request_finish(env, item.chapter_id).await,
            Err(Error::StopDownload) => {
                if token.is_cancelled() {
                    let _ = env.worker_tx.send(WorkerMsg::Stopped {
                        source_id,
                        chapter_id: item.chapter_id,
                    });
                    return true;
                }
            }
            Err(Error::PauseDownload) => {
                let _ = env.worker_tx.send(WorkerMsg::Paused {
                    chapter_id: item.chapter_id,
                });
            }
            Err(Error::EmptyChapter) => {
                let _ = env.worker_tx.send(WorkerMsg::Empty {
                    chapter_id: item.chapter_id,
                    message: Error::EmptyChapter.to_string(),
                });
            }
            Err(error) => {
                let _ = env.worker_tx.send(WorkerMsg::Failed {
                    chapter_id: item.chapter_id,
                    message: error.to_string(),
                });
            }
        }
    }
    token.is_cancelled()
}
