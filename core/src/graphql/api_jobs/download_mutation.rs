use std::sync::Arc;

use async_graphql::{Context, Error, InputObject, Object, Result, SimpleObject};

use crate::chapter::delete_downloaded_chapters;
use crate::download::DownloadQueue;
use crate::download::model::ChapterDownloadReorder as CoreChapterDownloadReorder;
use crate::graphql::auth::UserPermission;
use crate::graphql::context::{db_connection, require_user_id};
use crate::graphql::directives::{RequireAuth, RequirePermissions, RequirePermissionsDirective};
use crate::graphql::in_ids::in_i32_ids;
use crate::graphql::types::chapter_type::ChapterType;
use crate::graphql::types::download_type::{ChapterDownloadReorder, DownloadStatus};

#[derive(Default)]
pub struct DownloadMutation;

#[derive(Clone, Debug, InputObject)]
pub struct DeleteDownloadedChaptersInput {
    pub client_mutation_id: Option<String>,
    pub ids: Vec<i32>,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct DeleteDownloadedChaptersPayload {
    pub client_mutation_id: Option<String>,
    pub chapters: Vec<ChapterType>,
}

#[derive(Clone, Debug, InputObject)]
pub struct DeleteDownloadedChapterInput {
    pub client_mutation_id: Option<String>,
    pub id: i32,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct DeleteDownloadedChapterPayload {
    pub client_mutation_id: Option<String>,
    pub chapters: ChapterType,
}

#[derive(Clone, Debug, InputObject)]
pub struct EnqueueChapterDownloadsInput {
    pub client_mutation_id: Option<String>,
    pub ids: Vec<i32>,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct EnqueueChapterDownloadsPayload {
    pub client_mutation_id: Option<String>,
    pub download_status: DownloadStatus,
}

#[derive(Clone, Debug, InputObject)]
pub struct EnqueueChapterDownloadInput {
    pub client_mutation_id: Option<String>,
    pub id: i32,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct EnqueueChapterDownloadPayload {
    pub client_mutation_id: Option<String>,
    pub download_status: DownloadStatus,
}

#[derive(Clone, Debug, InputObject)]
pub struct DequeueChapterDownloadsInput {
    pub client_mutation_id: Option<String>,
    pub ids: Vec<i32>,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct DequeueChapterDownloadsPayload {
    pub client_mutation_id: Option<String>,
    pub download_status: DownloadStatus,
}

#[derive(Clone, Debug, InputObject)]
pub struct DequeueChapterDownloadInput {
    pub client_mutation_id: Option<String>,
    pub id: i32,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct DequeueChapterDownloadPayload {
    pub client_mutation_id: Option<String>,
    pub download_status: DownloadStatus,
}

#[derive(Clone, Debug, Default, InputObject)]
pub struct StartDownloaderInput {
    pub client_mutation_id: Option<String>,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct StartDownloaderPayload {
    pub client_mutation_id: Option<String>,
    pub download_status: DownloadStatus,
}

#[derive(Clone, Debug, Default, InputObject)]
pub struct StopDownloaderInput {
    pub client_mutation_id: Option<String>,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct StopDownloaderPayload {
    pub client_mutation_id: Option<String>,
    pub download_status: DownloadStatus,
}

#[derive(Clone, Debug, Default, InputObject)]
pub struct ClearDownloaderInput {
    pub client_mutation_id: Option<String>,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct ClearDownloaderPayload {
    pub client_mutation_id: Option<String>,
    pub download_status: DownloadStatus,
}

#[derive(Clone, Debug, InputObject)]
pub struct ReorderChapterDownloadInput {
    pub client_mutation_id: Option<String>,
    pub chapter_id: i32,
    pub to: i32,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct ReorderChapterDownloadPayload {
    pub client_mutation_id: Option<String>,
    pub download_status: DownloadStatus,
}

#[derive(Clone, Debug, InputObject)]
pub struct ReorderChapterDownloadsInput {
    pub client_mutation_id: Option<String>,
    pub reorders: Vec<ChapterDownloadReorder>,
}

async fn fetch_chapters_by_ids(
    conn: &crate::db::Connection,
    user_id: i32,
    ids: &[i32],
) -> Result<Vec<ChapterType>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let in_clause = in_i32_ids("chapter.id", ids);
    let sql = format!(
        "SELECT {} FROM chapter LEFT JOIN chapteruser ON chapteruser.chapter = chapter.id AND chapteruser.user_id = ? WHERE {in_clause}",
        ChapterType::SELECT_COLUMNS
    );
    let mut rows = conn
        .query(&sql, [i64::from(user_id)])
        .await
        .map_err(|err| Error::new(err.to_string()))?;
    let mut out = Vec::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::new(err.to_string()))?
    {
        out.push(ChapterType::from_row(&row).map_err(Error::from)?);
    }
    Ok(out)
}

#[Object]
impl DownloadMutation {
    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn delete_downloaded_chapters(
        &self,
        ctx: &Context<'_>,
        input: DeleteDownloadedChaptersInput,
    ) -> Result<Option<DeleteDownloadedChaptersPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                delete_downloaded_chapters(&conn, user_id, &input.ids, |_, _| Ok(false))
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                let chapters = fetch_chapters_by_ids(&conn, user_id, &input.ids).await?;
                Ok(Some(DeleteDownloadedChaptersPayload {
                    client_mutation_id: input.client_mutation_id,
                    chapters,
                }))
            }
            .await,
        )
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn delete_downloaded_chapter(
        &self,
        ctx: &Context<'_>,
        input: DeleteDownloadedChapterInput,
    ) -> Result<Option<DeleteDownloadedChapterPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                delete_downloaded_chapters(&conn, user_id, &[input.id], |_, _| Ok(false))
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                let chapters = fetch_chapters_by_ids(&conn, user_id, &[input.id])
                    .await?
                    .into_iter()
                    .next()
                    .ok_or_else(|| Error::new(format!("Chapter not found: {}", input.id)))?;
                Ok(Some(DeleteDownloadedChapterPayload {
                    client_mutation_id: input.client_mutation_id,
                    chapters,
                }))
            }
            .await,
        )
    }

    #[graphql(
        guard = "RequireAuth.and(RequirePermissions::new(&[UserPermission::DownloadChapters]))",
        directive = RequireAuth::apply(),
        directive = RequirePermissionsDirective::apply(&[UserPermission::DownloadChapters])
    )]
    async fn enqueue_chapter_downloads(
        &self,
        ctx: &Context<'_>,
        input: EnqueueChapterDownloadsInput,
    ) -> Result<Option<EnqueueChapterDownloadsPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let manager = ctx.data::<Arc<DownloadQueue>>()?;
                manager
                    .enqueue_for_user(user_id, &input.ids)
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                Ok(Some(EnqueueChapterDownloadsPayload {
                    client_mutation_id: input.client_mutation_id,
                    download_status: DownloadStatus::from(&manager.status()),
                }))
            }
            .await,
        )
    }

    #[graphql(
        guard = "RequireAuth.and(RequirePermissions::new(&[UserPermission::DownloadChapters]))",
        directive = RequireAuth::apply(),
        directive = RequirePermissionsDirective::apply(&[UserPermission::DownloadChapters])
    )]
    async fn enqueue_chapter_download(
        &self,
        ctx: &Context<'_>,
        input: EnqueueChapterDownloadInput,
    ) -> Result<Option<EnqueueChapterDownloadPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let manager = ctx.data::<Arc<DownloadQueue>>()?;
                manager
                    .enqueue_for_user(user_id, &[input.id])
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                Ok(Some(EnqueueChapterDownloadPayload {
                    client_mutation_id: input.client_mutation_id,
                    download_status: DownloadStatus::from(&manager.status()),
                }))
            }
            .await,
        )
    }

    #[graphql(
        guard = "RequireAuth.and(RequirePermissions::new(&[UserPermission::DownloadChapters]))",
        directive = RequireAuth::apply(),
        directive = RequirePermissionsDirective::apply(&[UserPermission::DownloadChapters])
    )]
    async fn dequeue_chapter_downloads(
        &self,
        ctx: &Context<'_>,
        input: DequeueChapterDownloadsInput,
    ) -> Result<Option<DequeueChapterDownloadsPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let manager = ctx.data::<Arc<DownloadQueue>>()?;
                manager
                    .dequeue_for_user(user_id, &input.ids)
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                Ok(Some(DequeueChapterDownloadsPayload {
                    client_mutation_id: input.client_mutation_id,
                    download_status: DownloadStatus::from(&manager.status()),
                }))
            }
            .await,
        )
    }

    #[graphql(
        guard = "RequireAuth.and(RequirePermissions::new(&[UserPermission::DownloadChapters]))",
        directive = RequireAuth::apply(),
        directive = RequirePermissionsDirective::apply(&[UserPermission::DownloadChapters])
    )]
    async fn dequeue_chapter_download(
        &self,
        ctx: &Context<'_>,
        input: DequeueChapterDownloadInput,
    ) -> Result<Option<DequeueChapterDownloadPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let manager = ctx.data::<Arc<DownloadQueue>>()?;
                manager
                    .dequeue_for_user(user_id, &[input.id])
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                Ok(Some(DequeueChapterDownloadPayload {
                    client_mutation_id: input.client_mutation_id,
                    download_status: DownloadStatus::from(&manager.status()),
                }))
            }
            .await,
        )
    }

    #[graphql(
        guard = "RequireAuth.and(RequirePermissions::new(&[UserPermission::DownloadChapters]))",
        directive = RequireAuth::apply(),
        directive = RequirePermissionsDirective::apply(&[UserPermission::DownloadChapters])
    )]

    async fn start_downloader(
        &self,
        ctx: &Context<'_>,
        input: StartDownloaderInput,
    ) -> Result<Option<StartDownloaderPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let manager = ctx.data::<Arc<DownloadQueue>>()?;
                manager.start().await;
                Ok(Some(StartDownloaderPayload {
                    client_mutation_id: input.client_mutation_id,
                    download_status: DownloadStatus::from(&manager.status()),
                }))
            }
            .await,
        )
    }

    #[graphql(
        guard = "RequireAuth.and(RequirePermissions::new(&[UserPermission::DownloadChapters]))",
        directive = RequireAuth::apply(),
        directive = RequirePermissionsDirective::apply(&[UserPermission::DownloadChapters])
    )]
    async fn stop_downloader(
        &self,
        ctx: &Context<'_>,
        input: StopDownloaderInput,
    ) -> Result<Option<StopDownloaderPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let manager = ctx.data::<Arc<DownloadQueue>>()?;
                manager.stop().await;
                Ok(Some(StopDownloaderPayload {
                    client_mutation_id: input.client_mutation_id,
                    download_status: DownloadStatus::from(&manager.status()),
                }))
            }
            .await,
        )
    }

    #[graphql(
        guard = "RequireAuth.and(RequirePermissions::new(&[UserPermission::DownloadChapters]))",
        directive = RequireAuth::apply(),
        directive = RequirePermissionsDirective::apply(&[UserPermission::DownloadChapters])
    )]
    async fn clear_downloader(
        &self,
        ctx: &Context<'_>,
        input: ClearDownloaderInput,
    ) -> Result<Option<ClearDownloaderPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let manager = ctx.data::<Arc<DownloadQueue>>()?;
                manager
                    .clear()
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                Ok(Some(ClearDownloaderPayload {
                    client_mutation_id: input.client_mutation_id,
                    download_status: DownloadStatus::from(&manager.status()),
                }))
            }
            .await,
        )
    }

    #[graphql(
        guard = "RequireAuth.and(RequirePermissions::new(&[UserPermission::DownloadChapters]))",
        directive = RequireAuth::apply(),
        directive = RequirePermissionsDirective::apply(&[UserPermission::DownloadChapters])
    )]

    async fn reorder_chapter_download(
        &self,
        ctx: &Context<'_>,
        input: ReorderChapterDownloadInput,
    ) -> Result<Option<ReorderChapterDownloadPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let manager = ctx.data::<Arc<DownloadQueue>>()?;
                manager
                    .reorder_by_id(input.chapter_id, input.to)
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                Ok(Some(ReorderChapterDownloadPayload {
                    client_mutation_id: input.client_mutation_id,
                    download_status: DownloadStatus::from(&manager.status()),
                }))
            }
            .await,
        )
    }

    #[graphql(
        guard = "RequireAuth.and(RequirePermissions::new(&[UserPermission::DownloadChapters]))",
        directive = RequireAuth::apply(),
        directive = RequirePermissionsDirective::apply(&[UserPermission::DownloadChapters])
    )]

    async fn reorder_chapter_downloads(
        &self,
        ctx: &Context<'_>,
        input: ReorderChapterDownloadsInput,
    ) -> Result<Option<ReorderChapterDownloadPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let manager = ctx.data::<Arc<DownloadQueue>>()?;
                let reorders: Vec<CoreChapterDownloadReorder> = input
                    .reorders
                    .into_iter()
                    .map(|r| CoreChapterDownloadReorder {
                        chapter_id: r.chapter_id,
                        to: r.to,
                    })
                    .collect();
                manager
                    .reorder(&reorders)
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                Ok(Some(ReorderChapterDownloadPayload {
                    client_mutation_id: input.client_mutation_id,
                    download_status: DownloadStatus::from(&manager.status()),
                }))
            }
            .await,
        )
    }
}
