use std::sync::Arc;

use crate::db::Connection;
use async_graphql::{Context, Error, InputObject, Object, Result, SimpleObject};

use crate::graphql::context::{db_connection, require_user_id};
use crate::graphql::directives::RequireAuth;
use crate::graphql::types::{
    ChapterType, KoSyncConnectPayload, KoSyncStatusPayload, LogoutKoSyncAccountPayload,
    SyncConflictInfoType,
};
use crate::koreader::service::KoreaderSync;

use super::koreader_runtime::{DynTransportAdapter, KoreaderSyncRuntime};

#[derive(Clone, Debug, InputObject)]
pub struct ConnectKoSyncAccountInput {
    pub client_mutation_id: Option<String>,
    pub server_address: String,
    pub username: String,
    pub password: String,
}

#[derive(Clone, Debug, Default, InputObject)]
pub struct LogoutKoSyncAccountInput {
    pub client_mutation_id: Option<String>,
}

#[derive(Clone, Debug, InputObject)]
pub struct PushKoSyncProgressInput {
    pub client_mutation_id: Option<String>,
    pub chapter_id: i32,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct PushKoSyncProgressPayload {
    pub client_mutation_id: Option<String>,
    pub success: bool,
    pub chapter: Option<ChapterType>,
}

#[derive(Clone, Debug, InputObject)]
pub struct PullKoSyncProgressInput {
    pub client_mutation_id: Option<String>,
    pub chapter_id: i32,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct PullKoSyncProgressPayload {
    pub client_mutation_id: Option<String>,
    pub chapter: Option<ChapterType>,
    pub sync_conflict: Option<SyncConflictInfoType>,
}

async fn load_chapter_with_user_data(
    conn: &Connection,
    user_id: i32,
    chapter_id: i32,
) -> Result<Option<ChapterType>> {
    let sql = format!(
        "SELECT {} FROM chapter LEFT JOIN chapteruser ON chapteruser.chapter = chapter.id AND chapteruser.user_id = ? WHERE chapter.id = ? LIMIT 1",
        ChapterType::SELECT_COLUMNS
    );
    let mut rows = conn
        .query(&sql, [i64::from(user_id), i64::from(chapter_id)])
        .await
        .map_err(|err| Error::new(err.to_string()))?;
    if let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::new(err.to_string()))?
    {
        let chapter = ChapterType::from_row(&row).map_err(Error::from)?;
        Ok(Some(chapter))
    } else {
        Ok(None)
    }
}

#[derive(Default)]
pub struct KoreaderSyncMutationRoot;

#[Object]
impl KoreaderSyncMutationRoot {
    #[graphql(
        name = "connectKoSyncAccount",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn connect_ko_sync_account(
        &self,
        ctx: &Context<'_>,
        input: ConnectKoSyncAccountInput,
    ) -> Result<KoSyncConnectPayload> {
        let user_id = require_user_id(ctx)?;
        let runtime = ctx.data::<Arc<KoreaderSyncRuntime>>()?;
        let conn = db_connection(ctx).await?;
        let transport = DynTransportAdapter(Arc::clone(&runtime.transport));
        let service = KoreaderSync::new(
            &conn,
            &runtime.config,
            &transport,
            &runtime.downloads_root,
            &runtime.os_name,
        );
        let result = service
            .connect(
                i64::from(user_id),
                &input.server_address,
                &input.username,
                &input.password,
            )
            .await
            .map_err(|err| Error::new(err.to_string()))?;
        Ok(KoSyncConnectPayload {
            client_mutation_id: input.client_mutation_id,
            status: KoSyncStatusPayload {
                is_logged_in: result.status.is_logged_in,
                server_address: result.status.server_address,
                username: result.status.username,
            },
            message: result.message,
        })
    }

    #[graphql(
        name = "logoutKoSyncAccount",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn logout_ko_sync_account(
        &self,
        ctx: &Context<'_>,
        input: LogoutKoSyncAccountInput,
    ) -> Result<LogoutKoSyncAccountPayload> {
        let user_id = require_user_id(ctx)?;
        let runtime = ctx.data::<Arc<KoreaderSyncRuntime>>()?;
        let conn = db_connection(ctx).await?;
        let transport = DynTransportAdapter(Arc::clone(&runtime.transport));
        let service = KoreaderSync::new(
            &conn,
            &runtime.config,
            &transport,
            &runtime.downloads_root,
            &runtime.os_name,
        );
        service
            .logout(i64::from(user_id))
            .await
            .map_err(|err| Error::new(err.to_string()))?;
        Ok(LogoutKoSyncAccountPayload {
            client_mutation_id: input.client_mutation_id,
            status: KoSyncStatusPayload {
                is_logged_in: false,
                server_address: None,
                username: None,
            },
        })
    }

    #[graphql(
        name = "pushKoSyncProgress",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn push_ko_sync_progress(
        &self,
        ctx: &Context<'_>,
        input: PushKoSyncProgressInput,
    ) -> Result<Option<PushKoSyncProgressPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let runtime = ctx.data::<Arc<KoreaderSyncRuntime>>()?;
                let conn = db_connection(ctx).await?;
                let transport = DynTransportAdapter(Arc::clone(&runtime.transport));
                let service = KoreaderSync::new(
                    &conn,
                    &runtime.config,
                    &transport,
                    &runtime.downloads_root,
                    &runtime.os_name,
                );
                service
                    .push_progress(i64::from(user_id), input.chapter_id)
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                let chapter = load_chapter_with_user_data(&conn, user_id, input.chapter_id).await?;
                Ok(Some(PushKoSyncProgressPayload {
                    client_mutation_id: input.client_mutation_id,
                    success: true,
                    chapter,
                }))
            }
            .await,
        )
    }

    #[graphql(
        name = "pullKoSyncProgress",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn pull_ko_sync_progress(
        &self,
        ctx: &Context<'_>,
        input: PullKoSyncProgressInput,
    ) -> Result<Option<PullKoSyncProgressPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            let runtime = ctx.data::<Arc<KoreaderSyncRuntime>>()?;
            let conn = db_connection(ctx).await?;
            let transport = DynTransportAdapter(Arc::clone(&runtime.transport));
            let service = KoreaderSync::new(
                &conn,
                &runtime.config,
                &transport,
                &runtime.downloads_root,
                &runtime.os_name,
            );
            let sync_result = service
                .check_and_pull_progress(i64::from(user_id), input.chapter_id)
                .await
                .map_err(|err| Error::new(err.to_string()))?;
            let mut sync_conflict = None;
            if let Some(result) = sync_result {
                if result.is_conflict {
                    sync_conflict = Some(SyncConflictInfoType {
                        device_name: result.device,
                        remote_page: result.page_read,
                    });
                }
                if result.should_update {
                    let initial_version = i64::from(result.page_read > 0);
                    conn.execute(
                        "INSERT INTO chapteruser (user_id, chapter, last_page_read, last_read_at, version, last_modified_at) VALUES (?1, ?2, ?3, ?4, ?5, unixepoch()) ON CONFLICT(chapter, user_id) DO UPDATE SET last_page_read = excluded.last_page_read, last_read_at = excluded.last_read_at, version = CASE WHEN NOT chapteruser.is_syncing AND chapteruser.last_page_read IS NOT excluded.last_page_read THEN chapteruser.version + 1 ELSE chapteruser.version END, last_modified_at = CASE WHEN NOT chapteruser.is_syncing AND chapteruser.last_page_read IS NOT excluded.last_page_read THEN unixepoch() ELSE chapteruser.last_modified_at END",
                        [
                            i64::from(user_id),
                            i64::from(input.chapter_id),
                            i64::from(result.page_read),
                            result.timestamp,
                            initial_version,
                        ],
                    )
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                }
            }
            let chapter = load_chapter_with_user_data(&conn, user_id, input.chapter_id).await?;
            Ok(Some(PullKoSyncProgressPayload {
                client_mutation_id: input.client_mutation_id,
                chapter,
                sync_conflict,
            }))
        }.await)
    }
}
