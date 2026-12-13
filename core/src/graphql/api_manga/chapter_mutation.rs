use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::db::Connection;
use async_graphql::{Context, Error, InputObject, Object, Result, SimpleObject};
use chrono::Utc;
use turso::Value as SqlValue;

use crate::chapter::{
    get_chapter_download_ready_by_id, modify_chapter_meta, modify_chapters_metas,
};
use crate::config::ServerConfig;
use crate::download::ChapterLayout;
use crate::graphql::api_track::koreader_runtime::{DynTransportAdapter, KoreaderSyncRuntime};
use crate::graphql::context::{db_connection, gql_context, require_user_id};
use crate::graphql::directives::RequireAuth;
use crate::graphql::in_ids::in_i32_ids;
use crate::graphql::types::chapter_type::{ChapterType, SyncConflictInfoType};
use crate::graphql::types::meta_type::{ChapterMetaType, MetaInput};
use crate::koreader::service::KoreaderSync;
use crate::source::SourceRegistry;

#[derive(Default)]
pub struct ChapterMutation;

#[derive(Clone, Debug, Default, PartialEq, Eq, InputObject)]
#[graphql(name = "UpdateChapterPatchInput")]
pub struct UpdateChapterPatch {
    pub is_bookmarked: Option<bool>,
    pub is_read: Option<bool>,
    pub last_page_read: Option<i32>,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct UpdateChapterPayload {
    pub client_mutation_id: Option<String>,
    pub chapter: ChapterType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct UpdateChapterInput {
    pub client_mutation_id: Option<String>,
    pub id: i32,
    pub patch: UpdateChapterPatch,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct UpdateChaptersPayload {
    pub client_mutation_id: Option<String>,
    pub chapters: Vec<ChapterType>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct UpdateChaptersInput {
    pub client_mutation_id: Option<String>,
    pub ids: Vec<i32>,
    pub patch: UpdateChapterPatch,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct FetchChaptersInput {
    pub client_mutation_id: Option<String>,
    pub manga_id: i32,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct FetchChaptersPayload {
    pub client_mutation_id: Option<String>,
    pub chapters: Vec<ChapterType>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct ChapterMetaTypeInput {
    pub key: String,
    pub value: String,
    pub chapter_id: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct SetChapterMetaInput {
    pub client_mutation_id: Option<String>,
    pub meta: ChapterMetaTypeInput,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct SetChapterMetaPayload {
    pub client_mutation_id: Option<String>,
    pub meta: ChapterMetaType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct DeleteChapterMetaInput {
    pub client_mutation_id: Option<String>,
    pub chapter_id: i32,
    pub key: String,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct DeleteChapterMetaPayload {
    pub client_mutation_id: Option<String>,
    pub meta: Option<ChapterMetaType>,
    pub chapter: ChapterType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
#[graphql(name = "SetChapterMetasItemInput")]
pub struct SetChapterMetasItem {
    pub chapter_ids: Vec<i32>,
    pub metas: Vec<MetaInput>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct SetChapterMetasInput {
    pub client_mutation_id: Option<String>,
    pub items: Vec<SetChapterMetasItem>,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct SetChapterMetasPayload {
    pub client_mutation_id: Option<String>,
    pub metas: Vec<ChapterMetaType>,
    pub chapters: Vec<ChapterType>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
#[graphql(name = "DeleteChapterMetasItemInput")]
pub struct DeleteChapterMetasItem {
    pub chapter_ids: Vec<i32>,
    pub keys: Option<Vec<String>>,
    pub prefixes: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct DeleteChapterMetasInput {
    pub client_mutation_id: Option<String>,
    pub items: Vec<DeleteChapterMetasItem>,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct DeleteChapterMetasPayload {
    pub client_mutation_id: Option<String>,
    pub metas: Vec<ChapterMetaType>,
    pub chapters: Vec<ChapterType>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct FetchChapterPagesInput {
    pub client_mutation_id: Option<String>,
    pub chapter_id: i32,
    pub format: Option<String>,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct FetchChapterPagesPayload {
    pub client_mutation_id: Option<String>,
    pub pages: Vec<String>,
    pub chapter: ChapterType,
    pub sync_conflict: Option<SyncConflictInfoType>,
}

async fn load_chapter_by_id(conn: &Connection, user_id: i32, id: i32) -> Result<ChapterType> {
    let sql = format!(
        "SELECT {} FROM chapter LEFT JOIN chapteruser ON chapter.id = chapteruser.chapter AND chapteruser.user_id = ? WHERE chapter.id = ? LIMIT 1",
        ChapterType::SELECT_COLUMNS
    );
    let mut rows = conn
        .query(&sql, (i64::from(user_id), i64::from(id)))
        .await
        .map_err(|err| Error::new(err.to_string()))?;
    match rows
        .next()
        .await
        .map_err(|err| Error::new(err.to_string()))?
    {
        Some(row) => ChapterType::from_row(&row).map_err(Error::from),
        None => Err(Error::new(format!("Chapter not found: {id}"))),
    }
}

async fn load_chapters_by_ids(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
) -> Result<Vec<ChapterType>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let in_clause = in_i32_ids("chapter.id", ids);
    let sql = format!(
        "SELECT {} FROM chapter LEFT JOIN chapteruser ON chapter.id = chapteruser.chapter AND chapteruser.user_id = ? WHERE {in_clause}",
        ChapterType::SELECT_COLUMNS
    );
    let mut rows = conn
        .query(&sql, [i64::from(user_id)])
        .await
        .map_err(|err| Error::new(err.to_string()))?;
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::new(err.to_string()))?
    {
        let chapter = ChapterType::from_row(&row).map_err(Error::from)?;
        if seen.insert(chapter.id) {
            out.push(chapter);
        }
    }
    Ok(out)
}

async fn load_chapter_page_counts(conn: &Connection, ids: &[i32]) -> Result<HashMap<i32, i32>> {
    let in_clause = in_i32_ids("id", ids);
    let sql = format!("SELECT id, page_count FROM chapter WHERE {in_clause}");
    let mut rows = conn
        .query(&sql, ())
        .await
        .map_err(|err| Error::new(err.to_string()))?;
    let mut page_counts = HashMap::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::new(err.to_string()))?
    {
        let id = i32::try_from(
            row.get::<i64>(0)
                .map_err(|err| Error::new(err.to_string()))?,
        )
        .map_err(|err| Error::new(err.to_string()))?;
        let pc = i32::try_from(
            row.get::<i64>(1)
                .map_err(|err| Error::new(err.to_string()))?,
        )
        .map_err(|err| Error::new(err.to_string()))?;
        page_counts.insert(id, pc);
    }
    Ok(page_counts)
}

fn build_chapter_patch_sql(patch: &UpdateChapterPatch) -> (String, usize) {
    let mut cols = vec!["user_id", "chapter"];
    let mut updates = Vec::new();
    let mut tracked = Vec::new();
    if patch.is_read.is_some() {
        cols.push("read");
        updates.push("read = excluded.read".to_owned());
        tracked.push("chapteruser.read IS NOT excluded.read");
    }
    if patch.is_bookmarked.is_some() {
        cols.push("bookmark");
        updates.push("bookmark = excluded.bookmark".to_owned());
        tracked.push("chapteruser.bookmark IS NOT excluded.bookmark");
    }
    if patch.last_page_read.is_some() {
        cols.push("last_page_read");
        cols.push("last_read_at");
        updates.push("last_page_read = excluded.last_page_read".to_owned());
        updates.push("last_read_at = excluded.last_read_at".to_owned());
        tracked.push("chapteruser.last_page_read IS NOT excluded.last_page_read");
    }
    if !tracked.is_empty() {
        let change_guard = tracked.join(" OR ");
        updates.push(format!(
            "version = CASE WHEN NOT chapteruser.is_syncing AND ({change_guard}) THEN chapteruser.version + 1 ELSE chapteruser.version END"
        ));
        updates.push(format!(
            "last_modified_at = CASE WHEN NOT chapteruser.is_syncing AND ({change_guard}) THEN unixepoch() ELSE chapteruser.last_modified_at END"
        ));
    }
    let placeholders = vec!["?"; cols.len()].join(", ");
    let sql = format!(
        "INSERT INTO chapteruser ({}, version, last_modified_at) VALUES ({placeholders}, ?, unixepoch()) ON CONFLICT (user_id, chapter) DO UPDATE SET {}",
        cols.join(", "),
        updates.join(", ")
    );
    (sql, cols.len())
}

async fn apply_chapter_patch(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
    patch: &UpdateChapterPatch,
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    if patch.is_read.is_none() && patch.is_bookmarked.is_none() && patch.last_page_read.is_none() {
        return Ok(());
    }
    let page_counts = if patch.last_page_read.is_some() {
        load_chapter_page_counts(conn, ids).await?
    } else {
        HashMap::new()
    };
    let (sql, col_count) = build_chapter_patch_sql(patch);
    let now = Utc::now().timestamp();
    crate::db::in_scope(conn, async |conn| -> turso::Result<()> {
        for &chapter_id in ids {
            let mut params = Vec::with_capacity(col_count + 1);
            params.push(SqlValue::Integer(i64::from(user_id)));
            params.push(SqlValue::Integer(i64::from(chapter_id)));
            if let Some(is_read) = patch.is_read {
                params.push(SqlValue::Integer(i64::from(is_read)));
            }
            if let Some(is_bookmarked) = patch.is_bookmarked {
                params.push(SqlValue::Integer(i64::from(is_bookmarked)));
            }
            let mut clamped_page = 0_i32;
            if let Some(last_page) = patch.last_page_read {
                let max_page = page_counts.get(&chapter_id).copied().unwrap_or(0);
                clamped_page = last_page.min(max_page).max(0);
                params.push(SqlValue::Integer(i64::from(clamped_page)));
                params.push(SqlValue::Integer(now));
            }
            let initial_version = i64::from(
                patch.is_read == Some(true)
                    || patch.is_bookmarked == Some(true)
                    || clamped_page > 0,
            );
            params.push(SqlValue::Integer(initial_version));
            conn.execute(&sql, params).await?;
        }
        Ok(())
    })
    .await
    .map_err(|err| Error::new(err.to_string()))?;
    Ok(())
}

fn build_delete_meta_condition(
    item: &DeleteChapterMetasItem,
    user_id: i32,
) -> Option<(String, Vec<SqlValue>)> {
    if item.chapter_ids.is_empty() {
        return None;
    }
    let mut key_parts = Vec::new();
    let mut params = vec![SqlValue::Integer(i64::from(user_id))];
    if let Some(keys) = &item.keys
        && !keys.is_empty()
    {
        let placeholders = vec!["?"; keys.len()].join(", ");
        key_parts.push(format!("meta_key IN ({placeholders})"));
        for key in keys {
            params.push(SqlValue::Text(key.clone()));
        }
    }
    if let Some(prefixes) = &item.prefixes {
        for prefix in prefixes.iter().filter(|p| !p.is_empty()) {
            key_parts.push("meta_key LIKE ?".to_owned());
            params.push(SqlValue::Text(format!("{prefix}%")));
        }
    }
    if key_parts.is_empty() {
        return None;
    }
    let in_chapter = in_i32_ids("chapter_ref", &item.chapter_ids);
    let key_cond = key_parts.join(" OR ");
    Some((
        format!("user_id = ? AND ({in_chapter}) AND ({key_cond})"),
        params,
    ))
}

fn encode_query_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'*' => {
                out.push(char::from(byte));
            }
            b' ' => out.push('+'),
            other => {
                use std::fmt::Write;
                let _ = write!(out, "%{other:02X}");
            }
        }
    }
    out
}

fn schedule_progress_pushes(
    ctx: &Context<'_>,
    user_id: i32,
    ids: &[i32],
    patch: &UpdateChapterPatch,
) -> Result<()> {
    if ids.is_empty() || (patch.last_page_read.is_none() && patch.is_read != Some(true)) {
        return Ok(());
    }
    let runtime = ctx.data::<Arc<KoreaderSyncRuntime>>()?;
    let db = Arc::clone(&gql_context(ctx)?.db);
    for &chapter_id in ids {
        runtime.schedule_push_progress(Arc::clone(&db), user_id, chapter_id);
    }
    Ok(())
}

fn download_as_cbz(ctx: &Context<'_>) -> Result<bool> {
    let config = ctx.data::<Arc<ServerConfig>>()?;
    Ok(config
        .get_json("downloadAsCbz")
        .and_then(|value| value.as_bool())
        .unwrap_or(false))
}

async fn pull_koreader_progress(
    ctx: &Context<'_>,
    conn: &Connection,
    user_id: i32,
    chapter_id: i32,
) -> Result<Option<SyncConflictInfoType>> {
    let runtime = ctx.data::<Arc<KoreaderSyncRuntime>>()?;
    let transport = DynTransportAdapter(Arc::clone(&runtime.transport));
    let service = KoreaderSync::new(
        conn,
        &runtime.config,
        &transport,
        &runtime.downloads_root,
        &runtime.os_name,
    );
    let Some(result) = service
        .check_and_pull_progress(i64::from(user_id), chapter_id)
        .await
        .map_err(|err| Error::new(err.to_string()))?
    else {
        return Ok(None);
    };
    if result.should_update {
        let initial_version = i64::from(result.page_read > 0);
        conn.execute(
            "INSERT INTO chapteruser (user_id, chapter, last_page_read, last_read_at, version, last_modified_at) VALUES (?1, ?2, ?3, ?4, ?5, unixepoch()) ON CONFLICT (user_id, chapter) DO UPDATE SET last_page_read = excluded.last_page_read, last_read_at = excluded.last_read_at, version = CASE WHEN NOT chapteruser.is_syncing AND chapteruser.last_page_read IS NOT excluded.last_page_read THEN chapteruser.version + 1 ELSE chapteruser.version END, last_modified_at = CASE WHEN NOT chapteruser.is_syncing AND chapteruser.last_page_read IS NOT excluded.last_page_read THEN unixepoch() ELSE chapteruser.last_modified_at END",
            (
                i64::from(user_id),
                i64::from(chapter_id),
                i64::from(result.page_read),
                result.timestamp,
                initial_version,
            ),
        )
        .await
        .map_err(|err| Error::new(err.to_string()))?;
    }
    if !result.is_conflict {
        return Ok(None);
    }
    Ok(Some(SyncConflictInfoType {
        device_name: result.device,
        remote_page: result.page_read,
    }))
}

#[Object]
impl ChapterMutation {
    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn update_chapter(
        &self,
        ctx: &Context<'_>,
        input: UpdateChapterInput,
    ) -> Result<Option<UpdateChapterPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                apply_chapter_patch(&conn, user_id, &[input.id], &input.patch).await?;
                schedule_progress_pushes(ctx, user_id, &[input.id], &input.patch)?;
                let chapter = load_chapter_by_id(&conn, user_id, input.id).await?;
                Ok(Some(UpdateChapterPayload {
                    client_mutation_id: input.client_mutation_id,
                    chapter,
                }))
            }
            .await,
        )
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn update_chapters(
        &self,
        ctx: &Context<'_>,
        input: UpdateChaptersInput,
    ) -> Result<Option<UpdateChaptersPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                apply_chapter_patch(&conn, user_id, &input.ids, &input.patch).await?;
                schedule_progress_pushes(ctx, user_id, &input.ids, &input.patch)?;
                let chapters = load_chapters_by_ids(&conn, user_id, &input.ids).await?;
                Ok(Some(UpdateChaptersPayload {
                    client_mutation_id: input.client_mutation_id,
                    chapters,
                }))
            }
            .await,
        )
    }

    #[graphql(
        guard = "RequireAuth",
        directive = RequireAuth::apply(),
        deprecation = "Deprecated in Tachiyomix 1.6, replace with fetchMangaAndChapters"
    )]
    async fn fetch_chapters(
        &self,
        ctx: &Context<'_>,
        input: FetchChaptersInput,
    ) -> Result<Option<FetchChaptersPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            let conn = db_connection(ctx).await?;
            let registry = ctx.data::<Arc<SourceRegistry>>()?;
            let sync = ctx
                .data_opt::<Arc<crate::syncyomi::SyncRuntime>>()
                .map(Arc::as_ref);
            crate::update::update_manga_and_chapters_with_sync(
                &conn,
                registry,
                input.manga_id,
                false,
                true,
                None,
                sync,
            )
            .await
            .map_err(|err| Error::new(err.to_string()))?;
            let sql = format!(
                "SELECT {} FROM chapter LEFT JOIN chapteruser ON chapter.id = chapteruser.chapter AND chapteruser.user_id = ? WHERE chapter.manga = ? ORDER BY chapter.source_order ASC",
                ChapterType::SELECT_COLUMNS
            );
            let mut rows = conn
                .query(&sql, (i64::from(user_id), i64::from(input.manga_id)))
                .await
                .map_err(|err| Error::new(err.to_string()))?;
            let mut chapters = Vec::new();
            while let Some(row) = rows
                .next()
                .await
                .map_err(|err| Error::new(err.to_string()))?
            {
                chapters.push(ChapterType::from_row(&row).map_err(Error::from)?);
            }
            Ok(Some(FetchChaptersPayload {
                client_mutation_id: input.client_mutation_id,
                chapters,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn set_chapter_meta(
        &self,
        ctx: &Context<'_>,
        input: SetChapterMetaInput,
    ) -> Result<Option<SetChapterMetaPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                modify_chapter_meta(
                    &conn,
                    user_id,
                    input.meta.chapter_id,
                    &input.meta.key,
                    &input.meta.value,
                )
                .await
                .map_err(|err| Error::new(err.to_string()))?;
                Ok(Some(SetChapterMetaPayload {
                    client_mutation_id: input.client_mutation_id,
                    meta: ChapterMetaType {
                        key: input.meta.key,
                        value: input.meta.value,
                        chapter_id: input.meta.chapter_id,
                    },
                }))
            }
            .await,
        )
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn delete_chapter_meta(
        &self,
        ctx: &Context<'_>,
        input: DeleteChapterMetaInput,
    ) -> Result<Option<DeleteChapterMetaPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            let conn = db_connection(ctx).await?;
            let mut rows = conn
                .query(
                    "SELECT meta_key, value, chapter_ref FROM chaptermeta WHERE user_id = ? AND chapter_ref = ? AND meta_key = ? LIMIT 1",
                    (
                        i64::from(user_id),
                        i64::from(input.chapter_id),
                        input.key.as_str(),
                    ),
                )
                .await
                .map_err(|err| Error::new(err.to_string()))?;
            let meta = match rows
                .next()
                .await
                .map_err(|err| Error::new(err.to_string()))?
            {
                Some(row) => Some(ChapterMetaType::from_row(&row).map_err(Error::from)?),
                None => None,
            };
            drop(rows);
            conn.execute(
                "DELETE FROM chaptermeta WHERE user_id = ? AND chapter_ref = ? AND meta_key = ?",
                (
                    i64::from(user_id),
                    i64::from(input.chapter_id),
                    input.key.as_str(),
                ),
            )
            .await
            .map_err(|err| Error::new(err.to_string()))?;
            let chapter = load_chapter_by_id(&conn, user_id, input.chapter_id).await?;
            Ok(Some(DeleteChapterMetaPayload {
                client_mutation_id: input.client_mutation_id,
                meta,
                chapter,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn set_chapter_metas(
        &self,
        ctx: &Context<'_>,
        input: SetChapterMetasInput,
    ) -> Result<Option<SetChapterMetasPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            let conn = db_connection(ctx).await?;
            let mut meta_by_chapter_id: HashMap<i32, HashMap<String, String>> = HashMap::new();
            let mut all_keys_set = HashSet::new();
            for item in &input.items {
                for &chapter_id in &item.chapter_ids {
                    let entry = meta_by_chapter_id.entry(chapter_id).or_default();
                    for meta in &item.metas {
                        entry.insert(meta.key.clone(), meta.value.clone());
                        all_keys_set.insert(meta.key.clone());
                    }
                }
            }
            modify_chapters_metas(&conn, user_id, &meta_by_chapter_id)
                .await
                .map_err(|err| Error::new(err.to_string()))?;
            let all_chapter_ids: Vec<i32> = meta_by_chapter_id.keys().copied().collect();
            let all_keys: Vec<String> = all_keys_set.into_iter().collect();
            let mut updated_metas = Vec::new();
            if !all_chapter_ids.is_empty() && !all_keys.is_empty() {
                let in_chapter = in_i32_ids("chapter_ref", &all_chapter_ids);
                let key_placeholders = vec!["?"; all_keys.len()].join(", ");
                let sql = format!(
                    "SELECT meta_key, value, chapter_ref FROM chaptermeta WHERE user_id = ? AND ({in_chapter}) AND meta_key IN ({key_placeholders})"
                );
                let mut params = vec![SqlValue::Integer(i64::from(user_id))];
                for key in &all_keys {
                    params.push(SqlValue::Text(key.clone()));
                }
                let mut rows = conn
                    .query(&sql, params)
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                while let Some(row) = rows
                    .next()
                    .await
                    .map_err(|err| Error::new(err.to_string()))?
                {
                    updated_metas.push(ChapterMetaType::from_row(&row).map_err(Error::from)?);
                }
            }
            let chapters = load_chapters_by_ids(&conn, user_id, &all_chapter_ids).await?;
            Ok(Some(SetChapterMetasPayload {
                client_mutation_id: input.client_mutation_id,
                metas: updated_metas,
                chapters,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn delete_chapter_metas(
        &self,
        ctx: &Context<'_>,
        input: DeleteChapterMetasInput,
    ) -> Result<Option<DeleteChapterMetasPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            for item in &input.items {
                let has_keys = item.keys.as_ref().is_some_and(|k| !k.is_empty());
                let has_prefixes = item.prefixes.as_ref().is_some_and(|p| !p.is_empty());
                if !has_keys && !has_prefixes {
                    return Err(Error::new(
                        "Either 'keys' or 'prefixes' must be provided for each item",
                    ));
                }
            }
            let conn = db_connection(ctx).await?;
            let mut deleted_metas = Vec::new();
            let mut all_chapter_ids = Vec::new();
            for item in &input.items {
                all_chapter_ids.extend_from_slice(&item.chapter_ids);
                if let Some((where_clause, params)) = build_delete_meta_condition(item, user_id) {
                    let select_sql = format!(
                        "SELECT meta_key, value, chapter_ref FROM chaptermeta WHERE {where_clause}"
                    );
                    let mut rows = conn
                        .query(&select_sql, params.clone())
                        .await
                        .map_err(|err| Error::new(err.to_string()))?;
                    while let Some(row) = rows
                        .next()
                        .await
                        .map_err(|err| Error::new(err.to_string()))?
                    {
                        deleted_metas.push(ChapterMetaType::from_row(&row).map_err(Error::from)?);
                    }
                    drop(rows);
                    let delete_sql = format!("DELETE FROM chaptermeta WHERE {where_clause}");
                    conn.execute(&delete_sql, params)
                        .await
                        .map_err(|err| Error::new(err.to_string()))?;
                }
            }
            let chapters = load_chapters_by_ids(&conn, user_id, &all_chapter_ids).await?;
            Ok(Some(DeleteChapterMetasPayload {
                client_mutation_id: input.client_mutation_id,
                metas: deleted_metas,
                chapters,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn fetch_chapter_pages(
        &self,
        ctx: &Context<'_>,
        input: FetchChapterPagesInput,
    ) -> Result<Option<FetchChapterPagesPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            let conn = db_connection(ctx).await?;
            let registry = ctx.data::<Arc<SourceRegistry>>()?;
            let mut rows = conn
                .query(
                    "SELECT c.manga, m.source FROM chapter c INNER JOIN manga m ON c.manga = m.id WHERE c.id = ? LIMIT 1",
                    [i64::from(input.chapter_id)],
                )
                .await
                .map_err(|err| Error::new(err.to_string()))?;
            let (manga_id, source_id) = match rows
                .next()
                .await
                .map_err(|err| Error::new(err.to_string()))?
            {
                Some(row) => (
                    row.get::<i64>(0)
                        .map_err(|err| Error::new(err.to_string()))?,
                    row.get::<i64>(1)
                        .map_err(|err| Error::new(err.to_string()))?,
                ),
                None => {
                    return Err(Error::new(format!(
                        "Chapter not found: {}",
                        input.chapter_id
                    )));
                }
            };
            drop(rows);
            let manga_id = i32::try_from(manga_id).map_err(|err| Error::new(err.to_string()))?;
            let paths = ctx
                .data::<Arc<ChapterLayout>>()?
                .resolve(&conn, manga_id, input.chapter_id)
                .await
                .map_err(|err| Error::new(err.to_string()))?
                .ok_or_else(|| Error::new(format!("Chapter not found: {}", input.chapter_id)))?;
            let source = registry
                .or_null(source_id)
                .ok_or_else(|| Error::new(format!("Missing source {source_id}")))?;
            let ready = get_chapter_download_ready_by_id(
                &conn,
                input.chapter_id,
                &paths,
                download_as_cbz(ctx)?,
                source.as_ref(),
            )
            .await
            .map_err(|err| Error::new(err.to_string()))?;
            let sync_conflict = pull_koreader_progress(ctx, &conn, user_id, ready.id).await?;

            let params = input
                .format
                .as_deref()
                .filter(|fmt| !fmt.trim().is_empty())
                .map_or_else(String::new, |fmt| {
                    format!("?format={}", encode_query_value(fmt))
                });
            let page_count = ready.page_count.max(0);
            let pages = (0..page_count)
                .map(|index| {
                    format!(
                        "/api/v1/manga/{}/chapter/{}/page/{index}{params}",
                        ready.manga_id, ready.index
                    )
                })
                .collect();
            let chapter = load_chapter_by_id(&conn, user_id, ready.id).await?;
            Ok(Some(FetchChapterPagesPayload {
                client_mutation_id: input.client_mutation_id,
                pages,
                chapter,
                sync_conflict,
            }))
        }.await)
    }
}
