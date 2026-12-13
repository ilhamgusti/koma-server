use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::db::Connection;
use async_graphql::{Context, Error, InputObject, Object, Result, ServerError, SimpleObject};
use chrono::Utc;
use turso::Value as SqlValue;

use crate::graphql::api_category::ImageCacheDirs;
use crate::graphql::context::{db_connection, gql_context, require_user_id};
use crate::graphql::directives::RequireAuth;
use crate::graphql::in_ids::in_i32_ids;
use crate::graphql::types::chapter_type::ChapterType;
use crate::graphql::types::manga_type::MangaType;
use crate::graphql::types::meta_type::{MangaMetaType, MetaInput};
use crate::library::get_uninitialized_mangas_by_ids;
use crate::library::thumbnail::handle_manga_thumbnail_in_background;
use crate::manga::{modify_manga_meta, modify_mangas_metas};
use crate::pages::thumbnail::Dirs;
use crate::source::SourceRegistry;
use crate::update::{Updater, update_manga_and_chapters};

#[derive(Default)]
pub struct MangaMutation;

#[derive(Clone, Debug, Default, PartialEq, Eq, InputObject)]
#[graphql(name = "UpdateMangaPatchInput")]
pub struct UpdateMangaPatch {
    pub in_library: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct UpdateMangaPayload {
    pub client_mutation_id: Option<String>,
    pub manga: MangaType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct UpdateMangaInput {
    pub client_mutation_id: Option<String>,
    pub id: i32,
    pub patch: UpdateMangaPatch,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct UpdateMangasPayload {
    pub client_mutation_id: Option<String>,
    pub mangas: Vec<MangaType>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct UpdateMangasInput {
    pub client_mutation_id: Option<String>,
    pub ids: Vec<i32>,
    pub patch: UpdateMangaPatch,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct FetchMangaInput {
    pub client_mutation_id: Option<String>,
    pub id: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct FetchMangaPayload {
    pub client_mutation_id: Option<String>,
    pub manga: MangaType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct FetchMangaAndChaptersInput {
    pub client_mutation_id: Option<String>,
    pub id: i32,
    pub fetch_manga: bool,
    pub fetch_chapters: bool,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct FetchMangaAndChaptersPayload {
    pub client_mutation_id: Option<String>,
    pub manga: MangaType,
    pub chapters: Vec<ChapterType>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct MangaMetaTypeInput {
    pub key: String,
    pub value: String,
    pub manga_id: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct SetMangaMetaInput {
    pub client_mutation_id: Option<String>,
    pub meta: MangaMetaTypeInput,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct SetMangaMetaPayload {
    pub client_mutation_id: Option<String>,
    pub meta: MangaMetaType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct DeleteMangaMetaInput {
    pub client_mutation_id: Option<String>,
    pub manga_id: i32,
    pub key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct DeleteMangaMetaPayload {
    pub client_mutation_id: Option<String>,
    pub meta: Option<MangaMetaType>,
    pub manga: MangaType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
#[graphql(name = "SetMangaMetasItemInput")]
pub struct SetMangaMetasItem {
    pub manga_ids: Vec<i32>,
    pub metas: Vec<MetaInput>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct SetMangaMetasInput {
    pub client_mutation_id: Option<String>,
    pub items: Vec<SetMangaMetasItem>,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct SetMangaMetasPayload {
    pub client_mutation_id: Option<String>,
    pub metas: Vec<MangaMetaType>,
    pub mangas: Vec<MangaType>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
#[graphql(name = "DeleteMangaMetasItemInput")]
pub struct DeleteMangaMetasItem {
    pub manga_ids: Vec<i32>,
    pub keys: Option<Vec<String>>,
    pub prefixes: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct DeleteMangaMetasInput {
    pub client_mutation_id: Option<String>,
    pub items: Vec<DeleteMangaMetasItem>,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct DeleteMangaMetasPayload {
    pub client_mutation_id: Option<String>,
    pub metas: Vec<MangaMetaType>,
    pub mangas: Vec<MangaType>,
}

async fn load_manga_by_id(conn: &Connection, user_id: i32, id: i32) -> Result<MangaType> {
    let sql = format!(
        "SELECT {} FROM manga LEFT JOIN mangauser ON manga.id = mangauser.manga AND mangauser.user_id = ? WHERE manga.id = ? LIMIT 1",
        MangaType::SELECT_COLUMNS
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
        Some(row) => MangaType::from_row(&row).map_err(Error::from),
        None => Err(Error::new(format!("Manga not found: {id}"))),
    }
}

async fn load_mangas_by_ids(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
) -> Result<Vec<MangaType>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let in_clause = in_i32_ids("manga.id", ids);
    let sql = format!(
        "SELECT {} FROM manga LEFT JOIN mangauser ON manga.id = mangauser.manga AND mangauser.user_id = ? WHERE {in_clause}",
        MangaType::SELECT_COLUMNS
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
        let manga = MangaType::from_row(&row).map_err(Error::from)?;
        if seen.insert(manga.id) {
            out.push(manga);
        }
    }
    Ok(out)
}

async fn apply_manga_patch(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
    patch: &UpdateMangaPatch,
) -> Result<()> {
    let Some(in_library) = patch.in_library else {
        return Ok(());
    };
    if ids.is_empty() {
        return Ok(());
    }
    let now = Utc::now().timestamp();
    crate::db::in_scope(conn, async |conn| -> turso::Result<()> {
        for &manga_id in ids {
            if in_library {
                conn.execute(
                    "INSERT INTO mangauser (manga, user_id, in_library, in_library_at, version, last_modified_at) VALUES (?1, ?2, 1, ?3, 1, unixepoch()) ON CONFLICT (manga, user_id) DO UPDATE SET in_library = 1, in_library_at = excluded.in_library_at, version = CASE WHEN NOT mangauser.is_syncing AND (mangauser.in_library IS NOT 1 OR mangauser.in_library_at IS NOT excluded.in_library_at) THEN mangauser.version + 1 ELSE mangauser.version END, last_modified_at = CASE WHEN NOT mangauser.is_syncing AND (mangauser.in_library IS NOT 1 OR mangauser.in_library_at IS NOT excluded.in_library_at) THEN unixepoch() ELSE mangauser.last_modified_at END",
                    (manga_id, user_id, now),
                )
                .await?;
            } else {
                conn.execute(
                    "INSERT INTO mangauser (manga, user_id, in_library, in_library_at, last_modified_at) VALUES (?1, ?2, 0, 0, unixepoch()) ON CONFLICT (manga, user_id) DO UPDATE SET in_library = 0, version = CASE WHEN NOT mangauser.is_syncing AND mangauser.in_library IS NOT 0 THEN mangauser.version + 1 ELSE mangauser.version END, last_modified_at = CASE WHEN NOT mangauser.is_syncing AND mangauser.in_library IS NOT 0 THEN unixepoch() ELSE mangauser.last_modified_at END",
                    (manga_id, user_id),
                )
                .await?;
            }
        }
        Ok(())
    })
    .await
    .map_err(|err| Error::new(err.to_string()))?;
    Ok(())
}

fn build_delete_meta_condition(
    item: &DeleteMangaMetasItem,
    user_id: i32,
) -> Option<(String, Vec<SqlValue>)> {
    if item.manga_ids.is_empty() {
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
    let in_manga = in_i32_ids("manga_ref", &item.manga_ids);
    let key_cond = key_parts.join(" OR ");
    Some((
        format!("user_id = ? AND ({in_manga}) AND ({key_cond})"),
        params,
    ))
}

async fn queue_library_side_effects(
    ctx: &Context<'_>,
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
    patch: &UpdateMangaPatch,
) -> Result<()> {
    if patch.in_library.is_none() {
        return Ok(());
    }
    let updater = ctx.data::<Arc<Updater>>()?;
    let mangas = get_uninitialized_mangas_by_ids(conn, user_id, ids)
        .await
        .map_err(|err| Error::new(err.to_string()))?;
    updater.add_mangas_to_queue(mangas, Some(user_id)).await;
    let gql = gql_context(ctx)?;
    let registry = ctx.data::<Arc<SourceRegistry>>()?;
    let image_dirs = ctx.data::<Arc<ImageCacheDirs>>()?;
    let dirs = Dirs {
        downloads: image_dirs.thumbnail_downloads_root.clone(),
        cache: image_dirs.temp_thumbnail_cache_root.clone(),
    };
    for &manga_id in ids {
        if let Some(scope) = ctx.data_opt::<crate::lifecycle::TaskScope>() {
            crate::library::thumbnail::handle_manga_thumbnail_in_scope(
                scope,
                Arc::clone(&gql.db),
                Arc::clone(registry),
                dirs.clone(),
                i64::from(manga_id),
            );
        } else {
            handle_manga_thumbnail_in_background(
                Arc::clone(&gql.db),
                Arc::clone(registry),
                dirs.clone(),
                i64::from(manga_id),
            );
        }
    }
    Ok(())
}

#[Object]
impl MangaMutation {
    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn update_manga(
        &self,
        ctx: &Context<'_>,
        input: UpdateMangaInput,
    ) -> Result<Option<UpdateMangaPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                apply_manga_patch(&conn, user_id, &[input.id], &input.patch).await?;
                queue_library_side_effects(ctx, &conn, user_id, &[input.id], &input.patch).await?;
                let manga = load_manga_by_id(&conn, user_id, input.id).await?;
                Ok(Some(UpdateMangaPayload {
                    client_mutation_id: input.client_mutation_id,
                    manga,
                }))
            }
            .await,
        )
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn update_mangas(
        &self,
        ctx: &Context<'_>,
        input: UpdateMangasInput,
    ) -> Result<Option<UpdateMangasPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                apply_manga_patch(&conn, user_id, &input.ids, &input.patch).await?;
                queue_library_side_effects(ctx, &conn, user_id, &input.ids, &input.patch).await?;
                let mangas = load_mangas_by_ids(&conn, user_id, &input.ids).await?;
                Ok(Some(UpdateMangasPayload {
                    client_mutation_id: input.client_mutation_id,
                    mangas,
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
    async fn fetch_manga(
        &self,
        ctx: &Context<'_>,
        input: FetchMangaInput,
    ) -> Result<Option<FetchMangaPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                let registry = ctx.data::<Arc<SourceRegistry>>()?;
                update_manga_and_chapters(&conn, registry, input.id, true, false, None)
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
                let manga = load_manga_by_id(&conn, user_id, input.id).await?;
                Ok(Some(FetchMangaPayload {
                    client_mutation_id: input.client_mutation_id,
                    manga,
                }))
            }
            .await,
        )
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn fetch_manga_and_chapters(
        &self,
        ctx: &Context<'_>,
        input: FetchMangaAndChaptersInput,
    ) -> Result<Option<FetchMangaAndChaptersPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            let conn = db_connection(ctx).await?;
            let registry = ctx.data::<Arc<SourceRegistry>>()?;
            let sync = ctx
                .data_opt::<Arc<crate::syncyomi::SyncRuntime>>()
                .map(Arc::as_ref);
            let update_error = crate::update::update_manga_and_chapters_with_sync(
                &conn,
                registry,
                input.id,
                input.fetch_manga,
                input.fetch_chapters,
                None,
                sync,
            )
            .await
            .err();
            let manga = load_manga_by_id(&conn, user_id, input.id).await?;
            if let Some(err) = update_error {
                ctx.add_error(ServerError::new(err.to_string(), None));
            }
            let chapters_sql = format!(
                "SELECT {} FROM chapter LEFT JOIN chapteruser ON chapter.id = chapteruser.chapter AND chapteruser.user_id = ? WHERE chapter.manga = ? ORDER BY chapter.source_order ASC",
                ChapterType::SELECT_COLUMNS
            );
            let mut rows = conn
                .query(&chapters_sql, (i64::from(user_id), i64::from(input.id)))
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
            Ok(Some(FetchMangaAndChaptersPayload {
                client_mutation_id: input.client_mutation_id,
                manga,
                chapters,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn set_manga_meta(
        &self,
        ctx: &Context<'_>,
        input: SetMangaMetaInput,
    ) -> Result<Option<SetMangaMetaPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                modify_manga_meta(
                    &conn,
                    user_id,
                    input.meta.manga_id,
                    &input.meta.key,
                    &input.meta.value,
                )
                .await
                .map_err(|err| Error::new(err.to_string()))?;
                Ok(Some(SetMangaMetaPayload {
                    client_mutation_id: input.client_mutation_id,
                    meta: MangaMetaType {
                        key: input.meta.key,
                        value: input.meta.value,
                        manga_id: input.meta.manga_id,
                    },
                }))
            }
            .await,
        )
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn delete_manga_meta(
        &self,
        ctx: &Context<'_>,
        input: DeleteMangaMetaInput,
    ) -> Result<Option<DeleteMangaMetaPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            let conn = db_connection(ctx).await?;
            let mut rows = conn
                .query(
                    "SELECT meta_key, value, manga_ref FROM mangameta WHERE user_id = ? AND manga_ref = ? AND meta_key = ? LIMIT 1",
                    (
                        i64::from(user_id),
                        i64::from(input.manga_id),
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
                Some(row) => Some(MangaMetaType::from_row(&row).map_err(Error::from)?),
                None => None,
            };
            drop(rows);
            conn.execute(
                "DELETE FROM mangameta WHERE user_id = ? AND manga_ref = ? AND meta_key = ?",
                (
                    i64::from(user_id),
                    i64::from(input.manga_id),
                    input.key.as_str(),
                ),
            )
            .await
            .map_err(|err| Error::new(err.to_string()))?;
            let manga = load_manga_by_id(&conn, user_id, input.manga_id).await?;
            Ok(Some(DeleteMangaMetaPayload {
                client_mutation_id: input.client_mutation_id,
                meta,
                manga,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn set_manga_metas(
        &self,
        ctx: &Context<'_>,
        input: SetMangaMetasInput,
    ) -> Result<Option<SetMangaMetasPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            let conn = db_connection(ctx).await?;
            let mut meta_by_manga_id: HashMap<i32, HashMap<String, String>> = HashMap::new();
            let mut all_keys_set = HashSet::new();
            for item in &input.items {
                for &manga_id in &item.manga_ids {
                    let entry = meta_by_manga_id.entry(manga_id).or_default();
                    for meta in &item.metas {
                        entry.insert(meta.key.clone(), meta.value.clone());
                        all_keys_set.insert(meta.key.clone());
                    }
                }
            }
            modify_mangas_metas(&conn, user_id, &meta_by_manga_id)
                .await
                .map_err(|err| Error::new(err.to_string()))?;
            let all_manga_ids: Vec<i32> = meta_by_manga_id.keys().copied().collect();
            let all_keys: Vec<String> = all_keys_set.into_iter().collect();
            let mut updated_metas = Vec::new();
            if !all_manga_ids.is_empty() && !all_keys.is_empty() {
                let in_manga = in_i32_ids("manga_ref", &all_manga_ids);
                let key_placeholders = vec!["?"; all_keys.len()].join(", ");
                let sql = format!(
                    "SELECT meta_key, value, manga_ref FROM mangameta WHERE user_id = ? AND ({in_manga}) AND meta_key IN ({key_placeholders})"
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
                    updated_metas.push(MangaMetaType::from_row(&row).map_err(Error::from)?);
                }
            }
            let mangas = load_mangas_by_ids(&conn, user_id, &all_manga_ids).await?;
            Ok(Some(SetMangaMetasPayload {
                client_mutation_id: input.client_mutation_id,
                metas: updated_metas,
                mangas,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn delete_manga_metas(
        &self,
        ctx: &Context<'_>,
        input: DeleteMangaMetasInput,
    ) -> Result<Option<DeleteMangaMetasPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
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
                let mut all_manga_ids = Vec::new();
                for item in &input.items {
                    all_manga_ids.extend_from_slice(&item.manga_ids);
                    if let Some((where_clause, params)) = build_delete_meta_condition(item, user_id)
                    {
                        let select_sql = format!(
                            "SELECT meta_key, value, manga_ref FROM mangameta WHERE {where_clause}"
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
                            deleted_metas.push(MangaMetaType::from_row(&row).map_err(Error::from)?);
                        }
                        drop(rows);
                        let delete_sql = format!("DELETE FROM mangameta WHERE {where_clause}");
                        conn.execute(&delete_sql, params)
                            .await
                            .map_err(|err| Error::new(err.to_string()))?;
                    }
                }
                let mangas = load_mangas_by_ids(&conn, user_id, &all_manga_ids).await?;
                Ok(Some(DeleteMangaMetasPayload {
                    client_mutation_id: input.client_mutation_id,
                    metas: deleted_metas,
                    mangas,
                }))
            }
            .await,
        )
    }
}
