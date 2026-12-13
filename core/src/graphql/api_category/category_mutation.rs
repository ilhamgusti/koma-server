use std::collections::{HashMap, HashSet};

use crate::db::Connection;
use async_graphql::{Context, Error, InputObject, Object, Result, SimpleObject};
use turso::Value as SqlValue;

use crate::graphql::context::{db_connection, require_user_id};
use crate::graphql::directives::RequireAuth;
use crate::graphql::filter::SqlFragment;
use crate::graphql::in_ids::in_i32_ids;
use crate::graphql::types::category_type::{CategoryType, IncludeOrExclude};
use crate::graphql::types::manga_type::MangaType;
use crate::graphql::types::meta_type::{CategoryMetaType, MetaInput};
use crate::library::model::DEFAULT_CATEGORY_NAME;
use crate::library::{
    add_mangas_to_categories, get_default_category_id, modify_categories_metas, modify_meta,
    move_category_to_position, normalize_categories,
};

const fn include_or_exclude_value(value: IncludeOrExclude) -> i32 {
    match value {
        IncludeOrExclude::Exclude => 0,
        IncludeOrExclude::Include => 1,
        IncludeOrExclude::Unset => -1,
    }
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
#[graphql(name = "CategoryMetaTypeInput")]
pub struct CategoryMetaTypeInput {
    pub category_id: i32,
    pub key: String,
    pub value: String,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct SetCategoryMetaInput {
    pub client_mutation_id: Option<String>,
    pub meta: CategoryMetaTypeInput,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct SetCategoryMetaPayload {
    pub client_mutation_id: Option<String>,
    pub meta: CategoryMetaType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct DeleteCategoryMetaInput {
    pub client_mutation_id: Option<String>,
    pub category_id: i32,
    pub key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct DeleteCategoryMetaPayload {
    pub client_mutation_id: Option<String>,
    pub meta: Option<CategoryMetaType>,
    pub category: CategoryType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
#[graphql(name = "SetCategoryMetasItemInput")]
pub struct SetCategoryMetasItem {
    pub category_ids: Vec<i32>,
    pub metas: Vec<MetaInput>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct SetCategoryMetasInput {
    pub client_mutation_id: Option<String>,
    pub items: Vec<SetCategoryMetasItem>,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct SetCategoryMetasPayload {
    pub client_mutation_id: Option<String>,
    pub metas: Vec<CategoryMetaType>,
    pub categories: Vec<CategoryType>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
#[graphql(name = "DeleteCategoryMetasItemInput")]
pub struct DeleteCategoryMetasItem {
    pub category_ids: Vec<i32>,
    pub keys: Option<Vec<String>>,
    pub prefixes: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct DeleteCategoryMetasInput {
    pub client_mutation_id: Option<String>,
    pub items: Vec<DeleteCategoryMetasItem>,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct DeleteCategoryMetasPayload {
    pub client_mutation_id: Option<String>,
    pub metas: Vec<CategoryMetaType>,
    pub categories: Vec<CategoryType>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, InputObject)]
#[graphql(name = "UpdateCategoryPatchInput")]
pub struct UpdateCategoryPatch {
    pub name: Option<String>,
    pub default: Option<bool>,
    pub include_in_update: Option<IncludeOrExclude>,
    pub include_in_download: Option<IncludeOrExclude>,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct UpdateCategoryPayload {
    pub client_mutation_id: Option<String>,
    pub category: CategoryType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct UpdateCategoryInput {
    pub client_mutation_id: Option<String>,
    pub id: i32,
    pub patch: UpdateCategoryPatch,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct UpdateCategoriesPayload {
    pub client_mutation_id: Option<String>,
    pub categories: Vec<CategoryType>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct UpdateCategoriesInput {
    pub client_mutation_id: Option<String>,
    pub ids: Vec<i32>,
    pub patch: UpdateCategoryPatch,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct UpdateCategoryOrderPayload {
    pub client_mutation_id: Option<String>,
    pub categories: Vec<CategoryType>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct UpdateCategoryOrderInput {
    pub client_mutation_id: Option<String>,
    pub id: i32,
    pub position: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct CreateCategoryInput {
    pub client_mutation_id: Option<String>,
    pub name: String,
    pub order: Option<i32>,
    pub default: Option<bool>,
    pub include_in_update: Option<IncludeOrExclude>,
    pub include_in_download: Option<IncludeOrExclude>,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct CreateCategoryPayload {
    pub client_mutation_id: Option<String>,
    pub category: CategoryType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct DeleteCategoryInput {
    pub client_mutation_id: Option<String>,
    pub category_id: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct DeleteCategoryPayload {
    pub client_mutation_id: Option<String>,
    pub category: Option<CategoryType>,
    pub mangas: Vec<MangaType>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, InputObject)]
#[graphql(name = "UpdateMangaCategoriesPatchInput")]
pub struct UpdateMangaCategoriesPatch {
    pub clear_categories: Option<bool>,
    pub add_to_categories: Option<Vec<i32>>,
    pub remove_from_categories: Option<Vec<i32>>,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct UpdateMangaCategoriesPayload {
    pub client_mutation_id: Option<String>,
    pub manga: MangaType,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct UpdateMangaCategoriesInput {
    pub client_mutation_id: Option<String>,
    pub id: i32,
    pub patch: UpdateMangaCategoriesPatch,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct UpdateMangasCategoriesPayload {
    pub client_mutation_id: Option<String>,
    pub mangas: Vec<MangaType>,
}

#[derive(Clone, Debug, PartialEq, Eq, InputObject)]
pub struct UpdateMangasCategoriesInput {
    pub client_mutation_id: Option<String>,
    pub ids: Vec<i32>,
    pub patch: UpdateMangaCategoriesPatch,
}

async fn apply_update_categories(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
    patch: &UpdateCategoryPatch,
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let in_clause = in_i32_ids("id", ids);
    if let Some(ref name) = patch.name {
        let sql = format!(
            "UPDATE category SET name = ?1, version = CASE WHEN NOT is_syncing AND name IS NOT ?1 THEN version + 1 ELSE version END, last_modified_at = CASE WHEN NOT is_syncing AND name IS NOT ?1 THEN unixepoch() ELSE last_modified_at END WHERE {in_clause} AND user_id = ?2 AND is_default_category = 0"
        );
        conn.execute(&sql, (name.as_str(), i64::from(user_id)))
            .await
            .map_err(|err| Error::new(format!("Failed to update category name: {err}")))?;
    }
    if let Some(default) = patch.default {
        let sql = format!(
            "UPDATE category SET is_default = ? WHERE {in_clause} AND user_id = ? AND is_default_category = 0"
        );
        conn.execute(&sql, (i64::from(default), i64::from(user_id)))
            .await
            .map_err(|err| Error::new(format!("Failed to update category default: {err}")))?;
    }
    if let Some(include_in_update) = patch.include_in_update {
        let sql =
            format!("UPDATE category SET include_in_update = ? WHERE {in_clause} AND user_id = ?");
        conn.execute(
            &sql,
            (
                i64::from(include_or_exclude_value(include_in_update)),
                i64::from(user_id),
            ),
        )
        .await
        .map_err(|err| Error::new(format!("Failed to update category includeInUpdate: {err}")))?;
    }
    if let Some(include_in_download) = patch.include_in_download {
        let sql = format!(
            "UPDATE category SET include_in_download = ? WHERE {in_clause} AND user_id = ?"
        );
        conn.execute(
            &sql,
            (
                i64::from(include_or_exclude_value(include_in_download)),
                i64::from(user_id),
            ),
        )
        .await
        .map_err(|err| {
            Error::new(format!(
                "Failed to update category includeInDownload: {err}"
            ))
        })?;
    }
    Ok(())
}

async fn apply_update_mangas(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
    patch: &UpdateMangaCategoriesPatch,
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let in_manga = in_i32_ids("manga", ids);
    if patch.clear_categories == Some(true) {
        let sql = format!("DELETE FROM categorymanga WHERE {in_manga} AND user_id = ?");
        conn.execute(&sql, [i64::from(user_id)])
            .await
            .map_err(|err| Error::new(format!("Failed to clear manga categories: {err}")))?;
    } else if let Some(ref remove_ids) = patch.remove_from_categories
        && !remove_ids.is_empty()
    {
        let in_cat = in_i32_ids("category", remove_ids);
        let sql =
            format!("DELETE FROM categorymanga WHERE {in_manga} AND {in_cat} AND user_id = ?");
        conn.execute(&sql, [i64::from(user_id)])
            .await
            .map_err(|err| Error::new(format!("Failed to remove manga from categories: {err}")))?;
    }
    if let Some(ref add_ids) = patch.add_to_categories
        && !add_ids.is_empty()
    {
        add_mangas_to_categories(conn, user_id, ids, add_ids)
            .await
            .map_err(|err| Error::new(format!("Failed to add mangas to categories: {err}")))?;
    }
    Ok(())
}

async fn select_category_by_id(
    conn: &Connection,
    id: i32,
    user_id: Option<i32>,
) -> Result<Option<CategoryType>> {
    let mut rows = if let Some(uid) = user_id {
        let sql = format!(
            "SELECT {} FROM category WHERE category.id = ? AND category.user_id = ?",
            CategoryType::SELECT_COLUMNS
        );
        conn.query(&sql, (i64::from(id), i64::from(uid)))
            .await
            .map_err(|err| Error::new(format!("Failed to query category: {err}")))?
    } else {
        let sql = format!(
            "SELECT {} FROM category WHERE category.id = ?",
            CategoryType::SELECT_COLUMNS
        );
        conn.query(&sql, [i64::from(id)])
            .await
            .map_err(|err| Error::new(format!("Failed to query category: {err}")))?
    };
    match rows
        .next()
        .await
        .map_err(|err| Error::new(format!("Failed to read category row: {err}")))?
    {
        Some(row) => Ok(Some(CategoryType::from_row(&row).map_err(Error::from)?)),
        None => Ok(None),
    }
}

async fn select_categories_by_ids(
    conn: &Connection,
    ids: &[i32],
    user_id: Option<i32>,
) -> Result<Vec<CategoryType>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let in_clause = in_i32_ids("category.id", ids);
    let mut rows = if let Some(uid) = user_id {
        let sql = format!(
            "SELECT {} FROM category WHERE {in_clause} AND category.user_id = ?",
            CategoryType::SELECT_COLUMNS
        );
        conn.query(&sql, [i64::from(uid)])
            .await
            .map_err(|err| Error::new(format!("Failed to query categories: {err}")))?
    } else {
        let sql = format!(
            "SELECT {} FROM category WHERE {in_clause}",
            CategoryType::SELECT_COLUMNS
        );
        conn.query(&sql, ())
            .await
            .map_err(|err| Error::new(format!("Failed to query categories: {err}")))?
    };
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::new(format!("Failed to read category row: {err}")))?
    {
        let cat = CategoryType::from_row(&row).map_err(Error::from)?;
        if seen.insert(cat.id) {
            out.push(cat);
        }
    }
    Ok(out)
}

async fn select_mangas_by_ids(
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
        .map_err(|err| Error::new(format!("Failed to query mangas: {err}")))?;
    let mut out = Vec::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::new(format!("Failed to read manga row: {err}")))?
    {
        out.push(MangaType::from_row(&row).map_err(Error::from)?);
    }
    Ok(out)
}

fn build_meta_key_condition(
    keys: Option<&[String]>,
    prefixes: Option<&[String]>,
) -> Option<SqlFragment> {
    let key_cond = keys.filter(|k| !k.is_empty()).map(|k| {
        let placeholders = vec!["?"; k.len()].join(", ");
        SqlFragment::new(
            format!("meta_key IN ({placeholders})"),
            k.iter().cloned().map(SqlValue::Text).collect(),
        )
    });
    let prefix_cond = prefixes.and_then(|p| {
        let frags: Vec<SqlFragment> = p
            .iter()
            .filter(|s| !s.is_empty())
            .map(|s| SqlFragment::new("meta_key LIKE ?", vec![SqlValue::Text(format!("{s}%"))]))
            .collect();
        SqlFragment::or_all(frags)
    });
    match (key_cond, prefix_cond) {
        (Some(k), Some(p)) => Some(k.or(p)),
        (Some(k), None) => Some(k),
        (None, Some(p)) => Some(p),
        (None, None) => None,
    }
}

#[derive(Default)]
pub struct CategoryMutationOps;

#[Object]
impl CategoryMutationOps {
    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn set_category_meta(
        &self,
        ctx: &Context<'_>,
        input: SetCategoryMetaInput,
    ) -> Result<Option<SetCategoryMetaPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                modify_meta(
                    &conn,
                    user_id,
                    input.meta.category_id,
                    &input.meta.key,
                    &input.meta.value,
                )
                .await
                .map_err(|err| Error::new(format!("Failed to set category meta: {err}")))?;
                Ok(Some(SetCategoryMetaPayload {
                    client_mutation_id: input.client_mutation_id,
                    meta: CategoryMetaType {
                        category_id: input.meta.category_id,
                        key: input.meta.key,
                        value: input.meta.value,
                    },
                }))
            }
            .await,
        )
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn delete_category_meta(
        &self,
        ctx: &Context<'_>,
        input: DeleteCategoryMetaInput,
    ) -> Result<Option<DeleteCategoryMetaPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            let conn = db_connection(ctx).await?;

            let mut rows = conn
                .query(
                    "SELECT meta_key, value, category_ref FROM categorymeta WHERE user_id = ? AND category_ref = ? AND meta_key = ?",
                    (
                        i64::from(user_id),
                        i64::from(input.category_id),
                        input.key.as_str(),
                    ),
                )
                .await
                .map_err(|err| Error::new(format!("Failed to query category meta: {err}")))?;
            let meta = match rows
                .next()
                .await
                .map_err(|err| Error::new(format!("Failed to read category meta: {err}")))?
            {
                Some(row) => Some(CategoryMetaType::from_row(&row).map_err(Error::from)?),
                None => None,
            };

            conn.execute(
                "DELETE FROM categorymeta WHERE user_id = ? AND category_ref = ? AND meta_key = ?",
                (
                    i64::from(user_id),
                    i64::from(input.category_id),
                    input.key.as_str(),
                ),
            )
            .await
            .map_err(|err| Error::new(format!("Failed to delete category meta: {err}")))?;

            let category = select_category_by_id(&conn, input.category_id, None)
                .await?
                .ok_or_else(|| Error::new(format!("Category not found: {}", input.category_id)))?;

            Ok(Some(DeleteCategoryMetaPayload {
                client_mutation_id: input.client_mutation_id,
                meta,
                category,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn set_category_metas(
        &self,
        ctx: &Context<'_>,
        input: SetCategoryMetasInput,
    ) -> Result<Option<SetCategoryMetasPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            let conn = db_connection(ctx).await?;

            let mut meta_by_category_id: HashMap<i32, HashMap<String, String>> = HashMap::new();
            for item in &input.items {
                for &cat_id in &item.category_ids {
                    let entry = meta_by_category_id.entry(cat_id).or_default();
                    for meta in &item.metas {
                        entry.insert(meta.key.clone(), meta.value.clone());
                    }
                }
            }

            modify_categories_metas(&conn, user_id, &meta_by_category_id)
                .await
                .map_err(|err| Error::new(format!("Failed to set category metas: {err}")))?;

            let all_category_ids: Vec<i32> = meta_by_category_id.keys().copied().collect();
            let all_meta_keys: Vec<String> = meta_by_category_id
                .values()
                .flat_map(|m| m.keys().cloned())
                .collect::<HashSet<_>>()
                .into_iter()
                .collect();

            let mut updated_metas = Vec::new();
            if !all_category_ids.is_empty() && !all_meta_keys.is_empty() {
                let in_cats = in_i32_ids("category_ref", &all_category_ids);
                let placeholders = vec!["?"; all_meta_keys.len()].join(", ");
                let sql = format!(
                    "SELECT meta_key, value, category_ref FROM categorymeta WHERE user_id = ? AND {in_cats} AND meta_key IN ({placeholders})"
                );
                let mut params = Vec::with_capacity(1 + all_meta_keys.len());
                params.push(SqlValue::Integer(i64::from(user_id)));
                params.extend(all_meta_keys.into_iter().map(SqlValue::Text));
                let mut rows = conn
                    .query(&sql, params)
                    .await
                    .map_err(|err| Error::new(format!("Failed to query category metas: {err}")))?;
                while let Some(row) = rows
                    .next()
                    .await
                    .map_err(|err| Error::new(format!("Failed to read category meta row: {err}")))?
                {
                    updated_metas.push(CategoryMetaType::from_row(&row).map_err(Error::from)?);
                }
            }

            let categories = select_categories_by_ids(&conn, &all_category_ids, Some(user_id)).await?;

            Ok(Some(SetCategoryMetasPayload {
                client_mutation_id: input.client_mutation_id,
                metas: updated_metas,
                categories,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn delete_category_metas(
        &self,
        ctx: &Context<'_>,
        input: DeleteCategoryMetasInput,
    ) -> Result<Option<DeleteCategoryMetasPayload>> {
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
                let (deleted_metas, all_category_ids) = crate::db::in_scope(&conn, async |conn| {
                    let mut deleted_metas = Vec::new();
                    let mut all_category_ids = Vec::new();
                    for item in &input.items {
                        all_category_ids.extend_from_slice(&item.category_ids);
                        if item.category_ids.is_empty() {
                            continue;
                        }
                        let Some(key_cond) = build_meta_key_condition(
                            item.keys.as_deref(),
                            item.prefixes.as_deref(),
                        ) else {
                            continue;
                        };
                        let in_cats = in_i32_ids("category_ref", &item.category_ids);
                        let where_frag = SqlFragment::new(
                            format!("user_id = ? AND {in_cats}"),
                            vec![SqlValue::Integer(i64::from(user_id))],
                        )
                        .and(key_cond);

                        let select_sql = format!(
                            "SELECT meta_key, value, category_ref FROM categorymeta WHERE {}",
                            where_frag.sql
                        );
                        let mut rows = conn
                            .query(&select_sql, where_frag.params.clone())
                            .await
                            .map_err(crate::graphql::Error::from)?;
                        while let Some(row) =
                            rows.next().await.map_err(crate::graphql::Error::from)?
                        {
                            deleted_metas.push(CategoryMetaType::from_row(&row)?);
                        }

                        let delete_sql =
                            format!("DELETE FROM categorymeta WHERE {}", where_frag.sql);
                        conn.execute(&delete_sql, where_frag.params)
                            .await
                            .map_err(crate::graphql::Error::from)?;
                    }
                    Ok::<_, crate::graphql::Error>((deleted_metas, all_category_ids))
                })
                .await
                .map_err(Error::from)?;

                let categories = select_categories_by_ids(&conn, &all_category_ids, None).await?;

                Ok(Some(DeleteCategoryMetasPayload {
                    client_mutation_id: input.client_mutation_id,
                    metas: deleted_metas,
                    categories,
                }))
            }
            .await,
        )
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn update_category(
        &self,
        ctx: &Context<'_>,
        input: UpdateCategoryInput,
    ) -> Result<Option<UpdateCategoryPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                apply_update_categories(&conn, user_id, &[input.id], &input.patch).await?;
                let category = select_category_by_id(&conn, input.id, Some(user_id))
                    .await?
                    .ok_or_else(|| Error::new(format!("Category not found: {}", input.id)))?;
                Ok(Some(UpdateCategoryPayload {
                    client_mutation_id: input.client_mutation_id,
                    category,
                }))
            }
            .await,
        )
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn update_categories(
        &self,
        ctx: &Context<'_>,
        input: UpdateCategoriesInput,
    ) -> Result<Option<UpdateCategoriesPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                apply_update_categories(&conn, user_id, &input.ids, &input.patch).await?;
                let categories = select_categories_by_ids(&conn, &input.ids, Some(user_id)).await?;
                Ok(Some(UpdateCategoriesPayload {
                    client_mutation_id: input.client_mutation_id,
                    categories,
                }))
            }
            .await,
        )
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn update_category_order(
        &self,
        ctx: &Context<'_>,
        input: UpdateCategoryOrderInput,
    ) -> Result<Option<UpdateCategoryOrderPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            if input.position <= 0 {
                return Err(Error::new("'order' must not be <= 0"));
            }
            let conn = db_connection(ctx).await?;
            move_category_to_position(&conn, user_id, input.id, input.position)
                .await
                .map_err(|err| Error::new(format!("Failed to reorder category: {err}")))?;

            let sql = format!(
                "SELECT {} FROM category WHERE category.user_id = ? ORDER BY category.sort_order ASC",
                CategoryType::SELECT_COLUMNS
            );
            let mut rows = conn
                .query(&sql, [i64::from(user_id)])
                .await
                .map_err(|err| Error::new(format!("Failed to query categories: {err}")))?;
            let mut categories = Vec::new();
            while let Some(row) = rows
                .next()
                .await
                .map_err(|err| Error::new(format!("Failed to read category row: {err}")))?
            {
                categories.push(CategoryType::from_row(&row).map_err(Error::from)?);
            }

            Ok(Some(UpdateCategoryOrderPayload {
                client_mutation_id: input.client_mutation_id,
                categories,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn create_category(
        &self,
        ctx: &Context<'_>,
        input: CreateCategoryInput,
    ) -> Result<Option<CreateCategoryPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            if input.name.eq_ignore_ascii_case(DEFAULT_CATEGORY_NAME) {
                return Err(Error::new(format!(
                    "'name' must not be {DEFAULT_CATEGORY_NAME}"
                )));
            }
            if let Some(order) = input.order
                && order <= 0
            {
                return Err(Error::new("'order' must not be <= 0"));
            }

            let conn = db_connection(ctx).await?;
            let mut existing = conn
                .query(
                    "SELECT 1 FROM category WHERE name = ? AND user_id = ? LIMIT 1",
                    (input.name.as_str(), i64::from(user_id)),
                )
                .await
                .map_err(|err| Error::new(format!("Failed to check category name: {err}")))?;
            if existing
                .next()
                .await
                .map_err(|err| Error::new(format!("Failed to read category name check: {err}")))?
                .is_some()
            {
                return Err(Error::new("'name' must be unique"));
            }

            let id = crate::db::in_scope(&conn, async |conn| -> crate::library::Result<i32> {
                if let Some(order) = input.order {
                    conn.execute(
                        "UPDATE category SET sort_order = sort_order + 1, version = CASE WHEN NOT is_syncing THEN version + 1 ELSE version END, last_modified_at = CASE WHEN NOT is_syncing THEN unixepoch() ELSE last_modified_at END WHERE sort_order >= ?1 AND user_id = ?2",
                        (i64::from(order), i64::from(user_id)),
                    )
                    .await?;
                }

                let order_val = input.order.unwrap_or(i32::MAX);
                let default_val = i64::from(input.default.unwrap_or(false));
                let inc_update = i64::from(include_or_exclude_value(
                    input.include_in_update.unwrap_or(IncludeOrExclude::Unset),
                ));
                let inc_download = i64::from(include_or_exclude_value(
                    input.include_in_download.unwrap_or(IncludeOrExclude::Unset),
                ));

                let rowid = conn
                    .execute_insert(
                        "INSERT INTO category (user_id, name, sort_order, is_default, include_in_update, include_in_download) VALUES (?, ?, ?, ?, ?, ?)",
                        (
                            i64::from(user_id),
                            input.name.as_str(),
                            i64::from(order_val),
                            default_val,
                            inc_update,
                            inc_download,
                        ),
                    )
                    .await?;

                let id = i32::try_from(rowid)
                    .map_err(|_| crate::library::Error::Invalid("Category id out of range".to_owned()))?;

                normalize_categories(conn, user_id).await?;

                Ok(id)
            })
            .await
            .map_err(|err| Error::new(format!("Failed to create category: {err}")))?;

            let category = select_category_by_id(&conn, id, Some(user_id))
                .await?
                .ok_or_else(|| Error::new(format!("Category not found: {id}")))?;

            Ok(Some(CreateCategoryPayload {
                client_mutation_id: input.client_mutation_id,
                category,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn delete_category(
        &self,
        ctx: &Context<'_>,
        input: DeleteCategoryInput,
    ) -> Result<Option<DeleteCategoryPayload>> {
        crate::graphql::errors::nullable_field(ctx, async {
            let user_id = require_user_id(ctx)?;
            let conn = db_connection(ctx).await?;

            let default_category_id = get_default_category_id(&conn, user_id)
                .await
                .map_err(|err| Error::new(format!("Failed to look up default category: {err}")))?;
            if default_category_id == Some(input.category_id) {
                return Ok(Some(DeleteCategoryPayload {
                    client_mutation_id: input.client_mutation_id,
                    category: None,
                    mangas: Vec::new(),
                }));
            }

            let category = select_category_by_id(&conn, input.category_id, Some(user_id)).await?;

            let manga_sql = format!(
                "SELECT {} FROM manga LEFT JOIN mangauser ON manga.id = mangauser.manga AND mangauser.user_id = ? INNER JOIN categorymanga ON manga.id = categorymanga.manga AND categorymanga.user_id = ? WHERE categorymanga.category = ?",
                MangaType::SELECT_COLUMNS
            );
            let mut manga_rows = conn
                .query(
                    &manga_sql,
                    (
                        i64::from(user_id),
                        i64::from(user_id),
                        i64::from(input.category_id),
                    ),
                )
                .await
                .map_err(|err| Error::new(format!("Failed to query category mangas: {err}")))?;
            let mut mangas = Vec::new();
            while let Some(row) = manga_rows
                .next()
                .await
                .map_err(|err| Error::new(format!("Failed to read manga row: {err}")))?
            {
                mangas.push(MangaType::from_row(&row).map_err(Error::from)?);
            }

            let mut uid_rows = conn
                .query(
                    "SELECT uid, is_default_category FROM category WHERE id = ? AND user_id = ? LIMIT 1",
                    (i64::from(input.category_id), i64::from(user_id)),
                )
                .await
                .map_err(|err| Error::new(format!("Failed to query category uid: {err}")))?;
            let deleted_uid = match uid_rows
                .next()
                .await
                .map_err(|err| Error::new(format!("Failed to read category uid: {err}")))?
            {
                Some(row) if row.get::<i64>(1).unwrap_or(0) == 0 => row.get::<i64>(0).unwrap_or(0),
                _ => 0,
            };
            drop(uid_rows);

            conn.execute(
                "DELETE FROM category WHERE id = ? AND user_id = ?",
                (i64::from(input.category_id), i64::from(user_id)),
            )
            .await
            .map_err(|err| Error::new(format!("Failed to delete category: {err}")))?;

            normalize_categories(&conn, user_id)
                .await
                .map_err(|err| Error::new(format!("Failed to normalize categories: {err}")))?;

            if deleted_uid != 0
                && let Some(sync) = ctx.data_opt::<std::sync::Arc<crate::syncyomi::SyncRuntime>>()
            {
                sync.record_category_deleted(user_id, deleted_uid).await;
            }

            Ok(Some(DeleteCategoryPayload {
                client_mutation_id: input.client_mutation_id,
                category,
                mangas,
            }))
        }.await)
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn update_manga_categories(
        &self,
        ctx: &Context<'_>,
        input: UpdateMangaCategoriesInput,
    ) -> Result<Option<UpdateMangaCategoriesPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                apply_update_mangas(&conn, user_id, &[input.id], &input.patch).await?;
                let manga = select_mangas_by_ids(&conn, user_id, &[input.id])
                    .await?
                    .into_iter()
                    .next()
                    .ok_or_else(|| Error::new(format!("Manga not found: {}", input.id)))?;
                Ok(Some(UpdateMangaCategoriesPayload {
                    client_mutation_id: input.client_mutation_id,
                    manga,
                }))
            }
            .await,
        )
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn update_mangas_categories(
        &self,
        ctx: &Context<'_>,
        input: UpdateMangasCategoriesInput,
    ) -> Result<Option<UpdateMangasCategoriesPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                apply_update_mangas(&conn, user_id, &input.ids, &input.patch).await?;
                let mangas = select_mangas_by_ids(&conn, user_id, &input.ids).await?;
                Ok(Some(UpdateMangasCategoriesPayload {
                    client_mutation_id: input.client_mutation_id,
                    mangas,
                }))
            }
            .await,
        )
    }
}
