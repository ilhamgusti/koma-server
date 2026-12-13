use std::collections::{BTreeMap, HashMap};

use crate::db::Connection;
use indexmap::IndexMap;

use crate::library::{
    Category, DEFAULT_CATEGORY_NAME, get_categories_meta_maps, get_category_list,
    modify_categories_metas, normalize_categories,
};

use super::{entries_to_map, map_to_entries};
use crate::backup::{BackupCategory, BackupFlags, Result, SyncRestoreMode};

pub async fn backup(
    conn: &Connection,
    user_id: i32,
    flags: BackupFlags,
) -> Result<Vec<BackupCategory>> {
    let mut rows = conn
        .query(
            "SELECT id, name, sort_order, flags, version, uid, last_modified_at \
             FROM category WHERE user_id = ?1 ORDER BY sort_order ASC",
            (user_id,),
        )
        .await?;

    let mut raw = Vec::new();
    let mut ids = Vec::new();
    while let Some(row) = rows.next().await? {
        let id = i32::try_from(row.get::<i64>(0)?).unwrap_or(0);
        ids.push(id);
        raw.push((
            id,
            row.get::<String>(1)?,
            i32::try_from(row.get::<i64>(2)?).unwrap_or(0),
            i32::try_from(row.get::<i64>(3)?).unwrap_or(0),
            row.get::<i64>(4)?,
            row.get::<i64>(5)?,
            row.get::<i64>(6)?,
        ));
    }

    let category_to_meta = if flags.include_client_data && !ids.is_empty() {
        get_categories_meta_maps(conn, user_id, &ids).await?
    } else {
        IndexMap::new()
    };

    let mut out = Vec::with_capacity(raw.len());
    for (id, name, order, cat_flags, version, uid, last_modified_at) in raw {
        let meta = category_to_meta.get(&id).map_or_default(|m| {
            let btree: BTreeMap<String, String> =
                m.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            map_to_entries(btree)
        });
        out.push(BackupCategory {
            name: Some(name),
            order: Some(order),
            flags: Some(cat_flags),
            version: Some(version),
            uid: Some(uid),
            last_modified_at: Some(last_modified_at),
            meta,
        });
    }
    Ok(out)
}

fn compute_ranks(backup_categories: &[BackupCategory]) -> Vec<i32> {
    let mut ranks = vec![0i32; backup_categories.len()];
    let mut non_default: Vec<(usize, i32)> = backup_categories
        .iter()
        .enumerate()
        .filter(|(_, cat)| {
            !cat.name
                .as_deref()
                .unwrap_or("")
                .eq_ignore_ascii_case(DEFAULT_CATEGORY_NAME)
        })
        .map(|(index, cat)| (index, cat.order.unwrap_or(0)))
        .collect();
    non_default.sort_by_key(|&(_, order)| order);
    for (rank, (index, _)) in non_default.into_iter().enumerate() {
        ranks[index] = i32::try_from(rank + 1).unwrap_or(i32::MAX);
    }
    ranks
}

async fn upsert_category_row(
    conn: &Connection,
    user_id: i32,
    backup_cat: &BackupCategory,
    rank: i32,
    next_order: &mut i32,
    db_cat: Option<&Category>,
    sync_mode: SyncRestoreMode,
) -> Result<i32> {
    let name = backup_cat.name.as_deref().unwrap_or("");
    let version = backup_cat.version.unwrap_or(0);
    let uid = backup_cat.uid.unwrap_or(0);
    let last_modified_at = backup_cat.last_modified_at.unwrap_or(0);
    let flags = backup_cat.flags.unwrap_or(0);

    if let Some(existing) = db_cat {
        if sync_mode == SyncRestoreMode::Adopt && version < existing.version {
            return Ok(existing.id);
        }
        let new_uid = if uid != 0 { uid } else { existing.uid };
        if sync_mode == SyncRestoreMode::Adopt || flags != 0 {
            conn.execute(
                "UPDATE category SET name = ?1, sort_order = ?2, version = ?3, uid = ?4, \
                 last_modified_at = ?5, flags = ?6, is_syncing = 1 WHERE id = ?7",
                (
                    name,
                    rank,
                    version,
                    new_uid,
                    last_modified_at,
                    flags,
                    existing.id,
                ),
            )
            .await?;
        } else {
            conn.execute(
                "UPDATE category SET name = ?1, sort_order = ?2, version = ?3, uid = ?4, \
                 last_modified_at = ?5, is_syncing = 1 WHERE id = ?6",
                (name, rank, version, new_uid, last_modified_at, existing.id),
            )
            .await?;
        }
        return Ok(existing.id);
    }

    let current_order = if sync_mode.is_sync() {
        rank
    } else {
        let o = *next_order;
        *next_order += 1;
        o
    };
    let is_syncing = i64::from(sync_mode.is_sync());
    let rowid = conn.execute_insert(
        "INSERT INTO category (name, sort_order, version, uid, last_modified_at, user_id, flags, is_syncing) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        (
            name,
            current_order,
            version,
            uid,
            last_modified_at,
            user_id,
            flags,
            is_syncing,
        ),
    )
    .await?;
    Ok(i32::try_from(rowid).unwrap_or(0))
}

pub async fn restore(
    conn: &Connection,
    user_id: i32,
    backup_categories: &[BackupCategory],
    sync_mode: SyncRestoreMode,
) -> Result<HashMap<i32, i32>> {
    let db_categories = get_category_list(conn, user_id, true).await?;
    let by_name: HashMap<&str, &Category> = db_categories
        .iter()
        .map(|cat| (cat.name.as_str(), cat))
        .collect();
    let by_uid: HashMap<i64, &Category> = db_categories.iter().map(|cat| (cat.uid, cat)).collect();

    let mut next_order = db_categories
        .iter()
        .map(|cat| cat.order)
        .max()
        .map_or(0, |max_order| max_order + 1);
    let ranks = compute_ranks(backup_categories);

    let mut category_ids = Vec::with_capacity(backup_categories.len());
    for (index, backup_cat) in backup_categories.iter().enumerate() {
        let uid = backup_cat.uid.unwrap_or(0);
        let name = backup_cat.name.as_deref().unwrap_or("");
        let db_cat = if uid != 0 {
            by_uid.get(&uid).copied()
        } else {
            None
        }
        .or_else(|| by_name.get(name).copied());

        let id = upsert_category_row(
            conn,
            user_id,
            backup_cat,
            ranks[index],
            &mut next_order,
            db_cat,
            sync_mode,
        )
        .await?;
        category_ids.push(id);
    }

    if sync_mode.is_sync() {
        conn.execute(
            "UPDATE category SET is_syncing = 1 WHERE user_id = ?1",
            (user_id,),
        )
        .await?;
    }
    normalize_categories(conn, user_id).await?;
    conn.execute(
        "UPDATE category SET is_syncing = 0 WHERE user_id = ?1 AND is_syncing = 1",
        (user_id,),
    )
    .await?;

    let mut meta_by_id: HashMap<i32, HashMap<String, String>> = HashMap::new();
    for (&cat_id, backup_cat) in category_ids.iter().zip(backup_categories.iter()) {
        if !backup_cat.meta.is_empty() {
            let map: HashMap<String, String> =
                entries_to_map(&backup_cat.meta).into_iter().collect();
            meta_by_id.insert(cat_id, map);
        }
    }
    if !meta_by_id.is_empty() {
        modify_categories_metas(conn, user_id, &meta_by_id).await?;
    }

    let mut mapping = HashMap::with_capacity(backup_categories.len());
    for (index, backup_cat) in backup_categories.iter().enumerate() {
        mapping.insert(backup_cat.order.unwrap_or(0), category_ids[index]);
    }
    Ok(mapping)
}
