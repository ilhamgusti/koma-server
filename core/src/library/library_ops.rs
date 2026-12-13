use std::time::{SystemTime, UNIX_EPOCH};

use crate::db::Connection;

use super::category::default_categories_for_user;
use super::{Result, in_scope};

fn now_epoch_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            i64::try_from(duration.as_secs()).unwrap_or(i64::MAX)
        })
}

async fn manga_in_library(conn: &Connection, user_id: i32, manga_id: i32) -> Result<bool> {
    let mut rows = conn
        .query(
            "SELECT EXISTS(SELECT 1 FROM mangauser \
             WHERE manga = ? AND user_id = ? AND in_library = 1)",
            (manga_id, user_id),
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(super::model::integer(&row, 0)? != 0),
        None => Ok(false),
    }
}

async fn manga_has_categories(conn: &Connection, manga_id: i32) -> Result<bool> {
    let mut rows = conn
        .query(
            "SELECT EXISTS(SELECT 1 FROM categorymanga WHERE manga = ?)",
            (manga_id,),
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(super::model::integer(&row, 0)? != 0),
        None => Ok(false),
    }
}

pub async fn add_manga_to_library(conn: &Connection, user_id: i32, manga_id: i32) -> Result<()> {
    if manga_in_library(conn, user_id, manga_id).await? {
        return Ok(());
    }
    in_scope(conn, async |conn| {
        add_manga_to_library_inner(conn, user_id, manga_id).await
    })
    .await
}

async fn add_manga_to_library_inner(conn: &Connection, user_id: i32, manga_id: i32) -> Result<()> {
    let default_categories = default_categories_for_user(conn, user_id).await?;
    let has_categories = manga_has_categories(conn, manga_id).await?;
    let now = now_epoch_seconds();
    conn.execute(
        "INSERT INTO mangauser (manga, user_id, in_library, in_library_at, version, last_modified_at) \
         VALUES (?1, ?2, 1, ?3, 1, unixepoch()) \
         ON CONFLICT (manga, user_id) DO UPDATE SET \
         in_library = 1, \
         in_library_at = excluded.in_library_at, \
         version = CASE WHEN NOT mangauser.is_syncing AND (mangauser.in_library IS NOT 1 OR mangauser.in_library_at IS NOT excluded.in_library_at) THEN mangauser.version + 1 ELSE mangauser.version END, \
         last_modified_at = CASE WHEN NOT mangauser.is_syncing AND (mangauser.in_library IS NOT 1 OR mangauser.in_library_at IS NOT excluded.in_library_at) THEN unixepoch() ELSE mangauser.last_modified_at END",
        (manga_id, user_id, now),
    )
    .await?;
    if !has_categories {
        for category_id in default_categories {
            conn.execute(
                "INSERT INTO categorymanga (category, manga, user_id) VALUES (?, ?, ?) \
                 ON CONFLICT (user_id, category, manga) DO NOTHING",
                (category_id, manga_id, user_id),
            )
            .await?;
        }
    }
    Ok(())
}

pub async fn remove_manga_from_library(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
) -> Result<()> {
    if !manga_in_library(conn, user_id, manga_id).await? {
        return Ok(());
    }
    in_scope(conn, async |conn| {
        remove_manga_from_library_inner(conn, user_id, manga_id).await
    })
    .await
}

async fn remove_manga_from_library_inner(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
) -> Result<()> {
    conn.execute(
        "UPDATE mangauser SET \
         in_library = 0, \
         version = CASE WHEN NOT is_syncing AND in_library IS NOT 0 THEN version + 1 ELSE version END, \
         last_modified_at = CASE WHEN NOT is_syncing AND in_library IS NOT 0 THEN unixepoch() ELSE last_modified_at END \
         WHERE user_id = ?1 AND manga = ?2",
        (user_id, manga_id),
    )
    .await?;
    Ok(())
}
