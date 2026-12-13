use crate::backup::{BackupDeletedItem, BackupFlags};
use crate::db::{Connection, in_scope};
use crate::library::normalize_categories_raw;

use super::Error;
use super::protocol::DeletionItem;

pub async fn apply_deletions(
    conn: &Connection,
    user_id: i32,
    deletions: &[BackupDeletedItem],
    flags: BackupFlags,
) -> Result<(), Error> {
    if deletions.is_empty() {
        return Ok(());
    }
    for item in deletions {
        match item.kind.as_str() {
            "manga" if flags.include_manga => {
                apply_manga_tombstone(conn, user_id, &item.key, item.at, flags).await?;
            }
            "chapter" if flags.include_chapters => {
                apply_chapter_tombstone(conn, user_id, &item.key, item.at).await?;
            }
            "history" if flags.include_history => {
                apply_history_tombstone(conn, user_id, &item.key, item.at).await?;
            }
            "category" if flags.include_categories => {
                apply_category_tombstone(conn, user_id, &item.key, item.at).await?;
            }
            "tracking" if flags.include_tracking => {
                apply_tracking_tombstone(conn, user_id, &item.key).await?;
            }
            _ => {}
        }
    }
    Ok(())
}

pub async fn reapply_pending_tracker_unlinks(
    conn: &Connection,
    user_id: i32,
    pending: &[DeletionItem],
) -> Result<(), Error> {
    for item in pending {
        if item.kind == "tracking" {
            apply_tracking_tombstone(conn, user_id, &item.key).await?;
        }
    }
    Ok(())
}

fn parse_manga_key(key: &str) -> Option<(i64, &str)> {
    let (source_str, url) = key.split_once('|')?;
    let source_id = source_str.parse::<i64>().ok()?;
    Some((source_id, url))
}

fn parse_chapter_key(key: &str) -> Option<(i64, &str, &str)> {
    let (manga_part, chapter_url) = key.rsplit_once('\u{1f}')?;
    let (source_id, manga_url) = parse_manga_key(manga_part)?;
    Some((source_id, manga_url, chapter_url))
}

fn parse_tracking_key(key: &str) -> Option<(i64, &str, i32)> {
    let (manga_part, tracker_str) = key.rsplit_once('\u{1f}')?;
    let tracker_id = tracker_str.parse::<i32>().ok()?;
    let (source_id, manga_url) = parse_manga_key(manga_part)?;
    Some((source_id, manga_url, tracker_id))
}

async fn find_manga_id(
    conn: &Connection,
    source_id: i64,
    manga_url: &str,
) -> Result<Option<i32>, Error> {
    let mut rows = conn
        .query(
            "SELECT id FROM manga WHERE source = ?1 AND url = ?2 LIMIT 1",
            (source_id, manga_url),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    else {
        return Ok(None);
    };
    let id = row
        .get::<i64>(0)
        .map_err(|err| Error::Storage(err.to_string()))?;
    Ok(i32::try_from(id).ok())
}

async fn apply_manga_tombstone(
    conn: &Connection,
    user_id: i32,
    key: &str,
    at: i64,
    flags: BackupFlags,
) -> Result<(), Error> {
    let Some((source_id, manga_url)) = parse_manga_key(key) else {
        return Ok(());
    };
    let Some(manga_id) = find_manga_id(conn, source_id, manga_url).await? else {
        return Ok(());
    };
    let mut rows = conn
        .query(
            "SELECT last_modified_at FROM mangauser WHERE manga = ?1 AND user_id = ?2 LIMIT 1",
            (manga_id, user_id),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    else {
        return Ok(());
    };
    let local_modified = row
        .get::<i64>(0)
        .map_err(|err| Error::Storage(err.to_string()))?;
    drop(rows);
    if at > 0 && local_modified > at {
        return Ok(());
    }

    in_scope(conn, async |conn| {
        conn.execute(
            "UPDATE mangauser SET in_library = 0, is_syncing = 1 WHERE manga = ?1 AND user_id = ?2",
            (manga_id, user_id),
        )
        .await?;
        if flags.include_categories {
            conn.execute(
                "DELETE FROM categorymanga WHERE user_id = ?1 AND manga = ?2",
                (user_id, manga_id),
            )
            .await?;
        }
        if flags.include_tracking {
            conn.execute(
                "DELETE FROM trackrecord WHERE user_id = ?1 AND manga_id = ?2",
                (user_id, manga_id),
            )
            .await?;
        }
        clear_manga_chapters_on_delete(conn, user_id, manga_id, at, flags).await?;
        Ok::<(), turso::Error>(())
    })
    .await
    .map_err(|err| Error::Storage(err.to_string()))
}

async fn clear_manga_chapters_on_delete(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    at: i64,
    flags: BackupFlags,
) -> Result<(), turso::Error> {
    if flags.include_chapters && flags.include_history {
        conn.execute(
            "DELETE FROM chapteruser WHERE user_id = ?1 \
             AND chapter IN (SELECT id FROM chapter WHERE manga = ?2 AND COALESCE(is_downloaded, 0) = 0) \
             AND is_downloaded = 0 AND is_download_requested = 0 \
             AND (?3 <= 0 OR (last_modified_at <= ?3 AND last_read_at <= ?3))",
            (user_id, manga_id, at),
        )
        .await?;
    }
    if flags.include_chapters {
        conn.execute(
            "UPDATE chapteruser SET read = 0, bookmark = 0, last_page_read = 0, is_syncing = 1 \
             WHERE user_id = ?1 \
             AND chapter IN (SELECT id FROM chapter WHERE manga = ?2) \
             AND (?3 <= 0 OR last_modified_at <= ?3)",
            (user_id, manga_id, at),
        )
        .await?;
    }
    if flags.include_history {
        conn.execute(
            "UPDATE chapteruser SET last_read_at = 0, is_syncing = 1 \
             WHERE user_id = ?1 \
             AND chapter IN (SELECT id FROM chapter WHERE manga = ?2) \
             AND (?3 <= 0 OR last_read_at <= ?3)",
            (user_id, manga_id, at),
        )
        .await?;
    }
    Ok(())
}

async fn apply_chapter_tombstone(
    conn: &Connection,
    user_id: i32,
    key: &str,
    at: i64,
) -> Result<(), Error> {
    let Some((source_id, manga_url, chapter_url)) = parse_chapter_key(key) else {
        return Ok(());
    };
    let mut rows = conn
        .query(
            "SELECT c.id, COALESCE(c.is_downloaded, 0), c.manga FROM chapter c \
             INNER JOIN manga m ON m.id = c.manga \
             WHERE m.source = ?1 AND m.url = ?2 AND c.url = ?3 LIMIT 1",
            (source_id, manga_url, chapter_url),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    else {
        return Ok(());
    };
    let chapter_id = i32::try_from(
        row.get::<i64>(0)
            .map_err(|err| Error::Storage(err.to_string()))?,
    )
    .unwrap_or(0);
    let chapter_downloaded = row
        .get::<i64>(1)
        .map_err(|err| Error::Storage(err.to_string()))?
        != 0;
    let manga_id = i32::try_from(
        row.get::<i64>(2)
            .map_err(|err| Error::Storage(err.to_string()))?,
    )
    .unwrap_or(0);
    drop(rows);

    let mut cu_rows = conn
        .query(
            "SELECT last_modified_at, is_downloaded, is_download_requested \
             FROM chapteruser WHERE chapter = ?1 AND user_id = ?2 LIMIT 1",
            (chapter_id, user_id),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    if let Some(cu) = cu_rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    {
        let local_modified = cu
            .get::<i64>(0)
            .map_err(|err| Error::Storage(err.to_string()))?;
        let user_downloaded = cu
            .get::<i64>(1)
            .map_err(|err| Error::Storage(err.to_string()))?
            != 0;
        let user_download_requested = cu
            .get::<i64>(2)
            .map_err(|err| Error::Storage(err.to_string()))?
            != 0;
        if (at > 0 && local_modified > at) || user_downloaded || user_download_requested {
            return Ok(());
        }
    }
    drop(cu_rows);

    if chapter_downloaded {
        return Ok(());
    }

    in_scope(conn, async |conn| {
        conn.execute(
            "DELETE FROM chapteruser WHERE chapter = ?1 AND user_id = ?2 \
             AND is_downloaded = 0 AND is_download_requested = 0",
            (chapter_id, user_id),
        )
        .await?;
        let mut shared_rows = conn
            .query(
                "SELECT EXISTS(SELECT 1 FROM chapteruser WHERE chapter = ?1 AND user_id != ?2) \
                 OR EXISTS(SELECT 1 FROM mangauser WHERE manga = ?3 AND user_id != ?2 AND in_library = 1)",
                (chapter_id, user_id, manga_id),
            )
            .await?;
        let shared = shared_rows
            .next()
            .await?
            .is_some_and(|row| row.get::<i64>(0).unwrap_or(1) != 0);
        drop(shared_rows);
        if !shared {
            conn.execute(
                "DELETE FROM chapter WHERE id = ?1 AND COALESCE(is_downloaded, 0) = 0",
                (chapter_id,),
            )
            .await?;
        }
        Ok::<(), turso::Error>(())
    })
    .await
    .map_err(|err| Error::Storage(err.to_string()))
}

async fn apply_history_tombstone(
    conn: &Connection,
    user_id: i32,
    key: &str,
    at: i64,
) -> Result<(), Error> {
    let Some((source_id, manga_url, chapter_url)) = parse_chapter_key(key) else {
        return Ok(());
    };
    let mut rows = conn
        .query(
            "SELECT cu.id, cu.last_read_at FROM chapteruser cu \
             INNER JOIN chapter c ON c.id = cu.chapter \
             INNER JOIN manga m ON m.id = c.manga \
             WHERE cu.user_id = ?1 AND m.source = ?2 AND m.url = ?3 AND c.url = ?4 LIMIT 1",
            (user_id, source_id, manga_url, chapter_url),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    else {
        return Ok(());
    };
    let cu_id = row
        .get::<i64>(0)
        .map_err(|err| Error::Storage(err.to_string()))?;
    let last_read_at = row
        .get::<i64>(1)
        .map_err(|err| Error::Storage(err.to_string()))?;
    drop(rows);
    if at > 0 && last_read_at > at {
        return Ok(());
    }
    conn.execute(
        "UPDATE chapteruser SET last_read_at = 0, is_syncing = 1 WHERE id = ?1",
        (cu_id,),
    )
    .await
    .map_err(|err| Error::Storage(err.to_string()))?;
    Ok(())
}

async fn apply_category_tombstone(
    conn: &Connection,
    user_id: i32,
    key: &str,
    at: i64,
) -> Result<(), Error> {
    let Some(uid_str) = key.strip_prefix("uid:") else {
        return Ok(());
    };
    let Ok(uid) = uid_str.parse::<i64>() else {
        return Ok(());
    };
    if uid == 0 {
        return Ok(());
    }
    let mut rows = conn
        .query(
            "SELECT id, last_modified_at FROM category \
             WHERE user_id = ?1 AND uid = ?2 AND is_default_category = 0 LIMIT 1",
            (user_id, uid),
        )
        .await
        .map_err(|err| Error::Storage(err.to_string()))?;
    let Some(row) = rows
        .next()
        .await
        .map_err(|err| Error::Storage(err.to_string()))?
    else {
        return Ok(());
    };
    let cat_id = i32::try_from(
        row.get::<i64>(0)
            .map_err(|err| Error::Storage(err.to_string()))?,
    )
    .unwrap_or(0);
    let local_modified = row
        .get::<i64>(1)
        .map_err(|err| Error::Storage(err.to_string()))?;
    drop(rows);
    if at > 0 && local_modified > at {
        return Ok(());
    }

    in_scope(conn, async |conn| {
        conn.execute(
            "UPDATE mangauser SET is_syncing = 1 WHERE user_id = ?1 \
             AND manga IN (SELECT manga FROM categorymanga WHERE category = ?2 AND user_id = ?1)",
            (user_id, cat_id),
        )
        .await?;
        conn.execute(
            "UPDATE category SET is_syncing = 1 WHERE user_id = ?1",
            (user_id,),
        )
        .await?;
        conn.execute(
            "DELETE FROM category WHERE id = ?1 AND user_id = ?2",
            (cat_id, user_id),
        )
        .await?;
        normalize_categories_raw(conn, user_id)
            .await
            .map_err(|err| turso::Error::Error(err.to_string()))?;
        Ok::<(), turso::Error>(())
    })
    .await
    .map_err(|err| Error::Storage(err.to_string()))
}

async fn apply_tracking_tombstone(conn: &Connection, user_id: i32, key: &str) -> Result<(), Error> {
    let Some((source_id, manga_url, tracker_id)) = parse_tracking_key(key) else {
        return Ok(());
    };
    let Some(manga_id) = find_manga_id(conn, source_id, manga_url).await? else {
        return Ok(());
    };
    in_scope(conn, async |conn| {
        conn.execute(
            "UPDATE mangauser SET is_syncing = 1 WHERE manga = ?1 AND user_id = ?2",
            (manga_id, user_id),
        )
        .await?;
        conn.execute(
            "DELETE FROM trackrecord WHERE user_id = ?1 AND manga_id = ?2 AND sync_id = ?3",
            (user_id, manga_id, tracker_id),
        )
        .await?;
        Ok::<(), turso::Error>(())
    })
    .await
    .map_err(|err| Error::Storage(err.to_string()))
}
