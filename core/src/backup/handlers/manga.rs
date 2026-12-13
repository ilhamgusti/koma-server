use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::hash::BuildHasher;
use std::time::{SystemTime, UNIX_EPOCH};

use prost::bytes::Bytes;
use turso::Value;

use crate::db::Connection;
use crate::track::Trackers;

use super::{entries_to_map, map_to_entries};
use crate::backup::{
    BackupChapter, BackupFlags, BackupHistory, BackupManga, BackupTracking, Error, Result,
    SyncRestoreMode, UpdateStrategy,
};

const CHAPTER_BATCH_SIZE: usize = 64;

fn now_epoch_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(0))
}

fn update_strategy_to_proto(name: &str) -> i32 {
    if name == "ONLY_FETCH_ONCE" {
        UpdateStrategy::OnlyFetchOnce as i32
    } else {
        UpdateStrategy::AlwaysUpdate as i32
    }
}

fn update_strategy_to_db(value: i32) -> &'static str {
    match UpdateStrategy::try_from(value).ok() {
        Some(UpdateStrategy::OnlyFetchOnce) => "ONLY_FETCH_ONCE",
        _ => "ALWAYS_UPDATE",
    }
}

fn memo_to_bytes(memo: String) -> Bytes {
    if memo == "{}" {
        Bytes::from_static(b"{}")
    } else {
        Bytes::from(memo.into_bytes())
    }
}

fn validate_memo_json(bytes: Option<&[u8]>) -> Result<&str> {
    let Some(raw) = bytes else {
        return Ok("{}");
    };
    if raw.is_empty() || raw == b"{}" {
        return Ok("{}");
    }
    let text = std::str::from_utf8(raw)
        .map_err(|err| Error::Invalid(format!("invalid memo utf8: {err}")))?;
    let parsed: serde_json::Value = serde_json::from_str(text)?;
    if !parsed.is_object() {
        return Err(Error::Invalid("memo must be a JSON object".to_owned()));
    }
    Ok(text)
}

fn opt_text(value: Option<&str>) -> Value {
    value.map_or(Value::Null, |s| Value::Text(s.to_owned()))
}

async fn modify_manga_metas(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    meta: &BTreeMap<String, String>,
) -> Result<()> {
    for (key, value) in meta {
        conn.execute(
            "INSERT INTO mangameta (meta_key, value, manga_ref, user_id) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (user_id, manga_ref, meta_key) DO UPDATE SET value = excluded.value",
            (key.as_str(), value.as_str(), manga_id, user_id),
        )
        .await?;
    }
    Ok(())
}

async fn modify_chapter_metas(
    conn: &Connection,
    user_id: i32,
    chapter_id: i32,
    meta: &BTreeMap<String, String>,
) -> Result<()> {
    for (key, value) in meta {
        conn.execute(
            "INSERT INTO chaptermeta (meta_key, value, chapter_ref, user_id) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (user_id, chapter_ref, meta_key) DO UPDATE SET value = excluded.value",
            (key.as_str(), value.as_str(), chapter_id, user_id),
        )
        .await?;
    }
    Ok(())
}

struct BackupChapterRow {
    id: i32,
    url: String,
    name: String,
    scanlator: Option<String>,
    date_upload: i64,
    chapter_number: f64,
    source_order: i32,
    fetched_at: i64,
    memo: String,
    read: bool,
    bookmark: bool,
    last_page_read: i32,
    last_read_at: i64,
    last_modified_at: i64,
    version: i64,
}

fn placeholders(count: usize) -> String {
    std::iter::repeat_n("?", count)
        .collect::<Vec<_>>()
        .join(",")
}

async fn selected_rows(
    conn: &Connection,
    sql: &str,
    user_id: i32,
    ids: &[i32],
) -> Result<crate::db::Rows> {
    let params = std::iter::once(user_id)
        .chain(ids.iter().copied())
        .map(|id| Value::Integer(i64::from(id)));
    Ok(conn.query(sql, turso::params_from_iter(params)).await?)
}

async fn load_manga_metas(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
) -> Result<HashMap<i32, BTreeMap<String, String>>> {
    let mut map: HashMap<i32, BTreeMap<String, String>> = HashMap::new();
    for chunk in ids.chunks(500) {
        let placeholders = placeholders(chunk.len());
        let sql = format!(
            "SELECT manga_ref, meta_key, value FROM mangameta WHERE user_id = ?1 AND manga_ref IN ({placeholders})"
        );
        let mut rows = selected_rows(conn, &sql, user_id, chunk).await?;
        while let Some(row) = rows.next().await? {
            let manga_id = i32::try_from(row.get::<i64>(0)?).unwrap_or(0);
            map.entry(manga_id)
                .or_default()
                .insert(row.get::<String>(1)?, row.get::<String>(2)?);
        }
    }
    Ok(map)
}

async fn load_chapter_metas(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
) -> Result<HashMap<i32, BTreeMap<String, String>>> {
    let mut map: HashMap<i32, BTreeMap<String, String>> = HashMap::new();
    for chunk in ids.chunks(500) {
        let placeholders = placeholders(chunk.len());
        let sql = format!(
            "SELECT chapter_ref, meta_key, value FROM chaptermeta WHERE user_id = ?1 AND chapter_ref IN (SELECT id FROM chapter WHERE manga IN ({placeholders}))"
        );
        let mut rows = selected_rows(conn, &sql, user_id, chunk).await?;
        while let Some(row) = rows.next().await? {
            let chapter_id = i32::try_from(row.get::<i64>(0)?).unwrap_or(0);
            map.entry(chapter_id)
                .or_default()
                .insert(row.get::<String>(1)?, row.get::<String>(2)?);
        }
    }
    Ok(map)
}

async fn load_chapters_by_manga(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
) -> Result<HashMap<i32, Vec<BackupChapterRow>>> {
    let mut map: HashMap<i32, Vec<BackupChapterRow>> = HashMap::new();
    for chunk in ids.chunks(500) {
        let placeholders = placeholders(chunk.len());
        let sql = format!(
            "SELECT c.manga, c.id, c.url, c.name, c.scanlator, c.date_upload, c.chapter_number, \
             c.source_order, c.fetched_at, c.memo, \
             COALESCE(cu.read, 0), COALESCE(cu.bookmark, 0), COALESCE(cu.last_page_read, 0), \
             COALESCE(cu.last_read_at, 0), COALESCE(cu.last_modified_at, 0), COALESCE(cu.version, 0) \
             FROM chapter c \
             INNER JOIN mangauser mu ON mu.manga = c.manga AND mu.user_id = ?1 \
             LEFT JOIN chapteruser cu ON cu.chapter = c.id AND cu.user_id = ?1 \
             WHERE c.manga IN ({placeholders}) ORDER BY c.manga, c.source_order DESC"
        );
        let mut rows = selected_rows(conn, &sql, user_id, chunk).await?;
        while let Some(row) = rows.next().await? {
            let manga_id = i32::try_from(row.get::<i64>(0)?).unwrap_or(0);
            map.entry(manga_id).or_default().push(BackupChapterRow {
                id: i32::try_from(row.get::<i64>(1)?).unwrap_or(0),
                url: row.get::<String>(2)?,
                name: row.get::<String>(3)?,
                scanlator: row.get::<Option<String>>(4)?,
                date_upload: row.get::<i64>(5)?,
                chapter_number: row.get::<f64>(6)?,
                source_order: i32::try_from(row.get::<i64>(7)?).unwrap_or(0),
                fetched_at: row.get::<i64>(8)?,
                memo: row.get::<String>(9)?,
                read: row.get::<i64>(10)? != 0,
                bookmark: row.get::<i64>(11)? != 0,
                last_page_read: i32::try_from(row.get::<i64>(12)?).unwrap_or(0),
                last_read_at: row.get::<i64>(13)?,
                last_modified_at: row.get::<i64>(14)?,
                version: row.get::<i64>(15)?,
            });
        }
    }
    Ok(map)
}

async fn load_manga_categories(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
) -> Result<HashMap<i32, Vec<i32>>> {
    let mut map: HashMap<i32, Vec<i32>> = HashMap::new();
    for chunk in ids.chunks(500) {
        let placeholders = placeholders(chunk.len());
        let sql = format!(
            "SELECT cm.manga, c.sort_order \
             FROM categorymanga cm \
             INNER JOIN category c ON cm.category = c.id \
             WHERE c.user_id = ?1 AND cm.manga IN ({placeholders}) \
             ORDER BY c.sort_order ASC"
        );
        let mut rows = selected_rows(conn, &sql, user_id, chunk).await?;
        while let Some(row) = rows.next().await? {
            let manga_id = i32::try_from(row.get::<i64>(0)?).unwrap_or(0);
            let sort_order = i32::try_from(row.get::<i64>(1)?).unwrap_or(0);
            map.entry(manga_id).or_default().push(sort_order);
        }
    }
    Ok(map)
}

async fn load_tracks_by_manga(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
) -> Result<HashMap<i32, Vec<BackupTracking>>> {
    let mut map: HashMap<i32, Vec<BackupTracking>> = HashMap::new();
    for chunk in ids.chunks(500) {
        let placeholders = placeholders(chunk.len());
        let sql = format!(
            "SELECT manga_id, sync_id, library_id, remote_id, title, last_chapter_read, \
             total_chapters, score, status, start_date, finish_date, remote_url, private \
             FROM trackrecord WHERE user_id = ?1 AND manga_id IN ({placeholders})"
        );
        let mut rows = selected_rows(conn, &sql, user_id, chunk).await?;
        while let Some(row) = rows.next().await? {
            let manga_id = i32::try_from(row.get::<i64>(0)?).unwrap_or(0);
            #[expect(
                clippy::cast_possible_truncation,
                reason = "last_chapter_read and score are stored as REAL and serialized as protobuf float32"
            )]
            let (last_chapter_read, score) = (row.get::<f64>(5)? as f32, row.get::<f64>(7)? as f32);
            map.entry(manga_id).or_default().push(BackupTracking {
                sync_id: Some(i32::try_from(row.get::<i64>(1)?).unwrap_or(0)),
                library_id: Some(row.get::<Option<i64>>(2)?.unwrap_or(0)),
                media_id_int: Some(0),
                tracking_url: Some(row.get::<String>(11)?),
                title: Some(row.get::<String>(4)?),
                last_chapter_read: Some(last_chapter_read),
                total_chapters: Some(i32::try_from(row.get::<i64>(6)?).unwrap_or(0)),
                score: Some(score),
                status: Some(i32::try_from(row.get::<i64>(8)?).unwrap_or(0)),
                started_reading_date: Some(row.get::<i64>(9)?),
                finished_reading_date: Some(row.get::<i64>(10)?),
                r#private: Some(row.get::<i64>(12)? != 0),
                media_id: Some(row.get::<i64>(3)?),
            });
        }
    }
    Ok(map)
}

fn build_chapters_and_history(
    raw: Vec<BackupChapterRow>,
    chapter_metas: &mut HashMap<i32, BTreeMap<String, String>>,
    flags: BackupFlags,
) -> (Vec<BackupChapter>, Vec<BackupHistory>) {
    let total = i32::try_from(raw.len()).unwrap_or(0);
    let mut chapters = if flags.include_chapters {
        Vec::with_capacity(raw.len())
    } else {
        Vec::new()
    };
    let mut history = Vec::new();
    for ch in raw {
        let needs_history = flags.include_history && ch.last_read_at > 0;
        if flags.include_chapters {
            let meta = if flags.include_client_data {
                chapter_metas.remove(&ch.id).map_or_default(map_to_entries)
            } else {
                Vec::new()
            };
            #[expect(
                clippy::cast_possible_truncation,
                reason = "chapter_number is stored as REAL and serialized as protobuf float32"
            )]
            let chapter_number_f32 = ch.chapter_number as f32;
            if needs_history {
                history.push(BackupHistory {
                    url: Some(ch.url.clone()),
                    last_read: Some(ch.last_read_at.saturating_mul(1000)),
                });
            }
            chapters.push(BackupChapter {
                url: Some(ch.url),
                name: Some(ch.name),
                scanlator: ch.scanlator,
                read: ch.read,
                bookmark: ch.bookmark,
                last_page_read: ch.last_page_read,
                date_fetch: ch.fetched_at.saturating_mul(1000),
                date_upload: ch.date_upload,
                chapter_number: Some(chapter_number_f32),
                source_order: total.wrapping_sub(ch.source_order),
                last_modified_at: ch.last_modified_at.max(ch.fetched_at),
                version: ch.version,
                memo: Some(memo_to_bytes(ch.memo)),
                meta,
            });
        } else if needs_history {
            history.push(BackupHistory {
                url: Some(ch.url),
                last_read: Some(ch.last_read_at.saturating_mul(1000)),
            });
        }
    }
    (chapters, history)
}

struct BackupMangaRow {
    id: i32,
    source: i64,
    url: String,
    title: String,
    artist: Option<String>,
    author: Option<String>,
    description: Option<String>,
    genre: Option<String>,
    status: i32,
    thumbnail_url: Option<String>,
    update_strategy: String,
    initialized: bool,
    memo: String,
    in_library: bool,
    in_library_at: i64,
    viewer: i32,
    viewer_flags: Option<i32>,
    chapter_flags: i32,
    last_modified_at: i64,
    version: i64,
}

async fn query_backup_manga_rows(
    conn: &Connection,
    user_id: i32,
    since: Option<i64>,
    removed_since: Option<i64>,
) -> Result<Vec<BackupMangaRow>> {
    let since_val = since.unwrap_or(-1);
    let has_since = i64::from(since.is_some());
    let removed_val = removed_since.unwrap_or(-1);
    let has_removed = i64::from(removed_since.is_some());

    let mut rows = conn
        .query(
            "SELECT m.id, m.source, m.url, m.title, m.artist, m.author, m.description, m.genre, \
             m.status, m.thumbnail_url, m.update_strategy, m.initialized, m.memo, \
             mu.in_library, mu.in_library_at, mu.viewer, mu.viewer_flags, mu.chapter_flags, \
             mu.last_modified_at, mu.version \
             FROM manga m \
             INNER JOIN mangauser mu ON mu.manga = m.id AND mu.user_id = ?1 \
             WHERE (mu.in_library = 1 AND (?2 = 0 OR mu.last_modified_at >= ?3 OR EXISTS ( \
                 SELECT 1 FROM chapter c \
                 LEFT JOIN chapteruser cu ON cu.chapter = c.id AND cu.user_id = ?1 \
                 WHERE c.manga = m.id AND (COALESCE(cu.last_modified_at, 0) >= ?3 OR COALESCE(cu.last_read_at, 0) >= ?3 OR c.fetched_at >= ?3) \
             ))) OR (?4 = 1 AND mu.in_library = 0 AND mu.in_library_at > 0 AND mu.last_modified_at >= ?5)",
            (user_id, has_since, since_val, has_removed, removed_val),
        )
        .await?;

    let mut raw = Vec::new();
    while let Some(row) = rows.next().await? {
        raw.push(BackupMangaRow {
            id: i32::try_from(row.get::<i64>(0)?).unwrap_or(0),
            source: row.get::<i64>(1)?,
            url: row.get::<String>(2)?,
            title: row.get::<String>(3)?,
            artist: row.get::<Option<String>>(4)?,
            author: row.get::<Option<String>>(5)?,
            description: row.get::<Option<String>>(6)?,
            genre: row.get::<Option<String>>(7)?,
            status: i32::try_from(row.get::<i64>(8)?).unwrap_or(0),
            thumbnail_url: row.get::<Option<String>>(9)?,
            update_strategy: row.get::<String>(10)?,
            initialized: row.get::<i64>(11)? != 0,
            memo: row.get::<String>(12)?,
            in_library: row.get::<i64>(13)? != 0,
            in_library_at: row.get::<i64>(14)?,
            viewer: i32::try_from(row.get::<i64>(15)?).unwrap_or(0),
            viewer_flags: row
                .get::<Option<i64>>(16)?
                .and_then(|v| i32::try_from(v).ok()),
            chapter_flags: i32::try_from(row.get::<i64>(17)?).unwrap_or(0),
            last_modified_at: row.get::<i64>(18)?,
            version: row.get::<i64>(19)?,
        });
    }
    Ok(raw)
}

pub async fn backup(
    conn: &Connection,
    user_id: i32,
    flags: BackupFlags,
    since: Option<i64>,
    removed_since: Option<i64>,
) -> Result<Vec<BackupManga>> {
    if !flags.include_manga {
        return Ok(Vec::new());
    }

    let raw = query_backup_manga_rows(conn, user_id, since, removed_since).await?;
    if raw.is_empty() {
        return Ok(Vec::new());
    }

    let ids: Vec<_> = raw.iter().map(|row| row.id).collect();
    let mut manga_metas = if flags.include_client_data {
        load_manga_metas(conn, user_id, &ids).await?
    } else {
        HashMap::new()
    };
    let mut chapters_by_manga = if flags.include_chapters || flags.include_history {
        load_chapters_by_manga(conn, user_id, &ids).await?
    } else {
        HashMap::new()
    };
    let mut chapter_metas = if flags.include_chapters && flags.include_client_data {
        load_chapter_metas(conn, user_id, &ids).await?
    } else {
        HashMap::new()
    };
    let mut categories_by_manga = if flags.include_categories {
        load_manga_categories(conn, user_id, &ids).await?
    } else {
        HashMap::new()
    };
    let mut tracks_by_manga = if flags.include_tracking {
        load_tracks_by_manga(conn, user_id, &ids).await?
    } else {
        HashMap::new()
    };

    let mut out = Vec::with_capacity(raw.len());
    for row in raw {
        let meta = if flags.include_client_data {
            manga_metas.remove(&row.id).map_or_default(map_to_entries)
        } else {
            Vec::new()
        };
        let (chapters, history) = if flags.include_chapters || flags.include_history {
            let raw_chapters = chapters_by_manga.remove(&row.id).unwrap_or_default();
            build_chapters_and_history(raw_chapters, &mut chapter_metas, flags)
        } else {
            (Vec::new(), Vec::new())
        };
        let categories = if flags.include_categories {
            categories_by_manga.remove(&row.id).unwrap_or_default()
        } else {
            Vec::new()
        };
        let tracking = if flags.include_tracking {
            tracks_by_manga.remove(&row.id).unwrap_or_default()
        } else {
            Vec::new()
        };

        out.push(BackupManga {
            source: Some(row.source),
            url: Some(row.url),
            title: Some(row.title),
            artist: row.artist,
            author: row.author,
            description: row.description,
            genre: row
                .genre
                .map_or_default(|g| g.split(", ").map(String::from).collect()),
            status: row.status,
            thumbnail_url: row.thumbnail_url,
            date_added: row.in_library_at.saturating_mul(1000),
            viewer: row.viewer,
            chapters,
            categories,
            tracking,
            favorite: Some(row.in_library),
            chapter_flags: row.chapter_flags,
            viewer_flags: row.viewer_flags,
            history,
            update_strategy: update_strategy_to_proto(&row.update_strategy),
            last_modified_at: row.last_modified_at,
            version: row.version,
            initialized: row.initialized,
            memo: Some(memo_to_bytes(row.memo)),
            meta,
        });
    }
    Ok(out)
}

#[derive(Clone)]
pub(crate) struct ExistingManga {
    id: i32,
    artist: Option<String>,
    author: Option<String>,
    description: Option<String>,
    genre: Option<String>,
    thumbnail_url: Option<String>,
    initialized: bool,
    in_library: bool,
    version: i64,
}

pub(crate) async fn preload_existing_manga(
    conn: &Connection,
    user_id: i32,
) -> Result<HashMap<(i64, String), ExistingManga>> {
    let mut rows = conn
        .query(
            "SELECT m.id, m.source, m.url, m.artist, m.author, m.description, m.genre, \
             m.thumbnail_url, m.initialized, COALESCE(mu.in_library, 0), COALESCE(mu.version, 0) \
             FROM manga m \
             LEFT JOIN mangauser mu ON mu.manga = m.id AND mu.user_id = ?1",
            (user_id,),
        )
        .await?;
    let mut map = HashMap::new();
    while let Some(row) = rows.next().await? {
        let source = row.get::<i64>(1)?;
        let url = row.get::<String>(2)?;
        map.entry((source, url)).or_insert(ExistingManga {
            id: i32::try_from(row.get::<i64>(0)?).unwrap_or(0),
            artist: row.get::<Option<String>>(3)?,
            author: row.get::<Option<String>>(4)?,
            description: row.get::<Option<String>>(5)?,
            genre: row.get::<Option<String>>(6)?,
            thumbnail_url: row.get::<Option<String>>(7)?,
            initialized: row.get::<i64>(8)? != 0,
            in_library: row.get::<i64>(9)? != 0,
            version: row.get::<i64>(10)?,
        });
    }
    Ok(map)
}

pub(crate) async fn load_default_category_id(
    conn: &Connection,
    user_id: i32,
) -> Result<Option<i32>> {
    let mut rows = conn
        .query(
            "SELECT id FROM category WHERE user_id = ?1 AND is_default = 1 LIMIT 1",
            (user_id,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(i32::try_from(row.get::<i64>(0)?).unwrap_or(0)))
}

async fn find_existing_manga(
    conn: &Connection,
    user_id: i32,
    url: &str,
    source: i64,
) -> Result<Option<ExistingManga>> {
    let mut rows = conn
        .query(
            "SELECT m.id, m.artist, m.author, m.description, m.genre, m.thumbnail_url, m.initialized, \
             COALESCE(mu.in_library, 0), COALESCE(mu.version, 0) \
             FROM manga m \
             LEFT JOIN mangauser mu ON mu.manga = m.id AND mu.user_id = ?1 \
             WHERE m.url = ?2 AND m.source = ?3 LIMIT 1",
            (user_id, url, source),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(ExistingManga {
        id: i32::try_from(row.get::<i64>(0)?).unwrap_or(0),
        artist: row.get::<Option<String>>(1)?,
        author: row.get::<Option<String>>(2)?,
        description: row.get::<Option<String>>(3)?,
        genre: row.get::<Option<String>>(4)?,
        thumbnail_url: row.get::<Option<String>>(5)?,
        initialized: row.get::<i64>(6)? != 0,
        in_library: row.get::<i64>(7)? != 0,
        version: row.get::<i64>(8)?,
    }))
}

async fn update_existing_manga_row(
    conn: &Connection,
    existing: &ExistingManga,
    manga: &BackupManga,
    now: i64,
    strategy: &str,
    memo: &str,
) -> Result<ExistingManga> {
    let cover_changed =
        manga.thumbnail_url.is_some() && manga.thumbnail_url != existing.thumbnail_url;
    let genre = if manga.genre.is_empty() {
        existing.genre.clone()
    } else {
        Some(manga.genre.join(", "))
    };
    let artist = manga.artist.clone().or_else(|| existing.artist.clone());
    let author = manga.author.clone().or_else(|| existing.author.clone());
    let description = manga
        .description
        .clone()
        .or_else(|| existing.description.clone());
    let thumbnail_url = manga
        .thumbnail_url
        .clone()
        .or_else(|| existing.thumbnail_url.clone());
    let initialized = existing.initialized || manga.description.is_some();
    if cover_changed {
        conn.execute(
            "UPDATE manga SET artist = ?1, author = ?2, description = ?3, genre = ?4, \
             status = ?5, thumbnail_url = ?6, thumbnail_url_last_fetched = ?7, \
             update_strategy = ?8, initialized = ?9, memo = ?10 WHERE id = ?11",
            (
                artist.as_deref(),
                author.as_deref(),
                description.as_deref(),
                genre.as_deref(),
                manga.status,
                thumbnail_url.as_deref(),
                now,
                strategy,
                i64::from(initialized),
                memo,
                existing.id,
            ),
        )
        .await?;
    } else {
        conn.execute(
            "UPDATE manga SET artist = ?1, author = ?2, description = ?3, genre = ?4, \
             status = ?5, thumbnail_url = ?6, update_strategy = ?7, initialized = ?8, \
             memo = ?9 WHERE id = ?10",
            (
                artist.as_deref(),
                author.as_deref(),
                description.as_deref(),
                genre.as_deref(),
                manga.status,
                thumbnail_url.as_deref(),
                strategy,
                i64::from(initialized),
                memo,
                existing.id,
            ),
        )
        .await?;
    }
    Ok(ExistingManga {
        id: existing.id,
        artist,
        author,
        description,
        genre,
        thumbnail_url,
        initialized,
        in_library: existing.in_library,
        version: existing.version,
    })
}

async fn insert_new_manga_row(
    conn: &Connection,
    manga: &BackupManga,
    now: i64,
    strategy: &str,
    memo: &str,
) -> Result<ExistingManga> {
    let genre = manga.genre.join(", ");
    let initialized = manga.description.is_some();
    let rowid = conn
        .execute_insert(
            "INSERT INTO manga (url, title, artist, author, description, genre, status, \
             thumbnail_url, thumbnail_url_last_fetched, update_strategy, source, initialized, memo) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            (
                manga.url.as_deref().unwrap_or(""),
                manga.title.as_deref().unwrap_or(""),
                manga.artist.as_deref(),
                manga.author.as_deref(),
                manga.description.as_deref(),
                genre.as_str(),
                manga.status,
                manga.thumbnail_url.as_deref(),
                now,
                strategy,
                manga.source.unwrap_or(0),
                i64::from(initialized),
                memo,
            ),
        )
        .await?;
    Ok(ExistingManga {
        id: i32::try_from(rowid).unwrap_or(0),
        artist: manga.artist.clone(),
        author: manga.author.clone(),
        description: manga.description.clone(),
        genre: Some(genre),
        thumbnail_url: manga.thumbnail_url.clone(),
        initialized,
        in_library: false,
        version: 0,
    })
}

async fn upsert_manga_and_user(
    conn: &Connection,
    user_id: i32,
    manga: &BackupManga,
    db_manga: Option<&ExistingManga>,
    keep_local: bool,
    sync_mode: SyncRestoreMode,
) -> Result<ExistingManga> {
    let now = now_epoch_seconds();
    let memo = validate_memo_json(manga.memo.as_deref())?;
    let strategy = update_strategy_to_db(manga.update_strategy);

    let mut updated = if let Some(existing) = db_manga {
        if keep_local {
            existing.clone()
        } else {
            update_existing_manga_row(conn, existing, manga, now, strategy, memo).await?
        }
    } else {
        insert_new_manga_row(conn, manga, now, strategy, memo).await?
    };

    if !keep_local {
        let (in_library, version) =
            upsert_manga_user(conn, user_id, updated.id, manga, db_manga, sync_mode, now).await?;
        updated.in_library = in_library;
        updated.version = version;
    }
    Ok(updated)
}

async fn upsert_manga_user(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    manga: &BackupManga,
    db_manga: Option<&ExistingManga>,
    sync_mode: SyncRestoreMode,
    now: i64,
) -> Result<(bool, i64)> {
    let favorite = manga.favorite.unwrap_or(true);
    let in_library = if sync_mode == SyncRestoreMode::Adopt {
        favorite
    } else {
        db_manga.is_some_and(|m| m.in_library) || favorite
    };
    let in_library_at = manga.date_added / 1000;
    let viewer = manga.viewer;
    let chapter_flags = manga.chapter_flags;
    let (last_modified_at, version) = if sync_mode == SyncRestoreMode::Converge {
        (
            now,
            manga.version.max(db_manga.map_or(0, |m| m.version)) + 1,
        )
    } else {
        (manga.last_modified_at, manga.version)
    };
    let is_syncing = i64::from(sync_mode.is_sync());
    let adopt = i64::from(sync_mode == SyncRestoreMode::Adopt);

    conn.execute(
        "INSERT INTO mangauser (manga, user_id, in_library, in_library_at, viewer, viewer_flags, \
         chapter_flags, version, is_syncing, last_modified_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, CASE WHEN ?9 = 0 THEN unixepoch() ELSE ?10 END) \
         ON CONFLICT (manga, user_id) DO UPDATE SET \
             in_library = excluded.in_library, \
             in_library_at = excluded.in_library_at, \
             viewer = CASE WHEN ?11 = 1 OR excluded.viewer != 0 THEN excluded.viewer ELSE mangauser.viewer END, \
             viewer_flags = CASE WHEN ?11 = 1 OR excluded.viewer_flags IS NOT NULL THEN excluded.viewer_flags ELSE mangauser.viewer_flags END, \
             chapter_flags = CASE WHEN ?11 = 1 OR excluded.chapter_flags != 0 THEN excluded.chapter_flags ELSE mangauser.chapter_flags END, \
             version = CASE \
                 WHEN excluded.is_syncing = 0 \
                      AND (mangauser.in_library IS NOT excluded.in_library OR mangauser.in_library_at IS NOT excluded.in_library_at) \
                 THEN excluded.version + 1 \
                 ELSE excluded.version \
             END, \
             is_syncing = excluded.is_syncing, \
             last_modified_at = CASE \
                 WHEN excluded.is_syncing = 0 \
                      AND (mangauser.in_library IS NOT excluded.in_library \
                           OR mangauser.in_library_at IS NOT excluded.in_library_at \
                           OR mangauser.version IS NOT excluded.version) \
                 THEN unixepoch() \
                 ELSE ?10 \
             END",
        (
            manga_id,
            user_id,
            i64::from(in_library),
            in_library_at,
            viewer,
            manga.viewer_flags,
            chapter_flags,
            version,
            is_syncing,
            last_modified_at,
            adopt,
        ),
    )
    .await?;
    Ok((in_library, version))
}

struct ExistingChapterUser {
    read: bool,
    bookmark: bool,
    last_page_read: i32,
    last_read_at: i64,
    version: i64,
}

async fn load_existing_chapters(conn: &Connection, manga_id: i32) -> Result<HashMap<String, i32>> {
    let mut rows = conn
        .query("SELECT id, url FROM chapter WHERE manga = ?1", (manga_id,))
        .await?;
    let mut map = HashMap::new();
    while let Some(row) = rows.next().await? {
        map.insert(
            row.get::<String>(1)?,
            i32::try_from(row.get::<i64>(0)?).unwrap_or(0),
        );
    }
    Ok(map)
}

async fn load_chapter_user_map(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
) -> Result<HashMap<i32, ExistingChapterUser>> {
    let mut rows = conn
        .query(
            "SELECT cu.chapter, cu.read, cu.bookmark, cu.last_page_read, cu.last_read_at, cu.version \
             FROM chapteruser cu \
             INNER JOIN chapter c ON c.id = cu.chapter \
             WHERE cu.user_id = ?1 AND c.manga = ?2",
            (user_id, manga_id),
        )
        .await?;
    let mut map = HashMap::new();
    while let Some(row) = rows.next().await? {
        let chapter_id = i32::try_from(row.get::<i64>(0)?).unwrap_or(0);
        map.insert(
            chapter_id,
            ExistingChapterUser {
                read: row.get::<i64>(1)? != 0,
                bookmark: row.get::<i64>(2)? != 0,
                last_page_read: i32::try_from(row.get::<i64>(3)?).unwrap_or(0),
                last_read_at: row.get::<i64>(4)?,
                version: row.get::<i64>(5)?,
            },
        );
    }
    Ok(map)
}

fn history_max_by_url(history: &[BackupHistory]) -> HashMap<&str, i64> {
    let mut map: HashMap<&str, i64> = HashMap::with_capacity(history.len());
    for entry in history {
        let url = entry.url.as_deref().unwrap_or("");
        let secs = entry.last_read.unwrap_or(0) / 1000;
        map.entry(url)
            .and_modify(|existing| *existing = (*existing).max(secs))
            .or_insert(secs);
    }
    map
}

async fn insert_chapter_chunk(
    conn: &Connection,
    manga_id: i32,
    total: i32,
    chunk: &[&BackupChapter],
) -> Result<Vec<i32>> {
    let mut sql = String::from(
        "INSERT INTO chapter (url, name, date_upload, chapter_number, scanlator, \
         source_order, manga, fetched_at, memo) VALUES ",
    );
    let mut params = Vec::with_capacity(chunk.len() * 9);
    for (idx, &chapter) in chunk.iter().enumerate() {
        if idx > 0 {
            sql.push(',');
        }
        let base = idx * 9 + 1;
        let _ = write!(
            sql,
            "(?{},?{},?{},?{},?{},?{},?{},?{},?{})",
            base,
            base + 1,
            base + 2,
            base + 3,
            base + 4,
            base + 5,
            base + 6,
            base + 7,
            base + 8
        );
        let date_fetch = chapter.date_fetch;
        let date_upload = match chapter.date_upload {
            0 => date_fetch,
            other => other,
        };
        let memo = validate_memo_json(chapter.memo.as_deref())?;
        params.push(Value::Text(chapter.url.as_deref().unwrap_or("").to_owned()));
        params.push(Value::Text(
            chapter.name.as_deref().unwrap_or("").to_owned(),
        ));
        params.push(Value::Integer(date_upload));
        params.push(Value::Real(f64::from(
            chapter.chapter_number.unwrap_or(0.0),
        )));
        params.push(opt_text(chapter.scanlator.as_deref()));
        params.push(Value::Integer(i64::from(
            total.wrapping_sub(chapter.source_order),
        )));
        params.push(Value::Integer(i64::from(manga_id)));
        params.push(Value::Integer(date_fetch / 1000));
        params.push(Value::Text(memo.to_owned()));
    }
    sql.push_str(" RETURNING id");

    let mut rows = conn.write_query(&sql, params).await?;
    let mut ids = Vec::with_capacity(chunk.len());
    while let Some(row) = rows.next().await? {
        ids.push(i32::try_from(row.get::<i64>(0)?).unwrap_or(0));
    }
    Ok(ids)
}

async fn insert_chapter_user_chunk(
    conn: &Connection,
    user_id: i32,
    ids: &[i32],
    chunk: &[&BackupChapter],
    history_map: &HashMap<&str, i64>,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
) -> Result<()> {
    let mut sql = String::from(
        "INSERT INTO chapteruser (chapter, user_id, read, bookmark, last_page_read, \
         last_read_at, version, last_modified_at, is_syncing) VALUES ",
    );
    let mut params = Vec::with_capacity(chunk.len() * 9);
    let is_syncing = i64::from(sync_mode.is_sync());
    for (idx, (&chapter_id, &chapter)) in ids.iter().zip(chunk.iter()).enumerate() {
        if idx > 0 {
            sql.push(',');
        }
        let base = idx * 9 + 1;
        let _ = write!(
            sql,
            "(?{},?{},?{},?{},?{},?{},?{},CASE WHEN ?{} = 0 THEN unixepoch() ELSE ?{} END,?{})",
            base,
            base + 1,
            base + 2,
            base + 3,
            base + 4,
            base + 5,
            base + 6,
            base + 8,
            base + 7,
            base + 8
        );
        let url = chapter.url.as_deref().unwrap_or("");
        let last_read_at = if flags.include_history {
            history_map.get(url).copied().unwrap_or(0)
        } else {
            0
        };
        params.push(Value::Integer(i64::from(chapter_id)));
        params.push(Value::Integer(i64::from(user_id)));
        params.push(Value::Integer(i64::from(chapter.read)));
        params.push(Value::Integer(i64::from(chapter.bookmark)));
        params.push(Value::Integer(i64::from(chapter.last_page_read.max(0))));
        params.push(Value::Integer(last_read_at));
        params.push(Value::Integer(chapter.version));
        params.push(Value::Integer(chapter.last_modified_at));
        params.push(Value::Integer(is_syncing));
    }
    sql.push_str(
        " ON CONFLICT (chapter, user_id) DO UPDATE SET \
         read = excluded.read, bookmark = excluded.bookmark, \
         last_page_read = excluded.last_page_read, last_read_at = excluded.last_read_at, \
         version = CASE \
             WHEN excluded.is_syncing = 0 \
                  AND (chapteruser.read IS NOT excluded.read \
                       OR chapteruser.bookmark IS NOT excluded.bookmark \
                       OR chapteruser.last_page_read IS NOT excluded.last_page_read) \
             THEN excluded.version + 1 \
             ELSE excluded.version \
         END, \
         last_modified_at = CASE \
             WHEN excluded.is_syncing = 0 \
                  AND (chapteruser.read IS NOT excluded.read \
                       OR chapteruser.bookmark IS NOT excluded.bookmark \
                       OR chapteruser.last_page_read IS NOT excluded.last_page_read \
                       OR chapteruser.version IS NOT excluded.version) \
             THEN unixepoch() \
             ELSE excluded.last_modified_at \
         END, \
         is_syncing = excluded.is_syncing",
    );
    conn.execute(&sql, params).await?;
    Ok(())
}

async fn insert_new_chapters<'a>(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    to_insert: &[&'a BackupChapter],
    history_map: &HashMap<&str, i64>,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
) -> Result<Vec<(i32, &'a BackupChapter)>> {
    if to_insert.is_empty() {
        return Ok(Vec::new());
    }
    let mut with_meta = Vec::new();
    let total = i32::try_from(to_insert.len()).unwrap_or(0);
    for chunk in to_insert.chunks(CHAPTER_BATCH_SIZE) {
        let ids = insert_chapter_chunk(conn, manga_id, total, chunk).await?;
        insert_chapter_user_chunk(conn, user_id, &ids, chunk, history_map, flags, sync_mode)
            .await?;
        if flags.include_client_data {
            for (chapter_id, &chapter) in ids.into_iter().zip(chunk.iter()) {
                if !chapter.meta.is_empty() {
                    with_meta.push((chapter_id, chapter));
                }
            }
        }
    }
    Ok(with_meta)
}

async fn update_existing_chapters(
    conn: &Connection,
    user_id: i32,
    to_update: &[(i32, &BackupChapter)],
    existing_user: &HashMap<i32, ExistingChapterUser>,
    history_map: &HashMap<&str, i64>,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
) -> Result<()> {
    let now = now_epoch_seconds();
    for chunk in to_update.chunks(CHAPTER_BATCH_SIZE) {
        let mut sql = String::from(
            "INSERT INTO chapteruser (chapter, user_id, read, bookmark, last_page_read, \
             last_read_at, version, last_modified_at, is_syncing) VALUES ",
        );
        let mut params = Vec::with_capacity(chunk.len() * 8);
        for (idx, &(chapter_id, chapter)) in chunk.iter().enumerate() {
            if idx > 0 {
                sql.push(',');
            }
            let base = idx * 8 + 1;
            let _ = write!(
                sql,
                "(?{},?{},?{},?{},?{},?{},?{},?{},1)",
                base,
                base + 1,
                base + 2,
                base + 3,
                base + 4,
                base + 5,
                base + 6,
                base + 7
            );
            let user_data = existing_user.get(&chapter_id);
            let (read, last_page_read, bookmark) = if flags.include_chapters {
                if sync_mode == SyncRestoreMode::Adopt {
                    (
                        chapter.read,
                        chapter.last_page_read.max(0),
                        chapter.bookmark,
                    )
                } else {
                    (
                        chapter.read || user_data.is_some_and(|u| u.read),
                        chapter
                            .last_page_read
                            .max(user_data.map_or(0, |u| u.last_page_read))
                            .max(0),
                        chapter.bookmark || user_data.is_some_and(|u| u.bookmark),
                    )
                }
            } else {
                (
                    user_data.is_some_and(|u| u.read),
                    user_data.map_or(0, |u| u.last_page_read),
                    user_data.is_some_and(|u| u.bookmark),
                )
            };
            let url = chapter.url.as_deref().unwrap_or("");
            let last_read_at = if flags.include_history {
                history_map
                    .get(url)
                    .copied()
                    .unwrap_or(0)
                    .max(user_data.map_or(0, |u| u.last_read_at))
            } else {
                user_data.map_or(0, |u| u.last_read_at)
            };
            let (last_modified_at, version) = match sync_mode {
                SyncRestoreMode::Adopt => (chapter.last_modified_at, chapter.version),
                SyncRestoreMode::Converge => (
                    now,
                    chapter.version.max(user_data.map_or(0, |u| u.version)) + 1,
                ),
                SyncRestoreMode::None => (
                    chapter.last_modified_at,
                    chapter.version.max(user_data.map_or(0, |u| u.version)),
                ),
            };
            params.push(Value::Integer(i64::from(chapter_id)));
            params.push(Value::Integer(i64::from(user_id)));
            params.push(Value::Integer(i64::from(read)));
            params.push(Value::Integer(i64::from(bookmark)));
            params.push(Value::Integer(i64::from(last_page_read)));
            params.push(Value::Integer(last_read_at));
            params.push(Value::Integer(version));
            params.push(Value::Integer(last_modified_at));
        }
        sql.push_str(
            " ON CONFLICT (chapter, user_id) DO UPDATE SET \
             read = excluded.read, bookmark = excluded.bookmark, \
             last_page_read = excluded.last_page_read, last_read_at = excluded.last_read_at, \
             version = excluded.version, last_modified_at = excluded.last_modified_at, \
             is_syncing = 1",
        );
        conn.execute(&sql, params).await?;
    }
    Ok(())
}

async fn restore_remaining_history(
    conn: &Connection,
    user_id: i32,
    db_chapters: &HashMap<String, i32>,
    updated_ids: &HashSet<i32>,
    history_map: &HashMap<&str, i64>,
    sync_mode: SyncRestoreMode,
) -> Result<()> {
    let is_syncing = i64::from(sync_mode.is_sync());
    let insert_history = "INSERT INTO chapteruser (chapter, user_id, last_read_at, is_syncing) \
             VALUES (?1, ?2, ?3, ?4) \
             ON CONFLICT (chapter, user_id) DO UPDATE SET \
                 last_read_at = CASE WHEN chapteruser.last_read_at > excluded.last_read_at \
                 THEN chapteruser.last_read_at ELSE excluded.last_read_at END";
    for (&url, &last_read_at) in history_map {
        if last_read_at <= 0 {
            continue;
        }
        if let Some(&chapter_id) = db_chapters.get(url)
            && !updated_ids.contains(&chapter_id)
        {
            conn.execute(
                insert_history,
                (chapter_id, user_id, last_read_at, is_syncing),
            )
            .await?;
        }
    }
    Ok(())
}

async fn restore_chapters(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    is_new_manga: bool,
    manga: &BackupManga,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
) -> Result<()> {
    let mut seen = HashSet::with_capacity(manga.chapters.len());
    let unique: Vec<&BackupChapter> = manga
        .chapters
        .iter()
        .filter(|c| seen.insert(c.url.as_deref().unwrap_or("")))
        .collect();

    let db_chapters = if is_new_manga {
        HashMap::new()
    } else {
        load_existing_chapters(conn, manga_id).await?
    };

    let mut to_insert = Vec::new();
    let mut all_to_update = Vec::new();
    for chapter in unique {
        let url = chapter.url.as_deref().unwrap_or("");
        if let Some(&chapter_id) = db_chapters.get(url) {
            all_to_update.push((chapter_id, chapter));
        } else {
            to_insert.push(chapter);
        }
    }

    let existing_user = if all_to_update.is_empty() {
        HashMap::new()
    } else {
        load_chapter_user_map(conn, user_id, manga_id).await?
    };
    let to_update: Vec<(i32, &BackupChapter)> = if sync_mode == SyncRestoreMode::Adopt {
        all_to_update
            .into_iter()
            .filter(|&(id, ch)| ch.version >= existing_user.get(&id).map_or(0, |u| u.version))
            .collect()
    } else {
        all_to_update
    };

    let history_map = history_max_by_url(&manga.history);
    let inserted_with_meta = if flags.include_chapters {
        insert_new_chapters(
            conn,
            user_id,
            manga_id,
            &to_insert,
            &history_map,
            flags,
            sync_mode,
        )
        .await?
    } else {
        Vec::new()
    };

    let updated_ids = if flags.include_chapters && !to_update.is_empty() {
        update_existing_chapters(
            conn,
            user_id,
            &to_update,
            &existing_user,
            &history_map,
            flags,
            sync_mode,
        )
        .await?;
        to_update.iter().map(|&(id, _)| id).collect()
    } else {
        HashSet::new()
    };

    if flags.include_client_data {
        for (chapter_id, chapter) in inserted_with_meta {
            modify_chapter_metas(conn, user_id, chapter_id, &entries_to_map(&chapter.meta)).await?;
        }
        for &(chapter_id, chapter) in &to_update {
            if !chapter.meta.is_empty() {
                modify_chapter_metas(conn, user_id, chapter_id, &entries_to_map(&chapter.meta))
                    .await?;
            }
        }
    }

    if flags.include_history && !history_map.is_empty() && !db_chapters.is_empty() {
        restore_remaining_history(
            conn,
            user_id,
            &db_chapters,
            &updated_ids,
            &history_map,
            sync_mode,
        )
        .await?;
    }
    Ok(())
}

async fn restore_categories(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    is_new_manga: bool,
    category_ids: &[i32],
    default_category_id: Option<i32>,
    sync_mode: SyncRestoreMode,
) -> Result<()> {
    if sync_mode != SyncRestoreMode::Converge && !is_new_manga {
        conn.execute(
            "DELETE FROM categorymanga WHERE user_id = ?1 AND manga = ?2",
            (user_id, manga_id),
        )
        .await?;
    }
    for &category_id in category_ids {
        if Some(category_id) == default_category_id {
            continue;
        }
        conn.execute(
            "INSERT INTO categorymanga (category, manga, user_id) VALUES (?1, ?2, ?3) \
             ON CONFLICT (user_id, category, manga) DO NOTHING",
            (category_id, manga_id, user_id),
        )
        .await?;
    }
    Ok(())
}

async fn restore_tracking(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    tracks: &[BackupTracking],
    tracker_manager: Option<&Trackers>,
    sync_mode: SyncRestoreMode,
) -> Result<()> {
    if tracks.is_empty() {
        return Ok(());
    }
    let mut rows = conn
        .query(
            "SELECT id, sync_id, remote_id, library_id, title, last_chapter_read, \
             total_chapters, status, score, remote_url, start_date, finish_date, private \
             FROM trackrecord WHERE user_id = ?1 AND manga_id = ?2",
            (user_id, manga_id),
        )
        .await?;
    let mut existing: HashMap<i32, (i32, f64)> = HashMap::new();
    while let Some(row) = rows.next().await? {
        let id = i32::try_from(row.get::<i64>(0)?).unwrap_or(0);
        let sync_id = i32::try_from(row.get::<i64>(1)?).unwrap_or(0);
        let last_chapter_read = row.get::<f64>(5)?;
        existing.insert(sync_id, (id, last_chapter_read));
    }

    for track in tracks {
        let sync_id = track.sync_id.unwrap_or(0);
        if let Some(manager) = tracker_manager
            && manager.get_tracker(sync_id).is_none()
        {
            continue;
        }
        let remote_id = match track.media_id.unwrap_or(0) {
            0 => i64::from(track.media_id_int.unwrap_or(0)),
            other => other,
        };
        let library_id = track.library_id.unwrap_or(0);
        let last_ch = f64::from(track.last_chapter_read.unwrap_or(0.0));
        if let Some(&(db_id, db_last_ch)) = existing.get(&sync_id) {
            if sync_mode.is_sync() {
                conn.execute(
                    "UPDATE trackrecord SET remote_id = ?1, library_id = ?2, title = ?3, \
                     last_chapter_read = ?4, total_chapters = ?5, status = ?6, score = ?7, \
                     remote_url = ?8, start_date = ?9, finish_date = ?10, private = ?11 \
                     WHERE id = ?12 AND user_id = ?13",
                    (
                        remote_id,
                        library_id,
                        track.title.as_deref().unwrap_or(""),
                        last_ch,
                        track.total_chapters.unwrap_or(0),
                        track.status.unwrap_or(0),
                        f64::from(track.score.unwrap_or(0.0)),
                        track.tracking_url.as_deref().unwrap_or(""),
                        track.started_reading_date.unwrap_or(0),
                        track.finished_reading_date.unwrap_or(0),
                        i64::from(track.r#private.unwrap_or(false)),
                        db_id,
                        user_id,
                    ),
                )
                .await?;
            } else {
                conn.execute(
                    "UPDATE trackrecord SET remote_id = ?1, library_id = ?2, last_chapter_read = ?3 \
                     WHERE id = ?4 AND user_id = ?5",
                    (
                        remote_id,
                        library_id,
                        db_last_ch.max(last_ch),
                        db_id,
                        user_id,
                    ),
                )
                .await?;
            }
        } else {
            conn.execute(
                "INSERT INTO trackrecord (manga_id, sync_id, remote_id, library_id, title, \
                 last_chapter_read, total_chapters, status, score, remote_url, start_date, \
                 finish_date, private, user_id) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                (
                    manga_id,
                    sync_id,
                    remote_id,
                    library_id,
                    track.title.as_deref().unwrap_or(""),
                    last_ch,
                    track.total_chapters.unwrap_or(0),
                    track.status.unwrap_or(0),
                    f64::from(track.score.unwrap_or(0.0)),
                    track.tracking_url.as_deref().unwrap_or(""),
                    track.started_reading_date.unwrap_or(0),
                    track.finished_reading_date.unwrap_or(0),
                    i64::from(track.r#private.unwrap_or(false)),
                    user_id,
                ),
            )
            .await?;
        }
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "mirrors BackupMangaHandler.restore parameters plus db connection and optional tracker manager"
)]
pub async fn restore<S1: BuildHasher, S2: BuildHasher>(
    conn: &Connection,
    user_id: i32,
    backup_manga: &BackupManga,
    category_mapping: &HashMap<i32, i32, S1>,
    source_mapping: &HashMap<i64, String, S2>,
    errors: &mut Vec<String>,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
    tracker_manager: Option<&Trackers>,
) {
    let db_category_ids: Vec<i32> = backup_manga
        .categories
        .iter()
        .filter_map(|cat_order| category_mapping.get(cat_order).copied())
        .collect();
    let default_category_id = if flags.include_categories {
        load_default_category_id(conn, user_id).await.ok().flatten()
    } else {
        None
    };
    let url = backup_manga.url.as_deref().unwrap_or("");
    let source = backup_manga.source.unwrap_or(0);
    let result = crate::db::in_scope(conn, async |conn| {
        let db_manga = find_existing_manga(conn, user_id, url, source).await?;
        restore_inner(
            conn,
            user_id,
            backup_manga,
            db_manga.as_ref(),
            &db_category_ids,
            default_category_id,
            flags,
            sync_mode,
            tracker_manager,
        )
        .await
    })
    .await;
    if let Err(err) = result {
        record_manga_error(backup_manga, source_mapping, errors, &err);
    }
}

pub(crate) struct BatchRestoreContext<'a, S1: BuildHasher, S2: BuildHasher> {
    pub(crate) user_id: i32,
    pub(crate) category_mapping: &'a HashMap<i32, i32, S1>,
    pub(crate) source_mapping: &'a HashMap<i64, String, S2>,
    pub(crate) default_category_id: Option<i32>,
    pub(crate) flags: BackupFlags,
    pub(crate) sync_mode: SyncRestoreMode,
    pub(crate) tracker_manager: Option<&'a Trackers>,
}

pub(crate) async fn restore_in_batch<S1: BuildHasher, S2: BuildHasher>(
    conn: &Connection,
    ctx: &BatchRestoreContext<'_, S1, S2>,
    backup_manga: &BackupManga,
    existing_manga: &mut HashMap<(i64, String), ExistingManga>,
    errors: &mut Vec<String>,
) {
    let db_category_ids: Vec<i32> = backup_manga
        .categories
        .iter()
        .filter_map(|cat_order| ctx.category_mapping.get(cat_order).copied())
        .collect();
    let source = backup_manga.source.unwrap_or(0);
    let url = backup_manga.url.as_deref().unwrap_or("");
    let existing = existing_manga.get(&(source, url.to_owned()));
    let result = crate::db::in_scope(conn, async |conn| {
        restore_inner(
            conn,
            ctx.user_id,
            backup_manga,
            existing,
            &db_category_ids,
            ctx.default_category_id,
            ctx.flags,
            ctx.sync_mode,
            ctx.tracker_manager,
        )
        .await
    })
    .await;
    match result {
        Ok(updated) => {
            existing_manga.insert((source, url.to_owned()), updated);
        }
        Err(err) => {
            record_manga_error(backup_manga, ctx.source_mapping, errors, &err);
        }
    }
}

fn record_manga_error<S: BuildHasher>(
    backup_manga: &BackupManga,
    source_mapping: &HashMap<i64, String, S>,
    errors: &mut Vec<String>,
    err: &Error,
) {
    let source_id = backup_manga.source.unwrap_or(0);
    let source_name = source_mapping
        .get(&source_id)
        .cloned()
        .unwrap_or_else(|| source_id.to_string());
    let title = backup_manga.title.as_deref().unwrap_or("");
    errors.push(format!("{title} [{source_name}]: {err}"));
}

#[expect(
    clippy::too_many_arguments,
    reason = "passes preloaded state and restore flags into single-manga savepoint"
)]
async fn restore_inner(
    conn: &Connection,
    user_id: i32,
    manga: &BackupManga,
    db_manga: Option<&ExistingManga>,
    category_ids: &[i32],
    default_category_id: Option<i32>,
    flags: BackupFlags,
    sync_mode: SyncRestoreMode,
    tracker_manager: Option<&Trackers>,
) -> Result<ExistingManga> {
    let keep_local = sync_mode == SyncRestoreMode::Adopt
        && db_manga.is_some_and(|existing| manga.version < existing.version);

    let updated =
        upsert_manga_and_user(conn, user_id, manga, db_manga, keep_local, sync_mode).await?;
    let manga_id = updated.id;

    if flags.include_client_data && !manga.meta.is_empty() {
        modify_manga_metas(conn, user_id, manga_id, &entries_to_map(&manga.meta)).await?;
    }

    if flags.include_chapters || flags.include_history {
        restore_chapters(
            conn,
            user_id,
            manga_id,
            db_manga.is_none(),
            manga,
            flags,
            sync_mode,
        )
        .await?;
    }

    if flags.include_categories && !keep_local {
        restore_categories(
            conn,
            user_id,
            manga_id,
            db_manga.is_none(),
            category_ids,
            default_category_id,
            sync_mode,
        )
        .await?;
    }

    if flags.include_tracking && !keep_local && !manga.tracking.is_empty() {
        restore_tracking(
            conn,
            user_id,
            manga_id,
            &manga.tracking,
            tracker_manager,
            sync_mode,
        )
        .await?;
    }

    Ok(updated)
}

#[tokio::test]
async fn export_loads_only_chapters_for_selected_manga_across_chunks() {
    let db = crate::db::open(":memory:").await.unwrap();
    let conn = db.connection();
    conn.execute(
        "INSERT INTO manga (id,url,title,source)
         VALUES (1,'/1','One',0),(2,'/2','Two',0),(502,'/502','Last',0)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO mangauser(manga,user_id,in_library)
         VALUES (1,1,1),(2,1,1),(502,1,1)",
        (),
    )
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO chapter (id,url,name,date_upload,chapter_number,manga,source_order,fetched_at)
         VALUES (1,'/1','One',0,1,1,1,0),(2,'/2','Two',0,2,2,1,0),(3,'/3','Last',0,3,502,1,0)",
        (),
    )
    .await
    .unwrap();
    let ids: Vec<_> = (1..=502).filter(|id| *id != 2).collect();
    let chapters = load_chapters_by_manga(&conn, 1, &ids).await.unwrap();
    assert_eq!(chapters.len(), 2);
    assert!(!chapters.contains_key(&2));
    assert!(chapters.contains_key(&502));
}
