use std::collections::{HashMap, HashSet};
use std::hash::BuildHasher;

use crate::db::Connection;
use indexmap::IndexMap;
use turso::Value;

use crate::source::{HostSource, SChapter, SManga, UpdateStrategy as SourceUpdateStrategy};
use crate::util::chapter::{lowercase_title, parse_chapter_number_with_lower_title, sanitize};

use super::model::{
    CHAPTER_COLUMNS, Chapter, MangaChapter, MangaChapterBatchEditInput, PAGINATION_FACTOR,
    PaginatedList, boolean, chapter_from_row, integer, integer_i32, optional_text, parse_memo,
    recent_manga_from_row, text,
};
use super::{Error, Result, in_scope, now_epoch_millis, now_epoch_seconds};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AutoDownloadConfig {
    pub auto_download_ignore_re_uploads: bool,
    pub auto_download_new_chapters_limit: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModifyChapterResult {
    pub chapter_id: i32,
    pub should_track: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UpdateChapterListResult {
    pub chapters: Vec<SChapter>,
    pub inserted_chapter_ids: Vec<i32>,
    pub deleted_chapter_ids: Vec<i32>,
    pub removed_chapter_urls: Vec<String>,
    pub added_chapter_urls: Vec<String>,
    pub prev_latest_chapter_number: f32,
    pub prev_number_of_chapters: i32,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "mirrors ChapterUserTable boolean columns"
)]
#[derive(Clone, Debug)]
struct DeletedChapterUserData {
    is_read: bool,
    is_bookmarked: bool,
    last_page_read: i32,
    last_read_at: i64,
    version: i64,
    is_downloaded: bool,
    is_download_requested: bool,
}

struct MangaRow {
    id: i32,
    url: String,
    title: String,
    thumbnail_url: Option<String>,
    artist: Option<String>,
    author: Option<String>,
    description: Option<String>,
    genre: Option<String>,
    status: i32,
    update_strategy: SourceUpdateStrategy,
    memo: serde_json::Map<String, serde_json::Value>,
    initialized: bool,
}

impl MangaRow {
    fn into_s_manga(self) -> SManga {
        SManga {
            url: self.url,
            title: Some(self.title),
            thumbnail_url: self.thumbnail_url,
            artist: self.artist,
            author: self.author,
            description: self.description,
            genre: self.genre,
            status: self.status,
            update_strategy: self.update_strategy,
            initialized: self.initialized,
            memo: self.memo,
        }
    }
}

fn float_key(value: f32) -> u32 {
    if value == 0.0 {
        0.0f32.to_bits()
    } else {
        value.to_bits()
    }
}

#[must_use]
pub fn remove_duplicates(chapters: &[Chapter], current_chapter: &Chapter) -> Vec<Chapter> {
    let mut grouped: IndexMap<u32, Vec<&Chapter>> = IndexMap::new();
    for chapter in chapters {
        grouped
            .entry(float_key(chapter.chapter_number))
            .or_default()
            .push(chapter);
    }
    grouped
        .into_values()
        .filter_map(|group| {
            group
                .iter()
                .find(|ch| ch.id == current_chapter.id)
                .or_else(|| {
                    group
                        .iter()
                        .find(|ch| ch.scanlator == current_chapter.scanlator)
                })
                .or_else(|| group.first())
                .map(|ch| (*ch).clone())
        })
        .collect()
}

#[must_use]
pub fn select_new_chapter_ids_to_download(
    new_chapters: &[Chapter],
    prev_latest_chapter_number: f32,
    config: AutoDownloadConfig,
) -> Vec<i32> {
    let actual_new_chapters: Vec<Chapter> = new_chapters
        .iter()
        .filter(|ch| ch.chapter_number >= prev_latest_chapter_number)
        .cloned()
        .collect();

    let mut chapters_to_consider = if config.auto_download_ignore_re_uploads {
        if let Some(first) = actual_new_chapters.first() {
            remove_duplicates(&actual_new_chapters, first)
        } else {
            Vec::new()
        }
    } else if let Some(first) = new_chapters.first() {
        remove_duplicates(new_chapters, first)
    } else {
        Vec::new()
    };
    chapters_to_consider.sort_by_key(|ch| ch.index);

    let limit = if config.auto_download_new_chapters_limit == 0 {
        chapters_to_consider.len()
    } else {
        config
            .auto_download_new_chapters_limit
            .min(chapters_to_consider.len())
    };
    let limited = &chapters_to_consider[..limit];

    let mut seen_ids = HashSet::with_capacity(limited.len());
    let mut limited_numbers = HashSet::with_capacity(limited.len());
    let mut result = Vec::with_capacity(limited.len());
    for chapter in limited {
        limited_numbers.insert(float_key(chapter.chapter_number));
        if seen_ids.insert(chapter.id) {
            result.push(chapter.id);
        }
    }
    for new_chapter in new_chapters {
        if limited_numbers.contains(&float_key(new_chapter.chapter_number))
            && seen_ids.insert(new_chapter.id)
        {
            result.push(new_chapter.id);
        }
    }
    result
}

pub async fn get_chapter_list_from_db(conn: &Connection, manga_id: i32) -> Result<Vec<Chapter>> {
    let sql =
        format!("SELECT {CHAPTER_COLUMNS} FROM chapter WHERE manga = ? ORDER BY source_order DESC");
    let mut rows = conn.query(&sql, (manga_id,)).await?;
    let mut chapters = Vec::new();
    while let Some(row) = rows.next().await? {
        chapters.push(chapter_from_row(&row, 0)?);
    }
    Ok(chapters)
}

pub async fn get_count_of_manga_chapters(conn: &Connection, manga_id: i32) -> Result<i32> {
    let mut rows = conn
        .query("SELECT COUNT(*) FROM chapter WHERE manga = ?", (manga_id,))
        .await?;
    let count = match rows.next().await? {
        Some(row) => integer_i32(&row, 0)?,
        None => 0,
    };
    Ok(count)
}

async fn fetch_manga_row(conn: &Connection, manga_id: i32) -> Result<MangaRow> {
    let mut rows = conn
        .query(
            "SELECT id, url, title, thumbnail_url, artist, author, description, genre, \
             status, update_strategy, memo, initialized FROM manga WHERE id = ?",
            (manga_id,),
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| Error::NotFound(format!("manga {manga_id} not found")))?;
    let strategy_str = optional_text(&row, 9)?.unwrap_or_else(|| "ALWAYS_UPDATE".to_owned());
    let update_strategy = match strategy_str.as_str() {
        "ONLY_FETCH_ONCE" => SourceUpdateStrategy::OnlyFetchOnce,
        _ => SourceUpdateStrategy::AlwaysUpdate,
    };
    Ok(MangaRow {
        id: integer_i32(&row, 0)?,
        url: text(&row, 1)?,
        title: text(&row, 2)?,
        thumbnail_url: optional_text(&row, 3)?,
        artist: optional_text(&row, 4)?,
        author: optional_text(&row, 5)?,
        description: optional_text(&row, 6)?,
        genre: optional_text(&row, 7)?,
        status: integer_i32(&row, 8)?,
        update_strategy,
        memo: parse_memo(&text(&row, 10)?)?.into_iter().collect(),
        initialized: boolean(&row, 11)?,
    })
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "matches Kotlin Double.toFloat() in ChapterRecognition.parseChapterNumber"
)]
fn normalize_fetched_chapters(manga_title: &str, chapters: &mut [SChapter]) {
    let lower_title = lowercase_title(manga_title);
    for chapter in chapters {
        let parsed = parse_chapter_number_with_lower_title(
            &lower_title,
            &chapter.name,
            Some(f64::from(chapter.chapter_number)),
        );
        chapter.chapter_number = parsed as f32;
        chapter.name = sanitize(&chapter.name, manga_title);
        chapter.scanlator = chapter
            .scanlator
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .map(|value| value.trim().to_owned());
    }
}

async fn load_deleted_user_states(
    conn: &Connection,
    chapter_ids: &[i32],
    chapter_number_by_id: &HashMap<i32, f32>,
) -> Result<HashMap<u32, HashMap<i32, DeletedChapterUserData>>> {
    let mut result: HashMap<u32, HashMap<i32, DeletedChapterUserData>> = HashMap::new();
    if chapter_ids.is_empty() {
        return Ok(result);
    }
    for chunk in chapter_ids.chunks(500) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let sql = format!(
            "SELECT user_id, chapter, read, bookmark, last_page_read, last_read_at, \
             version, is_downloaded, is_download_requested \
             FROM chapteruser WHERE chapter IN ({placeholders})"
        );
        let params: Vec<Value> = chunk
            .iter()
            .map(|&id| Value::Integer(i64::from(id)))
            .collect();
        let mut rows = conn.query(&sql, params).await?;
        while let Some(row) = rows.next().await? {
            let user_id = integer_i32(&row, 0)?;
            let chapter_id = integer_i32(&row, 1)?;
            let Some(&chapter_number) = chapter_number_by_id.get(&chapter_id) else {
                continue;
            };
            let data = DeletedChapterUserData {
                is_read: boolean(&row, 2)?,
                is_bookmarked: boolean(&row, 3)?,
                last_page_read: integer_i32(&row, 4)?,
                last_read_at: integer(&row, 5)?,
                version: integer(&row, 6)?,
                is_downloaded: boolean(&row, 7)?,
                is_download_requested: boolean(&row, 8)?,
            };
            result
                .entry(float_key(chapter_number))
                .or_default()
                .insert(user_id, data);
        }
    }
    Ok(result)
}

async fn apply_chapter_deletions(conn: &Connection, chapter_ids: &[i32]) -> Result<()> {
    for chunk in chapter_ids.chunks(500) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let params: Vec<Value> = chunk
            .iter()
            .map(|&id| Value::Integer(i64::from(id)))
            .collect();
        conn.execute(
            &format!("DELETE FROM chapter WHERE id IN ({placeholders})"),
            params,
        )
        .await?;
    }
    Ok(())
}

struct DeletedChapterContext {
    numbers: HashSet<u32>,
    downloaded_by_number: HashMap<u32, Chapter>,
    date_fetch_by_number: HashMap<u32, i64>,
    user_states_by_number: HashMap<u32, HashMap<i32, DeletedChapterUserData>>,
}

async fn insert_new_chapters<F>(
    conn: &Connection,
    chapters_to_insert: &[Chapter],
    deleted: &DeletedChapterContext,
    preserve_download_dir: &mut F,
) -> Result<Vec<i32>>
where
    F: FnMut(&Chapter, &Chapter) -> bool,
{
    let mut inserted = Vec::with_capacity(chapters_to_insert.len());
    for chapter in chapters_to_insert {
        let key = float_key(chapter.chapter_number);
        let fetched_at = if chapter.chapter_number >= 0.0 && deleted.numbers.contains(&key) {
            deleted
                .date_fetch_by_number
                .get(&key)
                .copied()
                .unwrap_or(chapter.fetched_at)
        } else {
            chapter.fetched_at
        };
        let memo_json = chapter.memo_json()?;
        let mut rows = conn
            .write_query(
                "INSERT INTO chapter (url, name, date_upload, chapter_number, scanlator, \
                 source_order, fetched_at, manga, real_url, memo, is_downloaded, page_count) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, -1) RETURNING id",
                (
                    chapter.url.as_ref(),
                    chapter.name.as_ref(),
                    chapter.upload_date,
                    f64::from(chapter.chapter_number),
                    chapter.scanlator.as_deref(),
                    chapter.index,
                    fetched_at,
                    chapter.manga_id,
                    chapter.real_url.as_deref(),
                    memo_json.as_str(),
                ),
            )
            .await?;
        let id = match rows.next().await? {
            Some(row) => integer_i32(&row, 0)?,
            None => {
                return Err(Error::Invalid(
                    "chapter insert did not return id".to_owned(),
                ));
            }
        };
        drop(rows);
        let mut inserted_chapter = chapter.clone();
        inserted_chapter.id = id;
        inserted_chapter.fetched_at = fetched_at;
        inserted.push(inserted_chapter);
    }

    let mut preserved_ids = HashSet::new();
    for chapter in &inserted {
        let key = float_key(chapter.chapter_number);
        if let Some(deleted_chapter) = deleted.downloaded_by_number.get(&key)
            && chapter.scanlator == deleted_chapter.scanlator
            && preserve_download_dir(deleted_chapter, chapter)
        {
            preserved_ids.insert(chapter.id);
            conn.execute(
                "UPDATE chapter SET is_downloaded = 1, page_count = ? WHERE id = ?",
                (deleted_chapter.page_count, chapter.id),
            )
            .await?;
        }
    }

    for chapter in &inserted {
        let key = float_key(chapter.chapter_number);
        if chapter.chapter_number < 0.0 || !deleted.numbers.contains(&key) {
            continue;
        }
        let Some(users) = deleted.user_states_by_number.get(&key) else {
            continue;
        };
        let preserved = preserved_ids.contains(&chapter.id);
        for (&user_id, data) in users {
            conn.execute(
                "INSERT INTO chapteruser (chapter, user_id, read, bookmark, last_page_read, \
                 last_read_at, is_download_requested, is_downloaded, version) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    chapter.id,
                    user_id,
                    i32::from(data.is_read),
                    i32::from(data.is_bookmarked),
                    data.last_page_read,
                    data.last_read_at,
                    i32::from(preserved && data.is_download_requested),
                    i32::from(preserved && data.is_downloaded),
                    data.version,
                ),
            )
            .await?;
        }
    }

    Ok(inserted.into_iter().map(|ch| ch.id).collect())
}

fn chapter_persisted_fields_eq(
    current: &Chapter,
    next: &Chapter,
    is_downloaded: bool,
    page_count: i32,
) -> bool {
    current.name == next.name
        && current.upload_date == next.upload_date
        && current.chapter_number.to_bits() == next.chapter_number.to_bits()
        && current.scanlator == next.scanlator
        && current.index == next.index
        && current.real_url == next.real_url
        && current.memo == next.memo
        && current.downloaded == is_downloaded
        && current.page_count == page_count
}

async fn update_existing_chapters<F>(
    conn: &Connection,
    chapters_to_update: &[Chapter],
    chapters_in_db: &[Chapter],
    preserve_download_dir: &mut F,
) -> Result<()>
where
    F: FnMut(&Chapter, &Chapter) -> bool,
{
    let by_id: HashMap<i32, &Chapter> = chapters_in_db.iter().map(|ch| (ch.id, ch)).collect();
    let mut invalidated_ids = Vec::new();
    for chapter in chapters_to_update {
        let Some(&current) = by_id.get(&chapter.id) else {
            continue;
        };
        let mut is_downloaded = current.downloaded;
        let mut page_count = current.page_count;
        if current.downloaded && !preserve_download_dir(current, chapter) {
            is_downloaded = false;
            page_count = -1;
            invalidated_ids.push(chapter.id);
        }
        if chapter_persisted_fields_eq(current, chapter, is_downloaded, page_count) {
            continue;
        }
        let memo_json = chapter.memo_json()?;
        conn.execute(
            "UPDATE chapter SET name = ?, date_upload = ?, chapter_number = ?, scanlator = ?, \
             source_order = ?, real_url = ?, memo = ?, is_downloaded = ?, page_count = ? \
             WHERE id = ?",
            (
                chapter.name.as_ref(),
                chapter.upload_date,
                f64::from(chapter.chapter_number),
                chapter.scanlator.as_deref(),
                chapter.index,
                chapter.real_url.as_deref(),
                memo_json.as_str(),
                i32::from(is_downloaded),
                page_count,
                chapter.id,
            ),
        )
        .await?;
    }

    for chunk in invalidated_ids.chunks(500) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let params: Vec<Value> = chunk
            .iter()
            .map(|&id| Value::Integer(i64::from(id)))
            .collect();
        conn.execute(
            &format!(
                "UPDATE chapteruser SET is_downloaded = 0, is_download_requested = 0 \
                 WHERE chapter IN ({placeholders})"
            ),
            params,
        )
        .await?;
    }
    Ok(())
}

fn partition_chapter_changes(
    manga_id: i32,
    prepared: &[SChapter],
    real_urls: Vec<Option<String>>,
    chapters_in_db: &[Chapter],
) -> Result<(Vec<Chapter>, Vec<Chapter>)> {
    let by_url: HashMap<&str, &Chapter> = chapters_in_db
        .iter()
        .map(|ch| (ch.url.as_ref(), ch))
        .collect();
    let now_secs = now_epoch_seconds();
    let now_millis = now_epoch_millis();
    let mut max_seen_upload_date = 0i64;
    let mut chapters_to_insert = Vec::new();
    let mut chapters_to_update = Vec::new();

    for (index, (fetched, real_url)) in prepared.iter().zip(real_urls).rev().enumerate() {
        let existing = by_url.get(fetched.url.as_str()).copied();
        let source_order = i32::try_from(index + 1)
            .map_err(|_| Error::Invalid("chapter index overflow".to_owned()))?;
        let mut data = Chapter::from_s_chapter(
            fetched,
            existing.map_or(0, |ch| ch.id),
            source_order,
            now_secs,
            manga_id,
            real_url,
        );

        if let Some(entry) = existing {
            if data.upload_date == 0 {
                data.upload_date = entry.upload_date;
            }
            chapters_to_update.push(data);
        } else {
            if data.upload_date == 0 {
                data.upload_date = if max_seen_upload_date == 0 {
                    now_millis
                } else {
                    max_seen_upload_date
                };
            } else {
                max_seen_upload_date = max_seen_upload_date.max(data.upload_date);
            }
            chapters_to_insert.push(data);
        }
    }

    Ok((chapters_to_insert, chapters_to_update))
}

pub async fn update_chapter_list_database<F>(
    conn: &Connection,
    manga_id: i32,
    chapters: Vec<SChapter>,
    source: &HostSource,
    mut preserve_download_dir: F,
) -> Result<UpdateChapterListResult>
where
    F: FnMut(&Chapter, &Chapter) -> bool,
{
    let manga = fetch_manga_row(conn, manga_id).await?;

    let mut seen_urls = HashSet::new();
    let unique_chapters: Vec<SChapter> = chapters
        .into_iter()
        .filter(|ch| seen_urls.insert(ch.url.clone()))
        .collect();
    if unique_chapters.is_empty() {
        return Err(Error::Invalid("No chapters found".to_owned()));
    }

    let row_manga_id = manga.id;
    let s_manga = manga.into_s_manga();
    let mut prepared = source.prepare_chapters(&s_manga, unique_chapters).await?;
    normalize_fetched_chapters(s_manga.title.as_deref().unwrap_or_default(), &mut prepared);

    let real_urls = source
        .urls(None, &prepared)
        .await
        .map_or_else(|_| vec![None; prepared.len()], |(_, urls)| urls);

    let chapters_in_db = get_chapter_list_from_db(conn, manga_id).await?;
    let prev_latest_chapter_number = chapters_in_db.first().map_or(0.0, |ch| ch.chapter_number);
    let prev_number_of_chapters = i32::try_from(chapters_in_db.len()).unwrap_or(i32::MAX);
    let (chapters_to_insert, chapters_to_update) =
        partition_chapter_changes(row_manga_id, &prepared, real_urls, &chapters_in_db)?;

    let fetched_urls: HashSet<&str> = prepared.iter().map(|ch| ch.url.as_str()).collect();
    let mut deleted_numbers = HashSet::new();
    let mut deleted_downloaded = HashMap::new();
    let mut deleted_date_fetch = HashMap::new();
    let mut deleted_ids = Vec::new();
    let mut removed_chapter_urls = Vec::new();

    for db_chapter in &chapters_in_db {
        if !fetched_urls.contains(db_chapter.url.as_ref()) {
            let key = float_key(db_chapter.chapter_number);
            if db_chapter.downloaded {
                deleted_downloaded.insert(key, db_chapter.clone());
            }
            deleted_numbers.insert(key);
            deleted_date_fetch.insert(key, db_chapter.fetched_at);
            deleted_ids.push(db_chapter.id);
            removed_chapter_urls.push(db_chapter.url.to_string());
        }
    }

    let chapter_number_by_id: HashMap<i32, f32> = chapters_in_db
        .iter()
        .map(|ch| (ch.id, ch.chapter_number))
        .collect();
    let user_states_by_number =
        load_deleted_user_states(conn, &deleted_ids, &chapter_number_by_id).await?;
    let deleted_ctx = DeletedChapterContext {
        numbers: deleted_numbers,
        downloaded_by_number: deleted_downloaded,
        date_fetch_by_number: deleted_date_fetch,
        user_states_by_number,
    };

    let inserted_chapter_ids = in_scope(conn, async |conn| {
        apply_chapter_deletions(conn, &deleted_ids).await?;
        let inserted_ids = insert_new_chapters(
            conn,
            &chapters_to_insert,
            &deleted_ctx,
            &mut preserve_download_dir,
        )
        .await?;
        update_existing_chapters(
            conn,
            &chapters_to_update,
            &chapters_in_db,
            &mut preserve_download_dir,
        )
        .await?;
        conn.execute(
            "UPDATE manga SET chapters_last_fetched_at = ? WHERE id = ?",
            (now_epoch_seconds(), row_manga_id),
        )
        .await?;
        Ok::<_, Error>(inserted_ids)
    })
    .await?;

    let added_chapter_urls = chapters_to_insert
        .into_iter()
        .map(|ch| ch.url.into())
        .collect();

    Ok(UpdateChapterListResult {
        chapters: prepared,
        inserted_chapter_ids,
        deleted_chapter_ids: deleted_ids,
        removed_chapter_urls,
        added_chapter_urls,
        prev_latest_chapter_number,
        prev_number_of_chapters,
    })
}

fn build_chapter_user_upsert_sql(
    has_read: bool,
    has_bookmarked: bool,
    has_last_page_read: bool,
) -> String {
    let mut columns = vec!["chapter", "user_id"];
    let mut updates = Vec::new();
    let mut tracked = Vec::new();
    if has_read {
        columns.push("read");
        updates.push("read = excluded.read".to_owned());
        tracked.push("chapteruser.read IS NOT excluded.read");
    }
    if has_bookmarked {
        columns.push("bookmark");
        updates.push("bookmark = excluded.bookmark".to_owned());
        tracked.push("chapteruser.bookmark IS NOT excluded.bookmark");
    }
    if has_last_page_read {
        columns.push("last_page_read");
        updates.push("last_page_read = excluded.last_page_read".to_owned());
        tracked.push("chapteruser.last_page_read IS NOT excluded.last_page_read");
        columns.push("last_read_at");
        updates.push("last_read_at = excluded.last_read_at".to_owned());
    }
    if !tracked.is_empty() {
        let cond = tracked.join(" OR ");
        updates.push(format!(
            "version = CASE WHEN NOT chapteruser.is_syncing AND ({cond}) THEN chapteruser.version + 1 ELSE chapteruser.version END"
        ));
        updates.push(format!(
            "last_modified_at = CASE WHEN NOT chapteruser.is_syncing AND ({cond}) THEN unixepoch() ELSE chapteruser.last_modified_at END"
        ));
    }
    let placeholders = vec!["?"; columns.len()].join(", ");
    format!(
        "INSERT INTO chapteruser ({}, version, last_modified_at) VALUES ({placeholders}, ?, unixepoch()) \
         ON CONFLICT (chapter, user_id) DO UPDATE SET {}",
        columns.join(", "),
        updates.join(", ")
    )
}

fn build_chapter_user_upsert_params(
    chapter_id: i32,
    user_id: i32,
    is_read: Option<bool>,
    is_bookmarked: Option<bool>,
    last_page_read: Option<i32>,
    now: i64,
) -> Vec<Value> {
    let mut params: Vec<Value> = vec![
        Value::Integer(i64::from(chapter_id)),
        Value::Integer(i64::from(user_id)),
    ];
    if let Some(read) = is_read {
        params.push(Value::Integer(i64::from(i32::from(read))));
    }
    if let Some(bookmarked) = is_bookmarked {
        params.push(Value::Integer(i64::from(i32::from(bookmarked))));
    }
    if let Some(page) = last_page_read {
        params.push(Value::Integer(i64::from(page)));
        params.push(Value::Integer(now));
    }
    let initial_version = i64::from(
        is_read == Some(true)
            || is_bookmarked == Some(true)
            || last_page_read.is_some_and(|page| page > 0),
    );
    params.push(Value::Integer(initial_version));
    params
}

async fn upsert_chapter_user_fields(
    conn: &Connection,
    user_id: i32,
    chapter_id: i32,
    is_read: Option<bool>,
    is_bookmarked: Option<bool>,
    last_page_read: Option<i32>,
    now: i64,
) -> Result<()> {
    let sql = build_chapter_user_upsert_sql(
        is_read.is_some(),
        is_bookmarked.is_some(),
        last_page_read.is_some(),
    );
    let params = build_chapter_user_upsert_params(
        chapter_id,
        user_id,
        is_read,
        is_bookmarked,
        last_page_read,
        now,
    );
    conn.execute(&sql, params).await?;
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "matches Kotlin Chapter.modifyChapter signature"
)]
pub async fn modify_chapter(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    chapter_index: i32,
    is_read: Option<bool>,
    is_bookmarked: Option<bool>,
    mark_prev_read: Option<bool>,
    last_page_read: Option<i32>,
) -> Result<ModifyChapterResult> {
    let chapter_id = in_scope(conn, async |conn| {
        let mut rows = conn
            .query(
                "SELECT id FROM chapter WHERE manga = ? AND source_order = ?",
                (manga_id, chapter_index),
            )
            .await?;
        let chapter_id = match rows.next().await? {
            Some(row) => integer_i32(&row, 0)?,
            None => {
                return Err(Error::NotFound(format!(
                    "chapter index {chapter_index} for manga {manga_id} not found"
                )));
            }
        };
        drop(rows);

        if is_read.is_some() || is_bookmarked.is_some() || last_page_read.is_some() {
            upsert_chapter_user_fields(
                conn,
                user_id,
                chapter_id,
                is_read,
                is_bookmarked,
                last_page_read,
                now_epoch_seconds(),
            )
            .await?;
        }

        if let Some(prev_read) = mark_prev_read {
            conn.execute(
                "INSERT INTO chapteruser (chapter, user_id, read, last_modified_at) \
                 SELECT id, ?1, ?2, unixepoch() FROM chapter WHERE manga = ?3 AND source_order < ?4 \
                 ON CONFLICT (chapter, user_id) DO UPDATE SET \
                 read = excluded.read, \
                 version = CASE WHEN NOT chapteruser.is_syncing AND chapteruser.read IS NOT excluded.read THEN chapteruser.version + 1 ELSE chapteruser.version END, \
                 last_modified_at = CASE WHEN NOT chapteruser.is_syncing AND chapteruser.read IS NOT excluded.read THEN unixepoch() ELSE chapteruser.last_modified_at END",
                (user_id, i32::from(prev_read), manga_id, chapter_index),
            )
            .await?;
        }

        Ok::<_, Error>(chapter_id)
    })
    .await?;

    Ok(ModifyChapterResult {
        chapter_id,
        should_track: is_read == Some(true) || mark_prev_read == Some(true),
    })
}

async fn resolve_batch_chapter_ids(
    conn: &Connection,
    input: &MangaChapterBatchEditInput,
    manga_id: Option<i32>,
) -> Result<Option<Vec<(i32, i32)>>> {
    let mut results = Vec::new();
    match (manga_id, &input.chapter_ids, &input.chapter_indexes) {
        (Some(mid), Some(ids), _) => {
            for chunk in ids.chunks(500) {
                let placeholders = vec!["?"; chunk.len()].join(", ");
                let mut params = vec![Value::Integer(i64::from(mid))];
                params.extend(chunk.iter().map(|&id| Value::Integer(i64::from(id))));
                let sql = format!(
                    "SELECT id, manga FROM chapter WHERE manga = ? AND id IN ({placeholders})"
                );
                let mut rows = conn.query(&sql, params).await?;
                while let Some(row) = rows.next().await? {
                    results.push((integer_i32(&row, 0)?, integer_i32(&row, 1)?));
                }
            }
        }
        (Some(mid), None, Some(indexes)) => {
            for chunk in indexes.chunks(500) {
                let placeholders = vec!["?"; chunk.len()].join(", ");
                let mut params = vec![Value::Integer(i64::from(mid))];
                params.extend(chunk.iter().map(|&idx| Value::Integer(i64::from(idx))));
                let sql = format!(
                    "SELECT id, manga FROM chapter WHERE manga = ? AND source_order IN ({placeholders})"
                );
                let mut rows = conn.query(&sql, params).await?;
                while let Some(row) = rows.next().await? {
                    results.push((integer_i32(&row, 0)?, integer_i32(&row, 1)?));
                }
            }
        }
        (None, Some(ids), _) => {
            for chunk in ids.chunks(500) {
                let placeholders = vec!["?"; chunk.len()].join(", ");
                let params: Vec<Value> = chunk
                    .iter()
                    .map(|&id| Value::Integer(i64::from(id)))
                    .collect();
                let sql = format!("SELECT id, manga FROM chapter WHERE id IN ({placeholders})");
                let mut rows = conn.query(&sql, params).await?;
                while let Some(row) = rows.next().await? {
                    results.push((integer_i32(&row, 0)?, integer_i32(&row, 1)?));
                }
            }
        }
        _ => return Ok(None),
    }
    Ok(Some(results))
}

pub async fn modify_chapters<F>(
    conn: &Connection,
    user_id: i32,
    input: &MangaChapterBatchEditInput,
    manga_id: Option<i32>,
    delete_files: F,
) -> Result<Vec<i32>>
where
    F: FnMut(i32, i32) -> Result<bool>,
{
    let Some(change) = &input.change else {
        return Ok(Vec::new());
    };

    if change.delete == Some(true) {
        let delete_ids = if let Some(ids) = &input.chapter_ids {
            Some(ids.clone())
        } else if let (Some(indexes), Some(mid)) = (&input.chapter_indexes, manga_id) {
            let mut ids = Vec::new();
            for chunk in indexes.chunks(500) {
                let placeholders = vec!["?"; chunk.len()].join(", ");
                let mut params: Vec<Value> = chunk
                    .iter()
                    .map(|&idx| Value::Integer(i64::from(idx)))
                    .collect();
                params.push(Value::Integer(i64::from(mid)));
                let sql = format!(
                    "SELECT id FROM chapter WHERE source_order IN ({placeholders}) AND manga = ?"
                );
                let mut rows = conn.query(&sql, params).await?;
                while let Some(row) = rows.next().await? {
                    ids.push(integer_i32(&row, 0)?);
                }
            }
            Some(ids)
        } else {
            None
        };
        if let Some(ids) = delete_ids {
            delete_downloaded_chapters(conn, user_id, &ids, delete_files).await?;
        }
    }

    if change.is_read.is_none() && change.is_bookmarked.is_none() && change.last_page_read.is_none()
    {
        return Ok(Vec::new());
    }

    let Some(chapter_pairs) = resolve_batch_chapter_ids(conn, input, manga_id).await? else {
        return Ok(Vec::new());
    };

    in_scope(conn, async |conn| {
        let now = now_epoch_seconds();
        let sql = build_chapter_user_upsert_sql(
            change.is_read.is_some(),
            change.is_bookmarked.is_some(),
            change.last_page_read.is_some(),
        );
        for &(chapter_id, _) in &chapter_pairs {
            let params = build_chapter_user_upsert_params(
                chapter_id,
                user_id,
                change.is_read,
                change.is_bookmarked,
                change.last_page_read,
                now,
            );
            conn.execute(&sql, params).await?;
        }
        Ok::<_, Error>(())
    })
    .await?;

    if change.is_read == Some(true) {
        let mut manga_ids: Vec<i32> = chapter_pairs
            .into_iter()
            .map(|(_, mid)| mid)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        manga_ids.sort_unstable();
        Ok(manga_ids)
    } else {
        Ok(Vec::new())
    }
}

pub async fn get_chapters_meta_maps(
    conn: &Connection,
    user_id: i32,
    chapter_ids: &[i32],
) -> Result<HashMap<i32, HashMap<String, String>>> {
    let mut result: HashMap<i32, HashMap<String, String>> = HashMap::new();
    for chunk in chapter_ids.chunks(500) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let mut params: Vec<Value> = chunk
            .iter()
            .map(|&id| Value::Integer(i64::from(id)))
            .collect();
        params.push(Value::Integer(i64::from(user_id)));
        let sql = format!(
            "SELECT chapter_ref, meta_key, value FROM chaptermeta \
             WHERE chapter_ref IN ({placeholders}) AND user_id = ?"
        );
        let mut rows = conn.query(&sql, params).await?;
        while let Some(row) = rows.next().await? {
            let chapter_id = integer_i32(&row, 0)?;
            let key = text(&row, 1)?;
            let value = text(&row, 2)?;
            result.entry(chapter_id).or_default().insert(key, value);
        }
    }
    Ok(result)
}

pub async fn get_chapter_meta_map(
    conn: &Connection,
    user_id: i32,
    chapter_id: i32,
) -> Result<HashMap<String, String>> {
    let mut rows = conn
        .query(
            "SELECT meta_key, value FROM chaptermeta WHERE user_id = ? AND chapter_ref = ?",
            (user_id, chapter_id),
        )
        .await?;
    let mut result = HashMap::new();
    while let Some(row) = rows.next().await? {
        result.insert(text(&row, 0)?, text(&row, 1)?);
    }
    Ok(result)
}

pub async fn modify_chapter_meta_by_index(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    chapter_index: i32,
    key: &str,
    value: &str,
) -> Result<()> {
    in_scope(conn, async |conn| {
        let mut rows = conn
            .query(
                "SELECT id FROM chapter WHERE manga = ? AND source_order = ?",
                (manga_id, chapter_index),
            )
            .await?;
        let chapter_id = match rows.next().await? {
            Some(row) => integer_i32(&row, 0)?,
            None => {
                return Err(Error::NotFound(format!(
                    "chapter index {chapter_index} for manga {manga_id} not found"
                )));
            }
        };
        drop(rows);
        modify_chapter_meta(conn, user_id, chapter_id, key, value).await
    })
    .await
}

pub async fn modify_chapter_meta(
    conn: &Connection,
    user_id: i32,
    chapter_id: i32,
    key: &str,
    value: &str,
) -> Result<()> {
    let mut inner = HashMap::new();
    inner.insert(key.to_owned(), value.to_owned());
    let mut outer = HashMap::new();
    outer.insert(chapter_id, inner);
    modify_chapters_metas(conn, user_id, &outer).await
}

pub async fn modify_chapters_metas<S1: BuildHasher, S2: BuildHasher>(
    conn: &Connection,
    user_id: i32,
    meta_by_chapter_id: &HashMap<i32, HashMap<String, String, S2>, S1>,
) -> Result<()> {
    if meta_by_chapter_id.is_empty() {
        return Ok(());
    }
    in_scope(conn, async |conn| {
        for (&chapter_id, entries) in meta_by_chapter_id {
            for (key, value) in entries {
                conn.execute(
                    "INSERT INTO chaptermeta (chapter_ref, meta_key, value, user_id) \
                     VALUES (?, ?, ?, ?) \
                     ON CONFLICT (user_id, chapter_ref, meta_key) DO UPDATE SET \
                     value = excluded.value",
                    (chapter_id, key.as_str(), value.as_str(), user_id),
                )
                .await?;
            }
        }
        Ok(())
    })
    .await
}

pub async fn delete_chapter<F>(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    chapter_index: i32,
    delete_files: F,
) -> Result<Vec<i32>>
where
    F: FnMut(i32, i32) -> Result<bool>,
{
    in_scope(conn, async |conn| {
        let mut rows = conn
            .query(
                "SELECT id FROM chapter WHERE manga = ? AND source_order = ?",
                (manga_id, chapter_index),
            )
            .await?;
        let chapter_id = match rows.next().await? {
            Some(row) => integer_i32(&row, 0)?,
            None => {
                return Err(Error::NotFound(format!(
                    "chapter index {chapter_index} for manga {manga_id} not found"
                )));
            }
        };
        drop(rows);
        delete_downloaded_chapters(conn, user_id, &[chapter_id], delete_files).await
    })
    .await
}

pub async fn delete_downloaded_chapters<F>(
    conn: &Connection,
    user_id: i32,
    chapter_ids: &[i32],
    mut delete_files: F,
) -> Result<Vec<i32>>
where
    F: FnMut(i32, i32) -> Result<bool>,
{
    if chapter_ids.is_empty() {
        return Ok(Vec::new());
    }

    in_scope(conn, async |conn| {
        let mut deleted = Vec::new();
        for chunk in chapter_ids.chunks(500) {
            let placeholders = vec!["?"; chunk.len()].join(", ");
            let mut update_params = vec![Value::Integer(i64::from(user_id))];
            update_params.extend(chunk.iter().map(|&id| Value::Integer(i64::from(id))));
            conn.execute(
                &format!(
                    "UPDATE chapteruser SET is_download_requested = 0, is_downloaded = 0 \
                     WHERE user_id = ? AND chapter IN ({placeholders})"
                ),
                update_params,
            )
            .await?;

            let select_params: Vec<Value> = chunk
                .iter()
                .map(|&id| Value::Integer(i64::from(id)))
                .collect();
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT c.manga, c.id FROM chapter c \
                         WHERE c.id IN ({placeholders}) \
                         AND NOT EXISTS ( \
                             SELECT 1 FROM chapteruser cu \
                             WHERE cu.chapter = c.id AND cu.is_download_requested = 1 \
                         )"
                    ),
                    select_params,
                )
                .await?;
            while let Some(row) = rows.next().await? {
                deleted.push((integer_i32(&row, 0)?, integer_i32(&row, 1)?));
            }
        }

        if deleted.is_empty() {
            return Ok(Vec::new());
        }

        for &(manga_id, chapter_id) in &deleted {
            delete_files(manga_id, chapter_id)?;
        }

        let deleted_ids: Vec<i32> = deleted.iter().map(|&(_, id)| id).collect();
        for chunk in deleted_ids.chunks(500) {
            let del_placeholders = vec!["?"; chunk.len()].join(", ");
            let del_params: Vec<Value> = chunk
                .iter()
                .map(|&id| Value::Integer(i64::from(id)))
                .collect();
            conn.execute(
                &format!("UPDATE chapter SET is_downloaded = 0 WHERE id IN ({del_placeholders})"),
                del_params,
            )
            .await?;
        }

        Ok(deleted_ids)
    })
    .await
}

pub async fn get_recent_chapters(
    conn: &Connection,
    user_id: i32,
    page_num: usize,
) -> Result<PaginatedList<MangaChapter>> {
    let Some(offset) = page_num
        .checked_mul(PAGINATION_FACTOR)
        .and_then(|value| i64::try_from(value).ok())
    else {
        return Ok(PaginatedList {
            page: Vec::new(),
            has_next_page: false,
        });
    };
    let limit = i64::try_from(PAGINATION_FACTOR + 1).unwrap_or(51);
    let sql = format!(
        "SELECT {chapter_cols}, \
         m.id, m.source, m.url, m.title, m.thumbnail_url, m.thumbnail_url_last_fetched, \
         m.initialized, m.artist, m.author, m.description, m.genre, m.status, \
         m.real_url, m.last_fetched_at, m.chapters_last_fetched_at, m.update_strategy, \
         mu.in_library, mu.in_library_at, m.memo \
         FROM chapter c \
         INNER JOIN manga m ON c.manga = m.id \
         INNER JOIN mangauser mu ON mu.manga = m.id AND mu.user_id = ?1 \
         WHERE mu.in_library = 1 AND c.fetched_at > mu.in_library_at \
         ORDER BY c.fetched_at DESC LIMIT ?2 OFFSET ?3",
        chapter_cols = CHAPTER_COLUMNS
            .split(", ")
            .map(|col| format!("c.{col}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let mut rows = conn.query(&sql, (user_id, limit, offset)).await?;
    let mut items = Vec::with_capacity(PAGINATION_FACTOR + 1);
    while let Some(row) = rows.next().await? {
        let chapter = chapter_from_row(&row, 0)?;
        let manga = recent_manga_from_row(&row, 13)?;
        items.push(MangaChapter { manga, chapter });
    }
    let has_next_page = items.len() > PAGINATION_FACTOR;
    items.truncate(PAGINATION_FACTOR);
    Ok(PaginatedList {
        page: items,
        has_next_page,
    })
}

pub async fn update_chapter_progress(
    conn: &Connection,
    user_id: i32,
    manga_id: i32,
    chapter_index: i32,
    page_no: i32,
) -> Result<ModifyChapterResult> {
    let mut rows = conn
        .query(
            "SELECT id, page_count FROM chapter WHERE source_order = ? AND manga = ?",
            (chapter_index, manga_id),
        )
        .await?;
    let (chapter_id, page_count) = match rows.next().await? {
        Some(row) => (integer_i32(&row, 0)?, integer_i32(&row, 1)?),
        None => {
            return Err(Error::NotFound(format!(
                "chapter index {chapter_index} for manga {manga_id} not found"
            )));
        }
    };
    drop(rows);

    let one_indexed_page_no = page_no + 1;
    let is_read = (page_count == one_indexed_page_no).then_some(true);
    let now = now_epoch_seconds();
    in_scope(conn, async |conn| {
        upsert_chapter_user_fields(conn, user_id, chapter_id, is_read, None, Some(page_no), now)
            .await
    })
    .await?;

    Ok(ModifyChapterResult {
        chapter_id,
        should_track: is_read == Some(true),
    })
}
