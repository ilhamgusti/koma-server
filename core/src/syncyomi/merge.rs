use std::hash::Hash;

use indexmap::{IndexMap, IndexSet};

use super::kotlin::{millis_of_seconds, seconds_of_millis};
use crate::backup::{Backup, BackupCategory, BackupChapter, BackupManga, BackupSource};

fn last_wins<'a, K: Hash + Eq, T: 'a>(
    items: impl IntoIterator<Item = &'a T>,
    key: impl Fn(&'a T) -> K,
) -> IndexMap<K, &'a T> {
    let mut map = IndexMap::new();
    for item in items {
        map.insert(key(item), item);
    }
    map
}

fn is_fresh(modified: i64, last_sync: i64) -> bool {
    last_sync == 0 || modified > last_sync
}

fn uid(category: &BackupCategory) -> i64 {
    category.uid.unwrap_or(0)
}

fn name(category: &BackupCategory) -> &str {
    category.name.as_deref().unwrap_or("")
}

fn order(category: &BackupCategory) -> i32 {
    category.order.unwrap_or(0)
}

fn manga_key(manga: &BackupManga) -> (i64, &str) {
    (
        manga.source.unwrap_or(0),
        manga.url.as_deref().unwrap_or(""),
    )
}

fn chapter_url(chapter: &BackupChapter) -> &str {
    chapter.url.as_deref().unwrap_or("")
}

fn source_id(source: &BackupSource) -> i64 {
    source.source_id.unwrap_or(0)
}

#[must_use]
pub fn merge_sync_data(
    local: Option<&Backup>,
    remote: Option<&Backup>,
    last_sync_ms: i64,
    syncing_chapters: bool,
) -> Backup {
    let empty_mangas: &[BackupManga] = &[];
    let empty_categories: &[BackupCategory] = &[];
    let categories = merge_categories(
        local.map(|backup| backup.backup_categories.as_slice()),
        remote.map(|backup| backup.backup_categories.as_slice()),
        last_sync_ms,
    );
    let mangas = merge_mangas(
        local.map_or(empty_mangas, |backup| backup.backup_manga.as_slice()),
        remote.map_or(empty_mangas, |backup| backup.backup_manga.as_slice()),
        local.map_or(empty_categories, |backup| {
            backup.backup_categories.as_slice()
        }),
        remote.map_or(empty_categories, |backup| {
            backup.backup_categories.as_slice()
        }),
        &categories,
        last_sync_ms,
        syncing_chapters,
    );
    let sources = merge_sources(
        local.map(|backup| backup.backup_sources.as_slice()),
        remote.map(|backup| backup.backup_sources.as_slice()),
    );
    Backup {
        backup_manga: mangas,
        backup_categories: categories,
        backup_sources: sources,
        meta: Vec::new(),
        server_settings: None,
        user_settings: None,
        deletions: Vec::new(),
    }
}

fn merge_categories(
    local: Option<&[BackupCategory]>,
    remote: Option<&[BackupCategory]>,
    last_sync_ms: i64,
) -> Vec<BackupCategory> {
    match (local, remote) {
        (None, None) => Vec::new(),
        (None, Some(remote)) => remote.to_vec(),
        (Some(local), None) => local.to_vec(),
        (Some(local), Some(remote)) => merge_both_categories(local, remote, last_sync_ms),
    }
}

fn merge_both_categories(
    local: &[BackupCategory],
    remote: &[BackupCategory],
    last_sync_ms: i64,
) -> Vec<BackupCategory> {
    let by_uid = last_wins(local.iter().filter(|category| uid(category) != 0), uid);
    let by_name = last_wins(local, name);
    let mut result = Vec::new();
    let mut processed: Vec<&BackupCategory> = Vec::new();
    for remote_category in remote {
        let matched = by_uid
            .get(&uid(remote_category))
            .or_else(|| by_name.get(name(remote_category)))
            .copied();
        if let Some(local_category) = matched {
            processed.push(local_category);
            if local_category.version.unwrap_or(0) >= remote_category.version.unwrap_or(0) {
                result.push(local_category.clone());
            } else {
                let mut kept = remote_category.clone();
                if uid(remote_category) == 0 {
                    kept.uid = local_category.uid;
                }
                result.push(kept);
            }
        } else {
            let modified = millis_of_seconds(remote_category.last_modified_at.unwrap_or(0));
            if is_fresh(modified, last_sync_ms) {
                result.push(remote_category.clone());
            }
        }
    }
    for local_category in local {
        let modified = millis_of_seconds(local_category.last_modified_at.unwrap_or(0));
        if !processed.contains(&local_category) && is_fresh(modified, last_sync_ms) {
            result.push(local_category.clone());
        }
    }
    result.sort_by_key(order);
    result
}

fn merge_mangas(
    local: &[BackupManga],
    remote: &[BackupManga],
    local_categories: &[BackupCategory],
    remote_categories: &[BackupCategory],
    merged_categories: &[BackupCategory],
    last_sync_ms: i64,
    syncing_chapters: bool,
) -> Vec<BackupManga> {
    let last_sync_secs = seconds_of_millis(last_sync_ms);
    let local_map = last_wins(local, manga_key);
    let remote_map = last_wins(remote, manga_key);
    let local_by_order = last_wins(local_categories, order);
    let remote_by_order = last_wins(remote_categories, order);
    let merged_by_name = last_wins(merged_categories, name);
    let keys: IndexSet<(i64, &str)> = local_map.keys().chain(remote_map.keys()).copied().collect();
    keys.iter()
        .filter_map(|key| match (local_map.get(key), remote_map.get(key)) {
            (Some(local_manga), None) => keep_manga(local_manga, last_sync_secs)
                .map(|manga| remap_categories(manga, &local_by_order, &merged_by_name)),
            (None, Some(remote_manga)) => keep_manga(remote_manga, last_sync_secs)
                .map(|manga| remap_categories(manga, &remote_by_order, &merged_by_name)),
            (Some(local_manga), Some(remote_manga)) => {
                let chapters = merge_chapters(
                    &local_manga.chapters,
                    &remote_manga.chapters,
                    last_sync_secs,
                    syncing_chapters,
                );
                if local_manga.version >= remote_manga.version {
                    let manga = clone_manga_with_chapters(local_manga, chapters);
                    Some(remap_categories(manga, &local_by_order, &merged_by_name))
                } else {
                    let manga = clone_manga_with_chapters(remote_manga, chapters);
                    Some(remap_categories(manga, &remote_by_order, &merged_by_name))
                }
            }
            (None, None) => None,
        })
        .collect()
}

fn clone_manga_with_chapters(src: &BackupManga, chapters: Vec<BackupChapter>) -> BackupManga {
    BackupManga {
        source: src.source,
        url: src.url.clone(),
        title: src.title.clone(),
        artist: src.artist.clone(),
        author: src.author.clone(),
        description: src.description.clone(),
        genre: src.genre.clone(),
        status: src.status,
        thumbnail_url: src.thumbnail_url.clone(),
        date_added: src.date_added,
        viewer: src.viewer,
        chapters,
        categories: src.categories.clone(),
        tracking: src.tracking.clone(),
        favorite: src.favorite,
        chapter_flags: src.chapter_flags,
        viewer_flags: src.viewer_flags,
        history: src.history.clone(),
        update_strategy: src.update_strategy,
        last_modified_at: src.last_modified_at,
        version: src.version,
        initialized: src.initialized,
        memo: src.memo.clone(),
        meta: src.meta.clone(),
    }
}

fn keep_manga(manga: &BackupManga, last_sync_secs: i64) -> Option<BackupManga> {
    is_fresh(manga.last_modified_at, last_sync_secs).then(|| manga.clone())
}

fn remap_categories(
    mut manga: BackupManga,
    by_order: &IndexMap<i32, &BackupCategory>,
    merged_by_name: &IndexMap<&str, &BackupCategory>,
) -> BackupManga {
    manga.categories = manga
        .categories
        .iter()
        .filter_map(|id| {
            let category = by_order.get(id)?;
            merged_by_name
                .get(name(category))
                .map(|merged| order(merged))
        })
        .collect();
    manga
}

fn merge_chapters(
    local: &[BackupChapter],
    remote: &[BackupChapter],
    last_sync_secs: i64,
    syncing_chapters: bool,
) -> Vec<BackupChapter> {
    if !syncing_chapters {
        return remote.to_vec();
    }
    let local_map = last_wins(local, chapter_url);
    let remote_map = last_wins(remote, chapter_url);
    let keys: IndexSet<&str> = local_map.keys().chain(remote_map.keys()).copied().collect();
    keys.into_iter()
        .filter_map(|key| match (local_map.get(key), remote_map.get(key)) {
            (Some(local_chapter), None) => keep_chapter(local_chapter, last_sync_secs),
            (None, Some(remote_chapter)) => keep_chapter(remote_chapter, last_sync_secs),
            (Some(local_chapter), Some(remote_chapter)) => Some(choose_chapter(
                local_chapter,
                remote_chapter,
                local.len() < remote.len(),
            )),
            (None, None) => None,
        })
        .collect()
}

fn keep_chapter(chapter: &BackupChapter, last_sync_secs: i64) -> Option<BackupChapter> {
    is_fresh(chapter.last_modified_at, last_sync_secs).then(|| chapter.clone())
}

fn choose_chapter(
    local: &BackupChapter,
    remote: &BackupChapter,
    local_is_shorter: bool,
) -> BackupChapter {
    if local.version < remote.version {
        return remote.clone();
    }
    let mut chosen = local.clone();
    if local_is_shorter {
        chosen.source_order = remote.source_order;
    }
    chosen
}

fn merge_sources(
    local: Option<&[BackupSource]>,
    remote: Option<&[BackupSource]>,
) -> Vec<BackupSource> {
    let local_map = last_wins(local.unwrap_or(&[]), source_id);
    let remote_map = last_wins(remote.unwrap_or(&[]), source_id);
    let keys: IndexSet<i64> = local_map.keys().chain(remote_map.keys()).copied().collect();
    keys.iter()
        .filter_map(|key| match (local_map.get(key), remote_map.get(key)) {
            (Some(local_source), _) => Some((*local_source).clone()),
            (None, Some(remote_source)) => Some((*remote_source).clone()),
            (None, None) => None,
        })
        .collect()
}
