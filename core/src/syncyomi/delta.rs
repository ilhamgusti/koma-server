use std::collections::{BTreeMap, HashMap};

use super::kotlin::seconds_of_millis;
use crate::backup::{BackupCategory, BackupManga};

fn at_or_after(last_modified_at: i64, since: i64) -> bool {
    last_modified_at >= since
}

#[must_use]
pub fn changed_since(mangas: Vec<BackupManga>, since: i64) -> Vec<BackupManga> {
    mangas
        .into_iter()
        .filter(|manga| {
            at_or_after(manga.last_modified_at, since)
                || manga
                    .chapters
                    .iter()
                    .any(|chapter| at_or_after(chapter.last_modified_at, since))
        })
        .map(|mut manga| {
            manga
                .chapters
                .retain(|chapter| at_or_after(chapter.last_modified_at, since));
            manga
        })
        .collect()
}

#[must_use]
pub fn changed_since_with_history(mangas: Vec<BackupManga>, since: i64) -> Vec<BackupManga> {
    mangas
        .into_iter()
        .filter(|manga| {
            at_or_after(manga.last_modified_at, since)
                || manga
                    .chapters
                    .iter()
                    .any(|chapter| at_or_after(chapter.last_modified_at, since))
                || manga.history.iter().any(|history| {
                    at_or_after(seconds_of_millis(history.last_read.unwrap_or(0)), since)
                })
        })
        .map(|mut manga| {
            manga
                .chapters
                .retain(|chapter| at_or_after(chapter.last_modified_at, since));
            manga.history.retain(|history| {
                at_or_after(seconds_of_millis(history.last_read.unwrap_or(0)), since)
            });
            manga
        })
        .collect()
}

#[must_use]
pub fn has_newer_history(local_last_read: &BTreeMap<String, i64>, remote: &BackupManga) -> bool {
    remote.history.iter().any(|history| {
        let url = history.url.as_deref().unwrap_or("");
        seconds_of_millis(history.last_read.unwrap_or(0))
            > local_last_read.get(url).copied().unwrap_or(0)
    })
}

#[must_use]
pub fn manga_key(source_id: i64, manga_url: &str) -> String {
    format!("{source_id}|{manga_url}")
}

#[must_use]
pub fn chapter_tombstone_key(source_id: i64, manga_url: &str, chapter_url: &str) -> String {
    format!("{source_id}|{manga_url}\u{1f}{chapter_url}")
}

#[must_use]
pub fn tracker_unlink_key(source_id: i64, manga_url: &str, tracker_id: i32) -> String {
    format!("{source_id}|{manga_url}\u{1f}{tracker_id}")
}

#[must_use]
pub fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFF_u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

#[must_use]
pub fn part_for_manga(source_id: i64, manga_url: &str, part_count: u32) -> u32 {
    let count = part_count.max(1);
    let key = manga_key(source_id, manga_url);
    crc32_ieee(key.as_bytes()) % count
}

pub fn to_wire_category_orders(categories: &mut [BackupCategory], mangas: &mut [BackupManga]) {
    categories.sort_by_key(|category| category.order.unwrap_or(0));
    let mut rank_by_order = HashMap::with_capacity(categories.len());
    for (index, category) in categories.iter_mut().enumerate() {
        let rank = i32::try_from(index).unwrap_or(i32::MAX);
        rank_by_order.insert(category.order.unwrap_or(0), rank);
        category.order = Some(rank);
    }
    for manga in mangas {
        manga.categories = manga
            .categories
            .iter()
            .filter_map(|order| rank_by_order.get(order).copied())
            .collect();
    }
}
