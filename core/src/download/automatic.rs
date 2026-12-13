use super::{DownloadQueue, Error, Result};
use crate::chapter::{
    AutoDownloadConfig, get_chapter_list_from_db, select_new_chapter_ids_to_download,
};
use crate::db::{Connection, DbPool};
use crate::lifecycle::TaskScope;
use crate::update::DownloadAfterUpdateCallback;
use crate::user::settings;
use std::collections::HashSet;
use std::sync::Arc;

pub(crate) fn callback(
    scope: &TaskScope,
    downloads: &Arc<DownloadQueue>,
    db: &DbPool,
) -> DownloadAfterUpdateCallback {
    let scope = scope.child();
    let queue = Arc::downgrade(downloads);
    let db = db.clone();
    Arc::new(move |manga, ids, previous| {
        let Some(queue) = queue.upgrade() else { return };
        if scope.is_cancelled() {
            return;
        }
        let conn = db.connection();
        scope.spawn(async move {
            if let Err(error) = enqueue_new(&conn, &queue, manga, &ids, previous).await {
                eprintln!("Automatic download for manga {manga}: {error}");
            }
        });
    })
}

pub(super) async fn enqueue_new(
    conn: &Connection,
    queue: &DownloadQueue,
    manga: i32,
    ids: &[i32],
    previous: f32,
) -> Result<()> {
    let mut rows = conn
        .query(
            "SELECT mu.user_id FROM mangauser mu
         JOIN usersettings s ON s.user_id=mu.user_id
         JOIN manga m ON m.id=mu.manga
         WHERE mu.manga=? AND mu.in_library=1 AND m.source<>0
         AND s.key='autoDownloadNewChapters' AND s.value='true'",
            (manga,),
        )
        .await?;
    let mut users = Vec::new();
    while let Some(row) = rows.next().await? {
        users.push(
            i32::try_from(row.get::<i64>(0)?)
                .map_err(|_| Error::Invalid("user id overflow".to_owned()))?,
        );
    }
    drop(rows);
    if users.is_empty() {
        return Ok(());
    }
    let ids: HashSet<i32> = ids.iter().copied().collect();
    let mut chapters = get_chapter_list_from_db(conn, manga).await?;
    chapters.retain(|ch| ids.contains(&ch.id));
    for user in users {
        let raw = settings::load_all_raw(conn, i64::from(user))
            .await
            .map_err(|e| Error::Invalid(e.to_string()))?;
        let pref = |key: &str| -> Result<serde_json::Value> {
            let setting = settings::get(key).ok_or_else(|| Error::Invalid(key.to_owned()))?;
            settings::value_from_raw(&raw, setting).map_err(|e| Error::Invalid(e.to_string()))
        };
        if pref("excludeEntryWithUnreadChapters")?
            .as_bool()
            .unwrap_or(true)
            && has_unread(conn, user, manga, &ids).await?
        {
            continue;
        }
        let config = AutoDownloadConfig {
            auto_download_ignore_re_uploads: pref("autoDownloadIgnoreReUploads")?
                .as_bool()
                .unwrap_or(false),
            auto_download_new_chapters_limit: pref("autoDownloadNewChaptersLimit")?
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(0),
        };
        let selected = select_new_chapter_ids_to_download(&chapters, previous, config);
        queue.enqueue_for_user(user, &selected).await?;
    }
    Ok(())
}

async fn has_unread(conn: &Connection, user: i32, manga: i32, new: &HashSet<i32>) -> Result<bool> {
    let mut rows = conn
        .query(
            "SELECT c.id FROM chapter c
         LEFT JOIN chapteruser cu ON cu.chapter=c.id AND cu.user_id=?
         WHERE c.manga=? AND COALESCE(cu.read,0)=0",
            (user, manga),
        )
        .await?;
    while let Some(row) = rows.next().await? {
        if !new.contains(&i32::try_from(row.get::<i64>(0)?).unwrap_or_default()) {
            return Ok(true);
        }
    }
    Ok(false)
}
