use std::collections::HashSet;
use std::fs::{self, File};
use std::future::Future;
use std::io::{self, BufWriter};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipArchive, ZipWriter};

use crate::chapter::download_helper::get_image_count;
use crate::db::Connection;
use crate::koreader::hash::hash_file;
use crate::pages::cache::{cached_image, fetched_image};
use crate::pages::page::{ChapterPaths, Context as PageContext, true_image_url};
use crate::pages::store::{self, PageRow};
use crate::pages::{self, COMIC_INFO_FILE, page_name};
use crate::source::{HostSource, Page};

use super::{Error, Result};

const MAX_CONCURRENT_PAGES: usize = 4;
const CBZ_BUFFER_SIZE: usize = 64 * 1024;

pub fn cleanup_parent_folders_for(file: &Path, root_path: &Path) {
    let Some(folder) = file.parent() else {
        return;
    };
    if !folder.is_dir() {
        return;
    }
    if folder == root_path {
        return;
    }
    let is_empty = fs::read_dir(folder).is_ok_and(|mut entries| entries.next().is_none());
    if !is_empty {
        return;
    }
    if fs::remove_dir(folder).is_ok() {
        cleanup_parent_folders_for(folder, root_path);
    }
}

pub fn extract_cbz_file(cbz_file: &Path, chapter_folder: &Path) -> Result<()> {
    if !cbz_file.exists() {
        return Ok(());
    }
    if !chapter_folder.exists() {
        fs::create_dir_all(chapter_folder)?;
    }
    {
        let file = File::open(cbz_file)?;
        let mut archive = ZipArchive::new(file).map_err(|error| Error::Io(error.to_string()))?;
        for index in 0..archive.len() {
            let mut entry = archive
                .by_index(index)
                .map_err(|error| Error::Io(error.to_string()))?;
            let name = entry
                .name()
                .map_err(|error| Error::Io(error.to_string()))?
                .to_string();
            let out_path = chapter_folder.join(name);
            if entry.is_dir() {
                fs::create_dir_all(&out_path)?;
                continue;
            }
            if let Some(parent) = out_path.parent() {
                fs::create_dir_all(parent)?;
            }
            let mut out_file = File::create(&out_path)?;
            io::copy(&mut entry, &mut out_file)?;
        }
    }
    fs::remove_file(cbz_file)?;
    Ok(())
}

pub fn create_cbz_from_dir(cache_dir: &Path, cbz_path: &Path) -> Result<()> {
    if let Some(parent) = cbz_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let output_file = File::create(cbz_path)?;
    let mut writer = ZipWriter::new(BufWriter::with_capacity(CBZ_BUFFER_SIZE, output_file));
    let stored = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
    let deflated = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);

    if cache_dir.is_dir() {
        let mut entries: Vec<String> = fs::read_dir(cache_dir)?
            .flatten()
            .filter(|entry| entry.path().is_file())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        entries.sort();

        for name in entries {
            let options = if name.eq_ignore_ascii_case(COMIC_INFO_FILE) {
                deflated
            } else {
                stored
            };
            writer
                .start_file(&name, options)
                .map_err(|error| Error::Io(error.to_string()))?;
            let mut src = File::open(cache_dir.join(&name))?;
            io::copy(&mut src, &mut writer)?;
        }
    }
    writer
        .finish()
        .map_err(|error| Error::Io(error.to_string()))?;

    if cache_dir.exists() && cache_dir.is_dir() {
        fs::remove_dir_all(cache_dir)?;
    }
    Ok(())
}

pub fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<()> {
    if !dst.exists() {
        fs::create_dir_all(dst)?;
    }
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        if src_path.is_dir() {
            copy_dir_recursive(&src_path, &dst_path)?;
        } else {
            fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

fn move_dir_or_copy(src: &Path, dst: &Path) -> Result<()> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }
    if fs::rename(src, dst).is_ok() {
        return Ok(());
    }
    copy_dir_recursive(src, dst)?;
    if src.exists() {
        fs::remove_dir_all(src)?;
    }
    Ok(())
}

pub async fn delete_chapter_download(
    conn: &Connection,
    paths: &ChapterPaths,
    downloads_root: &Path,
    chapter_id: i32,
    download_as_cbz: bool,
) -> Result<bool> {
    let cbz_path = PathBuf::from(&paths.cbz);
    let folder_path = PathBuf::from(&paths.download_dir);
    let root = downloads_root.to_path_buf();

    let (existed, deleted) = tokio::task::spawn_blocking(move || {
        let (target, existed, deleted) =
            if cbz_path.exists() || (!folder_path.exists() && download_as_cbz) {
                if !cbz_path.exists() {
                    return (false, true);
                }
                let ok = fs::remove_file(&cbz_path).is_ok();
                (cbz_path, true, ok)
            } else {
                if !folder_path.exists() {
                    return (false, true);
                }
                let ok = fs::remove_dir_all(&folder_path).is_ok();
                (folder_path, true, ok)
            };
        cleanup_parent_folders_for(&target, &root);
        (existed, deleted)
    })
    .await
    .map_err(|error| Error::Io(error.to_string()))?;

    if existed && deleted {
        conn.execute(
            "UPDATE chapter SET koreader_hash = NULL WHERE id = ?",
            (chapter_id,),
        )
        .await?;
    }
    Ok(deleted)
}

#[expect(
    clippy::cast_precision_loss,
    reason = "matches Kotlin Float progress = (pageNum + 1).toFloat() / pageCount"
)]
fn page_progress(completed: i32, total: i32) -> f32 {
    completed as f32 / total as f32
}

fn collect_existing_stems(dir: &Path, stems: &mut HashSet<String>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some((stem, _)) = name.split_once('.') {
            stems.insert(stem.to_owned());
        }
    }
}

async fn fetch_chapter_pages(conn: &Connection, chapter_id: i64) -> Result<Vec<PageRow>> {
    let mut rows = conn
        .query(
            r#"SELECT "index", url, image_url FROM page WHERE chapter = ?1 ORDER BY "index" ASC"#,
            turso::params![chapter_id],
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(PageRow {
            index: row.get(0)?,
            url: row.get(1)?,
            image_url: row.get(2)?,
        });
    }
    Ok(out)
}

async fn prepare_download_dirs(
    paths: ChapterPaths,
    download_as_cbz: bool,
) -> Result<HashSet<String>> {
    tokio::task::spawn_blocking(move || {
        if download_as_cbz {
            extract_cbz_file(Path::new(&paths.cbz), Path::new(&paths.download_dir))?;
        }
        let cache_dir = Path::new(&paths.cache_dir);
        fs::create_dir_all(cache_dir)?;
        let mut existing = HashSet::new();
        collect_existing_stems(Path::new(&paths.download_dir), &mut existing);
        collect_existing_stems(cache_dir, &mut existing);
        Ok(existing)
    })
    .await
    .map_err(|error| Error::Io(error.to_string()))?
}

async fn finalize_chapter_files(
    paths: ChapterPaths,
    download_as_cbz: bool,
) -> Result<Option<String>> {
    tokio::task::spawn_blocking(move || {
        let cache_dir = Path::new(&paths.cache_dir);
        let cbz_path = Path::new(&paths.cbz);
        if download_as_cbz {
            create_cbz_from_dir(cache_dir, cbz_path)?;
        } else {
            move_dir_or_copy(cache_dir, Path::new(&paths.download_dir))?;
        }
        let hash = cbz_path.exists().then(|| hash_file(cbz_path)).flatten();
        if cache_dir.exists() {
            fs::remove_dir_all(cache_dir)?;
        }
        Ok(hash)
    })
    .await
    .map_err(|error| Error::Io(error.to_string()))?
}

async fn fetch_single_page(
    source: Arc<HostSource>,
    mut page: Page,
    cache_dir: String,
    file_name: String,
) -> Result<Option<(i32, String)>> {
    let resolved_url = if page.image_url.is_none() {
        let url = true_image_url(source.as_ref(), &mut page).await?;
        Some((page.index, url))
    } else {
        None
    };
    let _ = cached_image(&cache_dir, &file_name, 0, || async {
        Ok(fetched_image(source.fetch_image(&page, None).await?))
    })
    .await?;
    Ok(resolved_url)
}

async fn handle_joined_page<F, Fut>(
    conn: &Connection,
    chapter_id: i32,
    page_count: i32,
    completed: &mut i32,
    joined: std::result::Result<Result<Option<(i32, String)>>, tokio::task::JoinError>,
    step: &mut F,
) -> Result<()>
where
    F: FnMut(f32, bool) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let resolved = joined.map_err(|error| Error::Io(error.to_string()))??;
    if let Some((index, url)) = resolved {
        store::set_page_image_url(conn, i64::from(chapter_id), i64::from(index), &url).await?;
    }
    *completed += 1;
    step(page_progress(*completed, page_count), false).await
}

async fn download_missing_pages<F, Fut>(
    page_ctx: &PageContext<'_>,
    manga_id: i32,
    chapter_id: i32,
    page_count: i32,
    missing_indices: Vec<i32>,
    cancel: &CancellationToken,
    step: &mut F,
) -> Result<()>
where
    F: FnMut(f32, bool) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let manga = store::manga(page_ctx.conn, i64::from(manga_id)).await?;
    let all_pages = fetch_chapter_pages(page_ctx.conn, i64::from(chapter_id)).await?;
    let source = page_ctx
        .sources
        .get(manga.source)
        .ok_or(pages::Error::SourceMissing)?;

    let mut completed = page_count - i32::try_from(missing_indices.len()).unwrap_or(0);
    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_PAGES));
    let mut set = JoinSet::new();

    for page_num in missing_indices {
        let permit = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                set.abort_all();
                return Err(Error::StopDownload);
            }
            permit = Arc::clone(&semaphore).acquire_owned() => {
                permit.map_err(|error| Error::Io(error.to_string()))?
            }
        };
        let row_pos = usize::try_from(page_num).map_err(|_| pages::Error::Invalid("page index"))?;
        let row = all_pages
            .get(row_pos)
            .ok_or(pages::Error::NoSuchElement("page not found"))?;
        let page = Page {
            index: page_num,
            url: row.url.clone(),
            image_url: row.image_url.clone(),
        };
        let source = Arc::clone(&source);
        let cache_dir = page_ctx.paths.cache_dir.clone();
        let file_name = page_name(page_num, page_count);
        set.spawn(async move {
            let _permit = permit;
            fetch_single_page(source, page, cache_dir, file_name).await
        });

        while let Some(joined) = set.try_join_next() {
            if let Err(error) = handle_joined_page(
                page_ctx.conn,
                chapter_id,
                page_count,
                &mut completed,
                joined,
                step,
            )
            .await
            {
                set.abort_all();
                return Err(error);
            }
        }
    }

    while let Some(joined) = tokio::select! {
        biased;
        () = cancel.cancelled() => {
            set.abort_all();
            return Err(Error::StopDownload);
        }
        next = set.join_next() => next,
    } {
        if let Err(error) = handle_joined_page(
            page_ctx.conn,
            chapter_id,
            page_count,
            &mut completed,
            joined,
            step,
        )
        .await
        {
            set.abort_all();
            return Err(error);
        }
    }
    Ok(())
}

pub async fn download_chapter_files<F, Fut>(
    page_ctx: &PageContext<'_>,
    manga_id: i32,
    chapter_id: i32,
    page_count: i32,
    step: F,
) -> Result<bool>
where
    F: FnMut(f32, bool) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    download_chapter_files_cancellable(
        page_ctx,
        manga_id,
        chapter_id,
        page_count,
        CancellationToken::new(),
        step,
    )
    .await
}

pub(crate) async fn download_chapter_files_cancellable<F, Fut>(
    page_ctx: &PageContext<'_>,
    manga_id: i32,
    chapter_id: i32,
    page_count: i32,
    cancel: CancellationToken,
    mut step: F,
) -> Result<bool>
where
    F: FnMut(f32, bool) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    if page_count <= 0 {
        return Err(Error::Invalid(
            "pageCount must be greater than 0 - getChapterDownloadReady not called".to_owned(),
        ));
    }
    let paths_clone = page_ctx.paths.clone();
    let download_as_cbz = page_ctx.download_as_cbz;
    let existing_count = tokio::task::spawn_blocking(move || {
        get_image_count(&paths_clone, download_as_cbz)
            .ok()
            .and_then(|count| i32::try_from(count).ok())
            .unwrap_or(0)
    })
    .await
    .map_err(|error| Error::Io(error.to_string()))?;

    if existing_count != 0 && existing_count != page_count {
        return Err(Error::Invalid(
            "existingDownloadPageCount must be 0 or equal to pageCount - getChapterDownloadReady not called".to_owned(),
        ));
    }

    if existing_count == page_count {
        step(1.0, false).await?;
        return Ok(true);
    }

    let existing = prepare_download_dirs(page_ctx.paths.clone(), download_as_cbz).await?;
    let missing_indices: Vec<i32> = (0..page_count)
        .filter(|&page_num| !existing.contains(&page_name(page_num, page_count)))
        .collect();

    if !missing_indices.is_empty() {
        download_missing_pages(
            page_ctx,
            manga_id,
            chapter_id,
            page_count,
            missing_indices,
            &cancel,
            &mut step,
        )
        .await?;
    }

    if cancel.is_cancelled() {
        return Err(Error::StopDownload);
    }

    if let Some(rules) = page_ctx
        .sources
        .config()
        .and_then(|config| config.get_json("downloadConversions"))
        && rules.as_object().is_some_and(|rules| !rules.is_empty())
    {
        super::conversion::convert_pages(Path::new(&page_ctx.paths.cache_dir), &rules, &cancel)
            .await?;
    }
    let hash = finalize_chapter_files(page_ctx.paths.clone(), download_as_cbz).await?;
    if let Some(hash) = hash {
        page_ctx
            .conn
            .execute(
                "UPDATE chapter SET koreader_hash = ? WHERE id = ?",
                (hash, chapter_id),
            )
            .await?;
    }

    Ok(true)
}
