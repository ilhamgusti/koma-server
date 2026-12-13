use std::collections::HashMap;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;

use crate::db::Connection;
use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::header::{CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, Method};
use axum::response::{IntoResponse, Response};
use tokio::io::AsyncReadExt;
use tokio_util::io::ReaderStream;

use crate::chapter::download_helper::write_folder_archive;
use crate::chapter::get_cbz_file_name;
use crate::chapter::model::{CHAPTER_COLUMNS, Chapter, chapter_from_row, text};
use crate::chapter::ops::modify_chapter;
use crate::pages::chapter_files::ChapterFiles;
use crate::user;

use super::{RestDeps, RestError, authorize, connect, download_as_cbz, flag};

const MODERN: &str = "application/vnd.comicbook+zip";

pub async fn download(
    State(deps): State<Arc<RestDeps>>,
    method: Method,
    headers: HeaderMap,
    AxumPath(chapter_id): AxumPath<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Response, RestError> {
    let Ok(chapter_id) = chapter_id.parse::<i32>() else {
        return Err(RestError::NotFound);
    };
    let conn = connect(&deps).await?;
    let user_id = authorize(&deps, &conn, &headers, &query, flag(&query, "opds")).await?;
    let mime = cbz_media_type(&conn, user_id).await?;
    let (chapter, title) = chapter_with_title(&conn, chapter_id).await?;
    let file_name = get_cbz_file_name(&title, &chapter);
    let paths = deps
        .paths
        .chapters
        .resolve(&conn, chapter.manga_id, chapter.id)
        .await?
        .ok_or(RestError::NotFound)?;
    let as_cbz = download_as_cbz(&deps.config);
    let head = method == Method::HEAD;
    let (size, file) = tokio::task::spawn_blocking(move || {
        if head {
            Ok((
                crate::chapter::get_chapter_archive_size(&paths, as_cbz).unwrap_or(0),
                None,
            ))
        } else {
            archive_file(
                ChapterFiles::select(&paths, as_cbz),
                chapter.manga_id,
                chapter.id,
            )
            .map(|(size, file)| (size, Some(file)))
        }
    })
    .await
    .map_err(internal_error)??;
    if head {
        return Ok(cbz_response(mime, &file_name, size, Body::empty()));
    }
    if flag(&query, "markAsRead") {
        let uid = i32::try_from(user_id).map_err(|error| RestError::Internal(error.to_string()))?;
        modify_chapter(
            &conn,
            uid,
            chapter.manga_id,
            chapter.index,
            Some(true),
            None,
            None,
            None,
        )
        .await?;
    }
    let body = file.map_or_else(Body::empty, |file| {
        let reader = tokio::fs::File::from_std(file).take(size);
        Body::from_stream(ReaderStream::with_capacity(reader, 64 * 1024))
    });
    Ok(cbz_response(mime, &file_name, size, body))
}

fn cbz_response(mime: &str, file_name: &str, size: u64, body: Body) -> Response {
    (
        [
            (CONTENT_TYPE, mime.to_owned()),
            (
                CONTENT_DISPOSITION,
                format!("attachment; filename=\"{file_name}\""),
            ),
            (CONTENT_LENGTH, size.to_string()),
        ],
        body,
    )
        .into_response()
}

async fn cbz_media_type(conn: &Connection, user_id: i64) -> Result<&'static str, RestError> {
    let Some(setting) = user::settings::get("opdsCbzMimetype") else {
        return Ok(MODERN);
    };
    let value = user::settings::value(conn, user_id, setting).await?;
    Ok(match value.as_str() {
        Some("LEGACY") => "application/x-cbz",
        Some("COMPATIBLE") => "application/x-cbr",
        _ => MODERN,
    })
}

async fn chapter_with_title(
    conn: &Connection,
    chapter_id: i32,
) -> Result<(Chapter, String), RestError> {
    let sql = format!(
        "SELECT c.{cols}, m.title FROM chapter c INNER JOIN manga m ON c.manga = m.id WHERE c.id = ?1",
        cols = CHAPTER_COLUMNS.replace(", ", ", c.")
    );
    let mut rows = conn.query(&sql, (chapter_id,)).await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| RestError::BadRequest(format!("ChapterId {chapter_id} not found")))?;
    let chapter = chapter_from_row(&row, 0)?;
    let title = text(&row, 13)?;
    Ok((chapter, title))
}

fn archive_file(
    files: ChapterFiles,
    manga_id: i32,
    chapter_id: i32,
) -> Result<(u64, fs::File), RestError> {
    match files {
        ChapterFiles::Archive(cbz) => {
            if !Path::new(&cbz).exists() {
                return Err(RestError::BadRequest(format!(
                    "CBZ file not found for chapter ID: {chapter_id} (Manga ID: {manga_id})"
                )));
            }
            let mut file = fs::File::open(cbz).map_err(internal_error)?;
            let metadata = file.metadata().map_err(internal_error)?;
            if metadata.is_dir() {
                file.read_exact(&mut [0]).map_err(internal_error)?;
                return Err(RestError::Internal("CBZ path is a directory".to_owned()));
            }
            Ok((metadata.len(), file))
        }
        ChapterFiles::Folder(dir) => {
            let path = Path::new(&dir);
            if !fs::read_dir(path).is_ok_and(|mut entries| entries.next().is_some()) {
                return Err(RestError::BadRequest(format!(
                    "Invalid folder to create CBZ for chapter ID: {chapter_id}"
                )));
            }
            let mut file = tempfile::tempfile().map_err(internal_error)?;
            write_folder_archive(path, &mut file)?;
            let size = file.metadata().map_err(internal_error)?.len();
            file.seek(SeekFrom::Start(0)).map_err(internal_error)?;
            Ok((size, file))
        }
    }
}

fn internal_error(error: impl std::fmt::Display) -> RestError {
    RestError::Internal(error.to_string())
}
