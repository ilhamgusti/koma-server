use std::io::Cursor;
use std::path::Path;
use std::time::Duration;

use image::{ImageFormat, codecs::jpeg::JpegEncoder};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::{Error, Result};
use crate::util::image::find_image_type;

fn invalid(error: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("Image conversion: {error}"))
}

pub(super) async fn convert_pages(
    dir: &Path,
    rules: &Value,
    cancel: &CancellationToken,
) -> Result<()> {
    let mut entries = tokio::fs::read_dir(dir).await?;
    let mut paths = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        if entry.file_type().await?.is_file() {
            paths.push(entry.path());
        }
    }
    for path in paths {
        if cancel.is_cancelled() {
            return Err(Error::StopDownload);
        }
        let data = tokio::fs::read(&path).await?;
        let Some(kind) = find_image_type(&data) else {
            continue;
        };
        let Some(rule) = rules.get(kind.mime()).or_else(|| rules.get("default")) else {
            continue;
        };
        let target = rule["target"]
            .as_str()
            .ok_or_else(|| invalid("missing target"))?;
        if target == kind.mime() {
            continue;
        }
        let bytes = tokio::select! {
            ()=cancel.cancelled()=>return Err(Error::StopDownload),
            result=convert(data,kind.mime(),target,rule)=>result?,
        };
        let output = find_image_type(&bytes).ok_or_else(|| invalid("unrecognized output"))?;
        let destination = path.with_extension(output.extension());
        crate::util::fs::write_atomic_async(destination.clone(), bytes).await?;
        if destination != path {
            tokio::fs::remove_file(path).await?;
        }
    }
    Ok(())
}

async fn convert(data: Vec<u8>, mime: &str, target: &str, rule: &Value) -> Result<Vec<u8>> {
    if target.starts_with("https://") || target.starts_with("http://") {
        return external(data, mime, target, rule).await;
    }
    let format = ImageFormat::from_mime_type(target).ok_or_else(|| invalid(target))?;
    let level = rule["compressionLevel"].as_f64().unwrap_or(0.9);
    let quality = (0..=100u8)
        .find(|q| f64::from(*q) >= level * 100.0 - 0.5)
        .unwrap_or(100);
    tokio::task::spawn_blocking(move || {
        let image = image::load_from_memory(&data).map_err(invalid)?;
        let mut out = Cursor::new(Vec::new());
        if format == ImageFormat::Jpeg {
            JpegEncoder::new_with_quality(&mut out, quality)
                .encode_image(&image.to_rgb8())
                .map_err(invalid)?;
        } else {
            image.write_to(&mut out, format).map_err(invalid)?;
        }
        Ok(out.into_inner())
    })
    .await
    .map_err(invalid)?
}

fn timeout(value: &Value, default: u64) -> Result<Duration> {
    let Some(raw) = value.as_str() else {
        return Ok(Duration::from_secs(default));
    };
    let nanos = crate::user::settings::parse_duration_nanos(raw).map_err(invalid)?;
    Ok(Duration::from_nanos(u64::try_from(nanos).map_err(invalid)?))
}

async fn external(data: Vec<u8>, mime: &str, target: &str, rule: &Value) -> Result<Vec<u8>> {
    let client = reqwest::Client::builder()
        .connect_timeout(timeout(&rule["connectTimeout"], 10)?)
        .timeout(timeout(&rule["callTimeout"], 30)?)
        .build()
        .map_err(invalid)?;
    let mut request = client
        .post(target)
        .header(reqwest::header::CONTENT_TYPE, mime);
    if let Some(headers) = rule["headers"].as_object() {
        for (name, value) in headers {
            if let Some(text) = value.as_str() {
                request = request.header(name, text);
            }
        }
    }
    let response = request
        .body(data)
        .send()
        .await
        .map_err(invalid)?
        .error_for_status()
        .map_err(invalid)?;
    Ok(response.bytes().await.map_err(invalid)?.to_vec())
}

#[tokio::test]
async fn converts_cached_pages_before_packaging() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("001.webp");
    image::RgbImage::new(4, 4).save(&input).unwrap();
    let rules = serde_json::json!({"image/webp":{"target":"image/jpeg","compressionLevel":0.8}});
    convert_pages(dir.path(), &rules, &CancellationToken::new())
        .await
        .unwrap();
    assert!(!input.exists());
    let output = image::open(input.with_extension("jpg")).unwrap();
    assert_eq!(output.width(), 4);
}
