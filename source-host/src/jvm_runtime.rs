use std::fmt;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use flate2::read::GzDecoder;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

use crate::http_pool::shared_http_client;

pub const SUWAYOMI_JAR_URL: &str = "https://github.com/Suwayomi/Suwayomi-Server/releases/download/v2.4.2373/Suwayomi-Server-v2.4.2373.jar";
pub const SUWAYOMI_JAR_SHA256: &str =
    "dd05d523cc785b7acf90c9feac0bc84c53d5fb3af5ab2a33653646e2076e5217";
pub const HOST_JAR_URL: &str =
    "https://github.com/wasm-sources/extensions/releases/download/host-v0.1.2/extension-host.jar";
pub const HOST_JAR_SHA256: &str =
    "d78ae5f38f11a40b9d4075345f4ad1714f7304ff039b963afb12c8338af5b522";

const JRE_DIR_NAME: &str = "jre-21";

static FLIGHT: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Runtime {
    pub java: PathBuf,
    pub classpath: Vec<PathBuf>,
}

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Http(reqwest::Error),
    HttpStatus {
        url: String,
        status: u16,
    },
    Zip(zip::result::ZipError),
    ChecksumMismatch {
        asset: String,
        expected: String,
        actual: String,
    },
    UnsupportedPlatform {
        os: &'static str,
        arch: &'static str,
    },
    EmptyReleaseList,
    InvalidAssetUrl(String),
    JavaBinaryNotFound(PathBuf),
    Join(tokio::task::JoinError),
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "runtime I/O error: {error}"),
            Self::Http(error) => write!(formatter, "runtime HTTP error: {error}"),
            Self::HttpStatus { url, status } => {
                write!(formatter, "unexpected HTTP status {status} for {url}")
            }
            Self::Zip(error) => write!(formatter, "runtime zip error: {error}"),
            Self::ChecksumMismatch {
                asset,
                expected,
                actual,
            } => write!(
                formatter,
                "checksum mismatch for {asset}: expected {expected}, got {actual}"
            ),
            Self::UnsupportedPlatform { os, arch } => {
                write!(formatter, "unsupported JRE platform: {os}/{arch}")
            }
            Self::EmptyReleaseList => formatter.write_str("Adoptium returned no JRE assets"),
            Self::InvalidAssetUrl(url) => write!(formatter, "invalid asset URL: {url}"),
            Self::JavaBinaryNotFound(dir) => {
                write!(formatter, "java binary not found under {}", dir.display())
            }
            Self::Join(error) => write!(formatter, "runtime task failed: {error}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Http(error) => Some(error),
            Self::Zip(error) => Some(error),
            Self::Join(error) => Some(error),
            Self::HttpStatus { .. }
            | Self::ChecksumMismatch { .. }
            | Self::UnsupportedPlatform { .. }
            | Self::EmptyReleaseList
            | Self::InvalidAssetUrl(_)
            | Self::JavaBinaryNotFound(_) => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error)
    }
}

impl From<zip::result::ZipError> for Error {
    fn from(error: zip::result::ZipError) -> Self {
        Self::Zip(error)
    }
}

impl From<tokio::task::JoinError> for Error {
    fn from(error: tokio::task::JoinError) -> Self {
        Self::Join(error)
    }
}

struct PinnedAsset {
    url: String,
    sha256: String,
}

struct RuntimeSources {
    adoptium_url: String,
    suwayomi_jar: PinnedAsset,
    host_jar: PinnedAsset,
}

#[derive(Deserialize)]
struct AdoptiumAsset {
    binary: AdoptiumBinary,
}

#[derive(Deserialize)]
struct AdoptiumBinary {
    package: AdoptiumPackage,
}

#[derive(Deserialize)]
struct AdoptiumPackage {
    link: String,
    checksum: String,
}

pub async fn ensure_runtime(
    bin_dir: &Path,
    java_override: Option<&Path>,
) -> Result<Runtime, Error> {
    let adoptium_url = adoptium_url()?;
    let sources = RuntimeSources {
        adoptium_url,
        suwayomi_jar: PinnedAsset {
            url: SUWAYOMI_JAR_URL.to_owned(),
            sha256: SUWAYOMI_JAR_SHA256.to_owned(),
        },
        host_jar: PinnedAsset {
            url: HOST_JAR_URL.to_owned(),
            sha256: HOST_JAR_SHA256.to_owned(),
        },
    };
    ensure_runtime_with(bin_dir, java_override, &sources).await
}

async fn ensure_runtime_with(
    bin_dir: &Path,
    java_override: Option<&Path>,
    sources: &RuntimeSources,
) -> Result<Runtime, Error> {
    let _guard = FLIGHT.lock().await;
    tokio::fs::create_dir_all(bin_dir).await?;
    let java = match java_override {
        Some(path) => path.to_path_buf(),
        None => ensure_jre(bin_dir, &sources.adoptium_url).await?,
    };
    let suwayomi_jar = ensure_pinned_jar(bin_dir, &sources.suwayomi_jar).await?;
    let host_jar = ensure_pinned_jar(bin_dir, &sources.host_jar).await?;
    Ok(Runtime {
        java,
        classpath: vec![suwayomi_jar, host_jar],
    })
}

fn adoptium_url() -> Result<String, Error> {
    let os = if cfg!(target_os = "windows") {
        "windows"
    } else if cfg!(target_os = "macos") {
        "mac"
    } else if cfg!(all(target_os = "linux", target_env = "musl")) {
        "alpine-linux"
    } else if cfg!(target_os = "linux") {
        "linux"
    } else {
        return Err(Error::UnsupportedPlatform {
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
        });
    };
    let arch = match std::env::consts::ARCH {
        "x86_64" => "x64",
        "aarch64" => "aarch64",
        _ => {
            return Err(Error::UnsupportedPlatform {
                os: std::env::consts::OS,
                arch: std::env::consts::ARCH,
            });
        }
    };
    Ok(format!(
        "https://api.adoptium.net/v3/assets/latest/21/hotspot?os={os}&architecture={arch}&image_type=jre"
    ))
}

async fn ensure_jre(bin_dir: &Path, adoptium_url: &str) -> Result<PathBuf, Error> {
    let jre_dir = bin_dir.join(JRE_DIR_NAME);
    if let Some(java) = find_java_async(jre_dir.clone()).await? {
        return Ok(java);
    }
    let client = shared_http_client()?;
    let response = client.get(adoptium_url).send().await?;
    let status = response.status();
    if !status.is_success() {
        return Err(Error::HttpStatus {
            url: adoptium_url.to_owned(),
            status: status.as_u16(),
        });
    }
    let assets: Vec<AdoptiumAsset> = response.json().await?;
    let package = assets
        .into_iter()
        .next()
        .ok_or(Error::EmptyReleaseList)?
        .binary
        .package;
    let archive_name = file_name_from_url(&package.link)?;
    let archive_path = bin_dir.join(archive_name);
    download_verified(&package.link, &archive_path, &package.checksum).await?;
    let is_zip = Path::new(archive_name)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("zip"));
    let bin_owned = bin_dir.to_path_buf();
    let archive_owned = archive_path.clone();
    let jre_owned = jre_dir.clone();
    let java = tokio::task::spawn_blocking(move || -> Result<PathBuf, Error> {
        let staging = tempfile::Builder::new()
            .prefix("jre-21-")
            .tempdir_in(&bin_owned)?;
        let extract_result = if is_zip {
            extract_zip(&archive_owned, staging.path())
        } else {
            extract_tar_gz(&archive_owned, staging.path())
        };
        let _ = fs::remove_file(&archive_owned);
        extract_result?;
        if jre_owned.exists() {
            fs::remove_dir_all(&jre_owned)?;
        }
        let staging_path = staging.keep();
        if let Err(error) = fs::rename(&staging_path, &jre_owned) {
            let _ = fs::remove_dir_all(&staging_path);
            return Err(error.into());
        }
        find_java(&jre_owned).ok_or_else(|| Error::JavaBinaryNotFound(jre_owned))
    })
    .await??;
    Ok(java)
}

async fn ensure_pinned_jar(bin_dir: &Path, asset: &PinnedAsset) -> Result<PathBuf, Error> {
    let name = file_name_from_url(&asset.url)?;
    let dest = bin_dir.join(name);
    if tokio::fs::try_exists(&dest).await? {
        let existing = sha256_file(dest.clone()).await?;
        if existing.eq_ignore_ascii_case(&asset.sha256) {
            return Ok(dest);
        }
    }
    download_verified(&asset.url, &dest, &asset.sha256).await?;
    Ok(dest)
}

async fn download_verified(url: &str, dest: &Path, expected_sha256: &str) -> Result<(), Error> {
    let client = shared_http_client()?;
    let mut response = client.get(url).send().await?;
    let status = response.status();
    if !status.is_success() {
        return Err(Error::HttpStatus {
            url: url.to_owned(),
            status: status.as_u16(),
        });
    }
    let part = part_path(dest);
    let mut file = tokio::fs::File::create(&part).await?;
    let mut hasher = Sha256::new();
    while let Some(chunk) = response.chunk().await? {
        hasher.update(&chunk);
        if let Err(error) = file.write_all(&chunk).await {
            drop(file);
            let _ = tokio::fs::remove_file(&part).await;
            return Err(error.into());
        }
    }
    file.flush().await?;
    drop(file);
    let actual = encode_hex(&hasher.finalize());
    if !actual.eq_ignore_ascii_case(expected_sha256) {
        let _ = tokio::fs::remove_file(&part).await;
        return Err(Error::ChecksumMismatch {
            asset: dest.file_name().map_or_else(
                || url.to_owned(),
                |name| name.to_string_lossy().into_owned(),
            ),
            expected: expected_sha256.to_owned(),
            actual,
        });
    }
    replace_file(&part, dest).await?;
    Ok(())
}

async fn replace_file(part: &Path, dest: &Path) -> Result<(), Error> {
    if tokio::fs::rename(part, dest).await.is_ok() {
        return Ok(());
    }
    if tokio::fs::try_exists(dest).await? {
        tokio::fs::remove_file(dest).await?;
    }
    tokio::fs::rename(part, dest).await?;
    Ok(())
}

fn part_path(dest: &Path) -> PathBuf {
    let mut name = dest.as_os_str().to_os_string();
    name.push(".part");
    PathBuf::from(name)
}

fn file_name_from_url(url: &str) -> Result<&str, Error> {
    let without_query = url.split(['?', '#']).next().unwrap_or(url);
    let name = without_query.rsplit('/').next().unwrap_or_default();
    if name.is_empty() || name == "." || name == ".." {
        return Err(Error::InvalidAssetUrl(url.to_owned()));
    }
    Ok(name)
}

async fn sha256_file(path: PathBuf) -> Result<String, Error> {
    tokio::task::spawn_blocking(move || -> Result<String, Error> {
        let mut file = File::open(&path)?;
        let mut hasher = Sha256::new();
        let mut buffer = vec![0_u8; 65_536];
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        Ok(encode_hex(&hasher.finalize()))
    })
    .await?
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn extract_zip(archive_path: &Path, target: &Path) -> Result<(), Error> {
    let file = File::open(archive_path)?;
    let mut archive = zip::ZipArchive::new(file)?;
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index)?;
        let Some(relative) = entry.enclosed_name() else {
            continue;
        };
        let out_path = target.join(relative);
        if entry.is_dir() {
            fs::create_dir_all(&out_path)?;
        } else {
            if let Some(parent) = out_path.parent() {
                fs::create_dir_all(parent)?;
            }
            let mut out_file = File::create(&out_path)?;
            io::copy(&mut entry, &mut out_file)?;
        }
    }
    Ok(())
}

fn extract_tar_gz(archive_path: &Path, target: &Path) -> Result<(), Error> {
    let file = File::open(archive_path)?;
    let decoder = GzDecoder::new(file);
    let mut archive = tar::Archive::new(decoder);
    archive.unpack(target)?;
    Ok(())
}

async fn find_java_async(jre_dir: PathBuf) -> Result<Option<PathBuf>, Error> {
    Ok(tokio::task::spawn_blocking(move || find_java(&jre_dir)).await?)
}

fn find_java(root: &Path) -> Option<PathBuf> {
    if !root.is_dir() {
        return None;
    }
    let exe_name = if cfg!(windows) { "java.exe" } else { "java" };
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let candidate = dir.join("bin").join(exe_name);
        if candidate.is_file() {
            return Some(candidate);
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::extract::State;
    use axum::routing::get;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use tokio::net::TcpListener;
    use zip::write::SimpleFileOptions;

    use super::{
        Error, PinnedAsset, RuntimeSources, encode_hex, ensure_runtime_with, extract_tar_gz,
        extract_zip, find_java,
    };

    struct ServerState {
        adoptium_hits: AtomicUsize,
        jre_hits: AtomicUsize,
        suwayomi_hits: AtomicUsize,
        host_hits: AtomicUsize,
        jre_bytes: Vec<u8>,
        jre_sha: String,
        jre_file: String,
        suwayomi_bytes: Vec<u8>,
        host_bytes: Vec<u8>,
        base_url: String,
    }

    fn sha(bytes: &[u8]) -> String {
        encode_hex(&Sha256::digest(bytes))
    }

    fn build_fake_jre_zip() -> Vec<u8> {
        let mut cursor = std::io::Cursor::new(Vec::new());
        let mut writer = zip::ZipWriter::new(&mut cursor);
        let options = SimpleFileOptions::default();
        let entry = if cfg!(windows) {
            "jdk-21.0.5+11-jre/bin/java.exe"
        } else {
            "jdk-21.0.5+11-jre/Contents/Home/bin/java"
        };
        writer.start_file(entry, options).unwrap();
        writer.write_all(b"fake-java-binary").unwrap();
        writer.finish().unwrap();
        cursor.into_inner()
    }

    fn build_fake_jre_tar_gz() -> Vec<u8> {
        let encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut builder = tar::Builder::new(encoder);
        let payload = b"fake-java-binary";
        let mut header = tar::Header::new_gnu();
        header.set_size(payload.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        let entry = if cfg!(windows) {
            "jdk-21/bin/java.exe"
        } else {
            "jdk-21/Contents/Home/bin/java"
        };
        builder
            .append_data(&mut header, entry, &payload[..])
            .unwrap();
        let encoder = builder.into_inner().unwrap();
        encoder.finish().unwrap()
    }

    async fn start_server(
        jre_bytes: Vec<u8>,
        jre_sha: String,
        jre_file: &str,
        suwayomi_bytes: Vec<u8>,
        host_bytes: Vec<u8>,
    ) -> (Arc<ServerState>, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let state = Arc::new(ServerState {
            adoptium_hits: AtomicUsize::new(0),
            jre_hits: AtomicUsize::new(0),
            suwayomi_hits: AtomicUsize::new(0),
            host_hits: AtomicUsize::new(0),
            jre_bytes,
            jre_sha,
            jre_file: jre_file.to_owned(),
            suwayomi_bytes,
            host_bytes,
            base_url: base_url.clone(),
        });
        let router = Router::new()
            .route(
                "/adoptium",
                get(|State(state): State<Arc<ServerState>>| async move {
                    state.adoptium_hits.fetch_add(1, Ordering::SeqCst);
                    let body = json!([{
                        "binary": {
                            "package": {
                                "link": format!("{}/{}", state.base_url, state.jre_file),
                                "checksum": state.jre_sha,
                            }
                        }
                    }]);
                    axum::Json(body)
                }),
            )
            .route(
                "/jre.zip",
                get(|State(state): State<Arc<ServerState>>| async move {
                    state.jre_hits.fetch_add(1, Ordering::SeqCst);
                    state.jre_bytes.clone()
                }),
            )
            .route(
                "/jre.tar.gz",
                get(|State(state): State<Arc<ServerState>>| async move {
                    state.jre_hits.fetch_add(1, Ordering::SeqCst);
                    state.jre_bytes.clone()
                }),
            )
            .route(
                "/suwayomi.jar",
                get(|State(state): State<Arc<ServerState>>| async move {
                    state.suwayomi_hits.fetch_add(1, Ordering::SeqCst);
                    state.suwayomi_bytes.clone()
                }),
            )
            .route(
                "/extension-host.jar",
                get(|State(state): State<Arc<ServerState>>| async move {
                    state.host_hits.fetch_add(1, Ordering::SeqCst);
                    state.host_bytes.clone()
                }),
            )
            .with_state(Arc::clone(&state));
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        (state, base_url)
    }

    #[tokio::test]
    async fn checksum_mismatch_is_refused() {
        let jre = build_fake_jre_zip();
        let suwayomi = b"suwayomi-jar-bytes".to_vec();
        let host = b"host-jar-bytes".to_vec();
        let (state, base) = start_server(
            jre.clone(),
            sha(&jre),
            "jre.zip",
            suwayomi.clone(),
            host.clone(),
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let sources = RuntimeSources {
            adoptium_url: format!("{base}/adoptium"),
            suwayomi_jar: PinnedAsset {
                url: format!("{base}/suwayomi.jar"),
                sha256: "0".repeat(64),
            },
            host_jar: PinnedAsset {
                url: format!("{base}/extension-host.jar"),
                sha256: sha(&host),
            },
        };
        let override_java = dir.path().join("custom-java");
        let err = ensure_runtime_with(dir.path(), Some(&override_java), &sources)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::ChecksumMismatch { .. }), "{err}");
        assert!(!dir.path().join("suwayomi.jar").exists());
        assert!(!dir.path().join("suwayomi.jar.part").exists());
        assert_eq!(state.adoptium_hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn existing_good_files_are_not_redownloaded() {
        let jre = build_fake_jre_zip();
        let suwayomi = b"suwayomi-jar-bytes".to_vec();
        let host = b"host-jar-bytes".to_vec();
        let (state, base) = start_server(
            jre.clone(),
            sha(&jre),
            "jre.zip",
            suwayomi.clone(),
            host.clone(),
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let sources = RuntimeSources {
            adoptium_url: format!("{base}/adoptium"),
            suwayomi_jar: PinnedAsset {
                url: format!("{base}/suwayomi.jar"),
                sha256: sha(&suwayomi),
            },
            host_jar: PinnedAsset {
                url: format!("{base}/extension-host.jar"),
                sha256: sha(&host),
            },
        };
        let first = ensure_runtime_with(dir.path(), None, &sources)
            .await
            .unwrap();
        assert!(first.java.is_file());
        assert_eq!(first.classpath.len(), 2);
        assert_eq!(state.adoptium_hits.load(Ordering::SeqCst), 1);
        assert_eq!(state.jre_hits.load(Ordering::SeqCst), 1);
        assert_eq!(state.suwayomi_hits.load(Ordering::SeqCst), 1);
        assert_eq!(state.host_hits.load(Ordering::SeqCst), 1);

        let second = ensure_runtime_with(dir.path(), None, &sources)
            .await
            .unwrap();
        assert_eq!(second, first);
        assert_eq!(state.adoptium_hits.load(Ordering::SeqCst), 1);
        assert_eq!(state.jre_hits.load(Ordering::SeqCst), 1);
        assert_eq!(state.suwayomi_hits.load(Ordering::SeqCst), 1);
        assert_eq!(state.host_hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn java_override_skips_jre_download() {
        let jre = build_fake_jre_zip();
        let suwayomi = b"suwayomi-jar-bytes".to_vec();
        let host = b"host-jar-bytes".to_vec();
        let (state, base) = start_server(
            jre.clone(),
            sha(&jre),
            "jre.zip",
            suwayomi.clone(),
            host.clone(),
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let custom_java = dir.path().join("my-java");
        let sources = RuntimeSources {
            adoptium_url: format!("{base}/adoptium"),
            suwayomi_jar: PinnedAsset {
                url: format!("{base}/suwayomi.jar"),
                sha256: sha(&suwayomi),
            },
            host_jar: PinnedAsset {
                url: format!("{base}/extension-host.jar"),
                sha256: sha(&host),
            },
        };
        let runtime = ensure_runtime_with(dir.path(), Some(&custom_java), &sources)
            .await
            .unwrap();
        assert_eq!(runtime.java, custom_java);
        assert_eq!(state.adoptium_hits.load(Ordering::SeqCst), 0);
        assert_eq!(state.jre_hits.load(Ordering::SeqCst), 0);
        assert_eq!(state.suwayomi_hits.load(Ordering::SeqCst), 1);
        assert_eq!(state.host_hits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn extracts_both_zip_and_tar_gz_archives() {
        let dir = tempfile::tempdir().unwrap();
        let zip_file = dir.path().join("jre.zip");
        std::fs::write(&zip_file, build_fake_jre_zip()).unwrap();
        let zip_out = dir.path().join("zip-out");
        extract_zip(&zip_file, &zip_out).unwrap();
        assert!(find_java(&zip_out).is_some());

        let tar_file = dir.path().join("jre.tar.gz");
        std::fs::write(&tar_file, build_fake_jre_tar_gz()).unwrap();
        let tar_out = dir.path().join("tar-out");
        extract_tar_gz(&tar_file, &tar_out).unwrap();
        assert!(find_java(&tar_out).is_some());
    }
}
