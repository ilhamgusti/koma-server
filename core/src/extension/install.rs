use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ed25519_dalek::{Signature, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use url::Url;

use crate::db::Connection;
use crate::source::{SourceError, SourceRegistry, WasmExtensions, load_wasm_files};
use crate::util::fs::{write_atomic, write_atomic_async};

use super::Error;
use super::apk;
use super::fetch::get_bytes;
use super::model::{NetworkExtension, NetworkExtensionStore};
use super::parse::{decode_store, decompress_if_gzipped};

pub const ENGINE: u32 = 2;
pub const SUPPORTED_ENGINES: [u32; 2] = [1, 2];
const PINS: &str = ".pins.json";
static PINS_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pin {
    pub key: String,
    pub sequence: u64,
}

fn rejected(message: impl Into<String>) -> Error {
    Error::Rejected(message.into())
}

fn load_pins(dir: &Path) -> Result<HashMap<String, Pin>, Error> {
    match std::fs::read(dir.join(PINS)) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(HashMap::new()),
        Err(error) => Err(error.into()),
    }
}

async fn load_pins_async(dir: &Path) -> Result<HashMap<String, Pin>, Error> {
    let dir = dir.to_path_buf();
    tokio::task::spawn_blocking(move || load_pins(&dir))
        .await
        .map_err(|error| Error::Io(std::io::Error::other(error)))?
}

async fn save_pins_async(dir: &Path, pins: &HashMap<String, Pin>) -> Result<(), Error> {
    let bytes = serde_json::to_vec_pretty(pins)?;
    write_atomic_async(dir.join(PINS), bytes).await?;
    Ok(())
}

pub fn verify(key: &str, bytes: &[u8], signature: &[u8]) -> Result<(), Error> {
    let key: [u8; 32] = STANDARD
        .decode(key.trim())
        .ok()
        .and_then(|raw| raw.try_into().ok())
        .ok_or_else(|| rejected("store signing key is not a base64 Ed25519 key"))?;
    let signature: [u8; 64] = STANDARD
        .decode(String::from_utf8_lossy(signature).trim())
        .ok()
        .and_then(|raw| raw.try_into().ok())
        .ok_or_else(|| rejected("store signature is malformed"))?;
    VerifyingKey::from_bytes(&key)
        .and_then(|key| key.verify_strict(bytes, &Signature::from_bytes(&signature)))
        .map_err(|_| rejected("store signature does not verify"))
}

async fn run_blocking<T, F>(work: F) -> Result<T, Error>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, Error> + Send + 'static,
{
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| Error::Io(std::io::Error::other(error)))?
}

async fn signed_index(index_url: &str) -> Result<(Vec<u8>, Vec<u8>), Error> {
    let sig_url = format!("{index_url}.sig");
    let (raw, signature) = tokio::try_join!(get_bytes(index_url), get_bytes(&sig_url))?;
    let bytes = run_blocking(move || decompress_if_gzipped(raw)).await?;
    Ok((bytes, signature))
}

pub async fn pin_store(dir: &Path, index_url: &str) -> Result<bool, Error> {
    {
        let _guard = PINS_LOCK.lock().await;
        if load_pins_async(dir).await?.contains_key(index_url) {
            return Ok(true);
        }
    }
    let Ok((bytes, signature)) = signed_index(index_url).await else {
        return Ok(false);
    };
    let document = run_blocking(move || {
        let document = decode_store(&bytes)?;
        verify(&document.signing_key, &bytes, &signature)?;
        Ok(document)
    })
    .await?;
    let _guard = PINS_LOCK.lock().await;
    let mut pins = load_pins_async(dir).await?;
    if pins.contains_key(index_url) {
        return Ok(true);
    }
    pins.insert(
        index_url.to_owned(),
        Pin {
            key: document.signing_key,
            sequence: document.sequence.unwrap_or(0),
        },
    );
    save_pins_async(dir, &pins).await?;
    Ok(true)
}

pub fn is_pinned(dir: &Path, index_url: &str) -> Result<bool, Error> {
    Ok(load_pins(dir)?.contains_key(index_url))
}

pub(crate) async fn pinned_store_urls(conn: &Connection, dir: &Path) -> Vec<String> {
    let Ok(mut rows) = conn
        .query("SELECT index_url FROM extensionstore ORDER BY id", ())
        .await
    else {
        return Vec::new();
    };
    let mut urls = Vec::new();
    while let Ok(Some(row)) = rows.next().await {
        if let Ok(url) = row.get::<String>(0)
            && matches!(is_pinned(dir, &url), Ok(true))
        {
            urls.push(url);
        }
    }
    urls
}

pub(crate) async fn verified_index(
    dir: &Path,
    index_url: &str,
) -> Result<NetworkExtensionStore, Error> {
    let pin = {
        let _guard = PINS_LOCK.lock().await;
        load_pins_async(dir)
            .await?
            .get(index_url)
            .cloned()
            .ok_or_else(|| rejected(format!("store is not pinned: {index_url}")))?
    };
    let (bytes, signature) = signed_index(index_url).await?;
    let pin_key = pin.key.clone();
    let pin_sequence = pin.sequence;
    let document = run_blocking(move || {
        verify(&pin_key, &bytes, &signature)?;
        let document = decode_store(&bytes)?;
        let sequence = document.sequence.unwrap_or(0);
        if sequence < pin_sequence {
            return Err(rejected(format!(
                "store index sequence {sequence} is older than {pin_sequence}"
            )));
        }
        Ok(document)
    })
    .await?;
    let sequence = document.sequence.unwrap_or(0);
    let _guard = PINS_LOCK.lock().await;
    let mut pins = load_pins_async(dir).await?;
    let current = pins
        .get(index_url)
        .cloned()
        .ok_or_else(|| rejected(format!("store is not pinned: {index_url}")))?;
    if current.key != pin.key {
        return Err(rejected("store signing key changed during verification"));
    }
    if sequence < current.sequence {
        return Err(rejected(format!(
            "store index sequence {sequence} is older than {}",
            current.sequence
        )));
    }
    if sequence > current.sequence {
        pins.insert(
            index_url.to_owned(),
            Pin {
                sequence,
                ..current
            },
        );
        save_pins_async(dir, &pins).await?;
    }
    Ok(document)
}

fn package_path(dir: &Path, pkg_name: &str, extension: &str) -> Result<PathBuf, Error> {
    let valid = !pkg_name.is_empty()
        && !pkg_name.starts_with('.')
        && pkg_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if valid {
        Ok(dir.join(format!("{pkg_name}.{extension}")))
    } else {
        Err(rejected(format!("invalid package name: {pkg_name}")))
    }
}

pub fn wasm_path(dir: &Path, pkg_name: &str) -> Result<PathBuf, Error> {
    package_path(dir, pkg_name, "wasm")
}

#[must_use]
pub fn is_installed_on_disk(dir: &Path, pkg_name: &str) -> bool {
    wasm_path(dir, pkg_name).is_ok_and(|path| path.is_file())
        || package_path(dir, pkg_name, "json").is_ok_and(|path| path.is_file())
}

#[must_use]
pub(crate) fn has_supported_wasm(extension: &NetworkExtension) -> bool {
    extension.wasm.is_some()
        && extension.sha256.is_some()
        && extension
            .engine
            .is_some_and(|engine| SUPPORTED_ENGINES.contains(&engine))
}

async fn missing_targets(
    conn: &Connection,
    registry: &SourceRegistry,
    dir: &Path,
) -> (HashSet<String>, HashSet<i64>) {
    let mut unloaded_pkgs = HashSet::new();
    let mut unloaded_ext_ids = HashSet::new();
    if let Ok(mut rows) = conn
        .query(
            "SELECT id, pkg_name FROM extension WHERE is_installed = 1 AND pkg_name != 'eu.kanade.tachiyomi.source.local'",
            (),
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            if let (Ok(id), Ok(pkg_name)) = (row.get::<i64>(0), row.get::<String>(1))
                && !is_installed_on_disk(dir, &pkg_name)
            {
                unloaded_ext_ids.insert(id);
                unloaded_pkgs.insert(pkg_name);
            }
        }
    }

    let mut missing_source_ids = HashSet::new();
    if !unloaded_ext_ids.is_empty()
        && let Ok(mut rows) = conn.query("SELECT id, extension FROM source", ()).await
    {
        while let Ok(Some(row)) = rows.next().await {
            if let (Ok(source_id), Ok(ext_id)) = (row.get::<i64>(0), row.get::<i64>(1))
                && unloaded_ext_ids.contains(&ext_id)
            {
                missing_source_ids.insert(source_id);
            }
        }
    }

    if let Ok(mut rows) = conn
        .query(
            "SELECT DISTINCT manga.source FROM manga JOIN mangauser ON mangauser.manga = manga.id WHERE mangauser.in_library = 1 AND manga.source != 0",
            (),
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            if let Ok(source_id) = row.get::<i64>(0)
                && registry.get(source_id).is_none()
            {
                missing_source_ids.insert(source_id);
            }
        }
    }

    (unloaded_pkgs, missing_source_ids)
}

pub(crate) async fn auto_install_for_store(
    conn: &Connection,
    registry: &SourceRegistry,
    dir: &Path,
    index_url: &str,
) -> usize {
    if !matches!(is_pinned(dir, index_url), Ok(true)) {
        return 0;
    }
    let (unloaded_pkgs, missing_source_ids) = missing_targets(conn, registry, dir).await;
    if unloaded_pkgs.is_empty() && missing_source_ids.is_empty() {
        return 0;
    }
    let document = match verified_index(dir, index_url).await {
        Ok(document) => document,
        Err(error) => {
            eprintln!("Warning: auto-install could not fetch store {index_url}: {error}");
            return 0;
        }
    };
    let Some(list) = document.extension_list else {
        return 0;
    };
    let mut seen_pkgs = HashSet::new();
    let mut tasks = JoinSet::new();
    for ext in list.extensions {
        if !has_supported_wasm(&ext) {
            continue;
        }
        let matches_pkg = unloaded_pkgs.contains(&ext.package_name);
        let matches_source = ext
            .sources
            .iter()
            .any(|src| missing_source_ids.contains(&src.id));
        if (!matches_pkg && !matches_source) || !seen_pkgs.insert(ext.package_name.clone()) {
            continue;
        }
        let dir_owned = dir.to_path_buf();
        let url_owned = index_url.to_owned();
        tasks.spawn(async move {
            let pkg = ext.package_name.clone();
            let res = install_extension(&dir_owned, &url_owned, &ext).await;
            (pkg, res)
        });
    }
    let mut paths = Vec::new();
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok((_, Ok(path))) => paths.push(path),
            Ok((pkg, Err(error))) => {
                eprintln!("Warning: auto-install failed for {pkg} from {index_url}: {error}");
            }
            Err(error) => eprintln!("Warning: auto-install task failed: {error}"),
        }
    }
    if paths.is_empty() {
        return 0;
    }
    let loaded = match load_wasm_files(registry, paths).await {
        Ok(loaded) if !loaded.is_empty() => loaded,
        Ok(_) => return 0,
        Err(error) => {
            eprintln!("Warning: auto-install failed to load extensions from {index_url}: {error}");
            return 0;
        }
    };
    let installed_pkgs: Vec<String> = loaded.iter().map(|(_, m)| m.pkg.clone()).collect();
    if let Err(error) = crate::db::persist_wasm_extensions(conn, loaded).await {
        eprintln!("Warning: auto-install failed to persist extensions from {index_url}: {error}");
        return 0;
    }
    for pkg in &installed_pkgs {
        let _ = conn
            .execute(
                "UPDATE extension SET has_update = 0, is_obsolete = 0, store_index_url = ?1 WHERE pkg_name = ?2",
                (index_url, pkg.as_str()),
            )
            .await;
    }
    installed_pkgs.len()
}

pub async fn install(dir: &Path, index_url: &str, pkg_name: &str) -> Result<PathBuf, Error> {
    let document = verified_index(dir, index_url).await?;
    let extension = document
        .extension_list
        .iter()
        .flat_map(|list| &list.extensions)
        .find(|extension| extension.package_name == pkg_name)
        .ok_or_else(|| rejected(format!("{pkg_name} is not in {index_url}")))?;
    install_extension(dir, index_url, extension).await
}

pub(crate) async fn install_if_wasm(
    dir: &Path,
    index_url: &str,
    pkg_name: &str,
) -> Result<Option<StagedPackage>, Error> {
    if !is_pinned(dir, index_url)? {
        return Ok(None);
    }
    let document = verified_index(dir, index_url).await?;
    let Some(extension) = document
        .extension_list
        .iter()
        .flat_map(|list| &list.extensions)
        .find(|extension| extension.package_name == pkg_name)
    else {
        return Ok(None);
    };
    if !has_supported_wasm(extension) {
        return Ok(None);
    }
    stage(dir, index_url, extension).await.map(Some)
}

pub(crate) struct StagedPackage {
    dir: tempfile::TempDir,
    path: PathBuf,
}

pub(crate) async fn stage(
    dir: &Path,
    index_url: &str,
    extension: &NetworkExtension,
) -> Result<StagedPackage, Error> {
    let dir = tempfile::tempdir_in(dir)?;
    let path = install_extension(dir.path(), index_url, extension).await?;
    Ok(StagedPackage { dir, path })
}

impl StagedPackage {
    fn publish(&self, dir: &Path, pkg: &str) -> Result<(), Error> {
        let wasm = wasm_path(dir, pkg)?;
        let site = package_path(dir, pkg, "json")?;
        let (target, obsolete) = if self.path.extension().is_some_and(|ext| ext == "json") {
            let engines = dir.join("engines");
            std::fs::create_dir_all(&engines)?;
            for entry in std::fs::read_dir(self.dir.path().join("engines"))? {
                let entry = entry?;
                std::fs::rename(entry.path(), engines.join(entry.file_name()))?;
            }
            (site, wasm)
        } else {
            (wasm, site)
        };
        std::fs::rename(&self.path, target)?;
        remove(&obsolete)
    }
}

pub(crate) async fn install_extension(
    dir: &Path,
    index_url: &str,
    extension: &NetworkExtension,
) -> Result<PathBuf, Error> {
    let pkg_name = extension.package_name.as_str();
    let target = wasm_path(dir, pkg_name)?;
    if !extension
        .engine
        .is_some_and(|engine| SUPPORTED_ENGINES.contains(&engine))
    {
        return Err(rejected(format!(
            "{pkg_name} needs engine {:?}, this server supports {SUPPORTED_ENGINES:?}",
            extension.engine
        )));
    }
    let (Some(wasm), Some(sha256)) = (&extension.wasm, &extension.sha256) else {
        return Err(rejected(format!("{pkg_name} has no wasm package")));
    };
    let wasm_url = Url::parse(index_url)
        .and_then(|base| base.join(wasm))
        .map_err(|error| rejected(error.to_string()))?;
    let bytes = get_bytes(wasm_url.as_str()).await?;
    let expected_sha256 = sha256.clone();
    let descriptor = extension.descriptor.clone();
    let dir_owned = dir.to_path_buf();
    let pkg_owned = pkg_name.to_owned();
    run_blocking(move || {
        let digest = sha256_hex(&bytes);
        if !digest.eq_ignore_ascii_case(&expected_sha256) {
            return Err(rejected(format!("{pkg_owned} sha256 mismatch")));
        }
        let Some(descriptor) = descriptor else {
            write_atomic(&target, &bytes)?;
            return Ok(target);
        };
        let engine = dir_owned.join("engines").join(format!("{digest}.wasm"));
        write_atomic(&engine, &bytes)?;
        let site = package_path(&dir_owned, &pkg_owned, "json")?;
        let file = serde_json::json!({ "engine": digest, "descriptor": descriptor });
        write_atomic(&site, &serde_json::to_vec_pretty(&file)?)?;
        remove(&target)?;
        Ok(site)
    })
    .await
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .fold(String::with_capacity(64), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
}

fn remove(path: &Path) -> Result<(), Error> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
        _ => Ok(()),
    }
}

pub fn uninstall(dir: &Path, pkg_name: &str) -> Result<(), Error> {
    remove(&wasm_path(dir, pkg_name)?)?;
    remove(&package_path(dir, pkg_name, "json")?)
}

pub(crate) trait WasmLoader: Sync {
    fn load(
        &self,
        registry: &SourceRegistry,
        path: PathBuf,
    ) -> impl std::future::Future<Output = Result<WasmExtensions, SourceError>> + Send;
}

pub(crate) struct DefaultWasmLoader;

impl WasmLoader for DefaultWasmLoader {
    fn load(
        &self,
        registry: &SourceRegistry,
        path: PathBuf,
    ) -> impl std::future::Future<Output = Result<WasmExtensions, SourceError>> + Send {
        load_wasm_files(registry, vec![path])
    }
}

pub(crate) async fn activate_wasm_with(
    conn: &Connection,
    registry: &SourceRegistry,
    dir: &Path,
    pkg_name: &str,
    package: StagedPackage,
    loader: &impl WasmLoader,
) -> Result<(), Error> {
    let staged = SourceRegistry::new();
    if let Some(config) = registry.config() {
        staged.set_config(std::sync::Arc::clone(config));
    }
    let extensions = loader.load(&staged, package.path.clone()).await?;
    if extensions.is_empty()
        || extensions
            .iter()
            .any(|(_, manifest)| manifest.pkg != pkg_name)
    {
        return Err(rejected(format!("{pkg_name} could not be loaded")));
    }
    package.publish(dir, pkg_name)?;
    let new_ids: HashSet<i64> = extensions
        .iter()
        .flat_map(|(_, manifest)| manifest.sources.iter().map(|source| source.id))
        .collect();
    for &id in &new_ids {
        if let Some(source) = staged.get(id) {
            registry.register(id, source);
        }
    }
    apk::unload_and_remove_files_keeping(conn, registry, dir, pkg_name, &new_ids).await?;
    for id in apk::source_ids_for_pkg(conn, pkg_name).await? {
        if !new_ids.contains(&id) {
            registry.unregister(id);
        }
    }
    crate::db::persist_wasm_extensions(conn, extensions).await?;
    conn.execute(
        "UPDATE extension SET has_update = 0, is_obsolete = 0, class_name = '' WHERE pkg_name = ?1",
        [pkg_name],
    )
    .await?;
    Ok(())
}

pub(crate) async fn activate_wasm(
    conn: &Connection,
    registry: &SourceRegistry,
    dir: &Path,
    pkg_name: &str,
    package: StagedPackage,
) -> Result<(), Error> {
    activate_wasm_with(conn, registry, dir, pkg_name, package, &DefaultWasmLoader).await
}

#[cfg(test)]
pub(crate) mod fixture {
    use std::collections::HashMap;
    use std::sync::Arc;

    use axum::Router;
    use axum::extract::State;
    use axum::http::{StatusCode, Uri};
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use ed25519_dalek::{Signer, SigningKey};

    type Files = Arc<HashMap<String, Vec<u8>>>;

    async fn file(State(files): State<Files>, uri: Uri) -> (StatusCode, Vec<u8>) {
        files
            .get(uri.path())
            .map_or((StatusCode::NOT_FOUND, Vec::new()), |body| {
                (StatusCode::OK, body.clone())
            })
    }

    pub(crate) async fn serve(files: HashMap<String, Vec<u8>>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().fallback(file).with_state(Arc::new(files));
        tokio::spawn(async move { axum::serve(listener, app).await });
        format!("http://{addr}")
    }

    pub(crate) fn index(key: &SigningKey, sequence: u64, pkg: &str, sha256: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "name": "Test", "badgeLabel": "T", "contact": {"website": "https://example.org"},
            "signingKey": STANDARD.encode(key.verifying_key().as_bytes()),
            "sequence": sequence,
            "extensionList": {"extensions": [{
                "name": "Demo", "packageName": pkg, "extensionLib": "1.6",
                "versionCode": 2, "versionName": "1.6.2", "contentWarning": "SAFE",
                "resources": {"apkUrl": "", "iconUrl": "icon.png"},
                "sources": [], "wasm": "wasm/demo.wasm", "sha256": sha256, "engine": 1
            }]}
        }))
        .unwrap()
    }

    pub(crate) fn store(
        signer: &SigningKey,
        body: Vec<u8>,
        wasm: &[u8],
    ) -> HashMap<String, Vec<u8>> {
        let sig = STANDARD.encode(signer.sign(&body).to_bytes()).into_bytes();
        HashMap::from([
            ("/index.json".to_owned(), body),
            ("/index.json.sig".to_owned(), sig),
            ("/wasm/demo.wasm".to_owned(), wasm.to_vec()),
        ])
    }
}

#[cfg(test)]
mod tests {
    use ed25519_dalek::SigningKey;

    use super::fixture::{serve, store};
    use super::sha256_hex as sha;
    use super::{
        SourceRegistry, auto_install_for_store, install, is_installed_on_disk, missing_targets,
        pin_store, uninstall, wasm_path,
    };

    fn index(key: &SigningKey, sequence: u64, sha256: &str) -> Vec<u8> {
        super::fixture::index(key, sequence, "demo", sha256)
    }
    fn temp_dir() -> std::path::PathBuf {
        std::env::temp_dir().join(format!("wasm-store-{}", uuid::Uuid::new_v4()))
    }

    #[tokio::test]
    async fn installs_verified_wasm_and_rejects_tampering() {
        let key = SigningKey::from_bytes(&[7; 32]);
        let wasm = b"\0asm demo".to_vec();
        let dir = temp_dir();

        let base = serve(store(&key, index(&key, 5, &sha(&wasm)), &wasm)).await;
        let url = format!("{base}/index.json");
        assert!(install(&dir, &url, "demo").await.is_err());
        assert!(pin_store(&dir, &url).await.unwrap());
        let path = install(&dir, &url, "demo").await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), wasm);
        assert!(install(&dir, &url, "other").await.is_err());
        uninstall(&dir, "demo").unwrap();
        assert!(!path.exists());
        uninstall(&dir, "demo").unwrap();

        let older = serve(store(&key, index(&key, 4, &sha(&wasm)), &wasm)).await;
        let pins = std::fs::read_to_string(dir.join(".pins.json")).unwrap();
        std::fs::write(dir.join(".pins.json"), pins.replace(&base, &older)).unwrap();
        let err = install(&dir, &format!("{older}/index.json"), "demo")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("older"), "{err}");

        let other = SigningKey::from_bytes(&[9; 32]);
        let forged = serve(store(&other, index(&key, 6, &sha(&wasm)), &wasm)).await;
        let pins = std::fs::read_to_string(dir.join(".pins.json")).unwrap();
        std::fs::write(dir.join(".pins.json"), pins.replace(&older, &forged)).unwrap();
        let err = install(&dir, &format!("{forged}/index.json"), "demo")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("signature"), "{err}");

        let bad_hash = serve(store(&key, index(&key, 7, &sha(b"x")), &wasm)).await;
        let bad_url = format!("{bad_hash}/index.json");
        assert!(pin_store(&dir, &bad_url).await.unwrap());
        let err = install(&dir, &bad_url, "demo").await.unwrap_err();
        assert!(err.to_string().contains("sha256"), "{err}");
        assert!(!wasm_path(&dir, "demo").unwrap().exists());

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn unsigned_stores_are_not_pinned_and_bad_names_are_refused() {
        let key = SigningKey::from_bytes(&[7; 32]);
        let mut files = store(&key, index(&key, 1, ""), b"");
        files.remove("/index.json.sig");
        let base = serve(files).await;
        let dir = temp_dir();
        assert!(
            !pin_store(&dir, &format!("{base}/index.json"))
                .await
                .unwrap()
        );
        assert!(!dir.join(".pins.json").exists());
        for name in ["", "../x", ".hidden", "a/b", "a\\b"] {
            assert!(wasm_path(&dir, name).is_err(), "{name}");
        }
    }

    #[tokio::test]
    async fn descriptor_sites_share_one_engine_file() {
        let key = SigningKey::from_bytes(&[7; 32]);
        let wasm = b"\0asm engine".to_vec();
        let mut document: serde_json::Value =
            serde_json::from_slice(&index(&key, 1, &sha(&wasm))).unwrap();
        document["extensionList"]["extensions"][0]["descriptor"] = serde_json::json!({"sites": []});
        let base = serve(store(&key, serde_json::to_vec(&document).unwrap(), &wasm)).await;
        let url = format!("{base}/index.json");
        let dir = temp_dir();
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(wasm_path(&dir, "demo").unwrap(), b"old").unwrap();
        assert!(pin_store(&dir, &url).await.unwrap());
        let site = install(&dir, &url, "demo").await.unwrap();
        assert_eq!(site, dir.join("demo.json"));
        let file: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&site).unwrap()).unwrap();
        assert_eq!(file["engine"], sha(&wasm));
        assert_eq!(file["descriptor"], serde_json::json!({"sites": []}));
        let engine = dir.join("engines").join(format!("{}.wasm", sha(&wasm)));
        assert_eq!(std::fs::read(engine).unwrap(), wasm);
        assert!(!wasm_path(&dir, "demo").unwrap().exists());
        uninstall(&dir, "demo").unwrap();
        assert!(!site.exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn missing_targets_and_auto_install_handle_unpinned_and_disk_state() {
        let database = crate::db::open(":memory:").await.unwrap();
        let conn = database.connection();
        let dir = temp_dir();
        std::fs::create_dir_all(&dir).unwrap();
        let registry = SourceRegistry::new();
        registry.set_extensions_dir(dir.clone());

        conn.execute(
            "INSERT INTO extension (apk_name, name, pkg_name, version_name, version_code, lang, is_installed, extension_lib, store_index_url) \
             VALUES ('a.apk', 'Unloaded', 'eu.test.unloaded', '1.6.22', 106022, 'en', 1, '1.6', 'https://keiyoushi.test/index.pb')",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO extension (apk_name, name, pkg_name, version_name, version_code, lang, is_installed, extension_lib, store_index_url) \
             VALUES ('b.wasm', 'Loaded', 'eu.test.loaded', '1.6.1', 1, 'en', 1, '1.6', 'https://rust.test/index.json')",
            (),
        )
        .await
        .unwrap();
        std::fs::write(dir.join("eu.test.loaded.wasm"), b"\0asm").unwrap();
        conn.execute(
            "INSERT INTO source (id, name, lang, extension) SELECT 777, 'UnloadedSrc', 'en', id FROM extension WHERE pkg_name = 'eu.test.unloaded'",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO manga (id, url, title, source) VALUES (10, '/m/10', 'Lib Manga', 888)",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO mangauser (manga, user_id, in_library) VALUES (10, 1, 1)",
            (),
        )
        .await
        .unwrap();

        assert!(is_installed_on_disk(&dir, "eu.test.loaded"));
        assert!(!is_installed_on_disk(&dir, "eu.test.unloaded"));
        let (pkgs, sources) = missing_targets(&conn, &registry, &dir).await;
        assert!(pkgs.contains("eu.test.unloaded"));
        assert!(!pkgs.contains("eu.test.loaded"));
        assert!(sources.contains(&777));
        assert!(sources.contains(&888));

        let installed =
            auto_install_for_store(&conn, &registry, &dir, "https://unpinned.test/index.json")
                .await;
        assert_eq!(installed, 0);

        let key = SigningKey::from_bytes(&[7; 32]);
        let wasm = b"not-valid-wasm".to_vec();
        let mut document: serde_json::Value =
            serde_json::from_slice(&index(&key, 1, &sha(&wasm))).unwrap();
        document["extensionList"]["extensions"][0]["packageName"] =
            serde_json::json!("eu.test.unloaded");
        let base = serve(store(&key, serde_json::to_vec(&document).unwrap(), &wasm)).await;
        let url = format!("{base}/index.json");
        assert!(pin_store(&dir, &url).await.unwrap());
        let installed = auto_install_for_store(&conn, &registry, &dir, &url).await;
        assert_eq!(installed, 0);
        assert!(dir.join("eu.test.unloaded.wasm").is_file());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_writers_never_leave_partial_or_missing_file_to_reader() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = temp_dir();
        std::fs::create_dir_all(&dir).unwrap();
        let target = Arc::new(dir.join("target.json"));
        let payload_a = Arc::new(format!("{{\"v\":\"{}\"}}", "a".repeat(32 * 1024)).into_bytes());
        let payload_b = Arc::new(format!("{{\"v\":\"{}\"}}", "b".repeat(32 * 1024)).into_bytes());
        crate::util::fs::write_atomic(&target, &payload_a).unwrap();

        let done = Arc::new(AtomicBool::new(false));
        let mut readers = Vec::new();
        for _ in 0..4 {
            let target = Arc::clone(&target);
            let done = Arc::clone(&done);
            let payload_a = Arc::clone(&payload_a);
            let payload_b = Arc::clone(&payload_b);
            readers.push(std::thread::spawn(move || {
                while !done.load(Ordering::Acquire) {
                    let bytes = match std::fs::read(&*target) {
                        Ok(bytes) => bytes,
                        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                            continue;
                        }
                        Err(error) => panic!("target must never be missing: {error}"),
                    };
                    assert!(
                        bytes == *payload_a || bytes == *payload_b,
                        "reader observed partial or corrupt payload of len {}",
                        bytes.len()
                    );
                    std::thread::yield_now();
                }
            }));
        }

        let mut writers = Vec::new();
        for id in 0..6 {
            let target = Arc::clone(&target);
            let payload = if id % 2 == 0 {
                Arc::clone(&payload_a)
            } else {
                Arc::clone(&payload_b)
            };
            writers.push(std::thread::spawn(move || {
                for _ in 0..30 {
                    crate::util::fs::write_atomic(&target, &payload)
                        .expect("atomic write must succeed");
                }
            }));
        }

        for writer in writers {
            writer.join().unwrap();
        }
        done.store(true, Ordering::Release);
        for reader in readers {
            reader.join().unwrap();
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_pin_updates_both_survive() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use axum::Router;
        use axum::extract::State;
        use axum::http::{StatusCode, Uri};
        use tokio::sync::Barrier;

        type BarrierState = (Arc<HashMap<String, Vec<u8>>>, Arc<Barrier>);

        async fn serve_with_barrier(
            files: HashMap<String, Vec<u8>>,
            barrier: Arc<Barrier>,
        ) -> String {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let app = Router::new()
                .fallback(
                    |State((files, barrier)): State<BarrierState>, uri: Uri| async move {
                        if uri.path() == "/index.json" {
                            barrier.wait().await;
                        }
                        files
                            .get(uri.path())
                            .map_or((StatusCode::NOT_FOUND, Vec::new()), |body| {
                                (StatusCode::OK, body.clone())
                            })
                    },
                )
                .with_state((Arc::new(files), barrier));
            tokio::spawn(async move { axum::serve(listener, app).await });
            format!("http://{addr}")
        }

        let dir = temp_dir();
        let barrier = Arc::new(Barrier::new(2));
        let key_a = SigningKey::from_bytes(&[11; 32]);
        let key_b = SigningKey::from_bytes(&[12; 32]);
        let wasm = b"\0asm demo".to_vec();
        let base_a = serve_with_barrier(
            store(&key_a, index(&key_a, 1, &sha(&wasm)), &wasm),
            Arc::clone(&barrier),
        )
        .await;
        let base_b = serve_with_barrier(
            store(&key_b, index(&key_b, 2, &sha(&wasm)), &wasm),
            Arc::clone(&barrier),
        )
        .await;
        let url_a = format!("{base_a}/index.json");
        let url_b = format!("{base_b}/index.json");

        let (res_a, res_b) = tokio::join!(pin_store(&dir, &url_a), pin_store(&dir, &url_b));
        assert!(res_a.unwrap());
        assert!(res_b.unwrap());

        let pins = super::load_pins(&dir).unwrap();
        assert!(pins.contains_key(&url_a), "store A pin was lost");
        assert!(pins.contains_key(&url_b), "store B pin was lost");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn accepts_engine_one_and_two_and_rejects_other_engines() {
        let key = SigningKey::from_bytes(&[7; 32]);
        let wasm = b"\0asm engine".to_vec();
        let dir = temp_dir();

        for engine in [1_u32, 2_u32] {
            let mut document: serde_json::Value =
                serde_json::from_slice(&index(&key, u64::from(engine), &sha(&wasm))).unwrap();
            document["extensionList"]["extensions"][0]["engine"] = serde_json::json!(engine);
            let base = serve(store(&key, serde_json::to_vec(&document).unwrap(), &wasm)).await;
            let url = format!("{base}/index.json");
            assert!(pin_store(&dir, &url).await.unwrap());
            let installed = install(&dir, &url, "demo").await.unwrap();
            assert_eq!(std::fs::read(&installed).unwrap(), wasm);
            uninstall(&dir, "demo").unwrap();
        }

        let mut document: serde_json::Value =
            serde_json::from_slice(&index(&key, 3, &sha(&wasm))).unwrap();
        document["extensionList"]["extensions"][0]["engine"] = serde_json::json!(3);
        let base = serve(store(&key, serde_json::to_vec(&document).unwrap(), &wasm)).await;
        let url = format!("{base}/index.json");
        assert!(pin_store(&dir, &url).await.unwrap());
        let err = install(&dir, &url, "demo").await.unwrap_err();
        assert!(err.to_string().contains("engine"), "{err}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[tokio::test]
async fn broken_update_preserves_installed_package() {
    let dir = tempfile::tempdir().unwrap();
    let db = crate::db::open(":memory:").await.unwrap();
    let installed = wasm_path(dir.path(), "en.demo").unwrap();
    std::fs::write(&installed, b"previous").unwrap();
    let temp = tempfile::tempdir_in(dir.path()).unwrap();
    let path = wasm_path(temp.path(), "en.demo").unwrap();
    std::fs::write(&path, b"invalid").unwrap();
    let package = StagedPackage { dir: temp, path };
    assert!(
        activate_wasm(
            &db.connection(),
            &SourceRegistry::new(),
            dir.path(),
            "en.demo",
            package
        )
        .await
        .is_err()
    );
    assert_eq!(std::fs::read(installed).unwrap(), b"previous");
}
