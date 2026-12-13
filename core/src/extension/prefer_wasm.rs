use std::collections::HashSet;
use std::path::Path;

use crate::config::ServerConfig;
use crate::db::Connection;
use crate::source::SourceRegistry;

use super::apk;
use super::install::{self, DefaultWasmLoader, WasmLoader};
use super::model::NetworkExtension;

fn prefer_wasm_enabled(config: &ServerConfig) -> bool {
    config.bool_value("extensionPreferWasm").unwrap_or(true)
}

async fn installed_apk_candidates(conn: &Connection, dir: &Path) -> Vec<(String, Vec<i64>)> {
    let mut rows = match conn
        .query(
            "SELECT pkg_name FROM extension WHERE is_installed = 1 AND pkg_name != 'eu.kanade.tachiyomi.source.local'",
            (),
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            eprintln!("Warning: prefer-wasm could not query installed extensions: {error}");
            return Vec::new();
        }
    };
    let mut pkgs = Vec::new();
    while let Ok(Some(row)) = rows.next().await {
        if let Ok(pkg_name) = row.get::<String>(0) {
            pkgs.push(pkg_name);
        }
    }
    let mut candidates = Vec::new();
    for pkg_name in pkgs {
        if install::is_installed_on_disk(dir, &pkg_name) {
            continue;
        }
        match apk::is_apk_installed(conn, dir, &pkg_name).await {
            Ok(true) => {}
            Ok(false) => continue,
            Err(error) => {
                eprintln!("Warning: prefer-wasm could not check apk state for {pkg_name}: {error}");
                continue;
            }
        }
        match apk::source_ids_for_pkg(conn, &pkg_name).await {
            Ok(ids) if !ids.is_empty() => candidates.push((pkg_name, ids)),
            Ok(_) => {}
            Err(error) => {
                eprintln!("Warning: prefer-wasm could not load sources for {pkg_name}: {error}");
            }
        }
    }
    candidates
}

fn covers_all_sources(extension: &NetworkExtension, apk_source_ids: &[i64]) -> bool {
    apk_source_ids
        .iter()
        .all(|id| extension.sources.iter().any(|src| src.id == *id))
}

async fn replace_one(
    conn: &Connection,
    registry: &SourceRegistry,
    dir: &Path,
    index_url: &str,
    extension: &NetworkExtension,
    loader: &impl WasmLoader,
) -> bool {
    let pkg_name = extension.package_name.as_str();
    let path = match install::stage(dir, index_url, extension).await {
        Ok(path) => path,
        Err(error) => {
            eprintln!(
                "Warning: prefer-wasm failed to install {pkg_name} from {index_url}: {error}"
            );
            return false;
        }
    };
    if let Err(error) =
        install::activate_wasm_with(conn, registry, dir, pkg_name, path, loader).await
    {
        eprintln!("Warning: prefer-wasm failed to activate {pkg_name} from {index_url}: {error}");
        return false;
    }
    if let Err(error) = conn
        .execute(
            "UPDATE extension SET store_index_url = ?1 WHERE pkg_name = ?2",
            (index_url, pkg_name),
        )
        .await
    {
        eprintln!("Warning: prefer-wasm failed to update store_index_url for {pkg_name}: {error}");
    }
    true
}

async fn replace_apks_with_wasm_using(
    conn: &Connection,
    registry: &SourceRegistry,
    config: &ServerConfig,
    loader: &impl WasmLoader,
) -> usize {
    if !prefer_wasm_enabled(config) {
        return 0;
    }
    let Some(dir) = registry.extensions_dir() else {
        return 0;
    };
    let mut candidates = installed_apk_candidates(conn, dir).await;
    if candidates.is_empty() {
        return 0;
    }
    let store_urls = install::pinned_store_urls(conn, dir).await;
    let mut replaced = 0usize;
    for index_url in store_urls {
        if candidates.is_empty() {
            break;
        }
        let document = match install::verified_index(dir, &index_url).await {
            Ok(document) => document,
            Err(error) => {
                eprintln!("Warning: prefer-wasm could not fetch store {index_url}: {error}");
                continue;
            }
        };
        let Some(list) = document.extension_list else {
            continue;
        };
        let mut done = HashSet::new();
        for (pkg_name, source_ids) in &candidates {
            let Some(ext) = list.extensions.iter().find(|ext| {
                ext.package_name == *pkg_name
                    && install::has_supported_wasm(ext)
                    && covers_all_sources(ext, source_ids)
            }) else {
                continue;
            };
            if replace_one(conn, registry, dir, &index_url, ext, loader).await {
                replaced += 1;
                done.insert(pkg_name.clone());
            }
        }
        if !done.is_empty() {
            candidates.retain(|(pkg, _)| !done.contains(pkg));
        }
    }
    replaced
}

pub(crate) async fn replace_apks_with_wasm(
    conn: &Connection,
    registry: &SourceRegistry,
    config: &ServerConfig,
) -> usize {
    replace_apks_with_wasm_using(conn, registry, config, &DefaultWasmLoader).await
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::Arc;

    use ed25519_dalek::SigningKey;
    use serde_json::json;

    use super::{WasmLoader, replace_apks_with_wasm, replace_apks_with_wasm_using};
    use crate::config::ServerConfig;
    use crate::db::{Connection, Database};
    use crate::extension::apk;
    use crate::extension::apk::fixture::{RpcLog, demo_source, fake_host_client};
    use crate::extension::install;
    use crate::extension::install::fixture::{index, serve, store};
    use crate::source::{
        HostSource, Manifest, SourceError, SourceInfo, SourceRegistry, StubSource, WasmExtensions,
    };

    const PKG: &str = "eu.kanade.tachiyomi.extension.en.demo";
    const APK_NAME: &str = "tachiyomi-en.demo-v1.4.2.apk";
    const JAR_NAME: &str = "tachiyomi-en.demo-v1.4.2.jar";

    struct FakeWasmLoader {
        manifest: Manifest,
    }

    impl WasmLoader for FakeWasmLoader {
        fn load(
            &self,
            registry: &SourceRegistry,
            path: PathBuf,
        ) -> impl std::future::Future<Output = Result<WasmExtensions, SourceError>> + Send {
            let manifest = self.manifest.clone();
            let exists = path.is_file();
            let file = path
                .file_name()
                .map_or_default(|name| name.to_string_lossy().into_owned());
            if exists {
                for src in &manifest.sources {
                    registry.register(src.id, Arc::new(HostSource::Stub(StubSource::new(src.id))));
                }
            }
            async move {
                if exists {
                    Ok(vec![(file, manifest)])
                } else {
                    Ok(Vec::new())
                }
            }
        }
    }

    struct TestFixture {
        root: PathBuf,
        dir: PathBuf,
        _db: Database,
        conn: Connection,
        registry: SourceRegistry,
        config: ServerConfig,
        store_url: String,
        rpc_log: RpcLog,
    }

    async fn setup_fixture(prefer_wasm: Option<bool>, store_sources: &[i64]) -> TestFixture {
        let root = std::env::temp_dir().join(format!("prefer-wasm-{}", uuid::Uuid::new_v4()));
        let dir = root.join("extensions");
        std::fs::create_dir_all(&dir).unwrap();

        let mut props = HashMap::new();
        if let Some(enabled) = prefer_wasm {
            props.insert(
                "suwayomi.tachidesk.config.server.extensionPreferWasm".to_owned(),
                enabled.to_string(),
            );
        }
        let config = ServerConfig::open(&root, props).unwrap();

        let db = crate::db::open(":memory:").await.unwrap();
        let conn = db.connection();

        let apk_base = serve(HashMap::from([(
            format!("/apk/{APK_NAME}"),
            b"fake-apk".to_vec(),
        )]))
        .await;
        let apk_url = format!("{apk_base}/apk/{APK_NAME}");
        conn.execute(
            "INSERT INTO extension (apk_name, name, pkg_name, version_name, version_code, lang, is_installed, extension_lib, store_index_url, apk_url) \
             VALUES (?1, 'Demo', ?2, '1.4.2', 2, 'en', 0, '1.4', 'https://legacy.test/index.min.json', ?3)",
            (APK_NAME, PKG, apk_url.as_str()),
        )
        .await
        .unwrap();

        let inspect = json!({
            "pkgName": PKG,
            "versionName": "1.4.2",
            "versionCode": 2,
            "label": "Tachiyomi: Demo",
            "reqFeatures": ["tachiyomi.extension"],
            "metaData": {
                "tachiyomi.extension.class": ".DemoSource;eu.demo.ExtraSource",
                "tachiyomi.extension.nsfw": "0"
            },
            "signatureHash": "abc"
        });
        let sources = HashMap::from([
            (
                format!("{PKG}.DemoSource"),
                vec![demo_source(1001, "Demo", "en")],
            ),
            (
                "eu.demo.ExtraSource".to_owned(),
                vec![demo_source(1002, "Extra", "ja")],
            ),
        ]);
        let (client, _, rpc_log) = fake_host_client(dir.clone(), inspect, sources);
        let registry = SourceRegistry::new();
        registry.set_extensions_dir(dir.clone());
        registry.set_host_client(client);

        apk::install_from_store(
            &conn,
            &registry,
            &dir,
            PKG,
            &apk_url,
            Some(APK_NAME),
            apk::PackageKind::Apk,
        )
        .await
        .unwrap();

        let key = SigningKey::from_bytes(&[17; 32]);
        let wasm = b"\0asm demo".to_vec();
        let mut doc: serde_json::Value =
            serde_json::from_slice(&index(&key, 1, PKG, &install::sha256_hex(&wasm))).unwrap();
        doc["extensionList"]["extensions"][0]["sources"] = serde_json::Value::Array(
            store_sources
                .iter()
                .map(|id| json!({"name": format!("Src{id}"), "language": "en", "id": id, "homeUrl": "https://demo.example"}))
                .collect(),
        );
        let store_base = serve(store(&key, serde_json::to_vec(&doc).unwrap(), &wasm)).await;
        let store_url = format!("{store_base}/index.json");
        assert!(install::pin_store(&dir, &store_url).await.unwrap());
        conn.execute(
            "INSERT INTO extensionstore (index_url, name, badge_label, signing_key, contact_website, is_legacy) \
             VALUES (?1, 'WasmStore', 'W', 'k', 'https://example.org', 0)",
            [store_url.as_str()],
        )
        .await
        .unwrap();

        TestFixture {
            root,
            dir,
            _db: db,
            conn,
            registry,
            config,
            store_url,
            rpc_log,
        }
    }

    fn demo_manifest(ids: &[i64]) -> Manifest {
        Manifest {
            pkg: PKG.to_owned(),
            name: "Demo".to_owned(),
            lang: "all".to_owned(),
            version_code: 2,
            content_warning: 0,
            sources: ids
                .iter()
                .map(|id| SourceInfo {
                    id: *id,
                    name: format!("Src{id}"),
                    lang: "en".to_owned(),
                    supports_latest: true,
                    is_configurable: false,
                    display_name: format!("Src{id} (EN)"),
                    base_url: Some("https://demo.example".to_owned()),
                    home_url: Some("https://demo.example".to_owned()),
                })
                .collect(),
        }
    }

    #[tokio::test]
    async fn replaces_apk_when_pinned_store_wasm_covers_all_sources() {
        let fx = setup_fixture(None, &[1001, 1002]).await;
        let loader = FakeWasmLoader {
            manifest: demo_manifest(&[1001, 1002]),
        };

        let replaced =
            replace_apks_with_wasm_using(&fx.conn, &fx.registry, &fx.config, &loader).await;
        assert_eq!(replaced, 1);
        assert!(!fx.dir.join(JAR_NAME).exists());
        assert!(fx.dir.join(format!("{PKG}.wasm")).is_file());

        let mut ids = apk::source_ids_for_pkg(&fx.conn, PKG).await.unwrap();
        ids.sort_unstable();
        assert_eq!(ids, vec![1001, 1002]);
        assert!(matches!(
            fx.registry.get(1001).as_deref(),
            Some(HostSource::Stub(_))
        ));
        assert!(matches!(
            fx.registry.get(1002).as_deref(),
            Some(HostSource::Stub(_))
        ));
        assert!(
            fx.rpc_log
                .lock()
                .unwrap()
                .iter()
                .any(|(method, _)| method == "ext.unload")
        );

        let mut rows = fx
            .conn
            .query(
                "SELECT store_index_url, class_name, is_installed FROM extension WHERE pkg_name = ?1",
                [PKG],
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<String>(0).unwrap(), fx.store_url);
        assert_eq!(row.get::<String>(1).unwrap(), "");
        assert_eq!(row.get::<i64>(2).unwrap(), 1);

        let _ = std::fs::remove_dir_all(&fx.root);
    }

    #[tokio::test]
    async fn skips_apk_when_store_wasm_only_covers_subset_of_sources() {
        let fx = setup_fixture(None, &[1001]).await;
        let loader = FakeWasmLoader {
            manifest: demo_manifest(&[1001]),
        };

        let replaced =
            replace_apks_with_wasm_using(&fx.conn, &fx.registry, &fx.config, &loader).await;
        assert_eq!(replaced, 0);
        assert!(fx.dir.join(JAR_NAME).is_file());
        assert!(!fx.dir.join(format!("{PKG}.wasm")).exists());
        assert!(apk::is_apk_installed(&fx.conn, &fx.dir, PKG).await.unwrap());

        let _ = std::fs::remove_dir_all(&fx.root);
    }

    enum FailingWasmLoader {
        Empty,
        Error,
    }

    impl WasmLoader for FailingWasmLoader {
        fn load(
            &self,
            _registry: &SourceRegistry,
            _path: PathBuf,
        ) -> impl std::future::Future<Output = Result<WasmExtensions, SourceError>> + Send {
            let result = match self {
                Self::Empty => Ok(Vec::new()),
                Self::Error => Err(SourceError::Other("wasm load failed".to_owned())),
            };
            async move { result }
        }
    }

    #[tokio::test]
    async fn skips_replacement_when_extension_prefer_wasm_is_false() {
        let fx = setup_fixture(Some(false), &[1001, 1002]).await;

        let replaced = replace_apks_with_wasm(&fx.conn, &fx.registry, &fx.config).await;
        assert_eq!(replaced, 0);
        assert!(fx.dir.join(JAR_NAME).is_file());
        assert!(!fx.dir.join(format!("{PKG}.wasm")).exists());

        let _ = std::fs::remove_dir_all(&fx.root);
    }

    #[tokio::test]
    async fn keeps_apk_installed_when_wasm_load_fails() {
        for loader in [FailingWasmLoader::Empty, FailingWasmLoader::Error] {
            let fx = setup_fixture(None, &[1001, 1002]).await;

            let replaced =
                replace_apks_with_wasm_using(&fx.conn, &fx.registry, &fx.config, &loader).await;
            assert_eq!(replaced, 0);
            assert!(apk::is_apk_installed(&fx.conn, &fx.dir, PKG).await.unwrap());
            assert!(fx.dir.join(JAR_NAME).is_file());
            assert!(!fx.dir.join(format!("{PKG}.wasm")).exists());
            assert!(!fx.dir.join(format!("{PKG}.json")).exists());
            assert!(matches!(
                fx.registry.get(1001).as_deref(),
                Some(HostSource::Jvm(_))
            ));
            assert!(matches!(
                fx.registry.get(1002).as_deref(),
                Some(HostSource::Jvm(_))
            ));
            assert!(
                !fx.rpc_log
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(method, _)| method == "ext.unload")
            );

            let _ = std::fs::remove_dir_all(&fx.root);
        }
    }
}
