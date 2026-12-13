use std::collections::HashSet;
use std::path::Path;

use crate::db::Connection;
use crate::extension::install;
use crate::extension::model::NetworkExtension;
use crate::source::SourceRegistry;

async fn install_one(
    conn: &Connection,
    registry: &SourceRegistry,
    dir: &Path,
    index_url: &str,
    extension: &NetworkExtension,
) -> bool {
    let path = match install::stage(dir, index_url, extension).await {
        Ok(path) => path,
        Err(error) => {
            eprintln!(
                "Warning: backup restore failed to install {} from {}: {error}",
                extension.package_name, index_url
            );
            return false;
        }
    };
    if let Err(error) =
        install::activate_wasm(conn, registry, dir, &extension.package_name, path).await
    {
        eprintln!(
            "Warning: backup restore failed to activate {}: {error}",
            extension.package_name
        );
        return false;
    }
    let _ = conn
        .execute(
            "UPDATE extension SET has_update = 0, is_obsolete = 0, store_index_url = COALESCE(store_index_url, ?1) WHERE pkg_name = ?2",
            (index_url, extension.package_name.as_str()),
        )
        .await;
    true
}

pub async fn restore_missing(
    conn: &Connection,
    registry: &SourceRegistry,
    missing_source_ids: &[(i64, String)],
) -> usize {
    let Some(dir) = registry.extensions_dir() else {
        return 0;
    };
    let mut remaining: HashSet<i64> = missing_source_ids.iter().map(|(id, _)| *id).collect();
    if remaining.is_empty() {
        return 0;
    }
    let store_urls = install::pinned_store_urls(conn, dir).await;
    let mut seen_pkgs = HashSet::new();
    let mut installed = 0usize;

    for index_url in store_urls {
        if remaining.is_empty() {
            break;
        }
        let document = match install::verified_index(dir, &index_url).await {
            Ok(document) => document,
            Err(error) => {
                eprintln!("Warning: backup restore could not fetch store {index_url}: {error}");
                continue;
            }
        };
        let Some(list) = document.extension_list else {
            continue;
        };
        for ext in &list.extensions {
            if !ext.sources.iter().any(|src| remaining.contains(&src.id)) {
                continue;
            }
            if !seen_pkgs.insert(ext.package_name.clone()) {
                continue;
            }
            if install_one(conn, registry, dir, &index_url, ext).await {
                installed += 1;
                for src in &ext.sources {
                    remaining.remove(&src.id);
                }
            }
        }
    }
    installed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;

    #[tokio::test]
    async fn restore_missing_skips_unpinned_and_handles_unreachable_pinned_stores() {
        let database = db::open(":memory:").await.unwrap();
        let conn = database.connection();
        let dir =
            std::env::temp_dir().join(format!("suwayomi-backup-ext-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let registry = SourceRegistry::new();
        registry.set_extensions_dir(dir.clone());

        conn.execute(
            "INSERT INTO extensionstore (index_url, name, badge_label, signing_key, contact_website, is_legacy) VALUES (?1, 'Unpinned', 'U', 'k1', 'https://a.test', 0), (?2, 'Pinned', 'P', 'k2', 'https://b.test', 0)",
            (
                "http://127.0.0.1:1/unpinned/index.json",
                "http://127.0.0.1:1/pinned/index.json",
            ),
        )
        .await
        .unwrap();
        std::fs::write(
            dir.join(".pins.json"),
            r#"{"http://127.0.0.1:1/pinned/index.json":{"key":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","sequence":1}}"#,
        )
        .unwrap();

        let pinned = install::pinned_store_urls(&conn, &dir).await;
        assert_eq!(pinned, vec!["http://127.0.0.1:1/pinned/index.json"]);

        let installed = restore_missing(&conn, &registry, &[(12345, "Missing".to_owned())]).await;
        assert_eq!(installed, 0);

        database.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
