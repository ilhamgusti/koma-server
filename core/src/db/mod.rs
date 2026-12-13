use std::future::{Ready, ready};

use turso::{Builder, Connection as RawConnection, Database as RawDatabase};

mod pool;
mod read_pool;
mod transaction;
mod writer;

pub use pool::{Connection, DbPool};
pub use read_pool::Rows;
pub(crate) use transaction::in_scope;

pub type Database = DbPool;

pub const SCHEMA: &str = include_str!("migrations/001_schema.sql");

const MIGRATIONS: &[&str] = &[
    SCHEMA,
    include_str!("migrations/002_internal_rows.sql"),
    include_str!("migrations/003_indexes.sql"),
    include_str!("migrations/004_drop_update_version_triggers.sql"),
];

pub fn connect(db: &Database) -> Ready<turso::Result<Connection>> {
    ready(Ok(db.connection()))
}

async fn connect_raw(db: &RawDatabase) -> turso::Result<RawConnection> {
    let conn = db.connect()?;
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;
         PRAGMA synchronous = NORMAL;
         PRAGMA cache_size = -32000;
         PRAGMA wal_autocheckpoint = 1000;",
    )
    .await?;
    Ok(conn)
}

pub async fn open(path: &str) -> turso::Result<Database> {
    let (db, writer) = open_raw(path).await?;
    DbPool::new(db, writer).await
}

async fn open_raw(path: &str) -> turso::Result<(RawDatabase, RawConnection)> {
    let db = Builder::new_local(path).build().await?;
    let conn = connect_raw(&db).await?;
    let mut rows = conn.query("PRAGMA user_version", ()).await?;
    let version = rows
        .next()
        .await?
        .ok_or(turso::Error::QueryReturnedNoRows)?
        .get::<i64>(0)?;
    drop(rows);
    let pending = usize::try_from(version)
        .ok()
        .and_then(|version| MIGRATIONS.get(version..))
        .ok_or_else(|| {
            turso::Error::Error(format!(
                "unsupported database user_version {version}; latest supported version is {}",
                MIGRATIONS.len()
            ))
        })?;
    if version == 0 {
        conn.execute("PRAGMA page_size = 8192", ()).await?;
    }
    for migration in pending {
        if let Err(error) = conn.execute_batch(migration).await {
            let _ = conn.execute("ROLLBACK", ()).await;
            return Err(error);
        }
    }
    Ok((db, conn))
}

pub(crate) async fn persist_wasm_extensions(
    conn: &Connection,
    extensions: crate::source::WasmExtensions,
) -> turso::Result<()> {
    conn.write_raw("persist_wasm_extensions", move |conn| {
        Box::pin(async move { crate::source::persist_wasm_extensions(conn, &extensions).await })
    })
    .await
}

async fn checkpoint(conn: &RawConnection) -> turso::Result<()> {
    let mut rows = conn.query("PRAGMA wal_checkpoint(TRUNCATE)", ()).await?;
    let busy = rows
        .next()
        .await?
        .ok_or(turso::Error::QueryReturnedNoRows)?
        .get::<i64>(0)?;
    if busy != 0 {
        return Err(turso::Error::Busy(
            "database checkpoint was busy".to_owned(),
        ));
    }
    Ok(())
}

pub async fn maintain(conn: &Connection) {
    if let Err(error) = maintain_checked(conn).await {
        eprintln!("database checkpoint: {error}");
    }
}

pub(crate) async fn maintain_checked(conn: &Connection) -> turso::Result<()> {
    conn.write_raw("ANALYZE; PRAGMA wal_checkpoint(TRUNCATE)", |conn| {
        Box::pin(async move {
            if let Err(error) = conn.execute("ANALYZE", ()).await {
                eprintln!("database analysis: {error}");
            }
            checkpoint(conn).await
        })
    })
    .await
}

#[cfg(test)]
mod migration_tests;
#[cfg(test)]
mod tests;
