mod export;
mod import;
#[cfg(test)]
mod tests;

use std::fmt;
use std::path::{Path, PathBuf};

pub const TABLES: [&str; 23] = [
    "useraccount",
    "userroles",
    "userpermissions",
    "usersettings",
    "usercode",
    "usercodepermissions",
    "extensionstore",
    "extension",
    "source",
    "sourcemeta",
    "globalmeta",
    "manga",
    "mangauser",
    "mangameta",
    "chapter",
    "chapteruser",
    "chaptermeta",
    "page",
    "category",
    "categorymeta",
    "categorymanga",
    "trackrecord",
    "tracksearch",
];
pub const NULL_MARKER: &str = "@@NULL@@";
pub const SENTINEL: char = '\u{FFFF}';
pub const MIN_SUPPORTED_VERSION: i64 = 65;
pub const MAX_SUPPORTED_VERSION: i64 = 68;

pub const TOO_OLD_MESSAGE: &str = "Update Suwayomi to v2.4.2373 or newer and start it once (it upgrades the database), or restore a backup.";
pub const TOO_NEW_MESSAGE: &str = "this database is newer than this server supports.";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AdminCredentials {
    pub username: String,
    pub password: String,
}

impl AdminCredentials {
    #[must_use]
    pub fn resolved_username(&self) -> &str {
        let trimmed = self.username.trim();
        if trimmed.is_empty() { "admin" } else { trimmed }
    }

    #[must_use]
    pub fn resolved_password(&self) -> &str {
        let trimmed = self.password.trim();
        if trimmed.is_empty() {
            "password"
        } else {
            trimmed
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaVersion {
    M0065,
    M0066To67,
    M0068,
}

pub fn classify_version(version: i64) -> Result<SchemaVersion, Error> {
    match version {
        ..=64 => Err(Error::TooOld(version)),
        65 => Ok(SchemaVersion::M0065),
        66 | 67 => Ok(SchemaVersion::M0066To67),
        68 => Ok(SchemaVersion::M0068),
        69.. => Err(Error::TooNew(version)),
    }
}

#[derive(Debug)]
pub enum Error {
    Io(std::io::Error),
    Csv(csv::Error),
    Database(turso::Error),
    Export(String),
    NotEmpty(&'static str),
    Invalid(String),
    TooOld(i64),
    TooNew(i64),
    MissingJava,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "{error}"),
            Self::Csv(error) => write!(formatter, "{error}"),
            Self::Database(error) => write!(formatter, "{error}"),
            Self::Export(stderr) => formatter.write_str(&summarize_export_error(stderr)),
            Self::NotEmpty(table) => write!(
                formatter,
                "target database already contains data in table \"{table}\""
            ),
            Self::Invalid(message) => formatter.write_str(message),
            Self::TooOld(_) => formatter.write_str(TOO_OLD_MESSAGE),
            Self::TooNew(_) => formatter.write_str(TOO_NEW_MESSAGE),
            Self::MissingJava => formatter.write_str(
                "Java runtime not found; install Java or place a bundled JRE next to this executable to migrate the H2 database",
            ),
        }
    }
}

impl std::error::Error for Error {}

fn summarize_export_error(stderr: &str) -> String {
    let first = stderr.lines().map(str::trim).find(|line| !line.is_empty());
    let caused_by = stderr
        .lines()
        .map(str::trim)
        .rfind(|line| line.starts_with("Caused by:"));
    match (first, caused_by) {
        (Some(first), Some(cause)) if first != cause => format!("{first} ({cause})"),
        (Some(first), _) => first.to_owned(),
        (None, _) => "H2 export failed".to_owned(),
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<csv::Error> for Error {
    fn from(error: csv::Error) -> Self {
        Self::Csv(error)
    }
}

impl From<turso::Error> for Error {
    fn from(error: turso::Error) -> Self {
        Self::Database(error)
    }
}

#[derive(Debug, Default)]
pub struct Report {
    pub rows: Vec<(&'static str, usize)>,
    pub replaced_surrogates: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Integer,
    Real,
    Text,
}

#[derive(Clone, Debug)]
pub struct Column {
    pub name: String,
    pub kind: Kind,
}

#[derive(Clone, Debug)]
pub struct Table {
    pub name: &'static str,
    pub columns: Vec<Column>,
}

pub async fn migrate(
    h2_path: &Path,
    server_jar: &Path,
    turso_path: &Path,
    admin: &AdminCredentials,
) -> Result<Report, Error> {
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf));
    let candidates = java_candidates(exe_dir.as_deref());
    migrate_with_java_candidates(&candidates, h2_path, server_jar, turso_path, admin).await
}

pub async fn migrate_with_java(
    java: &Path,
    h2_path: &Path,
    server_jar: &Path,
    turso_path: &Path,
    admin: &AdminCredentials,
) -> Result<Report, Error> {
    migrate_with_java_candidates(
        &[java.to_path_buf()],
        h2_path,
        server_jar,
        turso_path,
        admin,
    )
    .await
}

pub async fn migrate_with_java_candidates(
    java_candidates: &[PathBuf],
    h2_path: &Path,
    server_jar: &Path,
    turso_path: &Path,
    admin: &AdminCredentials,
) -> Result<Report, Error> {
    let parent = turso_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let stage = tempfile::tempdir_in(parent)?;
    let staged = stage.path().join("migration.db");
    let fresh = !turso_path.try_exists()?;
    let path = if fresh { staged.as_path() } else { turso_path };
    let db = crate::db::open(utf8(path)?).await?;
    let result = run_migration(
        &db,
        java_candidates,
        h2_path,
        server_jar,
        &stage.path().join("export"),
        admin,
    )
    .await;
    db.shutdown().await;
    drop(db);
    let report = result?;
    if fresh {
        tempfile::TempPath::try_from_path(staged)?
            .persist_noclobber(turso_path)
            .map_err(|e| e.error)?;
    }
    Ok(report)
}

async fn run_migration(
    db: &crate::db::Database,
    java_candidates: &[PathBuf],
    h2_path: &Path,
    server_jar: &Path,
    export_dir: &Path,
    admin: &AdminCredentials,
) -> Result<Report, Error> {
    let conn = db.connection();
    let tables = import::read_tables(&conn).await?;
    import::check_seed_only(&conn, &tables).await?;
    let candidates_owned = java_candidates.to_vec();
    let h2_owned = h2_path.to_path_buf();
    let jar_owned = server_jar.to_path_buf();
    let dir_owned = export_dir.to_path_buf();
    let (tables, version) = tokio::task::spawn_blocking(move || {
        let (java, version) =
            probe_with_candidates(&candidates_owned, &h2_owned, &jar_owned, &dir_owned)?;
        export::run(&java, &h2_owned, &jar_owned, &dir_owned, &tables, version)?;
        Ok::<(Vec<Table>, SchemaVersion), Error>((tables, version))
    })
    .await
    .map_err(|error| Error::Export(error.to_string()))??;
    let hashed_admin = if version == SchemaVersion::M0065 {
        let hash = crate::user::bcrypt::encrypt_password_async(admin.resolved_password())
            .await
            .map_err(|error| Error::Invalid(format!("hashing admin password: {error}")))?;
        Some((admin.resolved_username().to_owned(), hash))
    } else {
        None
    };
    let admin_ref = hashed_admin
        .as_ref()
        .map(|(username, hash)| (username.as_str(), hash.as_str()));
    let report = import::import(&conn, &tables, export_dir, version, admin_ref).await?;
    crate::db::maintain_checked(&conn).await?;
    Ok(report)
}

fn probe_with_candidates(
    candidates: &[PathBuf],
    h2_path: &Path,
    server_jar: &Path,
    dir: &Path,
) -> Result<(PathBuf, SchemaVersion), Error> {
    let mut last_error = Error::MissingJava;
    for candidate in candidates {
        match export::probe_version(candidate, h2_path, server_jar, dir) {
            Ok(version) => return Ok((candidate.clone(), version)),
            Err(error @ (Error::MissingJava | Error::Export(_))) => {
                last_error = error;
            }
            Err(error) => return Err(error),
        }
    }
    Err(last_error)
}

#[must_use]
pub fn find_server_jar(dir: &Path) -> Option<PathBuf> {
    find_matching_jar(dir, is_server_jar)
}

#[must_use]
pub fn find_h2_jar(dir: &Path) -> Option<PathBuf> {
    find_matching_jar(dir, is_server_jar).or_else(|| find_matching_jar(dir, is_standalone_h2_jar))
}

#[must_use]
pub fn java_candidates(exe_dir: Option<&Path>) -> Vec<PathBuf> {
    let java_name = if cfg!(windows) { "java.exe" } else { "java" };
    let mut candidates = vec![PathBuf::from("java")];
    if let Some(dir) = exe_dir {
        for base in [Some(dir), dir.parent()].into_iter().flatten() {
            let bundled = base.join("jre").join("bin").join(java_name);
            if bundled.is_file() {
                candidates.push(bundled);
            }
        }
    }
    candidates
}

fn find_matching_jar(dir: &Path, predicate: fn(&Path) -> bool) -> Option<PathBuf> {
    std::fs::read_dir(dir)
        .ok()?
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.is_file() && predicate(path))
        .min()
}

fn is_server_jar(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("Suwayomi-Server"))
        && has_jar_extension(path)
}

fn is_standalone_h2_jar(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("h2-"))
        && has_jar_extension(path)
}

fn has_jar_extension(path: &Path) -> bool {
    path.extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("jar"))
}

fn utf8(path: &Path) -> Result<&str, Error> {
    path.to_str()
        .ok_or_else(|| Error::Invalid(format!("path is not UTF-8: {}", path.display())))
}
