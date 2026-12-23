use std::{
    fs::{self, File},
    io,
    path::Path,
    time::Duration,
};

use luggage_domain::{DomainError, EffectStatus, ErrorCode, Retryability, VaultName};
use rusqlite::{Connection, OpenFlags};

const APPLICATION_ID: i32 = 0x4c55_4747;
const SCHEMA_VERSION: i32 = 1;
const BUSY_TIMEOUT: Duration = Duration::from_millis(750);

pub(crate) fn open(
    path: &Path,
    vault: &VaultName,
) -> Result<(Connection, Connection, bool), DomainError> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let new = match fs::symlink_metadata(path) {
        Ok(metadata)
            if metadata.is_file()
                || (metadata.is_symlink()
                    && fs::metadata(path).is_ok_and(|target| target.is_file())) =>
        {
            false
        }
        Ok(_) => return Err(startup_error("vault_not_regular_file")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => create(path, parent, vault)?,
        Err(error) => return Err(file_error(error)),
    };
    let read = connect(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(sql_error)?;
    // Even closing a write-capable connection can checkpoint a foreign WAL.
    verify(&read, vault)?;
    let write = connect(path, OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(sql_error)?;
    let mode: String = write
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .map_err(sql_error)?;
    if mode != "wal" {
        enable_wal(&write)?;
    }
    configure_writer(&write).map_err(sql_error)?;
    // Also cover a concurrent creator that published but has not synced the directory.
    File::open(parent)
        .and_then(|dir| dir.sync_all())
        .map_err(file_error)?;
    Ok((write, read, new))
}

fn connect(path: &Path, flags: OpenFlags) -> rusqlite::Result<Connection> {
    let db = Connection::open_with_flags(path, flags)?;
    db.busy_timeout(BUSY_TIMEOUT)?;
    db.pragma_update(None, "foreign_keys", true)?;
    Ok(db)
}

fn configure_writer(db: &Connection) -> rusqlite::Result<()> {
    db.execute_batch("PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;")
}

fn enable_wal(db: &Connection) -> Result<(), DomainError> {
    let mode: String = db
        .pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))
        .map_err(sql_error)?;
    if mode == "wal" {
        Ok(())
    } else {
        Err(startup_error("wal_unavailable"))
    }
}

fn create(path: &Path, parent: &Path, vault: &VaultName) -> Result<bool, DomainError> {
    let file = tempfile::Builder::new()
        .prefix(".luggage-init-")
        .tempfile_in(parent)
        .map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                startup_error("vault_parent_missing")
            } else {
                file_error(error)
            }
        })?;
    let mut db = connect(file.path(), OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(sql_error)?;
    configure_writer(&db).map_err(sql_error)?;
    let tx = db.transaction().map_err(sql_error)?;
    tx.execute_batch(include_str!("schema.sql"))
        .map_err(sql_error)?;
    tx.execute(
        "INSERT INTO vault VALUES (1, ?1, 'sqlite')",
        [vault.as_str()],
    )
    .map_err(sql_error)?;
    tx.pragma_update(None, "application_id", APPLICATION_ID)
        .map_err(sql_error)?;
    tx.pragma_update(None, "user_version", SCHEMA_VERSION)
        .map_err(sql_error)?;
    tx.commit().map_err(sql_error)?;
    enable_wal(&db)?;
    db.close().map_err(|(_, error)| sql_error(error))?;
    file.as_file().sync_all().map_err(file_error)?;
    // Publish only a complete vault. The target is never opened with CREATE.
    match file.persist_noclobber(path) {
        Ok(_) => Ok(true),
        Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(file_error(error.error)),
    }
}

fn verify(db: &Connection, vault: &VaultName) -> Result<(), DomainError> {
    let id: i32 = db
        .pragma_query_value(None, "application_id", |row| row.get(0))
        .map_err(sql_error)?;
    if id != APPLICATION_ID {
        return Err(startup_error("foreign_vault"));
    }
    let version: i32 = db
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(sql_error)?;
    if version != SCHEMA_VERSION {
        return Err(startup_error("unsupported_vault_schema"));
    }
    let (name, backend): (String, String) = db
        .query_row(
            "SELECT name, backend FROM vault WHERE singleton=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(sql_error)?;
    if name != vault.as_str() || backend != "sqlite" {
        return Err(startup_error("vault_identity_mismatch"));
    }
    Ok(())
}

fn startup_error(cause: &'static str) -> DomainError {
    DomainError::new(
        ErrorCode::StorageFailed,
        "open_vault",
        cause,
        Retryability::Permanent,
        EffectStatus::NotApplied,
    )
}

fn file_error(error: io::Error) -> DomainError {
    startup_error(match error.kind() {
        io::ErrorKind::PermissionDenied => "vault_access_denied",
        _ => "vault_file_io",
    })
}

fn sql_error(error: rusqlite::Error) -> DomainError {
    let mut error = DomainError::from(luggage_application::StoreError::read(super::failure(
        &error,
    )));
    error.operation = "open_vault";
    error
}
