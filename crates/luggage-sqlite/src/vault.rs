use std::{
    fs::{self, File, TryLockError},
    io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::Duration,
};

use luggage_application::{StoreError, StoreFailure, VaultId};
use luggage_domain::{
    DomainError, EffectStatus, EmbeddingModel, ErrorCode, Retryability, VaultName,
};
use rusqlite::{Connection, OpenFlags, config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, params};

const APPLICATION_ID: i32 = 0x4c55_4747;
const SCHEMA_VERSION: i32 = 5;
// Workflow checkpoints share the write lock; stay below the server's call and shutdown deadlines.
const BUSY_TIMEOUT: Duration = Duration::from_secs(3);

type Opened = (
    Connection,
    [Connection; 4],
    bool,
    (PathBuf, (u64, u64)),
    VaultId,
);

#[derive(Clone, Copy)]
pub(super) struct Spec<'a> {
    pub name: &'a VaultName,
    pub model: EmbeddingModel<'a>,
}

pub(super) fn open(path: &Path, vault: Spec<'_>) -> Result<Opened, DomainError> {
    open_with_wal_sync(path, vault, flush_wal)
}

#[cfg(test)]
std::thread_local! {
    static WAL_FLUSH_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn flush_wal(file: &File) -> io::Result<()> {
    #[cfg(test)]
    WAL_FLUSH_CALLS.set(WAL_FLUSH_CALLS.get() + 1);
    file.sync_all()
}

fn open_with_wal_sync(
    path: &Path,
    vault: Spec<'_>,
    sync_wal: impl FnOnce(&File) -> io::Result<()>,
) -> Result<Opened, DomainError> {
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
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if orphaned_sidecar(path)? {
                match fs::symlink_metadata(path) {
                    Ok(_) => false,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        return Err(startup_error("orphaned_vault_sidecars"));
                    }
                    Err(error) => return Err(file_error(error)),
                }
            } else {
                create(path, parent, vault)?
            }
        }
        Err(error) => return Err(file_error(error)),
    };
    let path = fs::canonicalize(path).map_err(file_error)?;
    let identity = identity(&path)?;
    let main_conclusive = verify_main(&path, vault)?;
    let read = connect(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(sql_error)?;
    let vault_id = verify(&read, vault)?;
    if !main_conclusive {
        // A WAL can restore page 1 without restoring the missing pages it describes.
        let result: String = read
            .query_row("PRAGMA quick_check(1)", [], |row| row.get(0))
            .map_err(sql_error)?;
        if result != "ok" {
            return Err(store_error(StoreError::read(StoreFailure::Corrupt)));
        }
    }
    // A prior process can leave a visible commit record without having flushed it.
    // Refuse a failed flush before opening a writer that could checkpoint on close.
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    match File::open(wal) {
        Ok(wal) => sync_wal(&wal).map_err(file_error)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(file_error(error)),
    }
    let extraction = connect(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(sql_error)?;
    let semantic = connect(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(sql_error)?;
    let search = connect(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(sql_error)?;
    for db in [&extraction, &semantic, &search] {
        if verify(db, vault)? != vault_id {
            return Err(startup_error("vault_file_replaced"));
        }
    }
    super::lexical::prepare(&search).map_err(sql_error)?;
    let write = open_writer(&path, identity, vault)?;
    let mode: String = write
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .map_err(sql_error)?;
    if mode != "wal" {
        enable_wal(&write)?;
    }
    configure_writer(&write).map_err(sql_error)?;
    // Also cover a concurrent creator that published but has not synced the directory.
    File::open(path.parent().expect("canonical vault file has a parent"))
        .and_then(|dir| dir.sync_all())
        .map_err(file_error)?;
    Ok((
        write,
        [read, extraction, semantic, search],
        new,
        (path, identity),
        vault_id,
    ))
}

fn orphaned_sidecar(path: &Path) -> Result<bool, DomainError> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = path.as_os_str().to_owned();
        sidecar.push(suffix);
        match fs::symlink_metadata(sidecar) {
            Ok(_) => return Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(file_error(error)),
        }
    }
    Ok(false)
}

fn identity(path: &Path) -> Result<(u64, u64), DomainError> {
    let metadata = fs::symlink_metadata(path).map_err(file_error)?;
    if !metadata.is_file() {
        return Err(startup_error("vault_not_regular_file"));
    }
    Ok((metadata.dev(), metadata.ino()))
}

fn open_writer(
    path: &Path,
    expected: (u64, u64),
    vault: Spec<'_>,
) -> Result<Connection, DomainError> {
    let db =
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(sql_error)?;
    // Closing an unverified write connection must not checkpoint its WAL.
    db.set_db_config(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .map_err(sql_error)?;
    if identity(path)? != expected {
        return Err(startup_error("vault_file_replaced"));
    }
    configure_connection(&db).map_err(sql_error)?;
    verify(&db, vault)?;
    db.set_db_config(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, false)
        .map_err(sql_error)?;
    Ok(db)
}

fn verify_main(path: &Path, vault: Spec<'_>) -> Result<bool, DomainError> {
    use std::fmt::Write as _;

    let mut uri = String::from("file:");
    for &byte in path.as_os_str().as_encoded_bytes() {
        if byte.is_ascii_alphanumeric() || b"/-._~".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            write!(uri, "%{byte:02X}").expect("writing to a string cannot fail");
        }
    }
    uri.push_str("?immutable=1");
    // Refuse definite mismatches without touching sidecars; an incomplete checkpoint needs the WAL.
    let result = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )
    .and_then(|db| checked_id(&db, vault));
    match result {
        Ok(Err(cause)) => Err(startup_error(cause)),
        Ok(Ok(_)) => Ok(true),
        Err(error) if error.sqlite_error_code() == Some(rusqlite::ErrorCode::NotADatabase) => {
            Err(sql_error(error))
        }
        Err(_) => Ok(false),
    }
}

fn connect(path: &Path, flags: OpenFlags) -> rusqlite::Result<Connection> {
    let db = Connection::open_with_flags(path, flags)?;
    configure_connection(&db)?;
    Ok(db)
}

fn configure_connection(db: &Connection) -> rusqlite::Result<()> {
    db.busy_timeout(BUSY_TIMEOUT)?;
    db.pragma_update(None, "foreign_keys", true)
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

fn create(path: &Path, parent: &Path, vault: Spec<'_>) -> Result<bool, DomainError> {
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
        "INSERT INTO vault VALUES (1, ?1, 'sqlite', ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            vault.name.as_str(),
            VaultId::random().to_string(),
            vault.model.name(),
            vault.model.digest(),
            vault.model.dimensions(),
            vault.model.document_prefix(),
            vault.model.query_prefix(),
        ],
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

fn verify(db: &Connection, vault: Spec<'_>) -> Result<VaultId, DomainError> {
    checked_id(db, vault)
        .map_err(sql_error)?
        .map_err(startup_error)
}

fn checked_id(db: &Connection, vault: Spec<'_>) -> rusqlite::Result<Result<VaultId, &'static str>> {
    let id: i32 = db.pragma_query_value(None, "application_id", |row| row.get(0))?;
    if id != APPLICATION_ID {
        return Ok(Err("foreign_vault"));
    }
    let version: i32 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version != SCHEMA_VERSION {
        return Ok(Err("unsupported_vault_schema"));
    }
    db.query_row(
        "SELECT name, backend, uuid, model_name, model_digest, model_dimensions,
                document_prefix, query_prefix FROM vault WHERE singleton=1",
        [],
        |row| {
            let text = |index| -> rusqlite::Result<&str> { Ok(row.get_ref(index)?.as_str()?) };
            if text(0)? != vault.name.as_str() || text(1)? != "sqlite" {
                return Ok(Err("vault_identity_mismatch"));
            }
            let recorded = EmbeddingModel::new(text(3)?, text(4)?, row.get(5)?, text(6)?, text(7)?);
            if recorded != Some(vault.model) {
                return Ok(Err("embedding_model_mismatch"));
            }
            Ok(VaultId::parse(text(2)?).ok_or("storage_corrupt"))
        },
    )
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

pub(super) fn lock(path: &Path) -> Result<File, DomainError> {
    let mut lock = path.as_os_str().to_owned();
    lock.push(".lock");
    // Closing a separate descriptor for the database itself can drop SQLite's POSIX locks.
    let file = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock)
        .map_err(file_error)?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(DomainError::new(
            ErrorCode::StorageFailed,
            "open_vault",
            "vault_in_use",
            Retryability::Retryable,
            EffectStatus::NotApplied,
        )),
        Err(TryLockError::Error(error)) => Err(file_error(error)),
    }
}

fn file_error(error: io::Error) -> DomainError {
    startup_error(match error.kind() {
        io::ErrorKind::PermissionDenied => "vault_access_denied",
        _ => "vault_file_io",
    })
}

fn sql_error(error: rusqlite::Error) -> DomainError {
    store_error(super::failure(error, StoreError::read))
}

fn store_error(error: StoreError) -> DomainError {
    let mut error = DomainError::from(error);
    error.operation = "open_vault";
    error
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(name: &VaultName) -> Spec<'_> {
        Spec {
            name,
            model: luggage_contracts::model(),
        }
    }

    fn with_recovered_wal() -> (tempfile::TempDir, VaultName) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault");
        let name = VaultName::new("work".into()).unwrap();
        create(&path, dir.path(), spec(&name)).unwrap();
        let db = open_writer(&path, identity(&path).unwrap(), spec(&name)).unwrap();
        db.set_db_config(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
            .unwrap();
        db.execute_batch(
            "CREATE TABLE recovered (id INTEGER NOT NULL); INSERT INTO recovered VALUES (7);",
        )
        .unwrap();
        drop(db);
        (dir, name)
    }

    #[test]
    fn open_calls_wal_flush_once_on_recovery() {
        let (dir, name) = with_recovered_wal();
        WAL_FLUSH_CALLS.set(0);
        open(&dir.path().join("vault"), spec(&name)).unwrap();
        assert_eq!(WAL_FLUSH_CALLS.get(), 1);
    }

    #[test]
    fn startup_flushes_recovered_wal() {
        let (dir, name) = with_recovered_wal();
        let path = dir.path().join("vault");
        let expected = fs::metadata(dir.path().join("vault-wal")).unwrap();
        assert!(expected.len() > 0);

        let mut synced = false;
        let (_, [read, ..], _, _, _) = open_with_wal_sync(&path, spec(&name), |file| {
            let actual = file.metadata().unwrap();
            assert_eq!(
                (actual.dev(), actual.ino()),
                (expected.dev(), expected.ino())
            );
            synced = true;
            file.sync_all()
        })
        .unwrap();
        assert!(synced, "startup skipped the recovered WAL");
        assert_eq!(
            read.query_row("SELECT id FROM recovered", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            7
        );
    }

    #[test]
    fn failed_recovery_flush_leaves_main_and_wal_untouched() {
        let (dir, name) = with_recovered_wal();
        let path = dir.path().join("vault");
        let wal = dir.path().join("vault-wal");
        let before = (fs::read(&path).unwrap(), fs::read(&wal).unwrap());
        assert!(!before.1.is_empty());

        let result =
            open_with_wal_sync(&path, spec(&name), |_| Err(io::Error::other("sync failed")));
        assert_eq!(result.unwrap_err().cause, "vault_file_io");
        assert_eq!((fs::read(&path).unwrap(), fs::read(&wal).unwrap()), before);
    }

    fn without_wal() -> (tempfile::TempDir, VaultName) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault");
        let name = VaultName::new("work".into()).unwrap();
        create(&path, dir.path(), spec(&name)).unwrap();
        let db = Connection::open(path).unwrap();
        db.execute_batch("PRAGMA journal_mode=DELETE").unwrap();
        drop(db);
        assert!(!dir.path().join("vault-wal").exists());
        (dir, name)
    }

    #[test]
    fn missing_wal_needs_no_flush() {
        let (dir, name) = without_wal();
        open_with_wal_sync(&dir.path().join("vault"), spec(&name), |_| {
            panic!("no WAL to flush")
        })
        .unwrap();
    }

    #[test]
    fn unreadable_wal_refuses_startup() {
        let (dir, name) = without_wal();
        let wal = dir.path().join("vault-wal");
        std::os::unix::fs::symlink(&wal, &wal).unwrap();
        let result = open_with_wal_sync(&dir.path().join("vault"), spec(&name), |_| {
            panic!("unopened WAL")
        });
        assert_eq!(result.unwrap_err().cause, "vault_file_io");
    }

    #[test]
    fn only_a_verified_writer_checkpoints_on_close() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault");
        let wal = dir.path().join("vault-wal");
        let name = VaultName::new("work".into()).unwrap();
        create(&path, dir.path(), spec(&name)).unwrap();
        let expected = identity(&path).unwrap();
        let db = Connection::open(&path).unwrap();
        db.set_db_config(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
            .unwrap();
        db.execute_batch("CREATE TABLE pending (id INTEGER)")
            .unwrap();
        drop(db);
        let before = (fs::read(&path).unwrap(), fs::read(&wal).unwrap());

        let other = VaultName::new("other".into()).unwrap();
        assert_eq!(
            open_writer(&path, expected, spec(&other))
                .unwrap_err()
                .cause,
            "vault_identity_mismatch"
        );
        assert_eq!((fs::read(&path).unwrap(), fs::read(&wal).unwrap()), before);

        drop(open_writer(&path, expected, spec(&name)).unwrap());
        assert!(!wal.exists());
        assert_ne!(fs::read(&path).unwrap(), before.0);
    }

    #[test]
    fn replacement_between_opens_is_refused_without_changes() {
        for foreign in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("vault");
            let displaced = dir.path().join("displaced");
            let replacement = dir.path().join("replacement");
            let name = VaultName::new("work".into()).unwrap();
            create(&path, dir.path(), spec(&name)).unwrap();
            if foreign {
                Connection::open(&replacement)
                    .unwrap()
                    .execute_batch("CREATE TABLE sample (id INTEGER)")
                    .unwrap();
            } else {
                create(&replacement, dir.path(), spec(&name)).unwrap();
            }
            let original_bytes = fs::read(&path).unwrap();
            let replacement_bytes = fs::read(&replacement).unwrap();
            let expected = identity(&path).unwrap();
            let read = connect(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            verify(&read, spec(&name)).unwrap();
            fs::rename(&path, &displaced).unwrap();
            fs::rename(&replacement, &path).unwrap();
            let result = open_writer(&path, expected, spec(&name));
            assert_eq!(fs::read(displaced).unwrap(), original_bytes);
            assert_eq!(fs::read(path).unwrap(), replacement_bytes);
            assert_eq!(result.unwrap_err().cause, "vault_file_replaced");
        }
    }
}
