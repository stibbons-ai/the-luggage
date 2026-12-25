use crate::{Fault, PIPELINE_VERSION, diagnostics, error};
use contract::*;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::{
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub const SAVE: &str = "INSERT INTO memories(id, revision, text) VALUES (?, ?, ?)";
pub const STAGE: &str = "UPDATE revisions SET stage = ? WHERE id = ?";

#[derive(Clone)]
pub struct SqliteVault {
    pub path: PathBuf,
    pub fault: Fault,
    pub pipeline: bool,
}

pub(crate) fn retryable_sqlite(code: i32) -> bool {
    use rusqlite::ffi::*;
    matches!(
        code & 0xff,
        SQLITE_BUSY
            | SQLITE_LOCKED
            | SQLITE_NOMEM
            | SQLITE_IOERR
            | SQLITE_FULL
            | SQLITE_CANTOPEN
            | SQLITE_PROTOCOL
    )
}

fn storage(e: rusqlite::Error) -> Error {
    diagnostics::stderr(format_args!("SQLite: {e}"));
    let retryable = e
        .sqlite_error()
        .is_some_and(|e| retryable_sqlite(e.extended_code));
    error(Cause::Storage, retryable, Effect::Unknown)
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

impl SqliteVault {
    pub fn init(&self) -> Result<()> {
        self.connect()?
            .execute_batch(
                "PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS revisions(id INTEGER NOT NULL UNIQUE, original TEXT NOT NULL,
                stage INTEGER NOT NULL DEFAULT 0, version INTEGER NOT NULL,
                due INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS due_revisions ON revisions(due) WHERE stage IN (0,1,2,4);
            CREATE TABLE IF NOT EXISTS job_revisions(job INTEGER REFERENCES jobs(id),
                revision INTEGER REFERENCES revisions(id), PRIMARY KEY(job, revision));
            CREATE TABLE IF NOT EXISTS memories(id INTEGER PRIMARY KEY,
                revision INTEGER NOT NULL REFERENCES revisions(id), text TEXT NOT NULL);",
            )
            .map_err(storage)
    }

    fn connect(&self) -> Result<Connection> {
        Self::connect_at(&self.path)
    }

    fn connect_at(path: &Path) -> Result<Connection> {
        let conn = Connection::open(path).map_err(storage)?;
        conn.busy_timeout(Duration::from_millis(250))
            .map_err(storage)?;
        conn.pragma_update(None, "foreign_keys", true)
            .map_err(storage)?;
        conn.pragma_update(None, "synchronous", "FULL")
            .map_err(storage)?;
        Ok(conn)
    }

    fn write(
        &self,
        before: &str,
        after: &str,
        f: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<()> {
        let mut conn = self.connect()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage)?;
        f(&tx)?;
        self.fault.sync(before);
        tx.commit().map_err(storage)?;
        self.fault.sync(after);
        Ok(())
    }

    pub fn due(&self, limit: usize) -> Result<Vec<(RevisionId, i64, i64, u32)>> {
        let conn = self.connect()?;
        let mut stmt = conn
            .prepare(
                "SELECT id, stage, version, attempts FROM revisions
            WHERE stage IN (0,1,2,4) AND due <= ? ORDER BY due, rowid LIMIT ?",
            )
            .map_err(storage)?;
        stmt.query_map(params![now_ms(), limit], |r| {
            Ok((RevisionId(r.get(0)?), r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .map_err(storage)?
        .collect::<rusqlite::Result<_>>()
        .map_err(storage)
    }

    pub fn retry(&self, id: RevisionId, delay: Duration) -> Result<()> {
        self.write("retry.before", "retry.after", |tx| {
            tx.execute(
                "UPDATE revisions SET due=?, attempts=attempts+1 WHERE id=?",
                params![now_ms() + delay.as_millis() as i64, id.0],
            )
            .map_err(storage)?;
            Ok(())
        })
    }

    pub fn publication_source(&self, id: RevisionId) -> Result<Revision> {
        if let Some(path) = self
            .fault
            .inaccessible_database(&self.path, "publish.cantopen")
        {
            let conn = Self::connect_at(&path)
                .inspect_err(|_| diagnostics::stdout(format_args!("at publish.cantopen")))?;
            return Self::read_original(&conn, id);
        }
        self.read(id)
    }

    fn read_original(conn: &Connection, id: RevisionId) -> Result<Revision> {
        conn.query_row("SELECT original FROM revisions WHERE id=?", [id.0], |r| {
            Ok(Revision {
                id,
                original: r.get(0)?,
            })
        })
        .optional()
        .map_err(storage)?
        .ok_or(error(Cause::Missing, false, Effect::NotApplied))
    }

    pub fn check_source(&self, id: RevisionId) -> Result<()> {
        self.read(id)?;
        self.stage(id, 4, "changed.before", "changed.after")
    }

    pub fn fail(&self, id: RevisionId) -> Result<()> {
        self.stage(id, -1, "fail.before", "fail.after")
    }

    fn stage(&self, id: RevisionId, stage: i64, before: &str, after: &str) -> Result<()> {
        self.write(before, after, |tx| {
            tx.execute(STAGE, params![stage, id.0]).map_err(storage)?;
            Ok(())
        })
    }
}

pub fn canonical(mut submission: Submission) -> Result<Submission> {
    let revisions = &mut submission.revisions;
    revisions.sort_unstable_by_key(|r| r.id);
    if revisions.is_empty()
        || revisions
            .iter()
            .any(|r| r.original.lines().count() != 3 || r.original.lines().any(str::is_empty))
        || revisions.windows(2).any(|pair| pair[0].id == pair[1].id)
    {
        return Err(error(Cause::Invalid, false, Effect::NotApplied));
    }
    Ok(submission)
}

#[cfg(test)]
#[test]
fn sqlite_environmental_errors_preserve_unknown_effect() {
    for (code, retryable) in [
        (5, true),
        (6, true),
        (7, true),
        (10, true),
        (13, true),
        (14, true),
        (15, true),
        (522, true),   // SQLITE_IOERR_SHORT_READ
        (2067, false), // SQLITE_CONSTRAINT_UNIQUE
        (17, false),
        (11, false),
        (26, false),
        (8, false),
    ] {
        let error = storage(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(code),
            None,
        ));
        assert_eq!(error.cause, Cause::Storage);
        assert_eq!(error.retryable, retryable, "SQLite code {code}");
        assert!(matches!(error.effect, Effect::Unknown));
    }
}

#[cfg(test)]
#[test]
fn pipeline_acceptance_connection_uses_full_synchronous() {
    let dir = tempfile::tempdir().unwrap();
    let vault = SqliteVault {
        path: dir.path().join("vault.db"),
        fault: Fault("".into()),
        pipeline: true,
    };
    vault.init().unwrap();
    let conn = vault.connect().unwrap();
    let value: i64 = conn
        .pragma_query_value(None, "synchronous", |row| row.get(0))
        .unwrap();
    assert_eq!(value, 2);
}

impl Submit for SqliteVault {
    fn accept(&self, submission: Submission) -> Result<JobId> {
        let submission = canonical(submission)?;
        let job = submission.request;
        let revisions = &submission.revisions;
        let conflict = || error(Cause::Conflict, false, Effect::NotApplied);
        self.write("accept.before", "accept.after", |tx| {
            if tx.execute("INSERT OR IGNORE INTO jobs VALUES (?)", [job.0]).map_err(storage)? == 0 {
                let mut stmt = tx.prepare("SELECT r.id,r.original FROM job_revisions j JOIN revisions r ON r.id=j.revision WHERE j.job=? ORDER BY r.id").map_err(storage)?;
                let previous = stmt.query_map([job.0], |r| Ok(Revision { id: RevisionId(r.get(0)?), original: r.get(1)? }))
                    .map_err(storage)?.collect::<rusqlite::Result<Vec<_>>>().map_err(storage)?;
                return if previous == *revisions { Ok(()) } else { Err(conflict()) };
            }
            let due = now_ms();
            for revision in revisions {
                let n = tx.execute("INSERT OR IGNORE INTO revisions(id,original,version,due) VALUES (?,?,?,?)",
                    params![revision.id.0, revision.original, PIPELINE_VERSION, due]).map_err(storage)?;
                if n == 0 && tx.query_row("SELECT original FROM revisions WHERE id=?", [revision.id.0], |r| r.get::<_, String>(0)).map_err(storage)? != revision.original {
                    return Err(conflict());
                }
                tx.execute("INSERT INTO job_revisions VALUES (?,?)", params![job.0, revision.id.0]).map_err(storage)?;
            }
            Ok(())
        })?;
        if revisions.len() > 1 {
            self.fault.sync("accept.batch.after");
        }
        Ok(job)
    }
}

impl Vault for SqliteVault {
    fn read(&self, id: RevisionId) -> Result<Revision> {
        Self::read_original(&self.connect()?, id)
    }

    fn status(&self, job: JobId) -> Result<Status> {
        let conn = self.connect()?;
        let sql = if self.pipeline {
            "SELECT r.id, r.stage = 3, r.stage = -1, EXISTS(SELECT 1 FROM memories m WHERE m.revision=r.id)
             FROM job_revisions j JOIN revisions r ON r.id=j.revision WHERE j.job=? ORDER BY r.id"
        } else {
            "SELECT r.id, coalesce(r.stage = 3 AND x.status = 'SUCCESS' AND p.status = 'SUCCESS',0),
             r.stage = -1
                OR coalesce(x.status IN ('ERROR','CANCELLED','MAX_RECOVERY_ATTEMPTS_EXCEEDED'),0)
                OR coalesce(p.status IN ('ERROR','CANCELLED','MAX_RECOVERY_ATTEMPTS_EXCEEDED'),0)
                OR (x.workflow_uuid IS NULL
                    AND coalesce(parent.status IN ('ERROR','CANCELLED','MAX_RECOVERY_ATTEMPTS_EXCEEDED'),0)),
             EXISTS(SELECT 1 FROM memories m WHERE m.revision=r.id)
             FROM job_revisions j JOIN revisions r ON r.id=j.revision
             LEFT JOIN workflow_status parent ON parent.workflow_uuid = 'job-' || j.job
             LEFT JOIN workflow_status x ON x.workflow_uuid = 'revision-' || r.id
             LEFT JOIN workflow_status p ON p.workflow_uuid = (
               SELECT workflow_uuid FROM workflow_status
               WHERE workflow_uuid >= 'publish-' || r.id || '-'
                 AND workflow_uuid <  'publish-' || r.id || '.'
               ORDER BY workflow_uuid DESC LIMIT 1
             )
             WHERE j.job=? ORDER BY r.id"
        };
        let mut stmt = conn.prepare(sql).map_err(storage)?;
        let rows = stmt
            .query_map([job.0], |r| {
                Ok((
                    RevisionId(r.get(0)?),
                    r.get::<_, bool>(1)?,
                    r.get::<_, bool>(2)?,
                    r.get::<_, bool>(3)?,
                ))
            })
            .map_err(storage)?;
        let mut status = Status {
            expected: vec![],
            lexical: vec![],
            indexed: vec![],
            failed: vec![],
        };
        for row in rows {
            let (id, indexed, failed, lexical) = row.map_err(storage)?;
            status.expected.push(id);
            if lexical {
                status.lexical.push(id);
            }
            if failed {
                status.failed.push(id);
            } else if indexed {
                status.indexed.push(id);
            }
        }
        if status.expected.is_empty() {
            return Err(error(Cause::Missing, false, Effect::NotApplied));
        }
        Ok(status)
    }

    fn search(&self, query: &str) -> Result<Vec<Memory>> {
        let conn = self.connect()?;
        let mut stmt = conn
            .prepare("SELECT id,text FROM memories WHERE instr(text,?) > 0 ORDER BY id LIMIT 100")
            .map_err(storage)?;
        stmt.query_map([query], |r| {
            Ok(Memory {
                id: r.get(0)?,
                text: r.get(1)?,
            })
        })
        .map_err(storage)?
        .collect::<rusqlite::Result<_>>()
        .map_err(storage)
    }

    fn save_memories(&self, id: RevisionId, memories: &[Memory]) -> Result<()> {
        self.write("extract.before", "extract.after", |tx| {
            for m in memories {
                tx.execute(SAVE, params![m.id, id.0, m.text])
                    .map_err(storage)?;
            }
            tx.execute(STAGE, params![1, id.0]).map_err(storage)?;
            Ok(())
        })
    }

    fn record_publication(&self, id: RevisionId) -> Result<()> {
        self.stage(id, 2, "publish.before", "publish.after")
    }

    fn mark_indexed(&self, id: RevisionId) -> Result<()> {
        self.stage(id, 3, "indexed.before", "indexed.after")
    }
}
