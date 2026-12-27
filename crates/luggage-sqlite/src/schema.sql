CREATE TABLE vault (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    name TEXT NOT NULL,
    backend TEXT NOT NULL
) STRICT;
CREATE TABLE sources (
    id INTEGER PRIMARY KEY,
    key TEXT NOT NULL UNIQUE
) STRICT;
CREATE TABLE revisions (
    id INTEGER PRIMARY KEY,
    source_id INTEGER NOT NULL REFERENCES sources(id),
    hash BLOB NOT NULL CHECK (length(hash) = 32),
    original BLOB NOT NULL,
    UNIQUE (source_id, hash),
    UNIQUE (source_id, id)
) STRICT;
CREATE TABLE jobs (
    -- Sequence defines job order; acceptance time is informational only.
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    request_id TEXT NOT NULL UNIQUE,
    accepted_at_unix_ms INTEGER NOT NULL
) STRICT;
CREATE TABLE job_revisions (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    source_id INTEGER NOT NULL,
    revision_id INTEGER NOT NULL,
    PRIMARY KEY (job_id, source_id),
    FOREIGN KEY (source_id, revision_id) REFERENCES revisions(source_id, id)
) STRICT, WITHOUT ROWID;
