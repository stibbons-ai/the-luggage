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
    original BLOB NOT NULL,
    hash BLOB NOT NULL CHECK (length(hash) = 32),
    size INTEGER NOT NULL CHECK (size = length(original)),
    UNIQUE (source_id, hash)
) STRICT;
CREATE TABLE jobs (
    id TEXT NOT NULL PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    accepted_at_unix_ms INTEGER NOT NULL
) STRICT;
CREATE TABLE job_revisions (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    revision_id INTEGER NOT NULL REFERENCES revisions(id),
    PRIMARY KEY (job_id, revision_id)
) STRICT, WITHOUT ROWID;
