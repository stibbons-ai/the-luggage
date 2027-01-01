CREATE TABLE vault (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    name TEXT NOT NULL,
    backend TEXT NOT NULL,
    uuid TEXT NOT NULL,
    model_name TEXT NOT NULL,
    model_digest TEXT NOT NULL,
    model_dimensions INTEGER NOT NULL CHECK (model_dimensions > 0),
    document_prefix TEXT NOT NULL,
    query_prefix TEXT NOT NULL
) STRICT;
CREATE TABLE sources (
    id INTEGER PRIMARY KEY,
    key TEXT NOT NULL UNIQUE,
    type TEXT NOT NULL CHECK (type IN ('markdown', 'session')),
    active_revision_id INTEGER,
    FOREIGN KEY (id, active_revision_id) REFERENCES revisions(source_id, id)
) STRICT;
CREATE TABLE revisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id INTEGER NOT NULL REFERENCES sources(id),
    hash BLOB NOT NULL CHECK (length(hash) = 32),
    recorded_at_unix_ms INTEGER NOT NULL CHECK (recorded_at_unix_ms >= 0),
    lexical TEXT NOT NULL DEFAULT 'pending' CHECK (lexical IN ('pending', 'ready', 'failed')),
    semantic TEXT NOT NULL DEFAULT 'pending' CHECK (semantic IN ('pending', 'ready', 'failed')),
    retries INTEGER NOT NULL DEFAULT 0 CHECK (retries >= 0),
    CHECK (lexical = 'ready' OR semantic = lexical),
    UNIQUE (source_id, hash),
    UNIQUE (source_id, id)
) STRICT;
CREATE INDEX pending_revisions ON revisions(source_id, id)
    WHERE lexical='pending' OR (lexical='ready' AND semantic='pending');
CREATE INDEX unready_lexical_revisions ON revisions(source_id, id) WHERE lexical<>'ready';
CREATE VIEW revision_parts AS
    SELECT r.id AS revision_id, p.id, p.source_id, p.hash, p.recorded_at_unix_ms, p.lexical, p.semantic
    FROM revisions r JOIN sources s ON s.id=r.source_id
    JOIN revisions p ON p.source_id=r.source_id
        AND p.id BETWEEN CASE s.type WHEN 'session' THEN 1 ELSE r.id END AND r.id;
-- For sessions, original holds only the body bytes this revision added.
CREATE TABLE originals (
    revision_id INTEGER PRIMARY KEY REFERENCES revisions(id),
    head BLOB NOT NULL,
    start INTEGER NOT NULL CHECK (start >= 0),
    original BLOB NOT NULL
) STRICT;
CREATE TABLE jobs (
    -- Sequence alone defines job order. A revision's recording time is copied from its first job's acceptance time.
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
CREATE INDEX job_revisions_source_revision ON job_revisions(source_id, revision_id);
CREATE TABLE memories (
    id INTEGER PRIMARY KEY,
    revision_id INTEGER NOT NULL REFERENCES revisions(id),
    position INTEGER NOT NULL CHECK (position >= 0),
    heading TEXT,
    body TEXT NOT NULL,
    UNIQUE (revision_id, position)
) STRICT;
CREATE VIRTUAL TABLE memory_fts USING fts5(
    body, content='memories', content_rowid='id', tokenize='unicode61 remove_diacritics 2'
);
CREATE TRIGGER memory_insert AFTER INSERT ON memories BEGIN
    INSERT INTO memory_fts(rowid, body) VALUES (new.id, new.body);
END;
