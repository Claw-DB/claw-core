-- claw-core v0.1.0 additions: memories, sessions, and FTS5 index

CREATE TABLE IF NOT EXISTS memories (
    id          TEXT    NOT NULL PRIMARY KEY,
    content     TEXT    NOT NULL,
    memory_type TEXT    NOT NULL,
    tags        TEXT    NOT NULL DEFAULT '[]',
    ttl_seconds INTEGER,
    created_at  TEXT    NOT NULL,
    updated_at  TEXT    NOT NULL
);

CREATE VIRTUAL TABLE IF NOT EXISTS memories_fts
    USING fts5(id UNINDEXED, content);

CREATE TABLE IF NOT EXISTS sessions (
    id         TEXT NOT NULL PRIMARY KEY,
    started_at TEXT NOT NULL,
    ended_at   TEXT
);
