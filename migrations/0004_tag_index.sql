-- claw-core 0004: enforce ON DELETE CASCADE for memory_tags and add indexes.
--
-- `0003_tag_index.sql` created `memory_tags` without ON DELETE CASCADE in
-- earlier versions. This migration rebuilds the table to guarantee the FK
-- behavior while preserving existing rows.

PRAGMA foreign_keys = OFF;

CREATE TABLE IF NOT EXISTS memory_tags (
    memory_id TEXT NOT NULL,
    tag TEXT NOT NULL,
    PRIMARY KEY (memory_id, tag)
);

CREATE TABLE IF NOT EXISTS memory_tags_v2 (
    memory_id TEXT NOT NULL REFERENCES memories(id) ON DELETE CASCADE,
    tag TEXT NOT NULL,
    PRIMARY KEY (memory_id, tag)
);

INSERT OR IGNORE INTO memory_tags_v2 (memory_id, tag)
SELECT memory_id, tag FROM memory_tags;

DROP TABLE IF EXISTS memory_tags;
ALTER TABLE memory_tags_v2 RENAME TO memory_tags;

CREATE INDEX IF NOT EXISTS idx_memory_tags_tag ON memory_tags(tag);
CREATE INDEX IF NOT EXISTS idx_memory_tags_memory_id ON memory_tags(memory_id);

PRAGMA foreign_keys = ON;
