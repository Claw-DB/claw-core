-- claw-core 0003: normalised tag index for O(log n) tag search
--
-- Replaces the previous LIKE '%"tag"%' scan on the memories.tags JSON column
-- with a proper relational table and a covering index.  All existing tags are
-- left in memories.tags (backwards-compatible); the new table is the
-- authoritative source for tag queries after this migration.

CREATE TABLE IF NOT EXISTS memory_tags (
    memory_id TEXT NOT NULL,
    tag       TEXT NOT NULL,
    PRIMARY KEY (memory_id, tag),
    FOREIGN KEY (memory_id) REFERENCES memories(id)
);

CREATE INDEX IF NOT EXISTS idx_memory_tags_tag ON memory_tags(tag);
