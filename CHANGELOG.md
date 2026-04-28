# Changelog

All notable changes to `claw-core` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] — Unreleased

### Added

- `ClawEngine` with `open`, `open_default`, `close`, `migrate`, `pool`, `config` methods
- Memory API: `insert_memory`, `get_memory`, `update_memory`, `delete_memory`, `list_memories`, `search_by_tag`, `fts_search`, `expire_ttl_memories`
- Session lifecycle API: `start_session`, `end_session`, `get_session`, `list_sessions`
- Tool output API: `record_tool_output`, `list_tool_outputs`
- Transaction API: `transaction` / `begin_transaction`, `ClawTransaction::insert_memory`, `commit`, `rollback`
- Snapshot API: `snapshot_create`, `Snapshotter::new`, `take`, `restore`, `list`
- Cache and stats API: `cache_stats`, `db_stats`
- `MemoryRecord` and `MemoryType` (Semantic, Episodic, Working, Procedural)
- `Session` for session lifecycle records
- `CacheStats` with `hit_ratio()` helper
- `SnapshotMeta` returned from `snapshot_create` and `Snapshotter::take`
- `CheckpointMode` and `CheckpointResult` in `journal` module
- `DbStats` with per-table record counts
- `ToolOutput` type alias for `ToolOutputRecord`
- `CacheRecord` replacing old `MemoryRecord` in the transaction cache-op layer
- `pub mod prelude` with `ClawEngine`, `ClawConfig`, `ClawError`, `ClawResult`, `MemoryRecord`, `MemoryType`
- `#![deny(missing_docs)]` and `#![deny(clippy::unwrap_used)]` lint gates
- SQLite schema migrations: `memories`, `memories_fts` (FTS5), `sessions` tables
- 14 integration tests covering all public API paths
- Criterion benchmarks for insert, read (cached/cold), tag search, FTS5, transaction commit, list, and TTL expiry
- GitHub Actions CI: test, clippy, fmt, bench on ubuntu-latest and macos-latest
- Full `README.md` with feature list, quick start, config example, architecture diagram, performance targets

### Changed

- `Snapshotter::take` now returns `SnapshotMeta` instead of `PathBuf`
- `transaction::MemoryRecord` renamed to `CacheRecord` to avoid collision with the new top-level `MemoryRecord`

### Fixed

- WAL checkpoint (`PRAGMA wal_checkpoint(FULL)`) performed before file-copy snapshots
- WAL/SHM sidecar files removed after `Snapshotter::restore` to prevent replay of pre-restore mutations

### Security

- `#![deny(clippy::unwrap_used)]` prevents silent panics in production code paths
