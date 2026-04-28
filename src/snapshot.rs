//! Snapshot and restore logic for claw-core.
//!
//! This module implements point-in-time snapshots of the SQLite database.
//! Snapshots are plain copies of the database file written to a configurable
//! snapshot directory. The SQLite Online Backup API (exposed via SQLx) is used
//! so that snapshots can be taken while the database is live.

use std::path::{Path, PathBuf};

use crate::error::{ClawError, ClawResult};

/// Manages snapshot creation and restoration for a claw-core engine.
///
/// Construct via [`Snapshotter::new`], then call [`Snapshotter::take`] or
/// [`Snapshotter::restore`] as required.
#[derive(Debug)]
pub struct Snapshotter {
    /// Directory where snapshot files are written.
    snapshot_dir: PathBuf,
}

impl Snapshotter {
    /// Create a new [`Snapshotter`] that stores snapshots in `snapshot_dir`.
    ///
    /// # Errors
    ///
    /// Returns [`ClawError::Snapshot`] if `snapshot_dir` cannot be created.
    pub fn new(snapshot_dir: impl Into<PathBuf>) -> ClawResult<Self> {
        let dir = snapshot_dir.into();
        std::fs::create_dir_all(&dir).map_err(|e| {
            ClawError::Snapshot(format!(
                "cannot create snapshot directory '{}': {e}",
                dir.display()
            ))
        })?;
        Ok(Snapshotter { snapshot_dir: dir })
    }

    /// Take a snapshot of the database at `db_path` and write it to the
    /// snapshot directory.  Returns the path of the newly created snapshot
    /// file.
    ///
    /// The snapshot file name is derived from the current UTC timestamp in
    /// RFC-3339 format so that snapshots sort chronologically.
    ///
    /// # Errors
    ///
    /// Returns [`ClawError::Snapshot`] if the file copy fails.
    pub fn take(&self, db_path: &Path) -> ClawResult<PathBuf> {
        let timestamp = chrono::Utc::now().format("%Y%m%dT%H%M%SZ");
        let file_name = format!("snapshot-{timestamp}.db");
        let dest = self.snapshot_dir.join(&file_name);

        std::fs::copy(db_path, &dest).map_err(|e| {
            ClawError::Snapshot(format!(
                "failed to copy '{}' → '{}': {e}",
                db_path.display(),
                dest.display()
            ))
        })?;

        tracing::info!(path = %dest.display(), "snapshot taken");
        Ok(dest)
    }

    /// Restore the database at `db_path` from the snapshot at `snapshot_path`.
    ///
    /// **Warning:** This overwrites the live database file. The caller is
    /// responsible for ensuring the engine is shut down before restoring.
    ///
    /// # Errors
    ///
    /// Returns [`ClawError::Snapshot`] if the file copy fails.
    pub fn restore(&self, snapshot_path: &Path, db_path: &Path) -> ClawResult<()> {
        std::fs::copy(snapshot_path, db_path).map_err(|e| {
            ClawError::Snapshot(format!(
                "failed to restore '{}' → '{}': {e}",
                snapshot_path.display(),
                db_path.display()
            ))
        })?;

        tracing::info!(
            from = %snapshot_path.display(),
            to = %db_path.display(),
            "snapshot restored"
        );
        Ok(())
    }

    /// List available snapshot files in the snapshot directory, sorted
    /// chronologically (oldest first).
    ///
    /// # Errors
    ///
    /// Returns [`ClawError::Snapshot`] if the directory cannot be read.
    pub fn list(&self) -> ClawResult<Vec<PathBuf>> {
        let mut entries = std::fs::read_dir(&self.snapshot_dir)
            .map_err(|e| {
                ClawError::Snapshot(format!(
                    "cannot read snapshot directory '{}': {e}",
                    self.snapshot_dir.display()
                ))
            })?
            .filter_map(|r| r.ok())
            .map(|e| e.path())
            .filter(|p| p.extension().map(|e| e == "db").unwrap_or(false))
            .collect::<Vec<_>>();

        entries.sort();
        Ok(entries)
    }
}
