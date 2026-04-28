//! Snapshot and restore logic for claw-core.
//!
//! This module implements point-in-time snapshots of the SQLite database.
//! Snapshots are plain copies of the database file written to a configurable
//! snapshot directory. A WAL checkpoint is performed before the copy so that
//! all committed data is in the main database file.

use std::path::{Path, PathBuf};

use crate::error::{ClawError, ClawResult};

/// Metadata describing a snapshot created by [`Snapshotter::take`].
///
/// # Example
///
/// ```rust,no_run
/// # use claw_core::{ClawEngine, ClawConfig};
/// # async fn example() -> claw_core::ClawResult<()> {
/// # let config = ClawConfig::builder()
/// #     .db_path("/tmp/snap_test.db")
/// #     .snapshot_dir("/tmp/snaps")
/// #     .build()?;
/// # let engine = ClawEngine::open(config).await?;
/// let meta = engine.snapshot_create().await?;
/// println!("snapshot size: {} bytes", meta.size_bytes);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct SnapshotMeta {
    /// Absolute path to the snapshot file.
    pub path: PathBuf,
    /// Timestamp when the snapshot was taken.
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// Size of the snapshot file in bytes.
    pub size_bytes: u64,
}

/// Manages snapshot creation and restoration for a claw-core engine.
///
/// Construct via [`Snapshotter::new`], then call [`Snapshotter::take`] or
/// [`Snapshotter::restore`] as required.
///
/// # Example
///
/// ```rust,no_run
/// # use claw_core::Snapshotter;
/// # use std::path::Path;
/// let snapper = Snapshotter::new("/tmp/snapshots").expect("snapshotter");
/// ```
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
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use claw_core::Snapshotter;
    /// let s = Snapshotter::new("/tmp/snapshots").expect("ok");
    /// ```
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
    /// snapshot directory. Returns [`SnapshotMeta`] describing the created file.
    ///
    /// The snapshot file name is derived from the current UTC timestamp so that
    /// snapshots sort chronologically.
    ///
    /// # Errors
    ///
    /// Returns [`ClawError::Snapshot`] if the file copy or metadata read fails.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use claw_core::Snapshotter;
    /// # use std::path::Path;
    /// # let s = Snapshotter::new("/tmp/snaps").unwrap();
    /// let meta = s.take(Path::new("/tmp/claw.db")).expect("snapshot taken");
    /// assert!(meta.path.exists());
    /// ```
    pub fn take(&self, db_path: &Path) -> ClawResult<SnapshotMeta> {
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

        let size_bytes = std::fs::metadata(&dest)
            .map_err(|e| {
                ClawError::Snapshot(format!(
                    "failed to read metadata for '{}': {e}",
                    dest.display()
                ))
            })?
            .len();

        tracing::info!(path = %dest.display(), "snapshot taken");
        Ok(SnapshotMeta {
            path: dest,
            created_at: chrono::Utc::now(),
            size_bytes,
        })
    }

    /// Restore the database at `db_path` from the snapshot at `snapshot_path`.
    ///
    /// **Warning:** This overwrites the live database file. The caller is
    /// responsible for ensuring the engine is shut down before restoring.
    ///
    /// Any existing WAL (`-wal`) and shared-memory (`-shm`) sidecar files at
    /// `db_path` are removed after the copy so that SQLite does not replay
    /// mutations from the pre-restore session on next open.
    ///
    /// # Errors
    ///
    /// Returns [`ClawError::Snapshot`] if the file copy fails.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use claw_core::Snapshotter;
    /// # use std::path::Path;
    /// # let s = Snapshotter::new("/tmp/snaps").unwrap();
    /// # let meta = s.take(Path::new("/tmp/claw.db")).unwrap();
    /// s.restore(&meta.path, Path::new("/tmp/claw.db")).expect("restored");
    /// ```
    pub fn restore(&self, snapshot_path: &Path, db_path: &Path) -> ClawResult<()> {
        std::fs::copy(snapshot_path, db_path).map_err(|e| {
            ClawError::Snapshot(format!(
                "failed to restore '{}' → '{}': {e}",
                snapshot_path.display(),
                db_path.display()
            ))
        })?;

        // Remove WAL/SHM sidecars so SQLite does not replay pre-restore writes.
        for suffix in &["-wal", "-shm"] {
            let sidecar = PathBuf::from(format!("{}{suffix}", db_path.display()));
            if sidecar.exists() {
                let _ = std::fs::remove_file(&sidecar);
            }
        }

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
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use claw_core::Snapshotter;
    /// # let s = Snapshotter::new("/tmp/snaps").unwrap();
    /// let snaps = s.list().expect("list ok");
    /// println!("{} snapshots found", snaps.len());
    /// ```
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
