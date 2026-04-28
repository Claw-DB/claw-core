//! Transaction wrapper for claw-core.
//!
//! [`ClawTransaction`] provides a thin ergonomic wrapper around a SQLx
//! [`sqlx::Transaction`], ensuring that claw-core operations participate
//! in ACID transactions with explicit commit/rollback semantics.

use sqlx::{Sqlite, Transaction};

use crate::error::{ClawError, ClawResult};

/// A wrapper around a SQLite transaction.
///
/// Obtain a [`ClawTransaction`] from [`crate::engine::ClawEngine`] (not yet
/// wired up in this stub). Call [`ClawTransaction::commit`] to persist changes
/// or allow the value to be dropped to trigger an implicit rollback.
pub struct ClawTransaction<'c> {
    inner: Transaction<'c, Sqlite>,
}

impl<'c> ClawTransaction<'c> {
    /// Wrap a raw SQLx transaction.
    #[allow(dead_code)]
    pub(crate) fn new(inner: Transaction<'c, Sqlite>) -> Self {
        ClawTransaction { inner }
    }

    /// Commit the transaction, making all changes permanent.
    ///
    /// # Errors
    ///
    /// Returns [`ClawError::Transaction`] if the commit fails.
    pub async fn commit(self) -> ClawResult<()> {
        self.inner
            .commit()
            .await
            .map_err(|e| ClawError::Transaction(e.to_string()))
    }

    /// Explicitly roll back the transaction, discarding all changes.
    ///
    /// # Errors
    ///
    /// Returns [`ClawError::Transaction`] if the rollback fails.
    pub async fn rollback(self) -> ClawResult<()> {
        self.inner
            .rollback()
            .await
            .map_err(|e| ClawError::Transaction(e.to_string()))
    }

    /// Return a mutable reference to the inner SQLx transaction for use with
    /// raw SQLx queries.
    pub fn inner_mut(&mut self) -> &mut Transaction<'c, Sqlite> {
        &mut self.inner
    }
}

impl<'c> std::fmt::Debug for ClawTransaction<'c> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClawTransaction").finish_non_exhaustive()
    }
}
