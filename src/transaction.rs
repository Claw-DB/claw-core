//! Transaction wrapper for claw-core.
//!
//! [`ClawTransaction`] provides a thin ergonomic wrapper around a SQLx
//! [`sqlx::Transaction`], ensuring that claw-core operations participate
//! in ACID transactions with explicit commit/rollback semantics.
//!
//! Cache operations staged during a transaction are accessible via
//! [`ClawTransaction::pending_cache_ops`] so callers can apply them to an
//! in-memory cache after a successful [`ClawTransaction::commit`].

use serde::{Deserialize, Serialize};
use sqlx::{Sqlite, Transaction};
use uuid::Uuid;

use crate::engine::ClawEngine;
use crate::error::{ClawError, ClawResult};

// ── MemoryRecord ─────────────────────────────────────────────────────────────

/// A key-value memory record that can be staged for cache operations.
///
/// `MemoryRecord` mirrors the fields that are relevant to the in-memory cache
/// layer: a string `key`, an arbitrary JSON `value`, and the `agent_id` that
/// owns the record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryRecord {
    /// The agent that owns this record.
    pub agent_id: String,
    /// Logical key within the agent's scratchpad.
    pub key: String,
    /// Serialized JSON value.
    pub value: serde_json::Value,
}

// ── CacheOp ──────────────────────────────────────────────────────────────────

/// A deferred cache mutation that should be applied after a successful commit.
///
/// Variants are staged via [`ClawTransaction::stage`] and retrieved with
/// [`ClawTransaction::pending_cache_ops`].
#[derive(Debug, Clone)]
pub enum CacheOp {
    /// Insert or update the record identified by the given [`Uuid`].
    Insert(Uuid, MemoryRecord),
    /// Remove the record identified by the given [`Uuid`] from the cache.
    Delete(Uuid),
    /// Invalidate the entire cache.
    Clear,
}

// ── ClawTransaction ───────────────────────────────────────────────────────────

/// A wrapper around a SQLite transaction with deferred cache operations.
///
/// Obtain a [`ClawTransaction`] via [`ClawTransaction::begin`] or
/// [`ClawEngine::begin_transaction`]. Call [`ClawTransaction::commit`] to
/// persist changes or allow the value to be dropped to trigger an implicit
/// rollback.
///
/// Cache mutations that should be applied after a successful commit can be
/// registered with [`ClawTransaction::stage`] and retrieved afterwards with
/// [`ClawTransaction::pending_cache_ops`].
pub struct ClawTransaction<'c> {
    inner: Transaction<'c, Sqlite>,
    cache_ops: Vec<CacheOp>,
}

impl<'c> ClawTransaction<'c> {
    /// Wrap a raw SQLx transaction.
    pub(crate) fn new(inner: Transaction<'c, Sqlite>) -> Self {
        ClawTransaction {
            inner,
            cache_ops: Vec::new(),
        }
    }

    /// Begin a new transaction against the engine's connection pool.
    ///
    /// # Errors
    ///
    /// Returns [`ClawError::Transaction`] if the underlying pool cannot start
    /// a new transaction.
    pub async fn begin(engine: &'c ClawEngine) -> ClawResult<ClawTransaction<'c>> {
        let tx = engine
            .pool
            .begin()
            .await
            .map_err(|e| ClawError::Transaction(e.to_string()))?;
        Ok(ClawTransaction::new(tx))
    }

    /// Stage a [`CacheOp`] to be applied to an in-memory cache after a
    /// successful commit.
    ///
    /// Staged operations are available via [`ClawTransaction::pending_cache_ops`].
    pub fn stage(&mut self, op: CacheOp) {
        self.cache_ops.push(op);
    }

    /// Return a slice of the cache operations staged so far.
    pub fn pending_cache_ops(&self) -> &[CacheOp] {
        &self.cache_ops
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
