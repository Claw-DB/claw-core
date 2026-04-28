//! # claw-core
//!
//! `claw-core` is the embedded local database engine for ClawDB — an
//! agent-native cognitive database. It provides local-first, ultra-low-latency
//! storage for AI agents, wrapping SQLite with a clean async API that includes
//! WAL journaling, migrations, transactions, and snapshot support.
//!
//! ## Quick start
//!
//! ```rust,no_run
//! use claw_core::config::ClawConfig;
//! use claw_core::engine::ClawEngine;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), claw_core::error::ClawError> {
//!     let config = ClawConfig::builder()
//!         .db_path("/tmp/my_agent.db")
//!         .build()?;
//!
//!     let engine = ClawEngine::open(config).await?;
//!     // … use store modules …
//!     engine.close().await;
//!     Ok(())
//! }
//! ```

// ── module declarations ──────────────────────────────────────────────────────

pub mod cache;
pub mod config;
pub mod engine;
pub mod error;
pub mod index;
pub mod journal;
pub mod schema;
pub mod snapshot;
pub mod store;
pub mod transaction;

// ── public re-exports ────────────────────────────────────────────────────────

pub use config::{ClawConfig, ClawConfigBuilder, JournalMode};
pub use engine::ClawEngine;
pub use error::{ClawError, ClawResult};
pub use snapshot::Snapshotter;
pub use transaction::{CacheOp, ClawTransaction, MemoryRecord};
