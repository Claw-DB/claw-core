//! Store modules for claw-core.
//!
//! The `store` module contains one sub-module per logical table in the
//! claw-core schema. Each sub-module exposes typed CRUD helpers that operate
//! through a shared [`sqlx::SqlitePool`].

pub mod active;
pub mod context;
pub mod memory;
pub mod session;
pub mod session_lifecycle;
pub mod tool_output;
