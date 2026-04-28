//! Schema modules for claw-core.
//!
//! The `schema` module is responsible for embedded SQL migrations and schema
//! validation helpers that guard the integrity of claw-core's internal tables.

pub mod migrations;
pub mod validators;
