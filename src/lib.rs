//! RollupZip is a small database-oriented statistics component.
//!
//! The crate intentionally has no third-party dependencies.  Its persisted
//! bytes, compaction behavior, selectors, and exact comparison rules are all
//! implemented here so a frozen source tree remains reproducible offline.

pub mod catalog;
pub mod codec;
pub mod correction;
pub mod error;
pub mod merge;
pub mod query;
pub mod reference;
pub mod service;
pub mod sketch;

pub use error::{Error, Result};
