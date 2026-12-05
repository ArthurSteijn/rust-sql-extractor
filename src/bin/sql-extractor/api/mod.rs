//! REST API module for the web-based catalog editor.
//!
//! This module provides HTTP endpoints for managing the extraction catalog,
//! querying database metadata, and monitoring extraction status.

#[cfg(feature = "ui")]
pub mod catalog;
#[cfg(feature = "ui")]
pub mod connection;
#[cfg(feature = "ui")]
pub mod health;
#[cfg(feature = "ui")]
pub mod logs;
#[cfg(feature = "ui")]
pub mod metadata;
#[cfg(feature = "ui")]
pub mod router;
#[cfg(feature = "ui")]
pub mod runs;
#[cfg(feature = "ui")]
pub mod schedules;
#[cfg(feature = "ui")]
pub mod settings;
