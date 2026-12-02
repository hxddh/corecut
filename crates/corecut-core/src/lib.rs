//! Corecut core: read-only probing of Parquet, Iceberg and Lance datasets and
//! their normalisation into one physical model.
//!
//! This crate has no UI dependencies and never writes to remote storage.

pub mod error;
pub mod formats;
pub mod keycodec;
pub mod location;
pub mod model;
pub mod probe;
pub mod redact;
pub mod scan;
pub mod thrift_lite;

pub use error::{CoreError, ErrorInfo, Result, Warning};
pub use location::Location;
