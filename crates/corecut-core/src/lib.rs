//! Corecut core: read-only probing of Parquet, Iceberg and Lance datasets and
//! their normalisation into one physical model.
//!
//! This crate has no UI dependencies and never writes to remote storage.

pub mod archive;
pub mod attribution;
pub mod catalog;
pub mod compact;
pub mod document;
pub mod error;
pub mod forensics;
pub mod formats;
pub mod keycodec;
pub mod keys;
pub mod location;
pub mod metrics;
pub mod model;
pub mod probe;
pub mod prove;
pub mod redact;
pub mod report;
pub mod rescue;
pub mod rules;
pub mod scan;
pub mod scope;
pub mod sim;
pub mod sql;
pub mod thrift_lite;
pub mod workload;

pub use error::{CoreError, ErrorInfo, Result, Warning};
pub use location::Location;
