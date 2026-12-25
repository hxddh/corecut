//! Structured errors and warnings.
//!
//! Every string that may carry a location is passed through
//! [`crate::redact::scrub`] when the error is built, so `Display` output is
//! always safe to log.

use serde::{Deserialize, Serialize};

use crate::redact::scrub;

/// Result alias used across the crate.
pub type Result<T, E = CoreError> = std::result::Result<T, E>;

/// Errors raised by probing and parsing.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum CoreError {
    #[error("probe budget exceeded ({0})")]
    BudgetExceeded(String),
    #[error("operation cancelled")]
    Cancelled,
    #[error("object not found: {0}")]
    NotFound(String),
    #[error("access denied: {0}")]
    AccessDenied(String),
    #[error("server ignored the Range header for {0}")]
    RangeIgnored(String),
    #[error("server rejected a suffix range for {key}")]
    SuffixUnsupported { key: String, size: Option<u64> },
    #[error("object changed between reads: {0}")]
    ObjectChanged(String),
    #[error("HTTP {status} for {key}")]
    Http { status: u16, key: String },
    #[error("network error: {0}")]
    Network(String),
    #[error("I/O error: {0}")]
    Io(String),
    #[error("invalid URI: {0}")]
    InvalidUri(String),
    #[error("corrupt {format} metadata in {key}: {msg}")]
    Corrupt {
        format: &'static str,
        key: String,
        msg: String,
    },
    #[error("unsupported: {0}")]
    Unsupported(String),
    #[error("credentials: {0}")]
    Credentials(String),
    #[error("SQL rejected: {0}")]
    SqlForbidden(String),
    #[error("SQL query exceeded the time limit of {0} ms")]
    SqlTimeout(u64),
    #[error("SQL error: {0}")]
    Sql(String),
    #[error("archive is corrupt: {0}")]
    ArchiveCorrupt(String),
    #[error("archive needs {needed} bytes, above the memory budget of {budget} bytes")]
    ArchiveTooLarge { needed: u64, budget: u64 },
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
}

impl CoreError {
    /// Stable machine-readable code (`E_…`).
    pub fn code(&self) -> &'static str {
        match self {
            Self::BudgetExceeded(_) => "E_BUDGET_EXCEEDED",
            Self::Cancelled => "E_CANCELLED",
            Self::NotFound(_) => "E_NOT_FOUND",
            Self::AccessDenied(_) => "E_ACCESS_DENIED",
            Self::RangeIgnored(_) => "E_RANGE_IGNORED",
            Self::SuffixUnsupported { .. } => "E_RANGE_UNSUPPORTED",
            Self::ObjectChanged(_) => "E_OBJECT_CHANGED",
            Self::Http { .. } => "E_HTTP",
            Self::Network(_) => "E_NETWORK",
            Self::Io(_) => "E_IO",
            Self::InvalidUri(_) => "E_INVALID_URI",
            Self::Corrupt { .. } => "E_CORRUPT_METADATA",
            Self::Unsupported(_) => "E_UNSUPPORTED",
            Self::Credentials(_) => "E_CREDENTIALS",
            Self::SqlForbidden(_) => "E_SQL_FORBIDDEN",
            Self::SqlTimeout(_) => "E_SQL_TIMEOUT",
            Self::Sql(_) => "E_SQL",
            Self::ArchiveCorrupt(_) => "E_ARCHIVE_CORRUPT",
            Self::ArchiveTooLarge { .. } => "E_ARCHIVE_TOO_LARGE",
            Self::InvalidArgument(_) => "E_INVALID_ARGUMENT",
        }
    }

    /// Whether retrying the whole operation later may succeed.
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::Network(_)
                | Self::Http {
                    status: 500..=599,
                    ..
                }
                | Self::ObjectChanged(_)
        )
    }

    pub fn not_found(key: &str) -> Self {
        Self::NotFound(scrub(key))
    }
    pub fn access_denied(key: &str) -> Self {
        Self::AccessDenied(scrub(key))
    }
    pub(crate) fn http(status: u16, key: &str) -> Self {
        Self::Http {
            status,
            key: scrub(key),
        }
    }
    pub(crate) fn network(e: impl std::fmt::Display) -> Self {
        Self::Network(scrub(&e.to_string()))
    }
    pub fn io(key: &str, e: impl std::fmt::Display) -> Self {
        Self::Io(scrub(&format!("{key}: {e}")))
    }
    pub(crate) fn corrupt(format: &'static str, key: &str, msg: impl std::fmt::Display) -> Self {
        Self::Corrupt {
            format,
            key: scrub(key),
            msg: scrub(&msg.to_string()),
        }
    }

    /// Error envelope for JSON output.
    pub fn to_info(&self) -> ErrorInfo {
        ErrorInfo {
            code: self.code().to_string(),
            message: self.to_string(),
            retryable: self.retryable(),
        }
    }
}

/// Serializable error envelope (`{"code","message","retryable"}`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ErrorInfo {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

/// A non-fatal condition attached to a scan result.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Warning {
    pub code: String,
    pub message: String,
}

impl Warning {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_string(),
            message: scrub(&message.into()),
        }
    }
}

/// Warning codes, collected in one place so documentation can be checked against them.
pub mod warn {
    pub const FOREIGN_TABLE_FORMAT: &str = "W_FOREIGN_TABLE_FORMAT";
    pub const METADATA_HEURISTIC: &str = "W_METADATA_HEURISTIC";
    pub const ORPHAN_ANALYSIS_DISABLED: &str = "W_ORPHAN_ANALYSIS_DISABLED";
    pub const LANCE_UNKNOWN_FEATURE: &str = "W_LANCE_UNKNOWN_FEATURE";
    pub const LANCE_FEATURE_FUSE: &str = "W_LANCE_FEATURE_FUSE";
    pub const FILE_PROBE_FAILED: &str = "W_FILE_PROBE_FAILED";
    pub const UNSUPPORTED_DATA_FILE_FORMAT: &str = "W_UNSUPPORTED_DATA_FILE_FORMAT";
    pub const EXTERNAL_DATA_LOCATION: &str = "W_EXTERNAL_DATA_LOCATION";
    pub const ENCRYPTED_FILE: &str = "W_ENCRYPTED_FILE";
    pub const ANONYMOUS_S3: &str = "W_ANONYMOUS_S3";
    pub const RANGE_IGNORED: &str = "W_RANGE_IGNORED";
    pub const PARTIAL_RESULT: &str = "W_PARTIAL_RESULT";
    pub const DIFF_UNMATCHED_IDENTIFIERS: &str = "W_DIFF_UNMATCHED_IDENTIFIERS";
    pub const DIFF_FORMAT_CHANGED: &str = "W_DIFF_FORMAT_CHANGED";
    pub const FOOTER_SAMPLE: &str = "W_FOOTER_SAMPLE";
    pub const DIFF_KEYS_ALIGNED: &str = "W_DIFF_KEYS_ALIGNED";
    pub const DIFF_ORDER_CHANGED: &str = "W_DIFF_ORDER_CHANGED";
    pub const NEWER_ENCODING: &str = "W_NEWER_ENCODING";
    pub const MIXED_DELETES: &str = "W_MIXED_DELETES";
    pub const MIXED_FILE_VERSIONS: &str = "W_MIXED_FILE_VERSIONS";
    pub const DELTA_CHECKPOINT_FALLBACK: &str = "W_DELTA_CHECKPOINT_FALLBACK";
    pub const DELTA_RECOGNIZED_ONLY: &str = "W_DELTA_RECOGNIZED_ONLY";
    pub const DELTA_STATS_LIMITED: &str = "W_DELTA_STATS_LIMITED";
    pub const ENCRYPTED: &str = "W_ENCRYPTED";
    pub const ROW_LINEAGE: &str = "W_ROW_LINEAGE";
    pub const NEWEST_VERSION_LOST: &str = "W_NEWEST_VERSION_LOST";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_are_documented() {
        let doc = include_str!("../../../docs/error-codes.md");
        let errors = [
            CoreError::BudgetExceeded(String::new()),
            CoreError::Cancelled,
            CoreError::NotFound(String::new()),
            CoreError::AccessDenied(String::new()),
            CoreError::RangeIgnored(String::new()),
            CoreError::SuffixUnsupported {
                key: String::new(),
                size: None,
            },
            CoreError::ObjectChanged(String::new()),
            CoreError::Http {
                status: 500,
                key: String::new(),
            },
            CoreError::Network(String::new()),
            CoreError::Io(String::new()),
            CoreError::InvalidUri(String::new()),
            CoreError::corrupt("x", "", ""),
            CoreError::Unsupported(String::new()),
            CoreError::Credentials(String::new()),
            CoreError::SqlForbidden(String::new()),
            CoreError::SqlTimeout(0),
            CoreError::Sql(String::new()),
            CoreError::ArchiveCorrupt(String::new()),
            CoreError::ArchiveTooLarge {
                needed: 0,
                budget: 0,
            },
            CoreError::InvalidArgument(String::new()),
        ];
        for e in &errors {
            assert!(
                doc.contains(&format!("`{}`", e.code())),
                "{} is not documented",
                e.code()
            );
        }
        let src = include_str!("error.rs");
        for line in src
            .lines()
            .filter(|l| l.trim_start().starts_with("pub const") && l.contains("\"W_"))
        {
            let code = line.split('"').nth(1).unwrap_or_default();
            assert!(
                doc.contains(&format!("`{code}`")),
                "{code} is not documented"
            );
        }
    }
}
