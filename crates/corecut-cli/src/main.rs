//! `corecut` — command-line interface and MCP server.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

mod commands;
mod human;
mod mcp;

/// Exit codes (spec §8.3).
pub mod exit {
    pub const OK: u8 = 0;
    pub const ERROR: u8 = 1;
    pub const USAGE: u8 = 2;
    pub const PARTIAL: u8 = 3;
    pub const CANCELLED: u8 = 4;
    pub const SQL_DENIED: u8 = 5;
}

#[derive(Debug, Parser)]
#[command(
    name = "corecut",
    version,
    about = "Physical inspector for Parquet, Iceberg and Lance datasets"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, clap::Args, Clone, Default)]
pub struct StoreArgs {
    /// Custom S3 endpoint (also AWS_ENDPOINT_URL).
    #[arg(long)]
    pub endpoint: Option<String>,
    /// Force path-style S3 addressing.
    #[arg(long)]
    pub path_style: bool,
    /// S3 region (default: from the AWS configuration, else us-east-1).
    #[arg(long)]
    pub region: Option<String>,
    /// Send unsigned requests (public buckets).
    #[arg(long)]
    pub no_sign: bool,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Probe a dataset and optionally write a .corecut snapshot.
    Scan {
        /// Local path, file://, s3:// or https:// location.
        uri: String,
        /// Write the snapshot archive here.
        #[arg(short, long)]
        output: Option<PathBuf>,
        /// Explicit Iceberg metadata file.
        #[arg(long)]
        metadata: Option<String>,
        /// Stop after this many requests.
        #[arg(long)]
        max_requests: Option<u64>,
        /// Stop after transferring this many MiB.
        #[arg(long)]
        max_transfer_mb: Option<u64>,
        /// List only and estimate the cost of a scan.
        #[arg(long)]
        dry_run: bool,
        /// Anonymise names, paths and statistics in the archive.
        #[arg(long)]
        redact: bool,
        /// Salt for --redact (shared salts keep archives comparable).
        #[arg(long, requires = "redact")]
        redact_salt_file: Option<PathBuf>,
        /// Grace period for unreferenced files, e.g. 72h, 3d.
        #[arg(long, default_value = "72h")]
        orphan_grace: String,
        /// Rewrite metadata path prefixes, FROM=TO (repeatable).
        #[arg(long = "rewrite-prefix", value_name = "FROM=TO")]
        rewrite_prefix: Vec<String>,
        /// TOML price profile for cost estimates.
        #[arg(long)]
        price_profile: Option<PathBuf>,
        #[command(flatten)]
        store: StoreArgs,
        /// Print the corecut.report/v1 JSON envelope.
        #[arg(long)]
        json: bool,
    },
    /// Show the overview, one column, or one file of a snapshot.
    Inspect {
        archive: PathBuf,
        /// Column name, path or field id.
        #[arg(long, conflicts_with = "file_id")]
        column: Option<String>,
        #[arg(long)]
        file_id: Option<u64>,
        /// With --file-id: read the Parquet page index from the source (one request).
        #[arg(long, requires = "file_id")]
        pages: bool,
        #[arg(long, default_value_t = 256)]
        skyline_buckets: usize,
        #[arg(long)]
        price_profile: Option<PathBuf>,
        #[command(flatten)]
        store: StoreArgs,
        #[arg(long)]
        json: bool,
    },
    /// Compare two snapshots: deltas are after − before.
    Diff {
        before: PathBuf,
        after: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Run one read-only SQL query over a snapshot.
    Sql {
        archive: PathBuf,
        query: String,
        /// Query time limit, e.g. 10s, 500ms.
        #[arg(long, default_value = "10s")]
        timeout: String,
        #[arg(long)]
        json: bool,
    },
    /// Serve the Model Context Protocol on stdio.
    Mcp {
        /// Local directories the agent may scan and read archives from (repeatable).
        #[arg(long = "allow-root")]
        allow_root: Vec<PathBuf>,
    },
}

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(c) => c,
        Err(e) => {
            let _ = e.print();
            return ExitCode::from(if e.use_stderr() {
                exit::USAGE
            } else {
                exit::OK
            });
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: cannot start runtime: {e}");
            return ExitCode::from(exit::ERROR);
        }
    };
    ExitCode::from(rt.block_on(commands::run(cli)))
}
