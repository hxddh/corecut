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
    /// A finding at or above `--fail-on`'s severity.
    pub const FINDINGS: u8 = 6;
}

/// A CI gate: `--fail-on` exits with `exit::FINDINGS` when a finding is at
/// least this severe; `--annotations github` reports each finding as a
/// GitHub Actions annotation (on stderr, so stdout stays the report).
#[derive(Debug, clap::Args, Clone, Default)]
pub struct GateArgs {
    /// Exit with status 6 when a finding is at least this severe: low, medium, high or critical.
    #[arg(long, value_name = "SEVERITY")]
    pub fail_on: Option<String>,
    /// Report findings as CI annotations: github.
    #[arg(long, value_name = "FORMAT")]
    pub annotations: Option<String>,
    /// A column queries filter on (repeatable). Order is judged on query
    /// keys only; without any, the table's own sort order or its layout
    /// decides.
    #[arg(long = "key", value_name = "COLUMN")]
    pub keys: Vec<String>,
}

#[derive(Debug, Parser)]
#[command(
    name = "corecut",
    version,
    about = "Physical inspector for Parquet, Iceberg, Delta Lake and Lance datasets"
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
    #[arg(long, conflicts_with = "profile")]
    pub no_sign: bool,
    /// AWS profile to sign with (wins over AWS_ACCESS_KEY_ID and AWS_PROFILE).
    #[arg(long)]
    pub profile: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Probe a dataset and optionally write a .corecut snapshot.
    Scan {
        /// Local path, file://, s3:// or https:// location, or an Iceberg
        /// REST catalog's table URL (…/v1/{prefix}/namespaces/{ns}/tables/{t};
        /// a bearer token from CORECUT_CATALOG_TOKEN).
        uri: String,
        /// Write the snapshot archive here.
        #[arg(short, long)]
        output: Option<PathBuf>,
        /// Also keep the snapshot in this history folder, named after the
        /// dataset and the scan time (the app's History page reads it).
        #[arg(long, value_name = "DIR")]
        keep_history: Option<PathBuf>,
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
        /// Skip orphan analysis: Iceberg, Delta and Lance tables are listed by
        /// their metadata directories only, never data/.
        #[arg(long)]
        no_orphans: bool,
        /// Read every data file's footer. By default an Iceberg table of more
        /// than 1,000 data files is modelled from its manifests, with the
        /// footers of a 200-file sample.
        #[arg(long)]
        full_footers: bool,
        /// Read a directory with a `_delta_log/` as plain Parquet files
        /// (every file, removed ones included), as before Delta support.
        #[arg(long)]
        as_parquet: bool,
        /// TOML price profile for cost estimates.
        #[arg(long)]
        price_profile: Option<PathBuf>,
        #[command(flatten)]
        store: StoreArgs,
        #[command(flatten)]
        gate: GateArgs,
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
        /// Look at part of the dataset: dirty, partition=dt=2026-01-01,
        /// writer=<created_by>, recent=24h.
        #[arg(long)]
        scope: Option<String>,
        /// Writer cohorts, commit timeline and pinned refs.
        #[arg(long, conflicts_with_all = ["column", "file_id", "matrix", "scopes"])]
        forensics: bool,
        /// Fragments, deletes, dead bytes and index coverage.
        #[arg(long, conflicts_with_all = ["column", "file_id", "scopes"])]
        matrix: bool,
        /// The scopes this dataset offers.
        #[arg(long, conflicts_with_all = ["column", "file_id"])]
        scopes: bool,
        #[arg(long)]
        price_profile: Option<PathBuf>,
        #[command(flatten)]
        store: StoreArgs,
        #[command(flatten)]
        gate: GateArgs,
        #[arg(long)]
        json: bool,
    },
    /// Write a snapshot's diagnosis as a document to share: Markdown or one self-contained HTML page.
    Report {
        archive: PathBuf,
        /// md or html (default: from --output's extension, else md).
        #[arg(long)]
        format: Option<String>,
        /// Write here instead of standard output.
        #[arg(short, long)]
        output: Option<PathBuf>,
        /// Report on part of the dataset (see inspect --scope).
        #[arg(long)]
        scope: Option<String>,
        #[command(flatten)]
        gate: GateArgs,
    },
    /// Simulate a relayout; optionally calibrate by sampling and emit a maintenance script.
    Sim {
        archive: PathBuf,
        /// A column queries filter on (repeatable): picks the sort key when
        /// `--order-by` is not given.
        #[arg(long = "key", value_name = "COLUMN")]
        keys: Vec<String>,
        /// Sort columns, comma separated.
        #[arg(long, value_delimiter = ',')]
        order_by: Vec<String>,
        /// Clustering curve over the sort columns: zorder or hilbert.
        #[arg(long, default_value = "none")]
        curve: String,
        /// Target codec, e.g. zstd:3, snappy.
        #[arg(long)]
        codec: Option<String>,
        /// Bloom filter columns, comma separated.
        #[arg(long, value_delimiter = ',')]
        bloom: Vec<String>,
        #[arg(long, default_value_t = 512)]
        target_file_mb: u64,
        /// Simulate on part of the dataset (see inspect --scope).
        #[arg(long)]
        scope: Option<String>,
        /// full, or dirty: only the partitions (files) a finding points at.
        #[arg(long, default_value = "full")]
        rewrite: String,
        /// The query the pruning funnel follows: point or range:5 on the
        /// key column, or predicates on named columns combined with AND
        /// (point:user_id,range:ts:5); +partition adds a partition filter.
        #[arg(long, default_value = "point")]
        query: String,
        /// Choose the plan: the query keys sorted alone or on a curve, a
        /// Bloom filter or not, a full or surgical rewrite (ZSTD where a
        /// rule asks for it), ranked by the queries the rewrite takes to
        /// pay back for --query. Prints the plan and its script.
        #[arg(long, conflicts_with_all = ["order_by", "curve", "codec", "bloom", "rewrite", "sample_mb", "check"])]
        auto: bool,
        /// Stage 2: read up to this many MiB of row groups and measure.
        #[arg(long)]
        sample_mb: Option<u64>,
        /// Source location for sampling (defaults to the archive's location).
        #[arg(long)]
        source: Option<String>,
        /// Emit a script: duckdb (Parquet), iceberg, spark (Delta, Iceberg),
        /// lance-maintenance.
        #[arg(long)]
        emit_sql: Option<String>,
        /// Catalog table identifier for iceberg scripts (optional for
        /// Delta spark scripts, which otherwise name the table by its path).
        #[arg(long)]
        table: Option<String>,
        /// A query the Lance script measures before and after (repeatable):
        /// a filter ("id = 42") or "vector(col, 10)". Without one it looks
        /// up an existing value of each indexed column.
        #[arg(long, value_name = "QUERY")]
        measure: Vec<String>,
        /// Snapshot retention used by expiry statements.
        #[arg(long, default_value_t = 168)]
        retention_hours: u64,
        /// The snapshot taken after the rewrite ran: compare the projection
        /// with what it shows (files, bytes, what a query on the sort column
        /// reads).
        #[arg(long, value_name = "AFTER.corecut")]
        check: Option<PathBuf>,
        #[command(flatten)]
        store: StoreArgs,
        #[arg(long)]
        json: bool,
    },
    /// Compare two snapshots: deltas are after − before.
    Diff {
        before: PathBuf,
        after: PathBuf,
        /// Report what got worse, with the writer and partition responsible,
        /// as CI annotations: github.
        #[arg(long, value_name = "FORMAT")]
        annotations: Option<String>,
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
        /// Query part of the dataset (see inspect --scope).
        #[arg(long)]
        scope: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Rank datasets in a history directory by reclaimable waste or health score.
    Rank {
        /// History directory written by `scan --keep-history`.
        dir: PathBuf,
        /// Show only the top N datasets.
        #[arg(long)]
        top: Option<usize>,
        /// Sort order: waste (default: reclaimable bytes plus the largest layout finding) or health.
        #[arg(long, default_value = "waste")]
        sort: String,
        /// Exit with status 6 when any dataset has a finding at or above this severity.
        #[arg(long, value_name = "SEVERITY")]
        fail_on: Option<String>,
        /// Report datasets with findings as CI annotations: github.
        #[arg(long, value_name = "FORMAT")]
        annotations: Option<String>,
        /// Print the corecut.report/v1 JSON envelope.
        #[arg(long)]
        json: bool,
    },
    /// Serve the Model Context Protocol on stdio.
    Mcp {
        /// Local directories the agent may scan and read archives from (repeatable).
        #[arg(long = "allow-root")]
        allow_root: Vec<PathBuf>,
        /// Let the agent read this machine and private networks over
        /// http(s), e.g. a local MinIO. Off by default: an agent may only
        /// read public hosts, checked again after DNS resolution.
        #[arg(long)]
        allow_internal_hosts: bool,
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
