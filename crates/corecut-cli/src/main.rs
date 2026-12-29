//! `corecut` — command-line interface and MCP server.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

mod commands;
mod human;
mod mcp;
mod progress;
mod rescue;
mod sql_worker;

/// Exit codes (spec §8.3).
pub mod exit {
    pub const OK: u8 = 0;
    pub const ERROR: u8 = 1;
    pub const USAGE: u8 = 2;
    pub const PARTIAL: u8 = 3;
    pub const CANCELLED: u8 = 4;
    pub const SQL_DENIED: u8 = 5;
    /// A finding at or above `--fail-on`'s severity, or a rewrite that did
    /// not deliver (`prove --fail-on-undelivered`).
    pub const FINDINGS: u8 = 6;
}

/// A CI gate: `--fail-on` exits with `exit::FINDINGS` when a finding is at
/// least this severe; `--annotations github` reports each finding as a
/// GitHub Actions annotation (on stderr, so stdout stays the report).
#[derive(Debug, clap::Args, Clone, Default)]
pub struct GateArgs {
    /// Exit with status 6 when a finding is at least this severe: low,
    /// medium, high or critical; with status 3 when none is but part of the
    /// table could not be read.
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

/// `corecut --help`: the commands by what they are for.
const HELP: &str = "\
{about}

{usage-heading} {usage}

Repair Iceberg, Delta and Lance tables that lost files:
  check     Which tables miss a file: one table, a directory or bucket of them, a catalog
  undelete  Bring back the deleted files the storage still keeps (writes a script)
  rescue    Make what is left readable as a new table (writes its metadata)

Make tables read less:
  scan      Read a table's physical layout, and keep it as a snapshot
  inspect   What your queries read, from a snapshot
  sim       What a rewrite would change, and the script that does it
  prove     Whether a rewrite did what it promised, and lost no row
  report    A snapshot's diagnosis as Markdown or HTML
  diff      Compare two snapshots
  sql       Query a snapshot
  rank      Rank the snapshots of a directory by what they waste

  mcp       Serve all of this to agents, read-only
  help      `corecut help <command>`: its options

{options}

Corecut only reads your tables. Start with: corecut check s3://bucket/warehouse";

#[derive(Debug, Parser)]
#[command(
    name = "corecut",
    version,
    about = "Repairs broken Iceberg, Delta and Lance tables, and makes them read less",
    help_template = HELP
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

/// The queries a table serves.
#[derive(Debug, clap::Args, Clone, Default)]
pub struct QueryArgs {
    /// A query: conditions joined with AND, e.g. "user_id = 42 AND ts >= '2026-01-01'"
    /// (=, <, <=, >, >=, BETWEEN a AND b, IN (…); on Lance also vector(col, k)). Repeatable.
    /// `sim` also takes one shape without values: point, range:5, or on
    /// named columns point:user_id,range:ts:5; +partition adds a partition filter.
    #[arg(long, value_name = "QUERY")]
    pub query: Vec<String>,
    /// A file with one query a line (# for comments).
    #[arg(long, value_name = "FILE")]
    pub queries: Option<PathBuf>,
    /// Keep the queries' values in the output (by default each shows as ?).
    #[arg(long)]
    pub show_values: bool,
}

/// A rewrite plan.
#[derive(Debug, clap::Args, Clone, Default)]
pub struct PlanArgs {
    /// Sort columns, comma separated.
    #[arg(long, value_delimiter = ',')]
    pub order_by: Vec<String>,
    /// Clustering curve over the sort columns: zorder or hilbert.
    #[arg(long)]
    pub curve: Option<String>,
    /// Target codec, e.g. zstd:3, snappy.
    #[arg(long)]
    pub codec: Option<String>,
    /// Bloom filter columns, comma separated.
    #[arg(long, value_delimiter = ',')]
    pub bloom: Vec<String>,
    /// Target file size in MiB (default: 512).
    #[arg(long)]
    pub target_file_mb: Option<u64>,
    /// full (default), or dirty: only the partitions (files) a finding points at.
    #[arg(long)]
    pub rewrite: Option<String>,
    /// Choose the plan: the query keys sorted alone or on a curve, a
    /// Bloom filter or not, a full or surgical rewrite (ZSTD where a
    /// rule asks for it), ranked by the queries the rewrite takes to
    /// pay back for the first --query.
    #[arg(long, conflicts_with_all = ["order_by", "curve", "codec", "bloom", "rewrite"])]
    pub auto: bool,
    /// Plan a shuffled copy for training: every row once, in random order,
    /// to be read from front to back (Lance, Parquet).
    #[arg(long, conflicts_with_all = ["order_by", "curve", "codec", "bloom", "rewrite", "auto"])]
    pub shuffle: bool,
}

/// The table `check` and `rescue` look at.
#[derive(Debug, clap::Args, Clone)]
pub struct TableArgs {
    /// The table's directory (local path, file://, s3://, gs://,
    /// abfss://, hf://) or its URL in
    /// an Iceberg REST catalog.
    pub uri: String,
    /// The Iceberg metadata file the catalog names, whether it is there or
    /// not: without a catalog only this tells the last commit from one that
    /// never finished.
    #[arg(long, value_name = "PATH")]
    pub metadata: Option<String>,
}

#[derive(Debug, clap::Args, Clone)]
pub struct RescueArgs {
    #[command(flatten)]
    pub table: TableArgs,
    /// Write the new table's metadata to this new directory.
    #[arg(short, long, value_name = "DIR")]
    pub output: Option<PathBuf>,
    /// Where the new table will live, when its metadata is copied elsewhere
    /// after (s3://bucket/table_rescued).
    #[arg(long, value_name = "URI", requires = "output")]
    pub location: Option<String>,
    /// Rescue this snapshot (Iceberg) or version (Delta, Lance) instead of
    /// the last one.
    #[arg(
        long,
        visible_alias = "version-id",
        value_name = "ID",
        allow_hyphen_values = true
    )]
    pub snapshot: Option<i64>,
    /// Go on without rows whose files cannot be told apart from strangers.
    #[arg(long)]
    pub accept_loss: bool,
    /// Go on without lost delete files: the rows they deleted come back.
    #[arg(long)]
    pub accept_undeleted: bool,
}

#[derive(Debug, clap::Args, Clone)]
pub struct UndeleteArgs {
    #[command(flatten)]
    pub table: TableArgs,
    /// Write the restore script to this directory: a new one, or the one of
    /// an earlier run for the same address, whose script it replaces.
    #[arg(short, long, value_name = "DIR")]
    pub output: Option<PathBuf>,
    /// Bring back this snapshot (Iceberg) or version (Delta, Lance) instead
    /// of the last one.
    #[arg(
        long,
        visible_alias = "version-id",
        value_name = "ID",
        allow_hyphen_values = true
    )]
    pub snapshot: Option<i64>,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Check that every file a table references exists: exits with 6 when
    /// one is missing, for a scheduled job. Give a directory of tables, or
    /// an Iceberg REST catalog's namespaces, to check every table in it.
    Check {
        #[command(flatten)]
        table: TableArgs,
        /// Rewrite metadata path prefixes, FROM=TO (repeatable): for a table
        /// that was copied from where its metadata says.
        #[arg(long = "rewrite-prefix", value_name = "FROM=TO")]
        rewrite_prefix: Vec<String>,
        #[command(flatten)]
        store: StoreArgs,
        #[arg(long)]
        json: bool,
    },
    /// Find a table's deleted files among what the storage still keeps (S3
    /// versioning, Google Cloud and Azure soft delete), and with -o write a
    /// script that restores the ones it needs. Corecut restores nothing
    /// itself. Give a directory of tables for one script for all of them;
    /// those deleted whole are listed, each with a command of its own.
    Undelete {
        #[command(flatten)]
        args: UndeleteArgs,
        #[command(flatten)]
        store: StoreArgs,
        #[arg(long)]
        json: bool,
    },
    /// Make a broken Iceberg, Delta or Lance table readable again: say what
    /// is gone, and with -o write metadata for a new table over the files
    /// that are left. The broken table is never written to.
    Rescue {
        #[command(flatten)]
        args: RescueArgs,
        #[command(flatten)]
        store: StoreArgs,
        #[arg(long)]
        json: bool,
    },
    /// Probe a dataset and optionally write a .corecut snapshot.
    Scan {
        /// Local path, file://, s3://, gs://, abfss://, hf://datasets/… or https:// location, or an Iceberg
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
    /// Show the overview, what your queries read, one column, or one file of a snapshot.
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
        #[command(flatten)]
        workload: QueryArgs,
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
        #[command(flatten)]
        plan: PlanArgs,
        /// Simulate on part of the dataset (see inspect --scope).
        #[arg(long)]
        scope: Option<String>,
        // Here one of them may be a shape the pruning funnel follows:
        // point:user_id,range:ts:5 (+partition adds a partition filter).
        #[command(flatten)]
        workload: QueryArgs,
        /// Stage 2: read up to this many MiB of row groups and measure.
        #[arg(long, conflicts_with = "auto")]
        sample_mb: Option<u64>,
        /// Source location for sampling (defaults to the archive's location).
        #[arg(long)]
        source: Option<String>,
        /// Emit a script: duckdb (Parquet), iceberg, spark (Delta, Iceberg),
        /// lance-maintenance, or training (Lance, Parquet: a shuffled copy).
        #[arg(long)]
        emit_sql: Option<String>,
        /// Catalog table identifier for iceberg scripts (optional for
        /// Delta spark scripts, which otherwise name the table by its path).
        #[arg(long)]
        table: Option<String>,
        /// Snapshot retention used by expiry statements.
        #[arg(long, default_value_t = 168)]
        retention_hours: u64,
        #[command(flatten)]
        store: StoreArgs,
        #[arg(long)]
        json: bool,
    },
    /// Prove a rewrite: for each query, what it read before, what the plan
    /// predicted and what it reads after; and that no row or column is
    /// missing. Works whoever ran the rewrite.
    Prove {
        /// The snapshot taken before the rewrite.
        before: PathBuf,
        /// The snapshot taken after it.
        after: PathBuf,
        #[command(flatten)]
        workload: QueryArgs,
        /// A column queries filter on (repeatable), as given to sim.
        #[arg(long = "key", value_name = "COLUMN")]
        keys: Vec<String>,
        /// The plan that was carried out, to hold the result to its prediction.
        #[command(flatten)]
        plan: PlanArgs,
        /// What the Lance maintenance script measured (its JSON file).
        /// Without --query, its queries are the ones proven.
        #[arg(long, value_name = "FILE")]
        measured: Option<PathBuf>,
        /// Write the proof as a document: .html or .md.
        #[arg(short, long)]
        output: Option<PathBuf>,
        /// Exit with status 6 when a predicted gain was not delivered, a
        /// query reads more than before, or rows or columns are missing.
        #[arg(long)]
        fail_on_undelivered: bool,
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
    // The MCP server's own child, not a command: before anything else runs.
    if std::env::args_os()
        .nth(1)
        .is_some_and(|a| a == sql_worker::ARG)
    {
        sql_worker::worker();
        return ExitCode::from(exit::OK);
    }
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
