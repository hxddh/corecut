//! Consolidated integration test binary for `corecut-core`.
//!
//! Keeps link time and debug artifact size bounded by linking DuckDB and
//! `corecut-core` once instead of once per test file. Standalone targets
//! remain for `manifest_first` (CI scale gate) and `scale` (process-wide
//! `PARTITION_PASSES` counter).

#[path = "../common/mod.rs"]
mod common;

mod archive_golden;
mod archive_rules_sql;
mod axis_golden;
mod delta;
mod external_fixtures;
mod forensics_heat;
mod http_protocol;
mod iceberg_golden;
mod lance_golden;
mod parquet_golden;
mod partition_golden;
mod precision;
mod query_keys;
mod reconcile;
mod rescue;
mod simulator;
mod v3_1_regressions;
mod v4_0_regressions;
mod v5_0_io;
mod v5_0_lake_stats;
mod v6_0_attribution;
mod v6_0_decide;
mod v6_0_delta_stats;
mod v6_0_pages;
mod v7_0_decide;
mod v7_0_prove;
mod v7_0_readers;
mod v7_0_reason_codes;
mod v7_0_scripts;
mod v7_0_security;
mod v7_0_workload;
mod v8_0_lance;
mod v9_0_training;
mod workbench;
