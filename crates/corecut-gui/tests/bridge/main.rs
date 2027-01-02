//! Consolidated non-UI integration tests for `corecut-gui`.
//!
//! Headless `ui_*.rs` tests remain separate binaries because `nsh` shares
//! process-wide bridge state across headless apps; `scale_bench` stays
//! standalone for CI.

#[path = "../support/mod.rs"]
mod support;

mod bridge_catalog;
mod bridge_keys;
mod bridge_light_state;
mod bridge_queries;
mod bridge_scoped_sql;
mod bridge_two_phase;
mod bridge_workflow;
mod locales;
