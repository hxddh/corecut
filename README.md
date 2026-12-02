# Corecut

Local-first physical inspector for columnar data and lakehouse tables
(Parquet, Apache Iceberg v1–v3, Lance). Corecut reads only footers and table
metadata with suffix `Range` requests, never writes to storage, and
normalises every format into one physical model.

The specification is [docs/spec/corecut-v1.1.md](docs/spec/corecut-v1.1.md).

## Status

| Milestone | Scope | State |
|---|---|---|
| M1 | `corecut-proto`, probing layer, Parquet / Iceberg / Lance parsers, golden corpus | done |
| M2 | model tables, metrics, rules R1–R9, `.corecut` archive, SQL sandbox, CLI, MCP | done |
| M3 | relayout simulator (both stages) and script export | next |
| M4 | Native Shell desktop app, packaging, canary | planned |

## Layout

```
crates/corecut-proto    Lance protobuf messages (hand-written prost, no protoc)
crates/corecut-core     probing, parsers, model, rules, archive, SQL sandbox (no UI)
crates/corecut-cli      the `corecut` binary: scan, inspect, diff, sql, mcp
crates/corecut-testkit  golden corpus generators and a mock S3 server (tests only)
crates/corecut-core/tests/fixtures  datasets written by pylance / pyiceberg + truth JSON
scripts/deps-audit.sh   dependency rules D1–D4
```

## Usage

```sh
corecut scan s3://bucket/warehouse/events -o events.corecut
corecut inspect events.corecut --column event_time
corecut sql events.corecut "SELECT kind, reachability, sum(size_bytes) FROM files GROUP BY ALL"
corecut diff before.corecut after.corecut
corecut mcp --allow-root ~/data
```

Every command accepts `--json` and prints a `corecut.report/v1` envelope.
Exit codes: 0 ok, 1 error, 2 usage, 3 partial (budget), 4 cancelled, 5 SQL rejected.

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
./scripts/deps-audit.sh
```

The external fixtures are regenerated with
`crates/corecut-core/tests/fixtures/generate.py` (see the script header);
CI only reads the committed output.
