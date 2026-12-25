# Error and warning codes

Every `--json` envelope carries `error.code` (`E_*`) on failure and
`warnings[].code` (`W_*`). This list is checked against the source by a unit
test in `corecut-core` (`error::tests::codes_are_documented`).

## Errors

| Code | Meaning | CLI exit |
|---|---|---|
| `E_BUDGET_EXCEEDED` | `--max-requests` / `--max-transfer-mb` reached | 3 |
| `E_CANCELLED` | interrupted (Ctrl-C, GUI cancel) | 4 |
| `E_NOT_FOUND` | object, file or archive does not exist | 1 |
| `E_ACCESS_DENIED` | storage refused access, or an MCP path is outside `--allow-root` | 1 |
| `E_RANGE_IGNORED` | the server ignored `Range`; the transfer was aborted | 1 |
| `E_RANGE_UNSUPPORTED` | the server rejects suffix ranges and the size is unknown | 1 |
| `E_OBJECT_CHANGED` | the object changed between two reads (`If-Match`) | 1 |
| `E_HTTP` | other HTTP failure after retries | 1 |
| `E_NETWORK` | connection failure after retries | 1 |
| `E_IO` | local I/O failure | 1 |
| `E_INVALID_URI` | the location cannot be parsed | 1 |
| `E_CORRUPT_METADATA` | a footer, manifest or metadata file cannot be decoded | 1 |
| `E_UNSUPPORTED` | unsupported scheme, format version or layout | 1 |
| `E_CREDENTIALS` | the credential provider returned an unusable response | 1 |
| `E_SQL_FORBIDDEN` | SQL rejected by the sandbox | 5 |
| `E_SQL_TIMEOUT` | SQL exceeded the time limit | 1 |
| `E_SQL` | other SQL error (syntax, unknown column) | 1 |
| `E_ARCHIVE_CORRUPT` | archive structure or checksum invalid | 1 |
| `E_ARCHIVE_TOO_LARGE` | archive exceeds the memory budget | 1 |
| `E_INVALID_ARGUMENT` | bad argument value | 2 |

## Warnings

| Code | Meaning |
|---|---|
| `W_FOREIGN_TABLE_FORMAT` | `.hoodie/` found, or `_delta_log/` read with `--as-parquet` (or holding no valid log); analysed as plain Parquet |
| `W_METADATA_HEURISTIC` | Iceberg metadata chosen by file number; pass `--metadata` |
| `W_NEWEST_VERSION_LOST` | the table's last metadata file, commit or manifest is lost and an older version was read: later rows are not counted (scan exits with 3); `corecut check` says what is missing |
| `W_ORPHAN_ANALYSIS_DISABLED` | reachability evidence incomplete; R9 disabled |
| `W_LANCE_UNKNOWN_FEATURE` | a Lance feature bit Corecut does not know |
| `W_LANCE_FEATURE_FUSE` | a Lance feature bit disabled R8 and/or R9 |
| `W_FILE_PROBE_FAILED` | some files could not be probed (count and code) |
| `W_UNSUPPORTED_DATA_FILE_FORMAT` | ORC/Avro data files are listed but not probed |
| `W_EXTERNAL_DATA_LOCATION` | Iceberg data path points outside the table location |
| `W_ENCRYPTED_FILE` | encrypted Parquet footers recorded without column detail |
| `W_NEWER_ENCODING` | data written in a format older readers cannot decode (Parquet's ALP encoding, Lance 2.3+ files) |
| `W_MIXED_FILE_VERSIONS` | a Lance dataset's data files are of several file format versions |
| `W_DELTA_CHECKPOINT_FALLBACK` | a Delta checkpoint named by `_last_checkpoint` is missing or unreadable; an older checkpoint or a replay from commit 0 was used |
| `W_DELTA_RECOGNIZED_ONLY` | a Delta table uses a feature Corecut recognises but does not analyse (variant columns) |
| `W_DELTA_STATS_LIMITED` | a large Delta table modelled from its log statistics has a query key the statistics cannot order (not among the columns with statistics, `delta.dataSkippingNumIndexedCols` / `delta.dataSkippingStatsColumns`, or a string cut too short by `delta.dataSkippingStringPrefixLength`): that key is judged from the sampled footers |
| `W_MIXED_DELETES` | an Iceberg v3 table still holds v2 position delete files beside deletion vectors |
| `W_ENCRYPTED` | an Iceberg table is encrypted (`encryption-keys`, file `key_metadata`): byte statistics are of ciphertext; nothing is decrypted |
| `W_ROW_LINEAGE` | an Iceberg v3 table tracks row lineage (`next-row-id`, `first_row_id`): script plans note whether a rewrite keeps row ids |
| `W_ANONYMOUS_S3` | S3 requests were sent unsigned |
| `W_RANGE_IGNORED` | a server ignored `Range` at least once |
| `W_PARTIAL_RESULT` | the result is incomplete: the budget stopped probing early, or a live file, a manifest or a manifest list could not be read (scan exits with 3) |
| `W_DIFF_UNMATCHED_IDENTIFIERS` | redaction salts differ; columns not compared |
| `W_DIFF_FORMAT_CHANGED` | the two snapshots have different table formats |
| `W_DIFF_ORDER_CHANGED` | `diff`: the data was written in a column's order before and no longer is, and no query key is declared |
| `W_DIFF_KEYS_ALIGNED` | `diff` judged the after snapshot on the before snapshot's query keys (they differed) |
| `W_FOOTER_SAMPLE` | a large Iceberg table was modelled from its manifests, or a large Delta table from its log's file statistics, with footers read for a sample of data files; pass `--full-footers` to read all |
