// The JSON shapes the Rust bridge returns (crates/corecut-gui/src/bridge.rs, corecut-core report types).

export type Ratio = string; // fixed-point, 6 decimals

export interface ErrorInfo { code: string; message: string; retryable: boolean }
export interface Warning { code: string; message: string }

export interface Totals {
  active_data_files: number;
  active_data_bytes: number;
  rows: number;
  chunk_bytes: number;
  units: number;
  delete_files: number;
  delete_bytes: number;
  historical_bytes: number;
  orphan_bytes: number;
  recent_unreferenced_bytes: number;
  dead_column_bytes: number;
  probe_wire_bytes: number;
  probe_ratio: Ratio;
}

export interface Overlap {
  intervals: number;
  distinct_endpoints: number;
  ebsf: number | null;
  mean_overlap_depth: number | null;
  unknown_bytes: number;
  total_bytes: number;
}

export interface ColumnStats {
  field_id: number;
  path: string;
  key_kind: string;
  chunks: number;
  compressed_bytes: number;
  uncompressed_bytes: number | null;
  share: Ratio;
  compression_ratio: Ratio | null;
  plain_ratio: Ratio | null;
  dict_present: boolean;
  codecs: string[];
  is_dead: boolean;
  is_system_lineage: boolean;
  overlap: Overlap;
  /** Overlap inside partitions, on tables with two or more. */
  intra?: { partitions: number; ebsf: number | null; mean_overlap_depth: number | null; ideal_ebsf: number | null };
  /** Overlap of whole files: the share of data a filter on this column opens. */
  files?: { files: number; ebsf: Ratio | null; ideal: Ratio | null; mean_overlap_depth?: Ratio | null };
}

export interface Finding {
  rule: string;
  title: string;
  severity: "low" | "medium" | "high" | "critical";
  affected_bytes: number;
  base_bytes: number;
  ratio: Ratio;
  reclaimable_bytes: number | null;
  field_ids: number[];
  columns?: string[];
  file_count: number;
  evidence_sql_id: string;
}

export interface Overview {
  dataset: {
    dataset_id: string;
    format: string;
    format_version: string;
    location: string;
    current_snapshot_id: number | null;
    snapshots: number;
    redaction: string;
    partial: boolean;
  };
  /** 0 when not `assessed`: show "not assessed", never the 0. */
  health_score: number;
  assessed: boolean;
  /** Why there is no score. */
  unscored?: "unread" | "partial" | "no_queries";
  /** What typical queries read, for a table whose own are not known. */
  typical?: QueryView[];
  totals: Totals;
  findings: Finding[];
  columns: ColumnStats[];
  reclaimable: { orphan_bytes: number; historical_bytes: number; dead_column_bytes: number; total_bytes: number };
  warnings: Warning[];
  /** Each warning's text by its code; null for one an older version worded. */
  warning_codes?: (Coded | null)[];
  hotspots?: Hotspot[];
  /** The query keys order was judged on. */
  keys: QueryKeys;
  /** Live data files by size, in powers of two. */
  file_sizes?: { lo: number; hi: number; files: number; bytes: number }[];
}

export type KeySource = "declared" | "sort_order" | "identifier" | "index" | "clustering" | "inferred";

export interface QueryKeys {
  keys: { field_id: number; path: string; source: KeySource }[];
  /** Declared names that match no column. */
  unknown?: string[];
  /** With no key known: columns worth declaring. */
  candidates?: string[];
  /** With no key known: the column the data is written by (order is not judged on it). */
  layout?: { field_id: number; path: string; source: KeySource };
}

/** One predicate of a query on named columns. */
export interface Predicate { column: string; op: "point" | "range"; range_pct: number }

export interface QueryShape {
  op: "point" | "range";
  range_pct: number;
  partition_filter: boolean;
  /** Predicates on named columns, combined with AND (none: one on the key column). */
  predicates?: Predicate[];
}

export interface SimPlan {
  order_by: string[];
  curve: "none" | "z_order" | "hilbert";
  codec: { name: string; level: number | null } | null;
  bloom: string[];
  target_file_mb: number;
  rewrite: "full" | "dirty";
  query: QueryShape;
}

export interface PartitionRoi { partition: string; label: string; files: number; bytes: number; excess_scan_bytes: number; reclaim_bytes: number; roi: Ratio; dirty_bytes: number }

export interface Surgical {
  partitioned: boolean;
  partitions: number;
  selected: PartitionRoi[];
  ranking: PartitionRoi[];
  selected_files: number;
  selected_bytes: number;
  share: Ratio;
  overlap_removed: Ratio;
  deleted_rows_removed: Ratio;
  /** The sort column picked when the plan names none. */
  auto_order_by?: string[];
  files_after?: number;
}

export interface Funnel {
  column: string;
  query: QueryShape;
  stages: { stage: string; before: number; after: number }[];
  notes: string[];
  /** Each named column's own pruning: the share of the data its zone maps leave. */
  predicates?: { column: string; op: "point" | "range"; range_pct: number; zone_maps_before: Ratio; zone_maps_after: Ratio }[];
  /** Delete files read beside the data kept (bytes before and after the plan). */
  deletes?: { files: number; bytes: number; before: number; after: number };
}

/** One plan the recommendation weighed (Rust `Candidate`). */
export interface AutoCandidate {
  plan: SimPlan;
  /** The plan in a few words: `ORDER BY ts · Bloom(user_id) · surgical`. */
  summary: string;
  read_before: number;
  read_after: number;
  rewrite_bytes: number;
  payback_queries: number | null;
}

/** The recommended plan and how it was chosen (Rust `AutoPlan`, without its projection and script). */
export interface AutoPlan {
  query: QueryShape;
  keys: { column: string; source: KeySource | null }[];
  dialect: string;
  plan: SimPlan | null;
  /** The best candidates, the chosen one first (at most three). */
  top: AutoCandidate[];
  evaluated: number;
  script_note?: string;
  /** Why there is no plan. */
  reason?: string;
  assumptions: string[];
  reason_code?: Coded;
  assumption_codes?: Coded[];
}

/** A planner's sentence by its stable code, with the values in it. */
export interface Coded { code: string; params?: Record<string, string> }

export interface Layout { files: number; units: number; data_bytes: number; metadata_bytes: number; footer_requests: number }

export interface ColumnProjection {
  field_id: number;
  path: string;
  bytes_before: number;
  bytes_after: number;
  gamma: Ratio;
  ebsf_before: Ratio | null;
  ebsf_after: Ratio | null;
  sort_position: number | null;
  bloom: boolean;
  intra_ebsf_before?: Ratio | null;
  intra_ebsf_after?: Ratio | null;
}

export interface Projection {
  plan: SimPlan;
  basis: "estimated" | "measured";
  before: Layout;
  after: Layout;
  freed: { dead_column_bytes: number; deleted_row_bytes: number; delete_file_bytes: number; orphan_bytes: number; historical_bytes: number; total_bytes: number };
  columns: ColumnProjection[];
  rewrite_bytes: number;
  scan_bytes_before: number | null;
  scan_bytes_after: number | null;
  payback_queries: number | null;
  payback_note: string | null;
  notes: string[];
  surgical?: Surgical;
  funnel?: Funnel;
  assumptions?: Assumption[];
  note_codes?: Coded[];
}

export interface SampleReport { sampled_files: number; sampled_row_groups: number; sample_rows: number; sample_wire_bytes: number; bloom_bytes: number }

export interface ColumnDiff {
  path: string;
  before_bytes: number | null;
  after_bytes: number | null;
  delta_bytes: number;
  before_ebsf: Ratio | null;
  after_ebsf: Ratio | null;
  ebsf_delta: Ratio | null;
  /** EBSF inside partitions, when either side is partitioned. */
  before_intra_ebsf?: Ratio | null;
  after_intra_ebsf?: Ratio | null;
  intra_ebsf_delta?: Ratio | null;
}

export interface DiffSide { dataset: Overview["dataset"]; health_score: number; assessed: boolean; totals: Totals }

export interface DiffReport {
  before: DiffSide;
  after: DiffSide;
  delta: { health_score: number; active_data_bytes: number; active_data_files: number; rows: number; delete_bytes: number; historical_bytes: number; orphan_bytes: number; dead_column_bytes: number };
  columns: ColumnDiff[];
  resolved: string[];
  introduced: string[];
  persisting: string[];
  warnings: Warning[];
  /** Each warning's text by its code; null for one an older version worded. */
  warning_codes?: (Coded | null)[];
  /** Who made it worse: the writers and partitions of the files added. */
  attribution?: Attribution | null;
}

/** A writer's or partition's part in a cause. */
export interface Share { name: string; files: number; bytes: number; share: Ratio }

export interface Cause {
  metric: "small_files" | "key_overlap" | "delete_ratio" | "wasted_bytes";
  column?: string;
  before: Ratio;
  after: Ratio;
  files: number;
  bytes: number;
  writers: Share[];
  partitions: Share[];
}

export interface Attribution {
  added_files: number;
  added_bytes: number;
  removed_files: number;
  removed_bytes: number;
  added_delete_files: number;
  added_delete_bytes: number;
  causes: Cause[];
  sampled?: boolean;
  note?: string;
}

/** One writer or partition across a history (Rust `Trend`). */
export interface Trend { name: string; small_files: (number | null)[]; bytes: (number | null)[]; growing: boolean }

/** Writers and partitions over a history of snapshots (Rust `HistoryTrend`). */
export interface HistoryTrend { snapshots: number; summarized: number; writers: Trend[]; partitions: Trend[]; growing_writers: string[] }

export interface Busy { kind: string; phase: string | null; generation: number; label: string; elapsed_ms: number; requests: number; wire_bytes: number }

export interface QueryResult { columns: string[]; types: string[]; rows: unknown[][]; truncated: boolean; elapsed_ms: number }

export interface Drawer { id: string | null; title: string; sql: string; result: QueryResult | null; error: ErrorInfo | null }

export type ViewName = "overview" | "findings" | "columns" | "partitions" | "skyline" | "forensics" | "simulator" | "diff" | "history";

export type Scope =
  | { kind: "all" }
  | { kind: "dirty" }
  | { kind: "partition"; value: string }
  | { kind: "writer"; value: string }
  | { kind: "recent_hours"; value: number };

export interface ScopeSummary { scope: Scope; files: number; bytes: number; rows: number; share: Ratio; dirty_files: number; dirty_bytes: number }
export interface ScopeChoice { scope: Scope; label: string; files: number; bytes: number; dirty_bytes: number; rules?: string[] }

export interface Hotspot { partition: string; label: string; rules: string[]; columns: string[]; files: number; bytes: number }

export interface Assumption { key: string; value: string; measured: boolean; code?: Coded; }
export interface ScopeChoices { dirty: ScopeChoice | null; partitions: ScopeChoice[]; partition_count: number; writers: ScopeChoice[]; recent: ScopeChoice[] }

export interface WriterCohort {
  writer: string;
  files: number;
  bytes: number;
  share: Ratio;
  rows: number;
  median_unit_bytes: number | null;
  codecs: string[];
  encodings: string[];
  plain_ratio: Ratio | null;
  page_index_ratio: Ratio | null;
  bloom_ratio: Ratio | null;
  ebsf: Ratio | null;
  first_mtime_ms: number | null;
  last_mtime_ms: number | null;
  dirty_bytes: number;
}

export interface TimeBucket { start_ms: number; end_ms: number; commits: number; operations: Record<string, number>; files: number; bytes: number }

export interface Forensics {
  key_column: string | null;
  cohorts: WriterCohort[];
  commits: { snapshots: number; first_ms: number | null; last_ms: number | null; operations: Record<string, number>; median_interval_ms: number | null; p10_interval_ms: number | null; peak_commits_per_hour: number; micro_commit_storm: boolean } | null;
  timeline: TimeBucket[];
  timeline_basis: string;
  pinned: { name: string; snapshot_id: number; timestamp_ms: number | null; age_ms: number | null }[];
  historical_bytes: number;
  /** Bytes pinned exclusively by non-main Iceberg refs (branches/tags). */
  ref_pinned_bytes?: number;
  /** The cohorts are of a sample (a table modelled from its manifests). */
  writers_sampled?: boolean;
}

export interface FragmentCell { fragment_id: number; partition: string | null; rows: number; deleted_rows: number; delete_ratio: Ratio; data_files: number; data_bytes: number; tombstoned_bytes: number; columns: number; index_covered: boolean | null; file_versions?: string[]; structural_encodings?: Record<string, number> }

export interface FragmentMatrix {
  fragments: FragmentCell[];
  fragment_count: number;
  indices: { name: string; kind: string; columns: string[]; covered_fragments: number; uncovered_fragments: number; coverage: Ratio; size_bytes: number | null; vector: boolean; covered_rows: number | null; uncovered_rows: number | null; uncovered_bytes: number | null }[];
  deleted_rows: number;
  rows: number;
  tombstoned_bytes: number;
}

export interface State {
  revision: number;
  view: ViewName;
  dataset: Overview | null;
  source: string | null;
  column: string | null;
  sortable_columns: string[];
  plan: SimPlan;
  /** The user chose the plan in view (it is not the untouched default). */
  planned: boolean;
  /** The table's queries, one per line, as typed. */
  queries: string;
  /** The plan's query as the CLI spells it. */
  query_text: string;
  projection: Projection | null;
  sample: SampleReport | null;
  diff: DiffReport | null;
  /** The file of measured reads the proof uses. */
  measured: string | null;
  diff_paths: [string | null, string | null];
  busy: Busy[];
  last_error: ErrorInfo | null;
  drawer: Drawer | null;
  partial: boolean;
  dry_run: { source: string; estimate: DryRunEstimate } | null;
  scan_options: ScanRequest;
  /** The dataset came from a scan (not a `.corecut`): Re-scan reads it again. */
  can_rescan: boolean;
  scope: Scope;
  scope_summary: ScopeSummary | null;
  scope_choices: ScopeChoices | null;
  /** A scan's orphan listing is still running behind the shown dataset. */
  reconciling: boolean;
  /** When the open snapshot was taken. */
  snapshot_at_ms?: number | null;
  opened: number;
  /** Vector columns by path, as `float[64]`. */
  vector_types: Record<string, string>;
}

export interface DryRunEstimate {
  objects_listed: number;
  files_to_probe: number;
  metadata_objects: number;
  estimated_requests: number;
  estimated_wire_bytes: number;
}

/** The advanced scan options (Rust `ScanRequest`). */
export interface ScanRequest {
  max_requests: number | null;
  max_transfer_mb: number | null;
  dry_run: boolean;
  metadata: string | null;
  rewrite_prefixes: string[];
  orphan_grace_hours: number | null;
  skip_orphans: boolean;
  endpoint: string | null;
  path_style: boolean;
  anonymous: boolean;
  region: string | null;
  profile: string | null;
  /** A folder that keeps a snapshot of every scan (the History page). */
  history_dir?: string | null;
  /** Query keys (column paths); empty: the table's own, else its layout. */
  keys?: string[];
  /** Read a directory with a `_delta_log/` as plain Parquet files. */
  as_parquet?: boolean;
  /** Read every data file's footer, however large the table. */
  full_footers?: boolean;
}

/** One snapshot of a history folder (Rust `HistoryEntry`). */
export interface HistoryEntry {
  path: string;
  created_at_ms: number;
  dataset_ids: string[];
  location?: string | null;
  format?: string | null;
  redaction: string;
  health_score: number;
  assessed: boolean;
  partial: boolean;
  totals: Totals;
  findings: [string, Finding["severity"]][];
  reclaimable_bytes?: number;
  affected_bytes?: number;
  surplus_files?: number;
  max_severity?: Finding["severity"] | null;
  top_title?: string | null;
  size: number;
}

/** Latest snapshot per dataset ranked by waste (Rust `RankedDataset`). */
export interface RankedDataset {
  dataset_id: string;
  label: string;
  location: string | null;
  format: string | null;
  path: string;
  created_at_ms: number;
  snapshots: number;
  health_score: number;
  assessed: boolean;
  partial: boolean;
  totals: Totals;
  reclaimable_bytes: number;
  affected_bytes: number;
  surplus_files: number;
  max_severity: Finding["severity"] | null;
  top_title: string | null;
}

export interface ChunkView {
  file_id: number;
  path: string;
  unit_ordinal: number;
  row_count: number;
  compressed_bytes: number;
  min_rank: number | null;
  max_rank: number | null;
  x0: number | null;
  x1: number | null;
  min_display?: string;
  max_display?: string;
  writer: string | null;
}

export interface ColumnPhysics {
  column: ColumnStats;
  overlap: Overlap;
  skyline: { buckets: number[]; x_min: number; x_max: number; empty: boolean; degenerate: boolean };
  chunks: ChunkView[];
  widest: ChunkView[];
  page_index_ratio: Ratio | null;
  bloom_ratio: Ratio | null;
  /** Lance 2.1+: bytes per structural encoding (mini-block, full-zip, …). */
  structural_encodings?: Record<string, number>;
}

/** What one query reads (`QueryReads` in Rust). */
export interface QueryReads {
  files: number;
  units: number;
  bytes: number;
  /** Bytes a query without conditions reads. */
  total_bytes: number;
  delete_bytes: number;
  /** Columns whose condition skipped nothing. */
  unpruned: string[];
  basis: string;
  /** Lance: bytes each further matching row adds. */
  row_bytes?: number;
  /** Requests, for rows fetched by position. */
  requests?: number;
  /** A training batch: what its own rows hold. */
  needed_bytes?: number;
}

/** What is wrong with a training batch, and what would change it. */
export interface BatchAdvice {
  verdict: "good" | "bytes" | "requests";
  options: { change: "blocks" | "columns" | "copy"; text: string; bytes: number; requests?: number }[];
}

/** One query: what it reads now and, with a plan, after (`QueryView` in Rust). */
export interface QueryView {
  text: string;
  reads: QueryReads | null;
  predicted?: QueryReads | null;
  /** Why a number is missing: English, and its stable code. */
  reason?: string;
  reason_code?: string;
  batch?: BatchAdvice;
}

/** One line of the queries as typed: what it reads, or what is wrong with it. */
export interface QueryLine { line: number; text: string; error: string | null; view: QueryView | null }

/** What a plan does for the queries; the one payback number of the app. */
export interface PlanEffect {
  queries: QueryView[];
  rewrite_bytes: number;
  saved_bytes: number;
  /** Rounds of the queries until the rewrite's bytes are saved. */
  payback_queries: number | null;
  known: number;
}

export type Verdict = "delivered" | "partly" | "not_delivered" | "unchanged" | "worse" | "less" | "more" | "unknown";

/** One query of a proof (`ProofQuery` in Rust). */
export interface ProofQuery {
  text: string;
  before_bytes: number | null;
  predicted_bytes: number | null;
  after_bytes: number | null;
  times_less: number | null;
  verdict: Verdict;
  measured: boolean;
  before: QueryReads | null;
  after: QueryReads | null;
  reason?: string;
  reason_code?: string;
}

export interface Integrity {
  rows_before: number | null;
  rows_after: number | null;
  rows_match: boolean | null;
  columns_missing: string[];
  columns_added: string[];
  columns_retyped: string[];
  note?: string;
  note_codes?: string[];
}

/** What a rewrite delivered (`Proof` in Rust). */
export interface Proof {
  queries: ProofQuery[];
  integrity: Integrity;
  prediction_ok: boolean | null;
  passed: boolean;
  basis_notes: { code: string; text: string }[];
}

/** Small files per partition per time bucket (`PartitionHeat` in Rust). */
export interface PartitionHeat {
  /** A file under this size is small. */
  small_bytes: number;
  /** Each bucket's start (ms); each is `bucket_ms` long. */
  buckets: number[];
  bucket_ms: number;
  /** The partitions shown, most small files first. */
  partitions: { partition: string; label: string; files: number }[];
  /** Partitions holding a small file, shown or not. */
  partition_count: number;
  /** The non-empty cells: partition and bucket indices. */
  cells: { p: number; b: number; files: number; bytes: number }[];
}

/** What a drag carries between the pages (`dragValue`). */
export type DragItem = { kind: "column"; path: string; field_id: number } | { kind: "partition"; value: string; label: string };
