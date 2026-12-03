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
  health_score: number;
  totals: Totals;
  findings: Finding[];
  columns: ColumnStats[];
  reclaimable: { orphan_bytes: number; historical_bytes: number; dead_column_bytes: number; total_bytes: number };
  warnings: Warning[];
}

export interface SimPlan {
  order_by: string[];
  curve: "none" | "z_order" | "hilbert";
  codec: { name: string; level: number | null } | null;
  bloom: string[];
  target_file_mb: number;
}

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
}

export interface DiffReport {
  before: { dataset: Overview["dataset"]; health_score: number; totals: Totals };
  after: { dataset: Overview["dataset"]; health_score: number; totals: Totals };
  delta: { health_score: number; active_data_bytes: number; active_data_files: number; rows: number; delete_bytes: number; historical_bytes: number; orphan_bytes: number; dead_column_bytes: number };
  columns: ColumnDiff[];
  resolved: string[];
  introduced: string[];
  persisting: string[];
  warnings: Warning[];
}

export interface Busy { kind: string; generation: number; label: string; elapsed_ms: number; requests: number; wire_bytes: number }

export interface QueryResult { columns: string[]; types: string[]; rows: unknown[][]; truncated: boolean; elapsed_ms: number }

export interface Drawer { id: string | null; title: string; sql: string; result: QueryResult | null; error: ErrorInfo | null }

export type ViewName = "overview" | "skyline" | "simulator" | "diff";

export interface State {
  revision: number;
  view: ViewName;
  dataset: Overview | null;
  source: string | null;
  column: string | null;
  sortable_columns: string[];
  plan: SimPlan;
  projection: Projection | null;
  sample: SampleReport | null;
  diff: DiffReport | null;
  diff_paths: [string | null, string | null];
  busy: Busy[];
  last_error: ErrorInfo | null;
  drawer: Drawer | null;
  partial: boolean;
  dry_run: { source: string; estimate: DryRunEstimate } | null;
  scan_options: ScanRequest;
  /** The dataset came from a scan (not a `.corecut`): Re-scan reads it again. */
  can_rescan: boolean;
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
}
