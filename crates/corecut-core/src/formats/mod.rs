//! Format parsers. Each turns probe results into rows of the unified model.

use std::collections::{BTreeMap, BTreeSet};

use crate::keycodec::KeyKind;
use crate::model::FieldRow;

pub mod delta;
pub mod iceberg;
pub mod lance;
pub mod manifest_stats;
pub mod parquet;

/// Ids from this value on are made up from a column path.
const SYNTHETIC_BASE: i32 = 1_000_000;

/// Assigns stable field ids by column path when a format has none, and keeps
/// the first description seen for each field.
#[derive(Debug, Default)]
pub struct FieldRegistry {
    by_path: BTreeMap<String, i32>,
    rows: BTreeMap<i32, FieldRow>,
    next_synthetic: i32,
}

impl FieldRegistry {
    /// Register a field. `explicit_id` (Iceberg/Lance) wins; otherwise the
    /// path decides. Returns the field id.
    pub fn register(&mut self, explicit_id: Option<i32>, mut row: FieldRow) -> i32 {
        let id = match explicit_id {
            Some(id) => id,
            None => match self.by_path.get(&row.path) {
                Some(id) => *id,
                None => {
                    // Synthetic ids start high to avoid clashing with explicit ones.
                    let id = SYNTHETIC_BASE + self.next_synthetic;
                    self.next_synthetic += 1;
                    id
                }
            },
        };
        self.by_path.entry(row.path.clone()).or_insert(id);
        row.field_id = id;
        self.rows.entry(id).or_insert(row);
        id
    }

    pub fn get(&self, id: i32) -> Option<&FieldRow> {
        self.rows.get(&id)
    }

    /// Every registered field id.
    pub fn ids(&self) -> BTreeSet<i32> {
        self.rows.keys().copied().collect()
    }

    /// Adds bytes of a column that has no chunk in some data files.
    pub fn add_extra_bytes(&mut self, id: i32, bytes: u64) {
        if let Some(r) = self.rows.get_mut(&id) {
            r.extra_bytes += bytes;
        }
    }

    /// Marks a field as dropped from the current schema.
    pub fn mark_tombstoned(&mut self, id: i32) {
        if let Some(r) = self.rows.get_mut(&id) {
            r.is_tombstoned = true;
        }
    }

    /// Whether `id` came from a file or table schema (not made up from a path).
    pub fn is_explicit(id: i32) -> bool {
        id < SYNTHETIC_BASE
    }

    pub fn id_for_path(&self, path: &str) -> Option<i32> {
        self.by_path.get(path).copied()
    }

    pub fn into_rows(self) -> Vec<FieldRow> {
        self.rows.into_values().collect()
    }
}

/// A field row with defaults filled in.
pub fn field_row(
    name: &str,
    path: &str,
    physical: &str,
    logical: Option<String>,
    kind: KeyKind,
) -> FieldRow {
    FieldRow {
        field_id: 0,
        name: name.to_string(),
        path: path.to_string(),
        physical_type: physical.to_string(),
        logical_type: logical,
        is_system_lineage: false,
        is_tombstoned: false,
        key_kind: kind,
        extra_bytes: 0,
    }
}
