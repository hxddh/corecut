//! Format parsers. Each turns probe results into rows of the unified model.

use std::collections::BTreeMap;

use crate::keycodec::KeyKind;
use crate::model::FieldRow;

pub mod iceberg;
pub mod lance;
pub mod parquet;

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
                    let id = 1_000_000 + self.next_synthetic;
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
    }
}
