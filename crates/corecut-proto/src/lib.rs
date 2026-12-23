//! Hand-maintained `prost` messages for the subset of the Lance file and table
//! formats that Corecut reads.
//!
//! Field numbers are taken from the upstream generated code of `lance-file`
//! and `lance-table` 15.0.0 (`pb/lance.file.rs`, `pb/lance.file.v2.rs`,
//! `pb/lance.table.rs`). Sub-messages Corecut does not interpret (page
//! encodings, index details, fragment trees, overlays) are kept as opaque
//! bytes: a length-delimited message decodes as `bytes` on the wire, so the
//! data stays available without pulling the full encoding schema in.
//!
//! No build script and no `protoc` are involved.

/// `lance.file` (file format v1 and the schema shared with the table format).
pub mod file {
    use std::collections::HashMap;

    /// `lance.file.FileDescriptor`: global buffer 0 of a v2 file.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct FileDescriptor {
        #[prost(message, optional, tag = "1")]
        pub schema: Option<Schema>,
        #[prost(uint64, tag = "2")]
        pub length: u64,
    }

    /// `lance.file.Schema`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Schema {
        #[prost(message, repeated, tag = "1")]
        pub fields: Vec<Field>,
        #[prost(map = "string, bytes", tag = "5")]
        pub metadata: HashMap<String, Vec<u8>>,
    }

    /// `lance.file.Metadata`: the metadata block of a v1 (0.1 / 0.2) file.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Metadata {
        #[prost(uint64, tag = "1")]
        pub manifest_position: u64,
        #[prost(int32, repeated, tag = "2")]
        pub batch_offsets: Vec<i32>,
        #[prost(uint64, tag = "3")]
        pub page_table_position: u64,
        /// `StatisticsMetadata`, kept opaque.
        #[prost(bytes = "vec", optional, tag = "5")]
        pub statistics: Option<Vec<u8>>,
    }

    /// `lance.file.Dictionary`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Dictionary {
        #[prost(int64, tag = "1")]
        pub offset: i64,
        #[prost(int64, tag = "2")]
        pub length: i64,
    }

    /// `lance.file.Field`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Field {
        /// `Field.Type`: 0 parent, 1 repeated, 2 leaf.
        #[prost(int32, tag = "1")]
        pub r#type: i32,
        #[prost(string, tag = "2")]
        pub name: String,
        #[prost(int32, tag = "3")]
        pub id: i32,
        #[prost(int32, tag = "4")]
        pub parent_id: i32,
        #[prost(string, tag = "5")]
        pub logical_type: String,
        #[prost(bool, tag = "6")]
        pub nullable: bool,
        #[prost(int32, tag = "7")]
        pub encoding: i32,
        #[prost(message, optional, tag = "8")]
        pub dictionary: Option<Dictionary>,
        #[prost(string, tag = "9")]
        pub extension_name: String,
        #[prost(map = "string, bytes", tag = "10")]
        pub metadata: HashMap<String, Vec<u8>>,
        #[prost(bool, tag = "12")]
        pub unenforced_primary_key: bool,
    }

    /// `Field.Type` values.
    pub mod field_type {
        pub const PARENT: i32 = 0;
        pub const REPEATED: i32 = 1;
        pub const LEAF: i32 = 2;
    }
}

/// `lance.file.v2` (file format 2.x).
pub mod file2 {
    /// `lance.file.v2.ColumnMetadata`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct ColumnMetadata {
        /// `Encoding`, kept opaque.
        #[prost(bytes = "vec", optional, tag = "1")]
        pub encoding: Option<Vec<u8>>,
        #[prost(message, repeated, tag = "2")]
        pub pages: Vec<Page>,
        #[prost(uint64, repeated, tag = "3")]
        pub buffer_offsets: Vec<u64>,
        #[prost(uint64, repeated, tag = "4")]
        pub buffer_sizes: Vec<u64>,
    }

    /// `lance.file.v2.ColumnMetadata.Page`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Page {
        #[prost(uint64, repeated, tag = "1")]
        pub buffer_offsets: Vec<u64>,
        #[prost(uint64, repeated, tag = "2")]
        pub buffer_sizes: Vec<u64>,
        #[prost(uint64, tag = "3")]
        pub length: u64,
        /// `Encoding`, kept opaque.
        #[prost(bytes = "vec", optional, tag = "4")]
        pub encoding: Option<Vec<u8>>,
        #[prost(uint64, tag = "5")]
        pub priority: u64,
    }

    /// `lance.file.v2.Encoding` with only the direct form decoded; used by
    /// the corpus generator to emit structurally valid metadata.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct DirectEncoding {
        #[prost(bytes = "vec", tag = "1")]
        pub encoding: Vec<u8>,
    }

    /// Wrapper for the `Encoding.location` oneof, direct arm only (tag 2).
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Encoding {
        #[prost(message, optional, tag = "2")]
        pub direct: Option<DirectEncoding>,
    }

    /// `google.protobuf.Any`: a direct encoding's bytes are one, naming
    /// the encoding message (`…lance.encodings21.PageLayout` for the
    /// structural encodings of file format 2.1+, `…ArrayEncoding` before).
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Any {
        #[prost(string, tag = "1")]
        pub type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        pub value: Vec<u8>,
    }

    /// `lance.encodings21.PageLayout` (checked against lance-encoding 15): the `layout` oneof, each arm kept
    /// opaque (only which arm is set is read).
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct PageLayout {
        #[prost(bytes = "vec", optional, tag = "1")]
        pub mini_block_layout: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "2")]
        pub constant_layout: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "3")]
        pub full_zip_layout: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "4")]
        pub blob_layout: Option<Vec<u8>>,
    }

    /// `lance.encodings23.PlanarLayout` (file format 2.3): only its values'
    /// codec.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct PlanarLayout {
        #[prost(message, optional, tag = "2")]
        pub values: Option<ValuePlane>,
    }

    /// `lance.encodings23.ValuePlane`: which codec is set.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct ValuePlane {
        #[prost(bytes = "vec", optional, tag = "1")]
        pub chunked: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "2")]
        pub zipped: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "3")]
        pub constant: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "4")]
        pub none: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "5")]
        pub indexed: Option<Vec<u8>>,
    }
}

/// `lance.table` (table format).
pub mod table {
    use std::collections::HashMap;

    /// `lance.table.Manifest`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Manifest {
        #[prost(message, repeated, tag = "1")]
        pub fields: Vec<super::file::Field>,
        #[prost(message, repeated, tag = "2")]
        pub fragments: Vec<DataFragment>,
        #[prost(uint64, tag = "3")]
        pub version: u64,
        #[prost(uint64, tag = "4")]
        pub version_aux_data: u64,
        #[prost(map = "string, bytes", tag = "5")]
        pub schema_metadata: HashMap<String, Vec<u8>>,
        #[prost(uint64, optional, tag = "6")]
        pub index_section: Option<u64>,
        #[prost(message, optional, tag = "7")]
        pub timestamp: Option<Timestamp>,
        #[prost(string, tag = "8")]
        pub tag: String,
        #[prost(uint64, tag = "9")]
        pub reader_feature_flags: u64,
        #[prost(uint64, tag = "10")]
        pub writer_feature_flags: u64,
        #[prost(uint32, optional, tag = "11")]
        pub max_fragment_id: Option<u32>,
        #[prost(string, tag = "12")]
        pub transaction_file: String,
        #[prost(message, optional, tag = "13")]
        pub writer_version: Option<WriterVersion>,
        #[prost(uint64, tag = "14")]
        pub next_row_id: u64,
        #[prost(message, optional, tag = "15")]
        pub data_format: Option<DataStorageFormat>,
        #[prost(map = "string, string", tag = "16")]
        pub config: HashMap<String, String>,
        #[prost(message, repeated, tag = "18")]
        pub base_paths: Vec<BasePath>,
        #[prost(map = "string, string", tag = "19")]
        pub table_metadata: HashMap<String, String>,
        #[prost(string, optional, tag = "20")]
        pub branch: Option<String>,
        /// `FragmentTree`, kept opaque; presence alone matters to Corecut.
        #[prost(bytes = "vec", optional, tag = "22")]
        pub fragment_tree: Option<Vec<u8>>,
        #[prost(uint64, optional, tag = "23")]
        pub transaction_section: Option<u64>,
        #[prost(int32, optional, tag = "24")]
        pub max_allocated_field_id: Option<i32>,
    }

    /// `google.protobuf.Timestamp`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Timestamp {
        #[prost(int64, tag = "1")]
        pub seconds: i64,
        #[prost(int32, tag = "2")]
        pub nanos: i32,
    }

    /// `lance.table.Manifest.WriterVersion`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct WriterVersion {
        #[prost(string, tag = "1")]
        pub library: String,
        #[prost(string, tag = "2")]
        pub version: String,
    }

    /// `lance.table.Manifest.DataStorageFormat`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct DataStorageFormat {
        #[prost(string, tag = "1")]
        pub file_format: String,
        #[prost(string, tag = "2")]
        pub version: String,
    }

    /// `lance.table.BasePath`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct BasePath {
        #[prost(uint32, tag = "1")]
        pub id: u32,
        #[prost(string, optional, tag = "2")]
        pub name: Option<String>,
        /// When true, files live under `data/`, `_deletions/`, … below `path`.
        #[prost(bool, tag = "3")]
        pub is_dataset_root: bool,
        #[prost(string, tag = "4")]
        pub path: String,
    }

    /// `lance.table.DataFragment`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct DataFragment {
        #[prost(uint64, tag = "1")]
        pub id: u64,
        #[prost(message, repeated, tag = "2")]
        pub files: Vec<DataFile>,
        #[prost(message, optional, tag = "3")]
        pub deletion_file: Option<DeletionFile>,
        #[prost(uint64, tag = "4")]
        pub physical_rows: u64,
        /// `DataOverlayFile`, kept opaque.
        #[prost(bytes = "vec", repeated, tag = "11")]
        pub overlays: Vec<Vec<u8>>,
        #[prost(map = "string, string", tag = "16")]
        pub metadata: HashMap<String, String>,
    }

    /// `lance.table.DataFile`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct DataFile {
        #[prost(string, tag = "1")]
        pub path: String,
        /// Field ids. `-2` tombstoned, `-3/-4/-5` hidden row lineage columns.
        #[prost(int32, repeated, tag = "2")]
        pub fields: Vec<i32>,
        /// One per field (v2 files); `-1` for fields without a top-level column.
        #[prost(int32, repeated, tag = "3")]
        pub column_indices: Vec<i32>,
        #[prost(uint32, tag = "4")]
        pub file_major_version: u32,
        #[prost(uint32, tag = "5")]
        pub file_minor_version: u32,
        /// 0 means unknown.
        #[prost(uint64, tag = "6")]
        pub file_size_bytes: u64,
        #[prost(uint32, optional, tag = "7")]
        pub base_id: Option<u32>,
        /// File size minus the position of global buffer 0; 0 means unknown.
        #[prost(uint64, tag = "8")]
        pub file_metadata_size_bytes: u64,
    }

    /// `lance.table.DeletionFile`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct DeletionFile {
        /// 0 = ARROW_ARRAY (`.arrow`), 1 = BITMAP (`.bin`).
        #[prost(int32, tag = "1")]
        pub file_type: i32,
        #[prost(uint64, tag = "2")]
        pub read_version: u64,
        #[prost(uint64, tag = "3")]
        pub id: u64,
        #[prost(uint64, tag = "4")]
        pub num_deleted_rows: u64,
        #[prost(string, optional, tag = "5")]
        pub path: Option<String>,
        #[prost(uint32, optional, tag = "7")]
        pub base_id: Option<u32>,
        #[prost(bytes = "vec", optional, tag = "8")]
        pub inline: Option<Vec<u8>>,
    }

    /// `lance.table.IndexSection`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct IndexSection {
        #[prost(message, repeated, tag = "1")]
        pub indices: Vec<IndexMetadata>,
    }

    /// `lance.table.UUID`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Uuid {
        #[prost(bytes = "vec", tag = "1")]
        pub uuid: Vec<u8>,
    }

    /// `lance.table.IndexMetadata`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct IndexMetadata {
        #[prost(message, optional, tag = "1")]
        pub uuid: Option<Uuid>,
        #[prost(int32, repeated, tag = "2")]
        pub fields: Vec<i32>,
        #[prost(string, tag = "3")]
        pub name: String,
        #[prost(uint64, tag = "4")]
        pub dataset_version: u64,
        /// Portable roaring bitmap of covered fragment ids.
        #[prost(bytes = "vec", tag = "5")]
        pub fragment_bitmap: Vec<u8>,
        /// `google.protobuf.Any`, kept opaque.
        #[prost(bytes = "vec", optional, tag = "6")]
        pub index_details: Option<Vec<u8>>,
        #[prost(int32, optional, tag = "7")]
        pub index_version: Option<i32>,
        #[prost(uint64, optional, tag = "8")]
        pub created_at: Option<u64>,
        #[prost(uint32, optional, tag = "9")]
        pub base_id: Option<u32>,
        #[prost(message, repeated, tag = "10")]
        pub files: Vec<ExternalFile>,
        #[prost(int32, repeated, tag = "11")]
        pub covering_fields: Vec<i32>,
    }

    /// `lance.table.ExternalFile`.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct ExternalFile {
        #[prost(string, tag = "1")]
        pub path: String,
        #[prost(uint64, tag = "2")]
        pub offset: u64,
        #[prost(uint64, tag = "3")]
        pub size: u64,
    }
}

/// Reserved field ids in `DataFile.fields`.
pub mod field_ids {
    /// Must never be stored; treated as invalid.
    pub const UNSET: i32 = -1;
    /// A dropped column whose bytes are still in the file.
    pub const TOMBSTONE: i32 = -2;
    /// `_rowid`.
    pub const ROW_ID: i32 = -3;
    /// `_row_created_at_version`.
    pub const ROW_CREATED_AT_VERSION: i32 = -4;
    /// `_row_last_updated_at_version`.
    pub const ROW_LAST_UPDATED_AT_VERSION: i32 = -5;

    /// Whether `id` is one of the hidden row lineage columns.
    pub fn is_system_lineage(id: i32) -> bool {
        matches!(
            id,
            ROW_ID | ROW_CREATED_AT_VERSION | ROW_LAST_UPDATED_AT_VERSION
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn opaque_submessage_round_trips_as_bytes() {
        let enc = file2::Encoding {
            direct: Some(file2::DirectEncoding {
                encoding: vec![1, 2, 3],
            }),
        };
        let page = file2::Page {
            buffer_offsets: vec![0],
            buffer_sizes: vec![10],
            length: 5,
            encoding: Some(enc.encode_to_vec()),
            priority: 0,
        };
        let decoded = file2::Page::decode(page.encode_to_vec().as_slice()).unwrap();
        let inner = file2::Encoding::decode(decoded.encoding.unwrap().as_slice()).unwrap();
        assert_eq!(inner.direct.unwrap().encoding, vec![1, 2, 3]);
    }

    #[test]
    fn lineage_ids() {
        assert!(field_ids::is_system_lineage(-3));
        assert!(field_ids::is_system_lineage(-5));
        assert!(!field_ids::is_system_lineage(field_ids::TOMBSTONE));
    }
}
