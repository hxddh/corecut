//! Lance files and datasets written byte-for-byte from the format layout.

use std::collections::BTreeMap;

use corecut_proto::file::{FileDescriptor, Metadata as V1Metadata, Schema};
use corecut_proto::file2::{ColumnMetadata, DirectEncoding, Encoding, Page};
use corecut_proto::table::{
    DataFile, DataFragment, DataStorageFormat, DeletionFile, IndexMetadata, IndexSection, Manifest,
    Timestamp, Uuid,
};
use prost::Message;
use roaring::RoaringBitmap;

use crate::GenFile;

/// A generated v2 data file.
#[derive(Debug, Clone)]
pub struct V2File {
    pub bytes: Vec<u8>,
    /// File size minus the position of global buffer 0.
    pub meta_size: u64,
    /// Bytes per column index.
    pub column_bytes: Vec<u64>,
    /// File size minus `column_meta_start`.
    pub column_meta_tail: u64,
}

fn leaf(id: i32, name: &str, logical: &str) -> corecut_proto::file::Field {
    corecut_proto::file::Field {
        r#type: corecut_proto::file::field_type::LEAF,
        name: name.into(),
        id,
        parent_id: -1,
        logical_type: logical.into(),
        nullable: true,
        ..Default::default()
    }
}

/// Write a v2 file: `columns[i]` lists the page buffer sizes of column `i`.
pub fn v2_file(
    columns: &[Vec<u64>],
    rows: u64,
    schema: &[(i32, &str)],
    version: (u16, u16),
) -> V2File {
    v2_file_with_layouts(columns, rows, schema, version, &[])
}

/// The `Encoding` of a 2.1+ page with structural layout `layout`
/// (`PageLayout` arm: 1 mini-block, 2 constant, 3 full-zip, 4 blob) wrapped
/// in a `google.protobuf.Any`.
pub fn page_layout_encoding(arm: u32) -> Vec<u8> {
    use corecut_proto::file2::{Any, PageLayout};
    let some = Some(vec![0x08, 0x01]);
    let layout = PageLayout {
        mini_block_layout: (arm == 1).then(|| some.clone()).flatten(),
        constant_layout: (arm == 2).then(Vec::new),
        full_zip_layout: (arm == 3).then(|| some.clone()).flatten(),
        blob_layout: (arm == 4).then(|| some.clone()).flatten(),
    };
    let any = Any {
        type_url: "/lance.encodings21.PageLayout".into(),
        value: layout.encode_to_vec(),
    };
    Encoding {
        direct: Some(DirectEncoding {
            encoding: any.encode_to_vec(),
        }),
    }
    .encode_to_vec()
}

/// The `Encoding` of a 2.3 page: `values` is the `ValuePlane` arm (1 chunked,
/// 2 zipped, 3 constant).
pub fn planar_encoding(values: u32) -> Vec<u8> {
    use corecut_proto::file2::{Any, PlanarLayout, ValuePlane};
    let on = |arm: u32| (values == arm).then(|| vec![0x08, 0x01]);
    let layout = PlanarLayout {
        values: Some(ValuePlane {
            chunked: on(1),
            zipped: on(2),
            constant: on(3),
            ..Default::default()
        }),
    };
    let any = Any {
        type_url: "/lance.encodings23.PlanarLayout".into(),
        value: layout.encode_to_vec(),
    };
    Encoding {
        direct: Some(DirectEncoding {
            encoding: any.encode_to_vec(),
        }),
    }
    .encode_to_vec()
}

/// [`v2_file`] whose column `i` pages are written with the `PageLayout`
/// arm `layouts[i]` (see [`page_layout_encoding`]); columns past the end of
/// `layouts` get an opaque 2.0-style encoding.
pub fn v2_file_with_layouts(
    columns: &[Vec<u64>],
    rows: u64,
    schema: &[(i32, &str)],
    version: (u16, u16),
    layouts: &[u32],
) -> V2File {
    let mut out = Vec::new();
    let legacy = Encoding {
        direct: Some(DirectEncoding {
            encoding: vec![0x08, 0x01],
        }),
    }
    .encode_to_vec();
    let mut metas = Vec::new();
    let mut column_bytes = Vec::new();
    for (ci, pages) in columns.iter().enumerate() {
        let enc = layouts
            .get(ci)
            .map_or_else(|| legacy.clone(), |a| page_layout_encoding(*a));
        let mut page_msgs = Vec::new();
        for size in pages {
            let off = out.len() as u64;
            out.extend(std::iter::repeat_n(ci as u8, *size as usize));
            page_msgs.push(Page {
                buffer_offsets: vec![off],
                buffer_sizes: vec![*size],
                length: rows / pages.len().max(1) as u64,
                encoding: Some(enc.clone()),
                priority: 0,
            });
        }
        column_bytes.push(pages.iter().sum());
        metas.push(ColumnMetadata {
            encoding: Some(legacy.clone()),
            pages: page_msgs,
            buffer_offsets: vec![],
            buffer_sizes: vec![],
        });
    }
    // Global buffer 0: the file descriptor.
    let gb0_pos = out.len() as u64;
    let fd = FileDescriptor {
        schema: Some(Schema {
            fields: schema.iter().map(|(id, n)| leaf(*id, n, "int64")).collect(),
            metadata: Default::default(),
        }),
        length: rows,
    }
    .encode_to_vec();
    out.extend_from_slice(&fd);
    let column_meta_start = out.len() as u64;
    let mut cmo = Vec::new();
    for m in &metas {
        let b = m.encode_to_vec();
        cmo.push((out.len() as u64, b.len() as u64));
        out.extend_from_slice(&b);
    }
    let cmo_off = out.len() as u64;
    for (p, l) in &cmo {
        out.extend_from_slice(&p.to_le_bytes());
        out.extend_from_slice(&l.to_le_bytes());
    }
    let gbo_off = out.len() as u64;
    out.extend_from_slice(&gb0_pos.to_le_bytes());
    out.extend_from_slice(&(fd.len() as u64).to_le_bytes());
    out.extend_from_slice(&column_meta_start.to_le_bytes());
    out.extend_from_slice(&cmo_off.to_le_bytes());
    out.extend_from_slice(&gbo_off.to_le_bytes());
    out.extend_from_slice(&1u32.to_le_bytes());
    out.extend_from_slice(&(columns.len() as u32).to_le_bytes());
    out.extend_from_slice(&version.0.to_le_bytes());
    out.extend_from_slice(&version.1.to_le_bytes());
    out.extend_from_slice(b"LANC");
    let size = out.len() as u64;
    V2File {
        bytes: out,
        meta_size: size - gb0_pos,
        column_bytes,
        column_meta_tail: size - column_meta_start,
    }
}

/// Write a legacy (0.2) file. `pages[f][b]` is the page size of field `f`
/// (ids `first_field..`) in batch `b`. Returns the bytes and per-field totals.
pub fn v1_file(
    first_field: i32,
    pages: &[Vec<u64>],
    batch_rows: &[i32],
) -> (Vec<u8>, BTreeMap<i32, u64>) {
    let mut out = Vec::new();
    let mut table = Vec::new();
    let mut totals = BTreeMap::new();
    for (fi, per_batch) in pages.iter().enumerate() {
        for size in per_batch {
            let off = out.len() as i64;
            out.extend(std::iter::repeat_n(fi as u8, *size as usize));
            table.push((off, *size as i64));
        }
        totals.insert(first_field + fi as i32, per_batch.iter().sum());
    }
    let page_table_position = out.len() as u64;
    for (p, l) in table {
        out.extend_from_slice(&p.to_le_bytes());
        out.extend_from_slice(&l.to_le_bytes());
    }
    let mut offsets = vec![0i32];
    for r in batch_rows {
        offsets.push(offsets.last().copied().unwrap_or(0) + r);
    }
    let md = V1Metadata {
        manifest_position: 0,
        batch_offsets: offsets,
        page_table_position,
        statistics: None,
    }
    .encode_to_vec();
    let meta_pos = out.len() as u64;
    out.extend_from_slice(&md);
    out.extend_from_slice(&meta_pos.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&2u16.to_le_bytes());
    out.extend_from_slice(b"LANC");
    (out, totals)
}

/// Serialize a manifest file: optional index section, then the manifest,
/// then the 16-byte trailer.
pub fn manifest_file(m: &Manifest, indices: &[IndexMetadata]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut m = m.clone();
    if !indices.is_empty() {
        let pos = out.len() as u64;
        let sec = IndexSection {
            indices: indices.to_vec(),
        }
        .encode_to_vec();
        out.extend_from_slice(&(sec.len() as u32).to_le_bytes());
        out.extend_from_slice(&sec);
        m.index_section = Some(pos);
    }
    let manifest_pos = out.len() as u64;
    let body = m.encode_to_vec();
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&body);
    out.extend_from_slice(&manifest_pos.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&2u16.to_le_bytes());
    out.extend_from_slice(b"LANC");
    out
}

/// Version-2 manifest file name.
pub fn v2_manifest_name(version: u64) -> String {
    format!("_versions/{:020}.manifest", u64::MAX - version)
}

/// Options of the reference dataset.
#[derive(Debug, Clone, Copy)]
pub struct DatasetOpts {
    pub reader_flags: u64,
    pub writer_flags: u64,
    /// Use `{version}.manifest` names instead of the inverted 20-digit ones.
    pub v1_naming: bool,
    /// The index has a second segment, of its own name, covering fragment 1.
    pub delta_segment: bool,
}

impl Default for DatasetOpts {
    fn default() -> Self {
        Self {
            reader_flags: 1, // deletion files
            writer_flags: 1,
            v1_naming: false,
            delta_segment: false,
        }
    }
}

/// What the reference dataset contains.
#[derive(Debug, Clone)]
pub struct DatasetTruth {
    pub latest_version: u64,
    pub fragments: usize,
    /// Data files of the latest version.
    pub data_files: usize,
    pub hint_exact_files: u64,
    pub hint_wrong_files: u64,
    /// Bytes of the `-2` column in `data/f0-base.lance`.
    pub tombstoned_bytes: u64,
    /// Bytes of the `-3` column in `data/f0-side-b.lance`.
    pub lineage_bytes: u64,
    pub historical_data: Vec<String>,
    pub orphans: Vec<String>,
    pub recent: Vec<String>,
    pub deletion_file: String,
    pub index_uuid: String,
    pub index_dir_bytes: u64,
    pub manifests: usize,
    /// Column bytes per data file (relative path → per-column sizes).
    pub column_bytes: BTreeMap<String, Vec<u64>>,
}

fn fragment_ids(frags: &[u32]) -> Vec<u8> {
    let mut bm = RoaringBitmap::new();
    for f in frags {
        bm.insert(*f);
    }
    let mut out = Vec::new();
    bm.serialize_into(&mut out).expect("bitmap");
    out
}

/// `google.protobuf.Any` with only a type URL.
fn any(type_url: &str) -> Vec<u8> {
    #[derive(Clone, PartialEq, Message)]
    struct Any {
        #[prost(string, tag = "1")]
        type_url: String,
    }
    Any {
        type_url: type_url.into(),
    }
    .encode_to_vec()
}

/// The reference dataset (spec §10.1): 2 fragments, fragment 0 with a base
/// file carrying a `-2` tombstone, two side files (one with a `-3` lineage
/// column and a wrong metadata-size hint), a deletion file, a BTree index
/// covering only fragment 0, a historical data file, an old orphan and a
/// recent unreferenced file.
pub fn reference_dataset(opts: DatasetOpts) -> (Vec<GenFile>, DatasetTruth) {
    let v = (2u16, 1u16);
    // Pages as 2.1 writers lay out small values.
    let paged = |columns: &[Vec<u64>], rows, schema: &[(i32, &str)], v| {
        v2_file_with_layouts(columns, rows, schema, v, &vec![1; columns.len()])
    };
    let base = paged(
        &[vec![4000, 4000], vec![3000]],
        1000,
        &[(0, "id"), (1, "dropped")],
        v,
    );
    let side_a = paged(&[vec![2500]], 1000, &[(2, "score")], v);
    let side_b = paged(&[vec![1500], vec![800]], 1000, &[(3, "label")], v);
    let f1 = paged(
        &[vec![5000], vec![1000], vec![900]],
        500,
        &[(0, "id"), (2, "score"), (3, "label")],
        v,
    );
    let old = paged(
        &[vec![6000], vec![2000]],
        1000,
        &[(0, "id"), (1, "dropped")],
        v,
    );

    let df = |path: &str, f: &V2File, fields: Vec<i32>, hint: u64| DataFile {
        path: path.into(),
        column_indices: (0..fields.len() as i32).collect(),
        fields,
        file_major_version: 2,
        file_minor_version: 1,
        file_size_bytes: f.bytes.len() as u64,
        base_id: None,
        file_metadata_size_bytes: hint,
    };
    let schema_v1 = vec![leaf(0, "id", "int64"), leaf(1, "dropped", "string")];
    let schema_v3 = vec![
        leaf(0, "id", "int64"),
        leaf(2, "score", "double"),
        leaf(3, "label", "string"),
    ];
    let fmt = Some(DataStorageFormat {
        file_format: "lance".into(),
        version: "2.1".into(),
    });
    let ts = |s: i64| {
        Some(Timestamp {
            seconds: s,
            nanos: 0,
        })
    };

    let m1 = Manifest {
        fields: schema_v1.clone(),
        fragments: vec![DataFragment {
            id: 0,
            files: vec![df("old.lance", &old, vec![0, 1], old.meta_size)],
            physical_rows: 1000,
            ..Default::default()
        }],
        version: 1,
        timestamp: ts(1_700_000_000),
        reader_feature_flags: opts.reader_flags,
        writer_feature_flags: opts.writer_flags,
        data_format: fmt.clone(),
        ..Default::default()
    };
    let mut m2 = m1.clone();
    m2.version = 2;
    m2.timestamp = ts(1_700_000_100);
    let uuid = vec![0x11u8; 16];
    let index = IndexMetadata {
        uuid: Some(Uuid { uuid: uuid.clone() }),
        fields: vec![0],
        name: "id_idx".into(),
        dataset_version: 3,
        fragment_bitmap: fragment_ids(&[0]),
        index_details: Some(any("type.googleapis.com/lance.table.BTreeIndexDetails")),
        ..Default::default()
    };
    let mut indexes = vec![index];
    if opts.delta_segment {
        indexes.push(IndexMetadata {
            uuid: Some(Uuid {
                uuid: vec![0x22u8; 16],
            }),
            fragment_bitmap: fragment_ids(&[1]),
            ..indexes[0].clone()
        });
    }
    let m3 = Manifest {
        fields: schema_v3,
        fragments: vec![
            DataFragment {
                id: 0,
                files: vec![
                    df("f0-base.lance", &base, vec![0, -2], base.meta_size),
                    df("f0-side-a.lance", &side_a, vec![2], side_a.meta_size),
                    // Deliberately wrong (too small) hint: forces one gap read.
                    df("f0-side-b.lance", &side_b, vec![3, -3], 48),
                ],
                deletion_file: Some(DeletionFile {
                    file_type: 0,
                    read_version: 3,
                    id: 42,
                    num_deleted_rows: 5,
                    ..Default::default()
                }),
                physical_rows: 1000,
                ..Default::default()
            },
            DataFragment {
                id: 1,
                files: vec![df("f1.lance", &f1, vec![0, 2, 3], f1.meta_size)],
                physical_rows: 500,
                ..Default::default()
            },
        ],
        version: 3,
        timestamp: ts(1_700_000_200),
        reader_feature_flags: opts.reader_flags,
        writer_feature_flags: opts.writer_flags,
        transaction_file: "3-abc.txn".into(),
        data_format: fmt,
        max_fragment_id: Some(1),
        ..Default::default()
    };
    let name = |ver: u64| {
        if opts.v1_naming {
            format!("_versions/{ver}.manifest")
        } else {
            v2_manifest_name(ver)
        }
    };
    let uuid_s = "11111111-1111-1111-1111-111111111111".to_string();
    let mut files = vec![
        GenFile::new(&name(1), manifest_file(&m1, &[])),
        GenFile::new(&name(2), manifest_file(&m2, &[])),
        GenFile::new(&name(3), manifest_file(&m3, &indexes)),
        GenFile::new(
            "_versions/latest_version_hint.json",
            br#"{"version":3}"#.to_vec(),
        ),
        GenFile::new("data/f0-base.lance", base.bytes.clone()),
        GenFile::new("data/f0-side-a.lance", side_a.bytes.clone()),
        GenFile::new("data/f0-side-b.lance", side_b.bytes.clone()),
        GenFile::new("data/f1.lance", f1.bytes.clone()),
        GenFile::new("data/old.lance", old.bytes.clone()),
        GenFile::new("_deletions/0-3-42.arrow", vec![7u8; 100]),
        GenFile::new(
            &format!("_indices/{uuid_s}/page_data.lance"),
            vec![1u8; 300],
        ),
        GenFile::new(
            &format!("_indices/{uuid_s}/page_lookup.lance"),
            vec![2u8; 200],
        ),
        GenFile::new("_transactions/3-abc.txn", vec![3u8; 50]),
        GenFile::new("data/orphan.lance", vec![9u8; 777]).aged(100 * 3600),
        GenFile::new("data/recent.lance", vec![9u8; 333]).aged(600),
    ];
    for f in &mut files {
        if f.age_secs.is_none() {
            f.age_secs = Some(200 * 3600);
        }
    }
    let mut column_bytes = BTreeMap::new();
    column_bytes.insert("data/f0-base.lance".into(), base.column_bytes.clone());
    column_bytes.insert("data/f0-side-a.lance".into(), side_a.column_bytes.clone());
    column_bytes.insert("data/f0-side-b.lance".into(), side_b.column_bytes.clone());
    column_bytes.insert("data/f1.lance".into(), f1.column_bytes.clone());
    let truth = DatasetTruth {
        latest_version: 3,
        fragments: 2,
        data_files: 4,
        hint_exact_files: 3,
        hint_wrong_files: 1,
        tombstoned_bytes: 3000,
        lineage_bytes: 800,
        historical_data: vec!["data/old.lance".into()],
        orphans: vec!["data/orphan.lance".into()],
        recent: vec!["data/recent.lance".into()],
        deletion_file: "_deletions/0-3-42.arrow".into(),
        index_uuid: uuid_s,
        index_dir_bytes: 500,
        manifests: 3,
        column_bytes,
    };
    (files, truth)
}
