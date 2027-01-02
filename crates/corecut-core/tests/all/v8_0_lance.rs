//! 8.0: a public Lance table without any configuration. Queries that name
//! their columns, batches of rows, vector columns without an index, why a
//! table has no score, and tables read from the Hugging Face Hub.

use crate::common;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use common::scan_local;
use corecut_core::archive::Snapshot;
use corecut_core::location::Location;
use corecut_core::model::Dataset;
use corecut_core::probe::http::HttpReader;
use corecut_core::probe::{ProbeCx, RangeReader};
use corecut_core::report;
use corecut_core::rules::{RuleConfig, RuleId, Severity, Unscored, unindexed_vectors};
use corecut_core::scan::{ScanOptions, scan_with};
use corecut_core::sim::scripts::{Dialect, ScriptOptions, emit};
use corecut_core::sim::{SimPlan, project};
use corecut_core::workload::{Query, QueryReads, ReadsBasis, reads};
use corecut_testkit::{lance_gen, write_dir};

fn snap(d: Dataset) -> Snapshot {
    report::snapshot(d, &RuleConfig::default(), None)
}

async fn reference() -> Dataset {
    let t = tempfile::tempdir().unwrap();
    let (files, _) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    write_dir(t.path(), &files);
    scan_local(t.path(), &ScanOptions::default())
        .await
        .0
        .dataset
}

/// The reference table with `score` as an embedding of `mib` MiB in all.
async fn embedded(mib: u64) -> Dataset {
    let mut d = reference().await;
    let score = d.fields.iter_mut().find(|f| f.path == "score").unwrap();
    score.logical_type = Some("fixed_size_list:float:256".into());
    let id = score.field_id;
    let live: Vec<u64> = d
        .files
        .iter()
        .filter(|f| f.is_live_data())
        .map(|f| f.file_id)
        .collect();
    let mut chunks: Vec<_> = d
        .chunks
        .iter_mut()
        .filter(|c| c.field_id == id && live.contains(&c.file_id))
        .collect();
    let n = chunks.len() as u64;
    for c in &mut chunks {
        c.compressed_bytes = (mib << 20) / n;
    }
    d
}

fn ask(s: &Snapshot, q: &str) -> QueryReads {
    reads(s, &Query::parse(q).unwrap()).unwrap()
}

#[test]
fn queries_name_their_columns_and_take_rows() {
    for (from, to) in [
        ("select a , b.c where id=1", "SELECT a, b.c WHERE id = 1"),
        ("SELECT * WHERE id = 1", "id = 1"),
        ("take(256)", "take(256)"),
        ("SELECT image WHERE TAKE(8)", "SELECT image WHERE take(8)"),
        (
            "SELECT id WHERE vector(emb, 10)",
            "SELECT id WHERE vector(emb, 10)",
        ),
        ("\"select\" = 1", "\"select\" = 1"),
    ] {
        let q = Query::parse(from).unwrap();
        assert_eq!(q.text(true), to);
        assert_eq!(Query::parse(to).unwrap(), q);
    }
    for bad in [
        "SELECT a",
        "SELECT WHERE id = 1",
        "SELECT a, WHERE id = 1",
        "take(0)",
        "take(x)",
        "take(8) AND id = 1",
    ] {
        assert!(Query::parse(bad).is_err(), "{bad}");
    }
}

#[tokio::test]
async fn a_query_reads_the_columns_it_names() {
    let s = snap(embedded(32).await);
    let narrow = ask(&s, "SELECT id WHERE label = 'x'");
    let wide = ask(&s, "label = 'x'");
    assert!(narrow.bytes <= wide.bytes, "{narrow:?} {wide:?}");
    assert!(narrow.row_bytes < wide.row_bytes, "{narrow:?} {wide:?}");
    // A batch: its bytes grow with the rows, and it says how many requests.
    let (few, many) = (ask(&s, "take(8)"), ask(&s, "take(64)"));
    assert!(few.bytes < many.bytes);
    assert!(few.requests.unwrap() <= many.requests.unwrap());
    assert!(ask(&s, "SELECT id WHERE take(64)").bytes < many.bytes);
    assert!(reads(&s, &Query::parse("SELECT nope WHERE take(8)").unwrap()).is_err());
}

#[tokio::test]
async fn an_embedding_without_an_index_is_said_and_indexed() {
    let s = snap(embedded(320).await);
    let (id, bytes) = unindexed_vectors(&s.dataset)[0];
    let f = s
        .assessment
        .findings
        .iter()
        .find(|f| f.rule == RuleId::R5)
        .unwrap();
    assert_eq!(f.title, "Vector column without an index");
    // Nobody said it is searched: it cannot be more than Medium.
    assert_eq!(f.severity, Severity::Medium);
    assert_eq!(f.detail["without_index"][0]["field_id"], id);
    // The scalar index's own gap stays in the detail.
    assert!(f.detail["indexes"].is_array() || f.detail.get("indexes").is_none());
    // A search reads the column whole, and that is exact, not a bound.
    let r = ask(&s, "SELECT id WHERE vector(score, 10)");
    assert!(r.bytes >= bytes && r.bytes < bytes + bytes / 50, "{r:?}");
    assert_ne!(r.basis, ReadsBasis::UpperBound);
    let plan = SimPlan::default();
    let p = project(&s, &plan, None).unwrap();
    assert!(
        p.rewrite_bytes >= 2 * bytes,
        "creating a new vector index must cost at least 2x its column bytes: {} < {}",
        p.rewrite_bytes,
        2 * bytes
    );
    let py = emit(
        Dialect::LanceMaintenance,
        &s,
        &plan,
        &p,
        &ScriptOptions::default(),
    )
    .unwrap();
    assert!(py.contains("CREATE_INDEXES = [\"score\"]"), "{py}");
    assert!(py.contains("SAMPLE_VECTORS = [\"score\"]"), "{py}");
    assert!(py.find("before = measure()") < py.find("ds.create_index("));
    // A small one is quick to search whole.
    assert!(unindexed_vectors(&embedded(8).await).is_empty());
    // A box or a position is no embedding.
    let mut d = embedded(320).await;
    let f = d.fields.iter_mut().find(|f| f.path == "score").unwrap();
    f.logical_type = Some("fixed_size_list:float:4".into());
    assert!(unindexed_vectors(&d).is_empty());
}

#[tokio::test]
async fn no_known_query_means_no_score_but_typical_reads() {
    let mut d = embedded(320).await;
    assert!(
        snap(d.clone()).assessment.assessed,
        "an index names a query"
    );
    d.indices.clear();
    d.meta.table_keys.clear();
    let s = snap(d);
    assert_eq!(s.assessment.unscored, Some(Unscored::NoQueries));
    assert!(!s.assessment.assessed);
    // What the metadata alone tells is still said.
    assert!(s.assessment.findings.iter().any(|f| f.rule == RuleId::R5));
    let o = report::overview(&s, None);
    let texts: Vec<&str> = o.typical.iter().map(|q| q.text.as_str()).collect();
    assert!(texts.contains(&"vector(score, 10)"), "{texts:?}");
    assert!(texts.contains(&"take(256)"), "{texts:?}");
}

#[test]
fn hf_addresses() {
    let l = Location::parse("hf://datasets/own/name@v1.2/data/t.lance/").unwrap();
    assert!(
        matches!(&l, Location::Hf { repo, revision, key }
            if repo == "own/name" && revision == "v1.2" && key == "data/t.lance"),
        "{l:?}"
    );
    for bad in [
        "hf://own/name/t.lance",
        "hf://datasets/own",
        "hf://datasets/own/name/../x",
        "hf://datasets/own/../t",
    ] {
        assert!(Location::parse(bad).is_err(), "{bad}");
    }
}

type Handler = Arc<dyn Fn(&str, &str) -> (u16, String, Vec<u8>) + Send + Sync>;

/// A server answering each request with `h(target, head)`: a status, extra
/// header lines and a body. Returns its address and what it was asked.
fn serve(h: Handler) -> (String, Arc<Mutex<Vec<String>>>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = format!("http://{}", l.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        for c in l.incoming() {
            let (mut c, h, log) = (c.unwrap(), Arc::clone(&h), Arc::clone(&log));
            std::thread::spawn(move || {
                let (mut head, mut b) = (Vec::new(), [0u8; 1]);
                while !head.ends_with(b"\r\n\r\n") {
                    if c.read(&mut b).unwrap_or(0) == 0 {
                        return;
                    }
                    head.push(b[0]);
                }
                let head = String::from_utf8_lossy(&head).to_lowercase();
                let raw = head.split(' ').nth(1).unwrap().to_string();
                let (status, extra, body) = h(&raw, &head);
                log.lock().unwrap().push(head);
                let _ = write!(
                    c,
                    "HTTP/1.1 {status} X\r\nConnection: close\r\nContent-Length: {}\r\n{extra}\r\n",
                    body.len()
                );
                let _ = c.write_all(&body);
            });
        }
    });
    (at, seen)
}

/// `body`'s part a `Range` header asks for.
fn part(body: &[u8], head: &str) -> (u16, String, Vec<u8>) {
    let n = body.len();
    let Some(r) = head
        .lines()
        .find_map(|l| l.strip_prefix("range: bytes="))
        .and_then(|r| r.split_once('-'))
    else {
        return (200, "ETag: \"e\"\r\n".into(), body.to_vec());
    };
    let (a, b) = match (r.0.parse::<usize>(), r.1.trim().parse::<usize>()) {
        (Err(_), Ok(last)) => (n.saturating_sub(last), n),
        (Ok(a), Ok(b)) => (a, (b + 1).min(n)),
        (Ok(a), Err(_)) => (a, n),
        _ => unreachable!(),
    };
    (
        206,
        format!("ETag: \"e\"\r\nContent-Range: bytes {a}-{}/{n}\r\n", b - 1),
        body[a..b].to_vec(),
    )
}

/// The Hub answers a file with a redirect to its storage, and a tree in
/// pages. The table is read as from disk, and the token stays at the Hub.
#[tokio::test]
async fn a_table_on_the_hub_reads_as_one_on_disk() {
    let (files, _) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    let stored = files.clone();
    let (storage, at_storage) = serve(Arc::new(move |t, head| {
        let name = t.trim_start_matches('/');
        match stored.iter().find(|f| f.rel.to_lowercase() == name) {
            Some(f) => part(&f.bytes, head),
            None => (404, String::new(), Vec::new()),
        }
    }));
    let listed = files.clone();
    let (hub, at_hub) = serve(Arc::new(move |t, _| {
        if let Some(rel) = t.strip_prefix("/datasets/own/name/resolve/main/data/t.lance/") {
            return if listed.iter().any(|f| f.rel.to_lowercase() == rel) {
                (302, format!("Location: {storage}/{rel}\r\n"), Vec::new())
            } else {
                (404, String::new(), Vec::new())
            };
        }
        let (path, query) = t.split_once('?').unwrap();
        let Some(dir) = path.strip_prefix("/api/datasets/own/name/tree/main/") else {
            return (404, String::new(), Vec::new());
        };
        let all: Vec<String> = listed
            .iter()
            .map(|f| (format!("data/t.lance/{}", f.rel), f.bytes.len()))
            .filter(|(p, _)| p.to_lowercase().starts_with(&format!("{dir}/")))
            .map(|(p, n)| format!(r#"{{"type":"file","path":"{p}","size":{n},"oid":"o"}}"#))
            .collect();
        // Two pages, the second named by the first.
        let half = all.len().div_ceil(2);
        if query.contains("cursor=2") {
            (
                200,
                String::new(),
                format!("[{}]", all[half..].join(",")).into(),
            )
        } else {
            (
                200,
                format!("Link: <{path}?{query}&cursor=2>; rel=\"next\"\r\n"),
                format!("[{}]", all[..half].join(",")).into(),
            )
        }
    }));
    let loc = Location::parse("hf://datasets/own/name/data/t.lance").unwrap();
    let reader: Arc<dyn RangeReader> = Arc::new(
        HttpReader::hugging_face_at(&hub, "own/name", "main", Some("sekret".into())).unwrap(),
    );
    let out = scan_with(&loc, reader, &ScanOptions::default(), &ProbeCx::unlimited())
        .await
        .unwrap();
    assert!(!out.partial, "{:?}", out.dataset.meta.warnings);
    let disk = reference().await;
    let sizes = |d: &Dataset| {
        let mut v: Vec<(i32, u64)> = d
            .chunks
            .iter()
            .map(|c| (c.field_id, c.compressed_bytes))
            .collect();
        v.sort_unstable();
        v
    };
    assert_eq!(sizes(&out.dataset), sizes(&disk));
    assert_eq!(out.dataset.files.len(), disk.files.len());
    let (hub, storage) = (at_hub.lock().unwrap(), at_storage.lock().unwrap());
    assert!(hub.iter().any(|h| h.contains("cursor=2")));
    assert!(
        hub.iter()
            .all(|h| h.contains("authorization: bearer sekret"))
    );
    assert!(!storage.is_empty());
    assert!(
        storage.iter().all(|h| !h.contains("sekret")),
        "the token left"
    );
}

/// A listing that continues on another server, and a file that redirects
/// for ever, are refused.
#[tokio::test]
async fn the_hub_cannot_lead_elsewhere() {
    let (other, asked) = serve(Arc::new(|_, _| (200, String::new(), b"[]".to_vec())));
    let (hub, _) = serve(Arc::new(move |t, _| {
        if t.starts_with("/api/") {
            (
                200,
                format!("Link: <{other}/x>; rel=\"next\"\r\n"),
                b"[]".to_vec(),
            )
        } else {
            (302, format!("Location: {t}\r\n"), Vec::new())
        }
    }));
    let r = HttpReader::hugging_face_at(&hub, "own/name", "main", Some("sekret".into())).unwrap();
    let cx = ProbeCx::unlimited();
    let e = r.list_prefix("data/", &cx).await.unwrap_err().to_string();
    assert!(e.contains("another server"), "{e}");
    assert!(asked.lock().unwrap().is_empty());
    let e = r
        .get_suffix("data/a", 64, &cx)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("too many"), "{e}");
}
