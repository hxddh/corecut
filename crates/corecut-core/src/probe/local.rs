//! Local file system reader. Same accounting as remote readers: one positional
//! read is one `GET`.

use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use bytes::Bytes;

use super::{InflightGuard, ListEntry, ProbeCx, RangeReader, SuffixRead};
use crate::error::{CoreError, Result};
use crate::location::path_to_key;

/// Reads local files with positional I/O.
#[derive(Debug, Default)]
pub struct LocalReader;

#[cfg(unix)]
fn read_at(f: &File, buf: &mut [u8], off: u64) -> std::io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(f, buf, off)
}

#[cfg(windows)]
fn read_at(f: &File, buf: &mut [u8], off: u64) -> std::io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(f, buf, off)
}

fn read_exact_at(f: &File, mut buf: &mut [u8], mut off: u64) -> std::io::Result<()> {
    while !buf.is_empty() {
        let n = read_at(f, buf, off)?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf = &mut buf[n..];
        off += n as u64;
    }
    Ok(())
}

fn map_io(key: &str, e: std::io::Error) -> CoreError {
    match e.kind() {
        std::io::ErrorKind::NotFound => CoreError::not_found(key),
        std::io::ErrorKind::PermissionDenied => CoreError::access_denied(key),
        _ => CoreError::io(key, e),
    }
}

fn mtime_ms(md: &std::fs::Metadata) -> Option<i64> {
    md.modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|d| d.as_millis() as i64)
}

/// Pseudo-ETag (size + mtime) so `If-Match` semantics also hold locally.
fn local_etag(md: &std::fs::Metadata) -> String {
    format!("{}-{}", md.len(), mtime_ms(md).unwrap_or_default())
}

impl LocalReader {
    async fn run<T: Send + 'static>(
        &self,
        cx: &ProbeCx,
        reserve: u64,
        f: impl FnOnce() -> Result<(T, u64)> + Send + 'static,
    ) -> Result<T> {
        cx.check_cancel()?;
        let _permit = cx.limiter.acquire(&cx.cancel).await?;
        let reservation = cx.budget.reserve(reserve)?;
        let _inflight = InflightGuard::new(&cx.telemetry);
        let (v, n) = tokio::task::spawn_blocking(f)
            .await
            .map_err(|e| CoreError::Io(e.to_string()))??;
        reservation.settle(n);
        cx.telemetry.add(&cx.telemetry.wire_bytes, n);
        Ok(v)
    }
}

#[async_trait]
impl RangeReader for LocalReader {
    async fn get_suffix(&self, key: &str, n: u64, cx: &ProbeCx) -> Result<SuffixRead> {
        let k = key.to_string();
        cx.telemetry.add(&cx.telemetry.get, 1);
        self.run(cx, n, move || {
            let f = File::open(&k).map_err(|e| map_io(&k, e))?;
            let md = f.metadata().map_err(|e| map_io(&k, e))?;
            let total = md.len();
            let take = n.min(total);
            let mut buf = vec![0u8; take as usize];
            read_exact_at(&f, &mut buf, total - take).map_err(|e| map_io(&k, e))?;
            Ok((
                SuffixRead {
                    bytes: Bytes::from(buf),
                    total_size: total,
                    etag: Some(local_etag(&md)),
                },
                take,
            ))
        })
        .await
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
        if_match: Option<&str>,
        cx: &ProbeCx,
    ) -> Result<Bytes> {
        let k = key.to_string();
        let want = if_match.map(str::to_string);
        let len = range.end.saturating_sub(range.start);
        cx.telemetry.add(&cx.telemetry.get, 1);
        self.run(cx, len, move || {
            let f = File::open(&k).map_err(|e| map_io(&k, e))?;
            let md = f.metadata().map_err(|e| map_io(&k, e))?;
            if want.as_deref().is_some_and(|w| w != local_etag(&md)) {
                return Err(CoreError::ObjectChanged(crate::redact::scrub(&k)));
            }
            if range.end > md.len() || range.start > range.end {
                return Err(CoreError::http(416, &k));
            }
            let mut buf = vec![0u8; len as usize];
            read_exact_at(&f, &mut buf, range.start).map_err(|e| map_io(&k, e))?;
            Ok((Bytes::from(buf), len))
        })
        .await
    }

    async fn list_prefix(&self, prefix: &str, cx: &ProbeCx) -> Result<Vec<ListEntry>> {
        let root = PathBuf::from(prefix);
        let k = prefix.to_string();
        cx.telemetry.add(&cx.telemetry.list, 1);
        let cancel = cx.cancel.clone();
        self.run(cx, 0, move || {
            let mut out = Vec::new();
            let md = std::fs::metadata(&root).map_err(|e| map_io(&k, e))?;
            if md.is_file() {
                out.push(entry(&root, &md));
            } else {
                walk(&root, None, &mut out, &cancel)?;
            }
            out.sort_by(|a, b| a.key.cmp(&b.key));
            Ok((out, 0))
        })
        .await
    }
}

fn entry(p: &Path, md: &std::fs::Metadata) -> ListEntry {
    ListEntry {
        key: path_to_key(p),
        size: md.len(),
        mtime_ms: mtime_ms(md),
        etag: Some(local_etag(md)),
    }
}

fn walk(
    dir: &Path,
    roots: Option<&[PathBuf]>,
    out: &mut Vec<ListEntry>,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let key = path_to_key(dir);
    for e in std::fs::read_dir(dir).map_err(|e| map_io(&key, e))? {
        let e = e.map_err(|e| map_io(&key, e))?;
        let ft = e.file_type().map_err(|err| map_io(&key, err))?;
        let p = e.path();
        if ft.is_dir() {
            match walk(&p, roots, out, cancel) {
                Err(CoreError::NotFound(_)) => {}
                r => r?,
            }
        } else if ft.is_file() {
            if let Some(rs) = roots
                && check_confined(&p, rs).is_err()
            {
                continue;
            }
            let md = match e.metadata() {
                Ok(md) => md,
                // Gone since: a writer's temporary file, say.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(map_io(&key, e)),
            };
            out.push(entry(&p, &md));
        } else if ft.is_symlink() {
            // Follow symlinks to files only; never into directories (no cycles).
            // Under root confinement, skip symlinks whose target escapes the allowed roots.
            if let Some(rs) = roots
                && check_confined(&p, rs).is_err()
            {
                continue;
            }
            if let Ok(md) = std::fs::metadata(&p)
                && md.is_file()
            {
                out.push(entry(&p, &md));
            }
        }
    }
    Ok(())
}

fn check_confined(path: &Path, roots: &[PathBuf]) -> Result<PathBuf> {
    let inside = |p: &Path| roots.iter().any(|r| p.starts_with(r));
    let outside = || {
        CoreError::AccessDenied(format!(
            "{} is outside the allowed roots",
            crate::redact::scrub(&path.display().to_string())
        ))
    };
    match path.canonicalize() {
        Ok(canon) if inside(&canon) => Ok(canon),
        Ok(_) => Err(outside()),
        Err(_) => {
            // Missing, or not readable: said only of a path under a root.
            // Anything else gets the one answer an existing file gets.
            let mut up = path;
            loop {
                let dotted = matches!(
                    up.components().next_back(),
                    Some(std::path::Component::ParentDir)
                );
                if dotted || up.is_symlink() {
                    return Err(outside());
                }
                let Some(parent) = up.parent() else {
                    return Err(outside());
                };
                up = parent;
                match up.canonicalize() {
                    Ok(c) if inside(&c) => {
                        return Err(CoreError::not_found(&path.display().to_string()));
                    }
                    Ok(_) => return Err(outside()),
                    Err(_) => {}
                }
            }
        }
    }
}

/// A local reader confined to a canonicalized set of root directories (MCP).
/// Every open, range read, listing, and symlink target is checked against
/// `roots` at I/O time so metadata URIs, `..` segments, and symlinks cannot escape.
#[derive(Debug, Clone)]
pub struct ConfinedLocalReader {
    roots: std::sync::Arc<Vec<PathBuf>>,
}

impl ConfinedLocalReader {
    pub fn new(roots: &[PathBuf]) -> Self {
        let canon = roots.iter().filter_map(|r| r.canonicalize().ok()).collect();
        Self {
            roots: std::sync::Arc::new(canon),
        }
    }
}

#[async_trait]
impl RangeReader for ConfinedLocalReader {
    async fn get_suffix(&self, key: &str, n: u64, cx: &ProbeCx) -> Result<SuffixRead> {
        let k = key.to_string();
        let roots = std::sync::Arc::clone(&self.roots);
        cx.telemetry.add(&cx.telemetry.get, 1);
        LocalReader
            .run(cx, n, move || {
                let path = check_confined(Path::new(&k), &roots)?;
                let f = File::open(&path).map_err(|e| map_io(&k, e))?;
                let md = f.metadata().map_err(|e| map_io(&k, e))?;
                let total = md.len();
                let take = n.min(total);
                let mut buf = vec![0u8; take as usize];
                read_exact_at(&f, &mut buf, total - take).map_err(|e| map_io(&k, e))?;
                Ok((
                    SuffixRead {
                        bytes: Bytes::from(buf),
                        total_size: total,
                        etag: Some(local_etag(&md)),
                    },
                    take,
                ))
            })
            .await
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
        if_match: Option<&str>,
        cx: &ProbeCx,
    ) -> Result<Bytes> {
        let k = key.to_string();
        let want = if_match.map(str::to_string);
        let len = range.end.saturating_sub(range.start);
        let roots = std::sync::Arc::clone(&self.roots);
        cx.telemetry.add(&cx.telemetry.get, 1);
        LocalReader
            .run(cx, len, move || {
                let path = check_confined(Path::new(&k), &roots)?;
                let f = File::open(&path).map_err(|e| map_io(&k, e))?;
                let md = f.metadata().map_err(|e| map_io(&k, e))?;
                if want.as_deref().is_some_and(|w| w != local_etag(&md)) {
                    return Err(CoreError::ObjectChanged(crate::redact::scrub(&k)));
                }
                if range.end > md.len() || range.start > range.end {
                    return Err(CoreError::http(416, &k));
                }
                let mut buf = vec![0u8; len as usize];
                read_exact_at(&f, &mut buf, range.start).map_err(|e| map_io(&k, e))?;
                Ok((Bytes::from(buf), len))
            })
            .await
    }

    async fn list_prefix(&self, prefix: &str, cx: &ProbeCx) -> Result<Vec<ListEntry>> {
        let root = PathBuf::from(prefix);
        let k = prefix.to_string();
        let roots = std::sync::Arc::clone(&self.roots);
        cx.telemetry.add(&cx.telemetry.list, 1);
        let cancel = cx.cancel.clone();
        LocalReader
            .run(cx, 0, move || {
                let _ = check_confined(&root, &roots)?;
                let mut out = Vec::new();
                let md = std::fs::metadata(&root).map_err(|e| map_io(&k, e))?;
                if md.is_file() {
                    out.push(entry(&root, &md));
                } else {
                    walk(&root, Some(&roots), &mut out, &cancel)?;
                }
                out.sort_by(|a, b| a.key.cmp(&b.key));
                Ok((out, 0))
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn suffix_range_and_list() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("a/b.bin");
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, b"0123456789").unwrap();
        std::fs::write(d.path().join("z.bin"), b"").unwrap();
        let r = LocalReader;
        let cx = ProbeCx::unlimited();
        let key = path_to_key(&p);
        let s = r.get_suffix(&key, 4, &cx).await.unwrap();
        assert_eq!(&s.bytes[..], b"6789");
        assert_eq!(s.total_size, 10);
        let s = r.get_suffix(&key, 100, &cx).await.unwrap();
        assert_eq!(&s.bytes[..], b"0123456789");
        let g = r
            .get_range(&key, 2..5, s.etag.as_deref(), &cx)
            .await
            .unwrap();
        assert_eq!(&g[..], b"234");
        assert!(matches!(
            r.get_range(&key, 2..5, Some("nope"), &cx).await,
            Err(CoreError::ObjectChanged(_))
        ));
        let l = r.list_prefix(&path_to_key(d.path()), &cx).await.unwrap();
        assert_eq!(l.len(), 2);
        assert!(l[0].key.ends_with("a/b.bin"));
        assert_eq!(l[1].size, 0);
        let t = cx.telemetry.snapshot();
        assert_eq!(t.get, 4);
        assert_eq!(t.head, 0);
        assert_eq!(cx.telemetry.inflight(), 0);
        assert!(matches!(
            r.get_suffix(&path_to_key(&d.path().join("missing")), 4, &cx)
                .await,
            Err(CoreError::NotFound(_))
        ));
    }
}
