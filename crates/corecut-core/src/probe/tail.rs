//! Adaptive suffix-range probe (spec §3.2): one suffix `GET`, at most one gap
//! read, window calibrated from the first 32 objects.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::{Bytes, BytesMut};

use super::{ProbeCx, RangeReader};
use crate::error::{CoreError, Result};

pub const W_INITIAL: u64 = 32 * 1024;
pub const W_MIN: u64 = 16 * 1024;
pub const W_MAX: u64 = 512 * 1024;
const CALIBRATION_SAMPLES: usize = 32;

/// The last bytes of an object.
#[derive(Debug, Clone)]
pub struct Tail {
    /// The final `bytes.len()` bytes of the object.
    pub bytes: Bytes,
    pub total_size: u64,
    pub etag: Option<String>,
    /// Whether a gap read was needed.
    pub gap_reads: u32,
}

impl Tail {
    /// Absolute offset of `bytes[0]` within the object.
    pub fn start(&self) -> u64 {
        self.total_size.saturating_sub(self.bytes.len() as u64)
    }

    /// Bytes at absolute `[offset, offset + len)`, if inside the tail.
    pub fn at(&self, offset: u64, len: u64) -> Option<&[u8]> {
        let rel = offset.checked_sub(self.start())?;
        let end = rel.checked_add(len)?;
        self.bytes.get(rel as usize..usize::try_from(end).ok()?)
    }

    /// The last `n` bytes.
    pub fn last(&self, n: u64) -> Option<&[u8]> {
        let n = usize::try_from(n).ok()?;
        self.bytes.len().checked_sub(n).map(|s| &self.bytes[s..])
    }
}

/// Learns the window size from observed metadata sizes.
#[derive(Debug)]
pub struct WindowCalibrator {
    window: AtomicU64,
    samples: Mutex<Vec<u64>>,
}

impl Default for WindowCalibrator {
    fn default() -> Self {
        Self::new(W_INITIAL)
    }
}

impl WindowCalibrator {
    pub fn new(initial: u64) -> Self {
        Self {
            window: AtomicU64::new(initial.clamp(W_MIN, W_MAX)),
            samples: Mutex::new(Vec::with_capacity(CALIBRATION_SAMPLES)),
        }
    }

    pub fn window(&self) -> u64 {
        self.window.load(Ordering::SeqCst)
    }

    /// Record one object's metadata size; after 32 samples the window becomes
    /// `clamp(next_pow2(1.25 × p95), 16 KiB, 512 KiB)` and stays fixed.
    pub fn record(&self, meta_total: u64) {
        let mut s = self.samples.lock().unwrap_or_else(|e| e.into_inner());
        if s.len() >= CALIBRATION_SAMPLES {
            return;
        }
        s.push(meta_total);
        if s.len() == CALIBRATION_SAMPLES {
            let mut v = s.clone();
            v.sort_unstable();
            let idx = ((v.len() as f64) * 0.95).ceil() as usize - 1;
            let p95 = v[idx.min(v.len() - 1)].min(W_MAX);
            let target = p95.saturating_add(p95 / 4).max(1).next_power_of_two();
            self.window
                .store(target.clamp(W_MIN, W_MAX), Ordering::SeqCst);
        }
    }
}

/// What the caller knows about the object before reading.
#[derive(Debug, Clone, Copy, Default)]
pub struct FetchOpts {
    /// Size from a listing or manifest.
    pub known_size: Option<u64>,
    /// Exact metadata size hint (Lance `file_metadata_size_bytes`).
    pub meta_hint: Option<u64>,
    /// Gap reads allowed (1 everywhere except legacy Lance v1 files).
    pub max_gaps: u32,
}

/// Read enough of the tail of `key` for `need` to be satisfied.
///
/// `need(tail)` returns the total number of bytes from the end of the object
/// the parser requires (it may only see the bytes read so far). Returns
/// `Ok(None)` for zero-byte objects.
pub async fn fetch_tail(
    reader: &dyn RangeReader,
    key: &str,
    opts: FetchOpts,
    calib: &WindowCalibrator,
    cx: &ProbeCx,
    need: impl Fn(&Tail) -> Result<u64>,
) -> Result<Option<Tail>> {
    let max_gaps = opts.max_gaps.max(1);
    let mut tail = match (opts.meta_hint, opts.known_size) {
        (Some(h), Some(size)) if h > 0 && size > 0 && h <= size => {
            let bytes = reader.get_range(key, size - h..size, None, cx).await?;
            Tail {
                bytes,
                total_size: size,
                etag: None,
                gap_reads: 0,
            }
        }
        _ => {
            let w = calib.window();
            match first_read(reader, key, w, opts.known_size, cx).await? {
                Some(t) => t,
                None => {
                    cx.telemetry.add(&cx.telemetry.zero_byte_skipped, 1);
                    return Ok(None);
                }
            }
        }
    };
    if tail.total_size == 0 {
        cx.telemetry.add(&cx.telemetry.zero_byte_skipped, 1);
        return Ok(None);
    }
    const MAX_TAIL_BYTES: u64 = 256 << 20;
    loop {
        let m = need(&tail)?;
        if m > tail.total_size {
            return Err(CoreError::corrupt(
                "tail",
                key,
                format!(
                    "metadata length {m} exceeds object size {}",
                    tail.total_size
                ),
            ));
        }
        if m > MAX_TAIL_BYTES {
            return Err(CoreError::corrupt(
                "tail",
                key,
                format!("metadata length {m} exceeds maximum allowed ({MAX_TAIL_BYTES} bytes)"),
            ));
        }
        let have = tail.bytes.len() as u64;
        if m <= have {
            calib.record(m);
            return Ok(Some(tail));
        }
        if tail.gap_reads >= max_gaps {
            return Err(CoreError::corrupt(
                "tail",
                key,
                "metadata still incomplete after gap read",
            ));
        }
        let start = tail.total_size - m;
        let end = tail.start();
        let gap = reader
            .get_range(key, start..end, tail.etag.as_deref(), cx)
            .await?;
        cx.telemetry.add(&cx.telemetry.gap_reads, 1);
        let mut buf = BytesMut::with_capacity(m as usize);
        buf.extend_from_slice(&gap);
        buf.extend_from_slice(&tail.bytes);
        tail.bytes = buf.freeze();
        tail.gap_reads += 1;
    }
}

/// The initial suffix read with the 416 / ignored-Range fallbacks.
async fn first_read(
    reader: &dyn RangeReader,
    key: &str,
    w: u64,
    known_size: Option<u64>,
    cx: &ProbeCx,
) -> Result<Option<Tail>> {
    let closed = |size: u64| async move {
        if size == 0 {
            return Ok(None);
        }
        let n = w.min(size);
        let bytes = reader.get_range(key, size - n..size, None, cx).await?;
        Ok(Some(Tail {
            bytes,
            total_size: size,
            etag: None,
            gap_reads: 0,
        }))
    };
    match reader.get_suffix(key, w, cx).await {
        Ok(s) => Ok(Some(Tail {
            bytes: s.bytes,
            total_size: s.total_size,
            etag: s.etag,
            gap_reads: 0,
        })),
        Err(CoreError::SuffixUnsupported { size, key: k }) => match size.or(known_size) {
            Some(sz) => closed(sz).await,
            None => Err(CoreError::SuffixUnsupported { key: k, size: None }),
        },
        Err(CoreError::RangeIgnored(k)) => match known_size {
            Some(sz) => closed(sz).await,
            None => Err(CoreError::RangeIgnored(k)),
        },
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calibration_uses_p95() {
        let c = WindowCalibrator::default();
        for i in 0..32u64 {
            c.record(if i < 30 { 1000 } else { 100_000 });
        }
        // p95 of 32 samples is the 31st value = 100_000 → 125_000 → 131_072
        assert_eq!(c.window(), 131_072);
        c.record(10_000_000);
        assert_eq!(c.window(), 131_072);
    }

    #[test]
    fn calibration_clamps() {
        let c = WindowCalibrator::default();
        for _ in 0..32 {
            c.record(10);
        }
        assert_eq!(c.window(), W_MIN);
        let c = WindowCalibrator::default();
        for _ in 0..32 {
            c.record(10 << 20);
        }
        assert_eq!(c.window(), W_MAX);
    }

    #[test]
    fn tail_addressing() {
        let t = Tail {
            bytes: Bytes::from_static(b"6789"),
            total_size: 10,
            etag: None,
            gap_reads: 0,
        };
        assert_eq!(t.start(), 6);
        assert_eq!(t.at(7, 2), Some(&b"78"[..]));
        assert_eq!(t.at(5, 2), None);
        assert_eq!(t.last(2), Some(&b"89"[..]));
        assert_eq!(t.last(5), None);
    }
}
