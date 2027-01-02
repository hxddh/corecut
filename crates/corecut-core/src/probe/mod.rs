//! Read-only storage access (spec §3.2).
//!
//! [`RangeReader`] has exactly three operations: suffix read, range read and
//! prefix listing. There is no write, delete or `HEAD` path anywhere in the
//! probing code.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::error::{CoreError, Result};
use crate::location::Location;

pub mod creds;
pub mod http;
pub mod local;
pub mod sigv4;
pub mod tail;
pub mod tokens;

/// Result of a suffix read.
#[derive(Debug, Clone)]
pub struct SuffixRead {
    /// The last `min(n, total_size)` bytes.
    pub bytes: Bytes,
    pub total_size: u64,
    pub etag: Option<String>,
}

/// One listed object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListEntry {
    pub key: String,
    pub size: u64,
    pub mtime_ms: Option<i64>,
    pub etag: Option<String>,
}

/// How a deleted object is brought back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Restore {
    /// Remove these delete markers (S3).
    Unmark(Vec<String>),
    /// Undelete it: it cannot be read before.
    Undelete,
    /// The same for a directory, which hides what was in it.
    Directory,
    /// Copy the earlier version back.
    Copy,
}

/// A deleted object the store still keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gone {
    pub key: String,
    pub size: u64,
    pub created_ms: Option<i64>,
    pub deleted_ms: Option<i64>,
    /// When the store lets go of it for good, where it says.
    pub expires_ms: Option<i64>,
    /// Its version, generation or deletion id.
    pub id: String,
    /// The MD5 of its content in hex, where the store tells.
    pub md5: Option<String>,
    pub how: Restore,
}

impl Gone {
    /// Whether it can be read without being restored first.
    pub fn readable(&self) -> bool {
        matches!(self.how, Restore::Unmark(_) | Restore::Copy)
    }
}

/// The deleted objects a store keeps: the last version of each object that
/// is not there now.
#[derive(Debug, Clone, Default)]
pub struct Deleted {
    /// Whether anything says that the store keeps deleted objects at all.
    pub kept: bool,
    pub files: Vec<Gone>,
    /// A restored object gets a new creation time. `files` then also has the
    /// deleted versions of objects that are there.
    pub times_reset: bool,
}

/// Read-only object access.
#[async_trait]
pub trait RangeReader: Send + Sync + fmt::Debug {
    /// Read the last `n` bytes of `key` and learn its total size. Zero-byte
    /// objects return an empty `bytes` with `total_size == 0`.
    async fn get_suffix(&self, key: &str, n: u64, cx: &ProbeCx) -> Result<SuffixRead>;
    /// Read `range` (end exclusive). With `if_match`, a changed object fails
    /// with [`CoreError::ObjectChanged`].
    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
        if_match: Option<&str>,
        cx: &ProbeCx,
    ) -> Result<Bytes>;
    /// List every object below `prefix` (recursive), sorted by key.
    async fn list_prefix(&self, prefix: &str, cx: &ProbeCx) -> Result<Vec<ListEntry>>;
    /// The deleted objects below `prefix` that the store still keeps.
    async fn list_deleted(&self, _prefix: &str, _cx: &ProbeCx) -> Result<Deleted> {
        Err(CoreError::Unsupported(
            "this storage keeps no deleted files".into(),
        ))
    }
    /// Read a deleted object that is [`Gone::readable`].
    async fn get_gone(&self, gone: &Gone, _range: Range<u64>, _cx: &ProbeCx) -> Result<Bytes> {
        Err(CoreError::not_found(&gone.key))
    }
    /// A table was found to need `key`, by its listing alone.
    fn needed(&self, _key: &str) {}
}

/// Connection options for remote stores.
#[derive(Debug, Clone, Default)]
pub struct StoreOptions {
    /// Custom S3 endpoint (`--endpoint` / `AWS_ENDPOINT_URL`).
    pub endpoint: Option<String>,
    /// Force path-style S3 addressing.
    pub path_style: bool,
    /// Region override.
    pub region: Option<String>,
    /// Send unsigned requests (public buckets).
    pub anonymous: bool,
    /// AWS profile to sign with, instead of the environment and `AWS_PROFILE`.
    pub profile: Option<String>,
    /// Short-lived keys a REST catalog vended for the table, with the way
    /// to fetch fresh ones (it signs with them before any other source).
    pub vended: Option<creds::Vended>,
}

/// Build the reader for a location.
pub fn reader_for(loc: &Location, opts: &StoreOptions) -> Result<Arc<dyn RangeReader>> {
    Ok(match loc {
        Location::Local(_) => Arc::new(local::LocalReader),
        Location::S3 { bucket, .. } => Arc::new(http::HttpReader::s3(bucket, opts)?),
        Location::Gcs { bucket, .. } => Arc::new(http::HttpReader::gcs(bucket, opts)?),
        Location::Azure {
            account,
            suffix,
            container,
            ..
        } => Arc::new(http::HttpReader::azure(account, suffix, container, opts)?),
        Location::Https(url) => Arc::new(http::HttpReader::https(url)?),
        Location::Hf { repo, revision, .. } => {
            Arc::new(http::HttpReader::hugging_face_with(repo, revision, opts)?)
        }
    })
}

// ---------------------------------------------------------------------------
// Budget
// ---------------------------------------------------------------------------

/// Hard request / transfer limits (spec §3.2).
///
/// Object reads reserve their full range before they are sent, so no read
/// ever crosses the transfer limit. Listing pages have no size known in
/// advance: they are charged when received, so a listing can overshoot the
/// transfer limit by at most one page, after which every reservation fails.
#[derive(Debug, Default)]
pub struct Budget {
    max_requests: Option<u64>,
    max_bytes: Option<u64>,
    requests: AtomicU64,
    bytes: AtomicU64,
    exceeded: AtomicBool,
}

impl Budget {
    pub fn new(max_requests: Option<u64>, max_bytes: Option<u64>) -> Self {
        Self {
            max_requests,
            max_bytes,
            ..Self::default()
        }
    }

    pub fn unlimited() -> Self {
        Self::default()
    }

    /// Reserve one request and `bytes` of transfer before a request is sent.
    pub fn reserve(self: &Arc<Self>, bytes: u64) -> Result<Reservation> {
        let try_add = |atom: &AtomicU64, delta: u64, limit: Option<u64>| -> bool {
            let mut cur = atom.load(Ordering::SeqCst);
            loop {
                let Some(next) = cur.checked_add(delta) else {
                    return false;
                };
                if limit.is_some_and(|m| next > m) {
                    return false;
                }
                match atom.compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst) {
                    Ok(_) => return true,
                    Err(actual) => cur = actual,
                }
            }
        };
        if !try_add(&self.requests, 1, self.max_requests) {
            self.exceeded.store(true, Ordering::SeqCst);
            return Err(CoreError::BudgetExceeded(format!(
                "max_requests={}",
                self.max_requests.unwrap_or_default()
            )));
        }
        if !try_add(&self.bytes, bytes, self.max_bytes) {
            self.requests.fetch_sub(1, Ordering::SeqCst);
            self.exceeded.store(true, Ordering::SeqCst);
            return Err(CoreError::BudgetExceeded(format!(
                "max_wire_bytes={}",
                self.max_bytes.unwrap_or_default()
            )));
        }
        Ok(Reservation {
            budget: Arc::clone(self),
            reserved: bytes,
        })
    }

    pub fn exceeded(&self) -> bool {
        self.exceeded.load(Ordering::SeqCst)
    }
    pub fn requests_used(&self) -> u64 {
        self.requests.load(Ordering::SeqCst)
    }
    pub fn bytes_used(&self) -> u64 {
        self.bytes.load(Ordering::SeqCst)
    }
}

/// A reserved slice of the budget. Settle with the bytes actually received;
/// dropping it unsettled keeps the request counted and refunds the bytes.
#[derive(Debug)]
pub struct Reservation {
    budget: Arc<Budget>,
    reserved: u64,
}

impl Reservation {
    /// Replace the reservation with the actual transfer size (may exceed the reservation
    /// for listings, whose size is unknown in advance).
    pub fn settle(mut self, actual: u64) {
        let reserved = std::mem::take(&mut self.reserved);
        if actual >= reserved {
            self.budget
                .bytes
                .fetch_add(actual - reserved, Ordering::SeqCst);
        } else {
            self.budget
                .bytes
                .fetch_sub(reserved - actual, Ordering::SeqCst);
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.reserved > 0 {
            self.budget.bytes.fetch_sub(self.reserved, Ordering::SeqCst);
        }
    }
}

// ---------------------------------------------------------------------------
// Telemetry
// ---------------------------------------------------------------------------

/// Live probe counters.
#[derive(Debug, Default)]
pub struct Telemetry {
    pub get: AtomicU64,
    pub head: AtomicU64,
    pub list: AtomicU64,
    pub wire_bytes: AtomicU64,
    pub retries: AtomicU64,
    pub throttled: AtomicU64,
    pub zero_byte_skipped: AtomicU64,
    pub gap_reads: AtomicU64,
    pub lance_meta_hint_hits: AtomicU64,
    pub lance_meta_hint_misses: AtomicU64,
    pub range_ignored: AtomicBool,
    /// Requests currently in flight; must return to 0 after any scan.
    pub inflight: AtomicU64,
}

/// Serializable snapshot of [`Telemetry`] (`probe_telemetry` in the JSON envelope).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeTelemetry {
    pub get: u64,
    pub head: u64,
    pub list: u64,
    pub wire_bytes: u64,
    pub retries: u64,
    pub throttled: u64,
    pub zero_byte_skipped: u64,
    pub gap_reads: u64,
    pub lance_meta_hint_hits: u64,
    pub lance_meta_hint_misses: u64,
    pub range_ignored: bool,
}

impl Telemetry {
    pub fn snapshot(&self) -> ProbeTelemetry {
        let l = |a: &AtomicU64| a.load(Ordering::SeqCst);
        ProbeTelemetry {
            get: l(&self.get),
            head: l(&self.head),
            list: l(&self.list),
            wire_bytes: l(&self.wire_bytes),
            retries: l(&self.retries),
            throttled: l(&self.throttled),
            zero_byte_skipped: l(&self.zero_byte_skipped),
            gap_reads: l(&self.gap_reads),
            lance_meta_hint_hits: l(&self.lance_meta_hint_hits),
            lance_meta_hint_misses: l(&self.lance_meta_hint_misses),
            range_ignored: self.range_ignored.load(Ordering::SeqCst),
        }
    }

    pub(crate) fn add(&self, c: &AtomicU64, n: u64) {
        let _ = self;
        c.fetch_add(n, Ordering::SeqCst);
    }

    pub fn inflight(&self) -> u64 {
        self.inflight.load(Ordering::SeqCst)
    }
}

/// Decrements `inflight` on drop.
#[derive(Debug)]
pub(crate) struct InflightGuard(Arc<Telemetry>);

impl InflightGuard {
    pub(crate) fn new(t: &Arc<Telemetry>) -> Self {
        t.inflight.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(t))
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.inflight.fetch_sub(1, Ordering::SeqCst);
    }
}

// ---------------------------------------------------------------------------
// AIMD concurrency limiter
// ---------------------------------------------------------------------------

/// Additive-increase / multiplicative-decrease concurrency limit.
#[derive(Debug)]
pub struct Aimd {
    sem: Arc<Semaphore>,
    limit: AtomicUsize,
    successes: AtomicUsize,
    /// Permits to forget when they come back (after a decrease that could not
    /// forget enough idle permits).
    debt: AtomicUsize,
    min: usize,
    max: usize,
    increase_every: usize,
}

impl Aimd {
    pub fn new(initial: usize, min: usize, max: usize) -> Self {
        let initial = initial.clamp(min.max(1), max.max(1));
        Self {
            sem: Arc::new(Semaphore::new(initial)),
            limit: AtomicUsize::new(initial),
            successes: AtomicUsize::new(0),
            debt: AtomicUsize::new(0),
            min: min.max(1),
            max: max.max(1),
            increase_every: 32,
        }
    }

    pub fn limit(&self) -> usize {
        self.limit.load(Ordering::SeqCst)
    }

    pub async fn acquire(self: &Arc<Self>, cancel: &CancellationToken) -> Result<AimdPermit> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(CoreError::Cancelled),
            p = Arc::clone(&self.sem).acquire_owned() => {
                let permit = p.map_err(|_| CoreError::Cancelled)?;
                Ok(AimdPermit { permit: Some(permit), owner: Arc::clone(self) })
            }
        }
    }

    pub fn on_success(&self) {
        let n = self.successes.fetch_add(1, Ordering::SeqCst) + 1;
        if n >= self.increase_every {
            self.successes.store(0, Ordering::SeqCst);
            let cur = self.limit.load(Ordering::SeqCst);
            if cur < self.max
                && self
                    .limit
                    .compare_exchange(cur, cur + 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                let paid_debt = {
                    let mut d = self.debt.load(Ordering::SeqCst);
                    loop {
                        let Some(next) = d.checked_sub(1) else {
                            break false;
                        };
                        match self.debt.compare_exchange_weak(
                            d,
                            next,
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                        ) {
                            Ok(_) => break true,
                            Err(actual) => d = actual,
                        }
                    }
                };
                if !paid_debt {
                    self.sem.add_permits(1);
                }
            }
        }
    }

    pub fn on_throttle(&self) {
        self.successes.store(0, Ordering::SeqCst);
        let cur = self.limit.load(Ordering::SeqCst);
        let new = (cur / 2).max(self.min);
        if new < cur
            && self
                .limit
                .compare_exchange(cur, new, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            let delta = cur - new;
            let forgotten = self.sem.forget_permits(delta);
            self.debt.fetch_add(delta - forgotten, Ordering::SeqCst);
        }
    }
}

/// A concurrency slot.
#[derive(Debug)]
pub struct AimdPermit {
    permit: Option<OwnedSemaphorePermit>,
    owner: Arc<Aimd>,
}

impl Drop for AimdPermit {
    fn drop(&mut self) {
        if let Some(p) = self.permit.take() {
            let debt = &self.owner.debt;
            let mut cur = debt.load(Ordering::SeqCst);
            while cur > 0 {
                match debt.compare_exchange(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst) {
                    Ok(_) => {
                        p.forget();
                        return;
                    }
                    Err(actual) => cur = actual,
                }
            }
            drop(p);
        }
    }
}

// ---------------------------------------------------------------------------
// Retry policy
// ---------------------------------------------------------------------------

/// Exponential backoff with full jitter.
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub base: Duration,
    pub cap: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 5,
            base: Duration::from_millis(100),
            cap: Duration::from_secs(10),
        }
    }
}

impl RetryPolicy {
    /// Delay before retry number `attempt` (0-based), honouring `Retry-After`.
    pub fn delay(&self, attempt: u32, retry_after: Option<Duration>) -> Duration {
        if let Some(ra) = retry_after {
            return ra.min(self.cap);
        }
        let exp = self
            .base
            .saturating_mul(1u32.checked_shl(attempt.min(20)).unwrap_or(u32::MAX))
            .min(self.cap);
        Duration::from_nanos(fastrand::u64(0..=exp.as_nanos() as u64))
    }
}

// ---------------------------------------------------------------------------
// Probe context
// ---------------------------------------------------------------------------

/// Everything a probe operation needs besides the reader.
#[derive(Debug, Clone)]
pub struct ProbeCx {
    pub cancel: CancellationToken,
    pub budget: Arc<Budget>,
    pub telemetry: Arc<Telemetry>,
    pub limiter: Arc<Aimd>,
    pub retry: RetryPolicy,
}

impl ProbeCx {
    pub fn new(budget: Budget, cancel: CancellationToken) -> Self {
        Self {
            cancel,
            budget: Arc::new(budget),
            telemetry: Arc::new(Telemetry::default()),
            limiter: Arc::new(Aimd::new(16, 1, 256)),
            retry: RetryPolicy::default(),
        }
    }

    /// Unlimited budget, fresh token.
    pub fn unlimited() -> Self {
        Self::new(Budget::unlimited(), CancellationToken::new())
    }

    pub fn check_cancel(&self) -> Result<()> {
        if self.cancel.is_cancelled() {
            Err(CoreError::Cancelled)
        } else {
            Ok(())
        }
    }

    /// Sleep unless cancelled first.
    pub async fn sleep(&self, d: Duration) -> Result<()> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => Err(CoreError::Cancelled),
            _ = tokio::time::sleep(d) => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_refunds_and_trips() {
        let b = Arc::new(Budget::new(Some(2), Some(100)));
        let r = b.reserve(60).unwrap();
        r.settle(10);
        assert_eq!(b.bytes_used(), 10);
        let r2 = b.reserve(90).unwrap();
        drop(r2);
        assert_eq!(b.bytes_used(), 10);
        assert_eq!(b.requests_used(), 2);
        assert!(matches!(b.reserve(1), Err(CoreError::BudgetExceeded(_))));
        assert!(b.exceeded());
        assert_eq!(b.requests_used(), 2);
    }

    #[test]
    fn budget_bytes_limit() {
        let b = Arc::new(Budget::new(None, Some(100)));
        assert!(b.reserve(101).is_err());
        assert_eq!(b.requests_used(), 0);
        assert_eq!(b.bytes_used(), 0);
    }

    #[tokio::test]
    async fn aimd_halves_and_grows() {
        let a = Arc::new(Aimd::new(16, 1, 256));
        let c = CancellationToken::new();
        let held: Vec<_> = futures::future::join_all((0..16).map(|_| a.acquire(&c)))
            .await
            .into_iter()
            .map(|r| r.unwrap())
            .collect();
        a.on_throttle();
        assert_eq!(a.limit(), 8);
        drop(held);
        assert_eq!(a.sem.available_permits(), 8);
        for _ in 0..32 {
            a.on_success();
        }
        assert_eq!(a.limit(), 9);
        assert_eq!(a.sem.available_permits(), 9);
    }

    #[tokio::test]
    async fn aimd_acquire_respects_cancel() {
        let a = Arc::new(Aimd::new(1, 1, 1));
        let c = CancellationToken::new();
        let _p = a.acquire(&c).await.unwrap();
        c.cancel();
        assert!(matches!(a.acquire(&c).await, Err(CoreError::Cancelled)));
    }

    #[test]
    fn retry_after_wins_and_is_capped() {
        let p = RetryPolicy::default();
        assert_eq!(
            p.delay(0, Some(Duration::from_secs(2))),
            Duration::from_secs(2)
        );
        assert_eq!(
            p.delay(0, Some(Duration::from_secs(99))),
            Duration::from_secs(10)
        );
        assert!(p.delay(30, None) <= Duration::from_secs(10));
    }
}
