//! Files a table keeps outside its own bucket: Iceberg's `write.data.path`,
//! Delta shallow clones, Lance base paths, and rescued tables on disk.
//!
//! Only the clouds are followed. A path to this machine or to any web server
//! in a table's metadata is not: whoever wrote the table chose it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;

use crate::error::{CoreError, Result};
use crate::location::Location;
use crate::probe::{ListEntry, ProbeCx, RangeReader, StoreOptions, SuffixRead, reader_for};
use crate::scan::{FAR, ScanCtx};

/// The key of a file in another store: [`FAR`] and its address.
pub(super) fn is_far(key: &str) -> bool {
    key.starts_with(FAR)
}

/// A key as people read it.
pub(super) fn shown(key: &str) -> &str {
    key.strip_prefix(FAR).unwrap_or(key)
}

impl ScanCtx<'_> {
    /// [`ScanCtx::resolve`], and the key of a file another cloud store holds.
    pub(super) fn reach(&self, uri: &str) -> Option<String> {
        self.resolve(uri).or_else(|| {
            let uri = self.rewritten(uri);
            cloud(&uri).map(|_| format!("{FAR}{uri}"))
        })
    }
}

/// The store a cloud address is in, and its key there.
fn cloud(uri: &str) -> Option<(Location, String)> {
    // `az://` / `azure://` leaves the account to this machine's settings.
    if uri
        .trim_start()
        .get(..2)
        .is_some_and(|s| s.eq_ignore_ascii_case("az"))
    {
        return None;
    }
    let mut l = Location::parse(uri).ok()?;
    match &mut l {
        Location::S3 { key, .. }
        | Location::Gcs { key, .. }
        | Location::Azure { key, .. }
        | Location::Hf { key, .. } => {
            let k = std::mem::take(key);
            Some((l, k))
        }
        _ => None,
    }
}

/// Whether the one SAS in the environment may be meant for another account:
/// whoever has it can use it, and here the table names the account.
fn stray_sas(
    home: &Location,
    store: &Location,
    env: impl Fn(&'static str) -> Option<String>,
) -> bool {
    let Location::Azure { account, .. } = store else {
        return false;
    };
    let same = matches!(home, Location::Azure { account: a, .. } if a == account);
    !same
        && env("AZURE_STORAGE_SAS_TOKEN").is_some()
        && env("AZURE_STORAGE_ACCOUNT").is_none()
        && env("AZURE_STORAGE_ACCOUNT_NAME").is_none()
}

/// Reads the table's store, and the others its metadata names.
#[derive(Debug)]
pub(super) struct Abroad<'a> {
    at: &'a Location,
    home: &'a dyn RangeReader,
    opts: &'a StoreOptions,
    stores: Mutex<HashMap<String, Arc<dyn RangeReader>>>,
    seen: Mutex<Seen>,
}

#[derive(Debug, Default)]
pub(super) struct Seen {
    /// Stores a file is missing from.
    pub missing: BTreeSet<String>,
    /// Stores that could not be read, and why.
    pub shut: BTreeMap<String, String>,
}

fn locked<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<'a> Abroad<'a> {
    pub fn new(at: &'a Location, home: &'a dyn RangeReader, opts: &'a StoreOptions) -> Self {
        Self {
            at,
            home,
            opts,
            stores: Mutex::default(),
            seen: Mutex::default(),
        }
    }

    pub fn seen(self) -> Seen {
        self.seen
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn at(&self, uri: &str) -> Result<(String, Arc<dyn RangeReader>, String)> {
        let (store, key) = cloud(uri).ok_or_else(|| CoreError::not_found(uri))?;
        let name = store.display_safe().trim_end_matches('/').to_string();
        let mut stores = locked(&self.stores);
        if let Some(r) = stores.get(&name) {
            return Ok((name, r.clone(), key));
        }
        let r = if stray_sas(self.at, &store, crate::probe::creds::real_env) {
            Err(CoreError::Unsupported(
                "AZURE_STORAGE_SAS_TOKEN is not sent to an account only the table names; set AZURE_STORAGE_ACCOUNT to the one it is for".into(),
            ))
        } else {
            reader_for(&store, self.opts)
        };
        let r = match r {
            Ok(r) => r,
            Err(e) => {
                self.note(&name, &e);
                return Err(e);
            }
        };
        stores.insert(name.clone(), r.clone());
        Ok((name, r, key))
    }

    fn note(&self, store: &str, e: &CoreError) {
        let mut seen = locked(&self.seen);
        match e {
            CoreError::Cancelled | CoreError::BudgetExceeded(_) => {}
            CoreError::NotFound(_) => {
                seen.missing.insert(store.into());
            }
            e => {
                seen.shut
                    .entry(store.into())
                    .or_insert_with(|| e.to_string());
            }
        }
    }
}

#[async_trait]
impl RangeReader for Abroad<'_> {
    async fn get_suffix(&self, key: &str, n: u64, cx: &ProbeCx) -> Result<SuffixRead> {
        let Some(uri) = key.strip_prefix(FAR) else {
            return self.home.get_suffix(key, n, cx).await;
        };
        let (store, reader, key) = self.at(uri)?;
        let r = reader.get_suffix(&key, n, cx).await;
        if let Err(e) = &r {
            self.note(&store, e);
        }
        r
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
        if_match: Option<&str>,
        cx: &ProbeCx,
    ) -> Result<Bytes> {
        let Some(uri) = key.strip_prefix(FAR) else {
            return self.home.get_range(key, range, if_match, cx).await;
        };
        let (_, reader, key) = self.at(uri)?;
        reader.get_range(&key, range, if_match, cx).await
    }

    async fn list_prefix(&self, prefix: &str, cx: &ProbeCx) -> Result<Vec<ListEntry>> {
        self.home.list_prefix(prefix, cx).await
    }

    fn needed(&self, key: &str) {
        if !is_far(key) {
            self.home.needed(key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sas_goes_to_no_account_the_table_alone_names() {
        let at = |s: &str| Location::parse(s).unwrap();
        let (mine, other) = (
            at("abfss://c@mine.dfs.core.windows.net/t"),
            at("abfss://c@other.dfs.core.windows.net/"),
        );
        let sas = |n: &str| (n == "AZURE_STORAGE_SAS_TOKEN").then(|| "sig=x".to_string());
        let bound = |n: &str| n.starts_with("AZURE_STORAGE_").then(|| "mine".to_string());
        assert!(stray_sas(&mine, &other, sas));
        assert!(stray_sas(&at("/d/t"), &other, sas));
        assert!(!stray_sas(&mine, &mine, sas));
        // Said whose it is, it is sent to no other already.
        assert!(!stray_sas(&mine, &other, bound));
        assert!(!stray_sas(&mine, &other, |_| None));
        assert!(!stray_sas(&mine, &at("s3://b/x"), sas));
    }

    #[test]
    fn only_clouds_are_followed() {
        for (uri, at) in [
            ("s3a://b/x/y z", "s3://b/ x/y z"),
            ("gs://b/x", "gs://b/ x"),
            (
                "abfss://c@acct.dfs.core.windows.net/x",
                "abfss://c@acct.dfs.core.windows.net/ x",
            ),
        ] {
            let (l, k) = cloud(uri).unwrap();
            assert_eq!(format!("{} {k}", l.display_safe()), at);
        }
        for uri in [
            "/etc/passwd",
            "file:///etc/passwd",
            "https://h/x",
            "http://169.254.169.254/x",
            "az://c/x",
            "AZ://c/x",
            "Azure://c/x",
            "  AZ://c/x",
            "abfss://c@acct.dfs.evil.example/x",
            "s3://evil%2Eexample/x",
        ] {
            assert!(cloud(uri).is_none(), "{uri}");
        }
    }
}
