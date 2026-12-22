//! Test support for Corecut: golden corpus generators (real Parquet,
//! Iceberg and Lance bytes) and a mock S3 server.

use std::path::Path;
use std::time::{Duration, SystemTime};

pub use arrow_array;

pub mod iceberg_gen;
pub mod lance_gen;
pub mod mock_s3;
pub mod parquet_gen;

/// A generated file, relative to a dataset root.
#[derive(Debug, Clone)]
pub struct GenFile {
    pub rel: String,
    pub bytes: Vec<u8>,
    /// Age (seconds before now) to give the file's modification time.
    pub age_secs: Option<u64>,
}

impl GenFile {
    pub fn new(rel: &str, bytes: Vec<u8>) -> Self {
        Self {
            rel: rel.to_string(),
            bytes,
            age_secs: None,
        }
    }

    pub fn aged(mut self, secs: u64) -> Self {
        self.age_secs = Some(secs);
        self
    }
}

/// Write files under `root`, setting modification times.
pub fn write_dir(root: &Path, files: &[GenFile]) {
    for f in files {
        let p = root.join(&f.rel);
        std::fs::create_dir_all(p.parent().expect("parent")).expect("mkdir");
        std::fs::write(&p, &f.bytes).expect("write");
        if let Some(age) = f.age_secs {
            let t = SystemTime::now() - Duration::from_secs(age);
            std::fs::File::options()
                .write(true)
                .open(&p)
                .expect("open")
                .set_modified(t)
                .expect("mtime");
        }
    }
}

/// Upload files to the mock server under `bucket/prefix/`.
pub fn upload(s3: &mock_s3::MockS3, bucket: &str, prefix: &str, files: &[GenFile]) {
    for f in files {
        let key = if prefix.is_empty() {
            f.rel.clone()
        } else {
            format!("{prefix}/{}", f.rel)
        };
        let lm = match f.age_secs {
            Some(a) => rfc3339(SystemTime::now() - Duration::from_secs(a)),
            None => rfc3339(SystemTime::now()),
        };
        s3.put_with_mtime(bucket, &key, f.bytes.clone(), &lm);
    }
}

/// RFC 3339 UTC timestamp without external crates.
pub fn rfc3339(t: SystemTime) -> String {
    let secs = t
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0) as i64;
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    // Civil from days (Howard Hinnant).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.000Z",
        sod / 3600,
        (sod % 3600) / 60,
        sod % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_epoch() {
        assert_eq!(rfc3339(SystemTime::UNIX_EPOCH), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            rfc3339(SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000)),
            "2023-11-14T22:13:20.000Z"
        );
    }
}
