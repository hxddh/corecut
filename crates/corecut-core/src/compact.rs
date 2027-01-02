//! Compact in-memory forms of the values a column chunk row repeats
//! millions of times (a table of 2,000 files × 10,000 columns has 20
//! million chunks).
//!
//! - [`Sym`]: a codec or encoding name, interned process-wide as a 2-byte
//!   id (a dataset names a dozen of them, each chunk used to own a copy).
//! - [`EncList`]: a chunk's list of encodings, interned the same way.
//! - [`KeyBytes`] / [`SmallStr`]: a sort key or its display text, kept
//!   inline up to 14 bytes (every number and date key, most of their
//!   texts), on the heap beyond.
//! - [`OptU64`]: an optional count in 8 bytes (`u64::MAX` is "none").
//!
//! They serialize exactly as the `String`, `Vec<String>` and `Vec<u8>` they
//! replace, so archives and reports are unchanged: this is only how rows
//! are held in memory.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::num::NonZeroU16;
use std::ops::Deref;
use std::sync::{OnceLock, PoisonError, RwLock};

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Distinct names (and distinct encoding lists) the interners hold at most.
/// A scan names a few dozen; an archive or report that names more was not
/// written by Corecut, and reading it fails instead of growing memory that
/// is never given back.
pub const MAX_INTERNED: usize = 4096;

/// An append-only interner: ids index `items`, which live for the process.
struct Interner<T: ?Sized + 'static> {
    items: Vec<&'static T>,
    index: HashMap<&'static T, u16>,
}

impl<T: ?Sized + Eq + Hash + 'static> Interner<T> {
    fn get(lock: &RwLock<Self>, id: u16) -> &'static T {
        lock.read().unwrap_or_else(PoisonError::into_inner).items[usize::from(id)]
    }

    /// The id of `v`, interned with `make` if new; `None` when full.
    fn intern(lock: &RwLock<Self>, v: &T, make: impl FnOnce() -> &'static T) -> Option<u16> {
        if let Some(id) = lock
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .index
            .get(v)
        {
            return Some(*id);
        }
        let mut t = lock.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(id) = t.index.get(v) {
            return Some(*id);
        }
        if t.items.len() >= MAX_INTERNED {
            return None;
        }
        let id = u16::try_from(t.items.len()).ok()?;
        let leaked = make();
        t.items.push(leaked);
        t.index.insert(leaked, id);
        Some(id)
    }
}

fn names() -> &'static RwLock<Interner<str>> {
    static T: OnceLock<RwLock<Interner<str>>> = OnceLock::new();
    T.get_or_init(|| {
        // Id 0 is the placeholder past the limit (never returned for a
        // name the interner holds).
        let mut index = HashMap::new();
        index.insert(Sym::OVERFLOW_TEXT, 0);
        RwLock::new(Interner {
            items: vec![Sym::OVERFLOW_TEXT],
            index,
        })
    })
}

fn lists() -> &'static RwLock<Interner<[Sym]>> {
    static T: OnceLock<RwLock<Interner<[Sym]>>> = OnceLock::new();
    T.get_or_init(|| {
        let empty: &'static [Sym] = &[];
        let mut index = HashMap::new();
        index.insert(empty, 0);
        RwLock::new(Interner {
            items: vec![empty],
            index,
        })
    })
}

/// Maximum UTF-8 byte length of a single interned codec or encoding name.
pub const MAX_SYM_BYTES: usize = 64;
/// Maximum number of entries in a single interned encoding list.
pub const MAX_ENC_LIST_LEN: usize = 64;

/// An interned name: a codec (`ZSTD`) or an encoding (`PLAIN`). Two bytes;
/// reads as the `str` it names.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Sym(NonZeroU16);

impl Sym {
    const OVERFLOW_TEXT: &'static str = "(other)";

    /// `name`, interned. Past [`MAX_INTERNED`] distinct names (never for
    /// what a scan finds: codecs and encodings are closed sets) it reads as
    /// `(other)`; [`Sym::try_new`] refuses instead.
    pub fn new(name: &str) -> Self {
        Self::try_new(name).unwrap_or(Self(NonZeroU16::MIN))
    }

    /// `name`, interned; `None` when `name` exceeds [`MAX_SYM_BYTES`] or the
    /// interner is full.
    pub fn try_new(name: &str) -> Option<Self> {
        if name.len() > MAX_SYM_BYTES {
            return None;
        }
        let id = Interner::intern(names(), name, || Box::leak(name.into()))?;
        // Id 0 is taken by the placeholder; names start at 1. Store id + 1.
        NonZeroU16::new(id.checked_add(1)?).map(Self)
    }

    pub fn as_str(&self) -> &'static str {
        Interner::get(names(), self.0.get() - 1)
    }
}

impl Deref for Sym {
    type Target = str;
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for Sym {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Borrow<str> for Sym {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl PartialOrd for Sym {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Sym {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl PartialEq<str> for Sym {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for Sym {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl fmt::Debug for Sym {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl fmt::Display for Sym {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<&str> for Sym {
    fn from(s: &str) -> Self {
        Self::new(s)
    }
}

impl From<String> for Sym {
    fn from(s: String) -> Self {
        Self::new(&s)
    }
}

impl From<Sym> for String {
    fn from(s: Sym) -> Self {
        s.as_str().to_string()
    }
}

impl Serialize for Sym {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Sym {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = std::borrow::Cow::<'de, str>::deserialize(d)?;
        Self::try_new(&s)
            .ok_or_else(|| D::Error::custom("too many or overly long codec or encoding names"))
    }
}

/// An interned list of encoding names. Two bytes; reads as `[Sym]`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct EncList(u16);

impl EncList {
    /// `names`, interned. Past [`MAX_INTERNED`] distinct lists it is empty;
    /// [`EncList::try_new`] refuses instead.
    pub fn new<S: AsRef<str>>(names: impl IntoIterator<Item = S>) -> Self {
        let syms: Vec<Sym> = names
            .into_iter()
            .take(MAX_ENC_LIST_LEN)
            .map(|n| Sym::new(n.as_ref()))
            .collect();
        Self::from_syms(&syms).unwrap_or_default()
    }

    /// `names`, interned; `None` once an interner is full or a name/list is too long.
    pub fn try_new<S: AsRef<str>>(names: impl IntoIterator<Item = S>) -> Option<Self> {
        let mut syms = Vec::new();
        for n in names {
            if syms.len() >= MAX_ENC_LIST_LEN {
                return None;
            }
            syms.push(Sym::try_new(n.as_ref())?);
        }
        Self::from_syms(&syms)
    }

    fn from_syms(syms: &[Sym]) -> Option<Self> {
        if syms.len() > MAX_ENC_LIST_LEN {
            return None;
        }
        Interner::intern(lists(), syms, || Box::leak(syms.into())).map(Self)
    }

    pub fn as_slice(&self) -> &'static [Sym] {
        Interner::get(lists(), self.0)
    }

    /// The names, owned.
    pub fn to_strings(&self) -> Vec<String> {
        self.iter().map(|s| s.to_string()).collect()
    }
}

impl Deref for EncList {
    type Target = [Sym];
    fn deref(&self) -> &[Sym] {
        self.as_slice()
    }
}

impl fmt::Debug for EncList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.as_slice()).finish()
    }
}

impl<S: AsRef<str>> From<Vec<S>> for EncList {
    fn from(v: Vec<S>) -> Self {
        Self::new(v)
    }
}

impl<S: AsRef<str>, const N: usize> From<[S; N]> for EncList {
    fn from(v: [S; N]) -> Self {
        Self::new(v)
    }
}

impl Serialize for EncList {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(self.as_slice().iter().map(Sym::as_str))
    }
}

impl<'de> Deserialize<'de> for EncList {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let v = Vec::<std::borrow::Cow<'de, str>>::deserialize(d)?;
        Self::try_new(&v).ok_or_else(|| D::Error::custom("too many distinct encoding lists"))
    }
}

/// Bytes kept inline (no allocation) up to this length.
const INLINE: usize = 14;

/// Heap bytes a [`KeyBytes`] or [`SmallStr`] of `len` bytes holds beyond its
/// inline 16: none up to 14 bytes, else the value plus its two boxes.
pub fn spilled_bytes(len: usize) -> u64 {
    if len <= INLINE {
        0
    } else {
        (len + std::mem::size_of::<Spilled>() + 16) as u64
    }
}

/// Longer bytes, behind a thin pointer (so the enum stays 16 bytes).
#[derive(Clone)]
struct Spilled(Box<[u8]>);

#[derive(Clone)]
enum Repr {
    Inline { len: u8, buf: [u8; INLINE] },
    Heap(Box<Spilled>),
}

/// A short byte string: a sort key. 16 bytes, inline up to 14 bytes (every
/// number and date key, short strings); reads as `[u8]`.
#[derive(Clone)]
pub struct KeyBytes(Repr);

impl KeyBytes {
    pub fn new(b: &[u8]) -> Self {
        if b.len() <= INLINE {
            let mut buf = [0u8; INLINE];
            buf[..b.len()].copy_from_slice(b);
            Self(Repr::Inline {
                len: b.len() as u8,
                buf,
            })
        } else {
            Self(Repr::Heap(Box::new(Spilled(b.into()))))
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        match &self.0 {
            Repr::Inline { len, buf } => &buf[..usize::from(*len)],
            Repr::Heap(b) => &b.0,
        }
    }

    pub fn to_vec(&self) -> Vec<u8> {
        self.as_slice().to_vec()
    }
}

impl Deref for KeyBytes {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsRef<[u8]> for KeyBytes {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl Borrow<[u8]> for KeyBytes {
    fn borrow(&self) -> &[u8] {
        self.as_slice()
    }
}

impl PartialEq for KeyBytes {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for KeyBytes {}

impl Hash for KeyBytes {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.as_slice().hash(h);
    }
}

impl PartialOrd for KeyBytes {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for KeyBytes {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

impl PartialEq<[u8]> for KeyBytes {
    fn eq(&self, other: &[u8]) -> bool {
        self.as_slice() == other
    }
}

impl PartialEq<Vec<u8>> for KeyBytes {
    fn eq(&self, other: &Vec<u8>) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl fmt::Debug for KeyBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_slice(), f)
    }
}

impl From<Vec<u8>> for KeyBytes {
    fn from(v: Vec<u8>) -> Self {
        if v.len() <= INLINE {
            Self::new(&v)
        } else {
            Self(Repr::Heap(Box::new(Spilled(v.into_boxed_slice()))))
        }
    }
}

impl From<&[u8]> for KeyBytes {
    fn from(v: &[u8]) -> Self {
        Self::new(v)
    }
}

impl From<KeyBytes> for Vec<u8> {
    fn from(k: KeyBytes) -> Self {
        k.to_vec()
    }
}

/// A short string: a sort key's display text. 16 bytes, inline up to 14
/// bytes; reads as `str`.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SmallStr(KeyBytes);

impl SmallStr {
    pub fn new(s: &str) -> Self {
        Self(KeyBytes::new(s.as_bytes()))
    }

    pub fn as_str(&self) -> &str {
        // Built from a `str` only: always valid.
        std::str::from_utf8(self.0.as_slice()).unwrap_or_default()
    }
}

impl Deref for SmallStr {
    type Target = str;
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for SmallStr {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Borrow<str> for SmallStr {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq<str> for SmallStr {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for SmallStr {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl fmt::Debug for SmallStr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl fmt::Display for SmallStr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<String> for SmallStr {
    fn from(s: String) -> Self {
        let v = s.into_bytes();
        Self(KeyBytes::from(v))
    }
}

impl From<&str> for SmallStr {
    fn from(s: &str) -> Self {
        Self::new(s)
    }
}

impl From<SmallStr> for String {
    fn from(s: SmallStr) -> Self {
        s.as_str().to_string()
    }
}

impl Serialize for SmallStr {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for SmallStr {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(Self::new(&std::borrow::Cow::<'de, str>::deserialize(d)?))
    }
}

/// An optional count (bytes, rows, nulls, a rank) in 8 bytes: `u64::MAX`,
/// which no count reaches, is "none". Serializes as `Option<u64>`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct OptU64(u64);

impl OptU64 {
    pub const NONE: Self = Self(u64::MAX);

    /// `Some(v)`; a `v` of `u64::MAX` reads as none.
    pub const fn some(v: u64) -> Self {
        Self(v)
    }

    pub const fn get(self) -> Option<u64> {
        if self.0 == u64::MAX {
            None
        } else {
            Some(self.0)
        }
    }

    pub const fn is_some(self) -> bool {
        self.0 != u64::MAX
    }

    pub const fn is_none(self) -> bool {
        self.0 == u64::MAX
    }

    pub fn unwrap_or(self, d: u64) -> u64 {
        self.get().unwrap_or(d)
    }

    pub fn unwrap_or_default(self) -> u64 {
        self.get().unwrap_or_default()
    }
}

impl Default for OptU64 {
    fn default() -> Self {
        Self::NONE
    }
}

impl From<Option<u64>> for OptU64 {
    fn from(v: Option<u64>) -> Self {
        v.map_or(Self::NONE, Self)
    }
}

impl From<u64> for OptU64 {
    fn from(v: u64) -> Self {
        Self(v)
    }
}

impl From<OptU64> for Option<u64> {
    fn from(v: OptU64) -> Self {
        v.get()
    }
}

impl PartialEq<Option<u64>> for OptU64 {
    fn eq(&self, other: &Option<u64>) -> bool {
        self.get() == *other
    }
}

impl fmt::Debug for OptU64 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.get(), f)
    }
}

impl Serialize for OptU64 {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.get().serialize(s)
    }
}

impl<'de> Deserialize<'de> for OptU64 {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(Option::<u64>::deserialize(d)?.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(std::mem::size_of::<Option<Sym>>(), 2);
        assert_eq!(std::mem::size_of::<EncList>(), 2);
        assert_eq!(std::mem::size_of::<Option<KeyBytes>>(), 16);
        assert_eq!(std::mem::size_of::<Option<SmallStr>>(), 16);
        assert_eq!(std::mem::size_of::<OptU64>(), 8);
        // 296 bytes and 6-8 allocations a chunk in 5.0.
        assert_eq!(std::mem::size_of::<crate::model::ChunkRow>(), 168);
    }

    #[test]
    fn only_long_values_spill() {
        assert_eq!(spilled_bytes(0), 0);
        assert_eq!(spilled_bytes(INLINE), 0);
        assert!(spilled_bytes(INLINE + 1) > (INLINE + 1) as u64);
        assert!(spilled_bytes(1000) >= 1000);
    }

    #[test]
    fn interned_names_read_back_and_compare() {
        let a = Sym::new("ZSTD");
        let b = Sym::from("ZSTD".to_string());
        assert_eq!(a, b);
        assert_eq!(&*a, "ZSTD");
        assert!(a == "ZSTD");
        assert!(Sym::new("GZIP") < a);
        let l = EncList::new(["PLAIN", "RLE"]);
        assert_eq!(l, EncList::from(vec!["PLAIN".to_string(), "RLE".into()]));
        assert_eq!(l.join(","), "PLAIN,RLE");
        assert!(l.iter().any(|e| e == "RLE"));
        assert!(EncList::default().is_empty());
        assert_eq!(EncList::new(Vec::<&str>::new()), EncList::default());
    }

    #[test]
    fn small_bytes_inline_and_heap() {
        for n in [0, 1, 13, 14, 15, 100] {
            let v: Vec<u8> = (0..n as u8).collect();
            let k = KeyBytes::from(v.clone());
            assert_eq!(k.as_slice(), v.as_slice());
            assert_eq!(k, KeyBytes::new(&v));
            let s = "é".repeat(n);
            assert_eq!(SmallStr::from(s.clone()).as_str(), s);
        }
        assert!(KeyBytes::new(b"a") < KeyBytes::new(&[b'a'; 30]));
    }

    #[test]
    fn optional_counts() {
        assert_eq!(OptU64::default().get(), None);
        assert_eq!(OptU64::from(Some(7)).get(), Some(7));
        assert_eq!(serde_json::to_string(&OptU64::NONE).unwrap(), "null");
        assert_eq!(serde_json::to_string(&OptU64::some(3)).unwrap(), "3");
        let back: OptU64 = serde_json::from_str("null").unwrap();
        assert!(back.is_none());
    }

    #[test]
    fn serde_matches_the_owned_forms() {
        let l = EncList::new(["PLAIN", "RLE_DICTIONARY"]);
        assert_eq!(
            serde_json::to_string(&l).unwrap(),
            serde_json::to_string(&vec!["PLAIN", "RLE_DICTIONARY"]).unwrap()
        );
        let back: EncList = serde_json::from_str(r#"["PLAIN","RLE_DICTIONARY"]"#).unwrap();
        assert_eq!(back, l);
        assert_eq!(
            serde_json::to_string(&Sym::new("ZSTD")).unwrap(),
            r#""ZSTD""#
        );
        let s = SmallStr::new("2024-01-01T00:00:00.000000");
        assert_eq!(
            serde_json::to_string(&s).unwrap(),
            r#""2024-01-01T00:00:00.000000""#
        );
    }

    #[test]
    fn oversized_symbols_and_lists_are_rejected() {
        let too_long = "X".repeat(MAX_SYM_BYTES + 1);
        assert!(Sym::try_new(&too_long).is_none());
        let ok = "Z".repeat(MAX_SYM_BYTES);
        assert!(Sym::try_new(&ok).is_some());
        let many: Vec<&str> = vec!["PLAIN"; MAX_ENC_LIST_LEN + 1];
        assert!(EncList::try_new(&many).is_none());
        assert!(EncList::try_new(["PLAIN", &too_long]).is_none());
    }
}
