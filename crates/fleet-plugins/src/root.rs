//! Content addressing: [`RootId`], the canonical hash and [`PluginRef`].

use std::fmt;
use std::str::FromStr;

use data_encoding::HEXLOWER;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::error::StoreError;
use crate::filemap::FileMap;
use crate::layout::{LayoutSet, detect_layouts};

/// Version of the canonical hash format. Bumping it changes every [`RootId`].
pub const HASH_FORMAT_VERSION: u8 = 1;

/// SHA-256 over a canonical encoding of a [`FileMap`].
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RootId([u8; 32]);

impl RootId {
    /// The raw digest.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Lowercase hex (the root directory name).
    #[must_use]
    pub fn to_hex(&self) -> String {
        HEXLOWER.encode(&self.0)
    }
}

impl fmt::Display for RootId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl fmt::Debug for RootId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RootId({})", &self.to_hex()[..12])
    }
}

impl FromStr for RootId {
    type Err = StoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bad = || StoreError::InvalidRootId(s.to_owned());
        if s.len() != 64 {
            return Err(bad());
        }
        let decoded = HEXLOWER.decode(s.as_bytes()).map_err(|_| bad())?;
        <[u8; 32]>::try_from(decoded.as_slice())
            .map(Self)
            .map_err(|_| bad())
    }
}

impl Serialize for RootId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for RootId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        raw.parse().map_err(serde::de::Error::custom)
    }
}

/// The canonical content hash of `files`.
///
/// `sha256( "fleet-plugin-root" NUL <version> NUL  then, for each file in
/// ascending path order: path-bytes NUL len(u64, big-endian) bytes )`.
/// The length prefix makes the encoding unambiguous without a separator
/// after the data. File modes are deliberately not part of the hash (they are
/// derived from content on publish), and neither are empty directories.
#[must_use]
pub fn root_id(files: &FileMap) -> RootId {
    let mut hasher = Sha256::new();
    hasher.update(b"fleet-plugin-root\0");
    hasher.update([HASH_FORMAT_VERSION, 0]);
    for (path, bytes) in files {
        hasher.update(path.as_str().as_bytes());
        hasher.update([0]);
        hasher.update((bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
    }
    RootId(hasher.finalize().into())
}

/// A handle to a published root: its content id plus the layouts it carries.
///
/// Cheap to copy and to persist; resolve it to a path with
/// [`crate::PluginStore::root_path`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PluginRef {
    id: RootId,
    layouts: LayoutSet,
}

impl PluginRef {
    /// Builds a ref for `files`, computing the id and detecting layouts.
    #[must_use]
    pub fn for_files(files: &FileMap) -> Self {
        Self {
            id: root_id(files),
            layouts: detect_layouts(files),
        }
    }

    /// Rebuilds a ref from persisted parts.
    #[must_use]
    pub const fn from_parts(id: RootId, layouts: LayoutSet) -> Self {
        Self { id, layouts }
    }

    /// The content id.
    #[must_use]
    pub const fn id(&self) -> RootId {
        self.id
    }

    /// The layouts whose marker files the root contains.
    #[must_use]
    pub const fn layouts(&self) -> LayoutSet {
        self.layouts
    }
}

/// Fingerprint of an unordered selection of roots (for snapshot ids and
/// caches): `sha256` over the sorted, de-duplicated ids.
#[must_use]
pub fn selection_fingerprint(refs: &[PluginRef]) -> String {
    let mut ids: Vec<RootId> = refs.iter().map(PluginRef::id).collect();
    ids.sort_unstable();
    ids.dedup();
    let mut hasher = Sha256::new();
    hasher.update(b"fleet-plugin-selection\0");
    for id in ids {
        hasher.update(id.as_bytes());
    }
    HEXLOWER.encode(&hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filemap::FileMapExt;

    fn map(entries: &[(&str, &str)]) -> FileMap {
        let mut m = FileMap::new();
        for (p, c) in entries {
            m.insert_text(p, *c).unwrap();
        }
        m
    }

    #[test]
    fn hash_is_stable_and_order_independent() {
        let a = map(&[("a", "1"), ("b", "2")]);
        let b = map(&[("b", "2"), ("a", "1")]);
        assert_eq!(root_id(&a), root_id(&b));
        // Pinned value: changing the encoding must bump HASH_FORMAT_VERSION.
        assert_eq!(
            root_id(&a).to_hex(),
            "02b18037b911fe22166ff6bd98866733219bcdd128beebafbf2500e594966e9f",
            "update the pinned digest only together with HASH_FORMAT_VERSION"
        );
    }

    #[test]
    fn hash_distinguishes_boundaries() {
        // "a"+"bc" vs "ab"+"c" must not collide thanks to NUL + length.
        let x = map(&[("a", "bc")]);
        let y = map(&[("ab", "c")]);
        assert_ne!(root_id(&x), root_id(&y));
        let z = map(&[("a", "b"), ("c", "")]);
        let w = map(&[("a", ""), ("bc", "")]);
        assert_ne!(root_id(&z), root_id(&w));
        assert_ne!(root_id(&map(&[])), root_id(&map(&[("a", "")])));
    }

    #[test]
    fn id_parses_and_roundtrips() {
        let id = root_id(&map(&[("a", "1")]));
        assert_eq!(id.to_hex().parse::<RootId>().unwrap(), id);
        assert!("xyz".parse::<RootId>().is_err());
        assert!("G".repeat(64).parse::<RootId>().is_err());
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(serde_json::from_str::<RootId>(&json).unwrap(), id);
    }

    #[test]
    fn selection_fingerprint_ignores_order_and_duplicates() {
        let a = PluginRef::for_files(&map(&[("a", "1")]));
        let b = PluginRef::for_files(&map(&[("b", "2")]));
        assert_eq!(
            selection_fingerprint(&[a, b]),
            selection_fingerprint(&[b, a, a])
        );
        assert_ne!(selection_fingerprint(&[a]), selection_fingerprint(&[a, b]));
    }
}
