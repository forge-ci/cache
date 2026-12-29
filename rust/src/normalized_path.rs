//! Normalized, platform-aware owned path type replacing raw `std::path::PathBuf`
//! (forge-ci/soldr#5846, #5836, #5818).

#![allow(clippy::disallowed_types, clippy::disallowed_methods)]

use std::cmp::Ordering;
use std::ffi::{OsStr, OsString};
use std::fs::DirEntry;
use std::hash::{Hash, Hasher};
use std::io;
use std::ops::Deref;
use std::path::{Component, Path, PathBuf, StripPrefixError};
use std::sync::Arc;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A lexically normalized, platform-aware owned path representation.
///
/// Mirrors `kernal_api::NormalizedPath` / `zccache_core::path::NormalizedPath`
/// semantics without external dependencies: `.` and `..` components are folded
/// lexically without filesystem I/O, and equality/hashing/ordering compare on a
/// precomputed normalized comparison key.
#[derive(Debug, Clone)]
pub struct NormalizedPath {
    path: Arc<Path>,
    key: Arc<str>,
}

impl NormalizedPath {
    /// Create a new normalized path from any path-like reference.
    #[must_use]
    pub fn new(path: impl AsRef<Path>) -> Self {
        let normalized = normalize(path.as_ref());
        let key: Arc<str> = Arc::from(normalize_for_key(&normalized));
        let path: Arc<Path> = Arc::from(normalized);
        Self { path, key }
    }

    /// Construct a normalized path from a `std::fs::DirEntry`.
    #[must_use]
    pub fn from_dir_entry(entry: &DirEntry) -> Self {
        Self::new(entry.path())
    }

    /// Return the normalized current working directory.
    pub fn current_dir() -> io::Result<Self> {
        std::env::current_dir().map(Self::new)
    }

    /// Return the normalized path of the current executable.
    pub fn current_exe() -> io::Result<Self> {
        std::env::current_exe().map(Self::new)
    }

    /// Return the normalized system temporary directory.
    #[must_use]
    pub fn temp_dir() -> Self {
        Self::new(std::env::temp_dir())
    }

    /// Canonicalize a path on disk and wrap the result as a `NormalizedPath`.
    pub fn canonicalize(path: impl AsRef<Path>) -> io::Result<Self> {
        std::fs::canonicalize(path).map(Self::new)
    }

    /// Read a symbolic link target and wrap it as a `NormalizedPath`.
    pub fn read_link(path: impl AsRef<Path>) -> io::Result<Self> {
        std::fs::read_link(path).map(Self::new)
    }

    /// Returns the underlying borrowed `&Path`.
    #[must_use]
    pub fn as_path(&self) -> &Path {
        &self.path
    }

    /// Returns the underlying borrowed `&OsStr`.
    #[must_use]
    pub fn as_os_str(&self) -> &OsStr {
        self.path.as_os_str()
    }

    /// Returns the precomputed comparison key.
    #[must_use]
    pub fn case_key(&self) -> &str {
        &self.key
    }

    /// Join a relative or absolute path segment onto this normalized path.
    #[must_use]
    pub fn join(&self, path: impl AsRef<Path>) -> Self {
        Self::new(self.path.join(path))
    }

    /// Return a new normalized path with the given extension.
    #[must_use]
    pub fn with_extension(&self, extension: impl AsRef<OsStr>) -> Self {
        Self::new(self.path.with_extension(extension))
    }

    /// Return a new normalized path with the given file name.
    #[must_use]
    pub fn with_file_name(&self, file_name: impl AsRef<OsStr>) -> Self {
        Self::new(self.path.with_file_name(file_name))
    }

    /// Return the parent directory as a `NormalizedPath`, if any.
    #[must_use]
    pub fn parent(&self) -> Option<Self> {
        self.path.parent().map(Self::new)
    }

    /// Return whether this path is contained beneath `base` on component boundaries.
    #[must_use]
    pub fn starts_with(&self, base: impl AsRef<Path>) -> bool {
        let base = Self::new(base);
        Path::new(self.key.as_ref()).starts_with(Path::new(base.key.as_ref()))
    }

    /// Remove a normalized component prefix from this path.
    pub fn strip_prefix(&self, base: impl AsRef<Path>) -> Result<&Path, StripPrefixError> {
        let base = Self::new(base);
        Path::new(self.key.as_ref()).strip_prefix(Path::new(base.key.as_ref()))
    }
}

impl PartialEq for NormalizedPath {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for NormalizedPath {}

impl Hash for NormalizedPath {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key.hash(state);
    }
}

impl PartialOrd for NormalizedPath {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for NormalizedPath {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key.cmp(&other.key)
    }
}

impl PartialEq<Path> for NormalizedPath {
    fn eq(&self, other: &Path) -> bool {
        self == &Self::new(other)
    }
}

impl PartialEq<&Path> for NormalizedPath {
    fn eq(&self, other: &&Path) -> bool {
        self == *other
    }
}

impl PartialEq<NormalizedPath> for Path {
    fn eq(&self, other: &NormalizedPath) -> bool {
        other == self
    }
}

impl PartialEq<&NormalizedPath> for Path {
    fn eq(&self, other: &&NormalizedPath) -> bool {
        *other == self
    }
}

impl AsRef<Path> for NormalizedPath {
    fn as_ref(&self) -> &Path {
        self.as_path()
    }
}

impl AsRef<OsStr> for NormalizedPath {
    fn as_ref(&self) -> &OsStr {
        self.as_os_str()
    }
}

impl Deref for NormalizedPath {
    type Target = Path;

    fn deref(&self) -> &Self::Target {
        self.as_path()
    }
}

impl From<&NormalizedPath> for NormalizedPath {
    fn from(path: &NormalizedPath) -> Self {
        path.clone()
    }
}

impl From<&Path> for NormalizedPath {
    fn from(path: &Path) -> Self {
        Self::new(path)
    }
}

impl From<String> for NormalizedPath {
    fn from(path: String) -> Self {
        Self::new(path)
    }
}

impl From<&str> for NormalizedPath {
    fn from(path: &str) -> Self {
        Self::new(path)
    }
}

impl From<&String> for NormalizedPath {
    fn from(path: &String) -> Self {
        Self::new(path)
    }
}

impl From<OsString> for NormalizedPath {
    fn from(path: OsString) -> Self {
        Self::new(path)
    }
}

impl From<&OsStr> for NormalizedPath {
    fn from(path: &OsStr) -> Self {
        Self::new(path)
    }
}

impl Serialize for NormalizedPath {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.path.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for NormalizedPath {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        PathBuf::deserialize(deserializer).map(Self::new)
    }
}

fn normalize(path: &Path) -> PathBuf {
    let mut components = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if let Some(Component::Normal(_)) = components.last() {
                    components.pop();
                } else {
                    components.push(component);
                }
            }
            _ => components.push(component),
        }
    }
    components.iter().collect()
}

fn normalize_for_key(path: &Path) -> String {
    #[cfg(target_os = "linux")]
    {
        path.to_path_buf()
            .into_os_string()
            .into_string()
            .unwrap_or_else(|os| os.to_string_lossy().into_owned())
    }
    #[cfg(target_os = "windows")]
    {
        let text = path.to_string_lossy();
        let stripped = if let Some(rest) = text.strip_prefix(r"\\?\") {
            if let Some(unc) = rest.strip_prefix("UNC\\") {
                format!(r"\\{unc}")
            } else {
                rest.to_string()
            }
        } else {
            text.into_owned()
        };
        stripped.replace('\\', "/").to_ascii_lowercase()
    }
    #[cfg(target_os = "macos")]
    {
        path.to_string_lossy().to_lowercase()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
    {
        path.to_string_lossy().into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folds_dot_and_parent_components_lexically() {
        let path = NormalizedPath::new("/var/cache/./blobs/../blobs/sha256");
        assert_eq!(path.as_path(), Path::new("/var/cache/blobs/sha256"));
        assert_eq!(
            path.join("deadbeef").as_path(),
            Path::new("/var/cache/blobs/sha256/deadbeef")
        );
    }

    #[test]
    fn starts_with_and_strip_prefix_respect_component_boundaries() {
        let path = NormalizedPath::new("/store/blobs/sha256/abcd");
        assert!(path.starts_with("/store/blobs"));
        assert!(!path.starts_with("/store/blob"));
        assert_eq!(
            path.strip_prefix("/store/blobs"),
            Ok(Path::new("sha256/abcd"))
        );
        assert!(path.strip_prefix("/store/blob").is_err());
    }

    #[test]
    fn serde_round_trips_path_spelling() {
        let original = NormalizedPath::new("/tmp/cache/./entry.json");
        let encoded = serde_json::to_string(&original).unwrap();
        assert_eq!(encoded, "\"/tmp/cache/entry.json\"");
        let decoded: NormalizedPath = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, original);
    }
}
