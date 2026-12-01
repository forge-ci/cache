//! Content-addressed EROFS image descriptors compatible with soldrixfs seal.

use crate::cache_retention::CacheScope;
use crate::transport::TransportBlob;
use crate::{is_sha256_digest, ManifestError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt::Write;

pub const LAYER_SCHEMA: &str = "soldrix.layer-manifest/v2";
pub const EROFS_MEDIA_TYPE: &str = "application/vnd.forge-ci.layer.erofs";

/// Soldrix's seal metadata and optional cache descriptors. Absent cache fields
/// are omitted so a raw seal document keeps its soldrix manifest digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LayerManifest {
    // Keep fields in lexicographic order for canonical JSON.
    pub dax: bool,
    pub digest: String,
    pub flavour: String,
    pub inputs_digest: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
    /// Image digests of the existing lowers, bottom to top as in forge-node.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parent_chain: Vec<String>,
    pub schema: String,
    /// Absent for shared layers and original soldrix seal manifests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<CacheScope>,
    /// Size of the padded, uncompressed EROFS image.
    pub size: u64,
    pub source: String,
    pub tools: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<TransportBlob>,
}

impl LayerManifest {
    pub fn media_type(&self) -> &str {
        self.media_type.as_deref().unwrap_or(EROFS_MEDIA_TYPE)
    }

    /// The exact lower digest order forge-node pins, including this image.
    pub fn lower_chain(&self) -> impl Iterator<Item = &String> {
        self.parent_chain
            .iter()
            .chain(std::iter::once(&self.digest))
    }

    /// Compact, sorted ASCII JSON, matching soldrix's canonical encoding.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, ManifestError> {
        if self.schema != LAYER_SCHEMA {
            return Err(ManifestError(format!(
                "unsupported layer schema {:?}",
                self.schema
            )));
        }
        if self.media_type() != EROFS_MEDIA_TYPE {
            return Err(ManifestError(format!(
                "unsupported layer media type {:?}",
                self.media_type()
            )));
        }
        for digest in self
            .lower_chain()
            .chain([&self.source, &self.inputs_digest])
            .chain(self.transport.iter().map(|blob| &blob.digest))
        {
            if !is_sha256_digest(digest) {
                return Err(ManifestError(format!("invalid layer digest {digest:?}")));
            }
        }

        let mut value = serde_json::to_value(self)?;
        value.sort_all_objects();
        let json = serde_json::to_string(&value)?;
        let mut ascii = String::with_capacity(json.len());
        for character in json.chars() {
            if character < '\u{7f}' {
                ascii.push(character);
            } else {
                for unit in character.encode_utf16(&mut [0; 2]) {
                    write!(ascii, "\\u{unit:04x}").expect("writing to a String cannot fail");
                }
            }
        }
        Ok(ascii.into_bytes())
    }

    pub fn manifest_digest(&self) -> Result<String, ManifestError> {
        Ok(format!(
            "sha256:{:x}",
            Sha256::digest(self.canonical_bytes()?)
        ))
    }
}
