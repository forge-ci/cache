//! Scoped EROFS layer sets and reference-aware collection.
//!
//! Each set owns references to all of its layers, including shared lowers.
//! Metadata updates and collection use the same lock. The layer blob directory
//! is separate from the build-cache chains and their sweep.

use crate::cache_retention::{
    plan_cache_retention, CacheObject, CacheRetentionPlan, CacheRetentionPolicy, CacheScope,
};
use crate::is_sha256_digest;
use crate::layer::LayerManifest;
use crate::normalized_path::NormalizedPath;
use crate::store::FileStore;
use crate::transport::compress_layer;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Write};
use std::path::Path;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LayerSet {
    pub retention: CacheObject,
    pub layers: Vec<LayerManifest>,
}

pub struct LayerStore {
    root: NormalizedPath,
}

/// Keeps the set in use until this handle is dropped.
pub struct LayerLease {
    pub set: LayerSet,
    _lock: File,
}

impl LayerStore {
    /// Use the same root as the cache server.
    pub fn open(root: impl AsRef<Path>) -> Self {
        Self {
            root: NormalizedPath::new(root).join("layers"),
        }
    }

    /// Publish ordered layers and their set. Callers provide raw image readers
    /// for layers that have not already been encoded by this store.
    pub fn publish<R: Read>(
        &self,
        mut retention: CacheObject,
        mut layers: Vec<LayerManifest>,
        mut open_image: impl FnMut(&LayerManifest) -> io::Result<R>,
    ) -> io::Result<LayerSet> {
        let _lock = self.lock()?;
        let mut sets = self.read()?;
        let store = FileStore::open(&self.root);
        let mut lowers = BTreeSet::new();
        if layers.is_empty() {
            return Err(invalid("empty layer set"));
        }

        for layer in &mut layers {
            layer.canonical_bytes().map_err(io::Error::other)?;
            if layer.scope.is_some() && layer.scope != retention.cache_scope {
                return Err(invalid("layer belongs to another cache scope"));
            }
            if !layer
                .parent_chain
                .iter()
                .all(|parent| lowers.contains(parent))
            {
                return Err(invalid("layer set is missing a lower image"));
            }
            let reusable = sets
                .iter()
                .filter(|set| {
                    set.retention.cache_scope.is_none()
                        || set.retention.cache_scope == retention.cache_scope
                })
                .flat_map(|set| &set.layers)
                .find(|previous| {
                    previous.scope == layer.scope
                        && previous.digest == layer.digest
                        && previous.size == layer.size
                });
            layer.transport = match reusable.and_then(|previous| previous.transport.clone()) {
                Some(blob) if store.has_blob(&blob.digest) => Some(blob),
                _ => Some(compress_layer(
                    &store,
                    &layer.digest,
                    layer.size,
                    open_image(layer)?,
                )?),
            };
            lowers.insert(layer.digest.clone());
        }

        let manifests: Vec<_> = layers
            .iter()
            .map(LayerManifest::manifest_digest)
            .collect::<Result<_, _>>()
            .map_err(io::Error::other)?;
        let identity = serde_json::to_vec(&(&retention.cache_scope, manifests))?;
        retention.id = format!("sha256:{:x}", Sha256::digest(identity));
        let blobs: BTreeSet<_> = layers
            .iter()
            .filter_map(|layer| layer.transport.as_ref())
            .map(|blob| (&blob.digest, blob.size))
            .collect();
        retention.size_bytes = blobs
            .iter()
            .map(|(_, size)| size)
            .copied()
            .fold(0, u64::saturating_add);
        if let Some(existing) = sets.iter_mut().find(|set| set.retention.id == retention.id) {
            existing.retention.pinned |= retention.pinned;
            existing.retention.in_use |= retention.in_use;
            existing.retention.last_access =
                existing.retention.last_access.max(retention.last_access);
            let existing = existing.clone();
            self.write(&sets)?;
            return Ok(existing);
        }
        let set = LayerSet { retention, layers };
        sets.push(set.clone());
        self.write(&sets)?;
        Ok(set)
    }

    /// Scope is exact. Shared sets are addressed with None.
    pub fn get(&self, scope: Option<&CacheScope>, id: &str) -> io::Result<Option<LayerSet>> {
        Ok(self
            .read()?
            .into_iter()
            .find(|set| set.retention.cache_scope.as_ref() == scope && set.retention.id == id))
    }

    /// Acquire a shared lease before using blobs from a set. Independent
    /// consumers can hold leases concurrently.
    pub fn lease(&self, scope: Option<&CacheScope>, id: &str) -> io::Result<Option<LayerLease>> {
        let _catalog = self.lock()?;
        let Some(set) = self.get(scope, id)? else {
            return Ok(None);
        };
        let lock = self.lease_file(id)?;
        lock.lock_shared()?;
        Ok(Some(LayerLease { set, _lock: lock }))
    }

    /// Record liveness and access under the same lock used by collection.
    pub fn set_liveness(
        &self,
        scope: Option<&CacheScope>,
        id: &str,
        pinned: bool,
        in_use: bool,
        now: u64,
    ) -> io::Result<()> {
        let _lock = self.lock()?;
        let mut sets = self.read()?;
        let set = sets
            .iter_mut()
            .find(|set| set.retention.cache_scope.as_ref() == scope && set.retention.id == id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "layer set missing in scope"))?;
        set.retention.pinned = pinned;
        set.retention.in_use = in_use;
        set.retention.last_access = set.retention.last_access.max(now);
        self.write(&sets)
    }

    /// Remove eligible sets and collect blobs with no surviving references.
    /// Unmet budgets are returned as planner warnings.
    pub fn sweep(&self, policy: &CacheRetentionPolicy, now: u64) -> io::Result<CacheRetentionPlan> {
        let _lock = self.lock()?;
        let mut sets = self.read()?;
        let mut inventory = Vec::with_capacity(sets.len());
        for set in &sets {
            let mut object = set.retention.clone();
            let lease = self.lease_file(&object.id)?;
            match lease.try_lock() {
                Ok(()) => {}
                Err(TryLockError::WouldBlock) => object.in_use = true,
                Err(TryLockError::Error(error)) => return Err(error),
            }
            inventory.push(object);
        }
        let plan = plan_cache_retention(&inventory, policy, now);
        let evicted: BTreeSet<_> = plan
            .verdicts
            .iter()
            .filter(|verdict| verdict.evict.is_some())
            .map(|verdict| &verdict.id)
            .collect();
        sets.retain(|set| !evicted.contains(&set.retention.id));
        if !evicted.is_empty() {
            self.write(&sets)?;
            for id in evicted {
                fs::remove_file(self.root.join("leases").join(&id[7..]))?;
            }
        }

        let retained: BTreeSet<_> = sets
            .iter()
            .flat_map(|set| &set.layers)
            .filter_map(|layer| layer.transport.as_ref())
            .map(|blob| &blob.digest)
            .collect();
        let directory = self.root.join("blobs/sha256");
        let entries = match fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(plan),
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let digest = format!("sha256:{}", entry.file_name().to_string_lossy());
            if is_sha256_digest(&digest) && !retained.contains(&digest) {
                fs::remove_file(NormalizedPath::from_dir_entry(&entry))?;
            }
        }
        Ok(plan)
    }

    fn lock(&self) -> io::Result<File> {
        fs::create_dir_all(&self.root)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.root.join("catalog.lock"))?;
        file.lock()?;
        Ok(file)
    }

    fn lease_file(&self, id: &str) -> io::Result<File> {
        if !is_sha256_digest(id) {
            return Err(invalid("invalid layer set digest"));
        }
        let directory = self.root.join("leases");
        fs::create_dir_all(&directory)?;
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join(&id[7..]))
    }

    fn read(&self) -> io::Result<Vec<LayerSet>> {
        match File::open(self.root.join("catalog.json")) {
            Ok(file) => Ok(serde_json::from_reader(io::BufReader::new(file))?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(error) => Err(error),
        }
    }

    fn write(&self, sets: &[LayerSet]) -> io::Result<()> {
        // Make blob directory entries durable before publishing references.
        #[cfg(unix)]
        for path in [self.root.join("blobs/sha256"), self.root.join("blobs")] {
            File::open(path)?.sync_all()?;
        }
        let mut staging = tempfile::NamedTempFile::new_in(&self.root)?;
        {
            let mut writer = io::BufWriter::new(staging.as_file_mut());
            serde_json::to_writer(&mut writer, sets)?;
            writer.flush()?;
        }
        staging.as_file().sync_all()?;
        staging
            .persist(self.root.join("catalog.json"))
            .map_err(|error| error.error)?;
        #[cfg(unix)]
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
