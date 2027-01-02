//! Retention: bound the store without breaking a chain or a neighbour's cache.
//!
//! The unit of eviction is a **chain** (one full base plus the deltas stacked on
//! it), not an entry. A delta is useless without its parent, so a middle entry
//! can never be dropped — and counting entries would silently keep everything,
//! because the newest tip's ancestors reach back to the first base.
//!
//! This mirrors `cachelib/retention.py`; `fixtures/retention.json` is the shared
//! corpus both implementations must reproduce, so the two cannot drift.
//!
//! Deletion itself (manifests plus orphaned blobs) is deliberately not here yet:
//! planning is the part that must be identical in both implementations, and the
//! blob store is global and content addressed, so removing bytes is the last
//! step to add, not the first.

use crate::store::FileStore;
use crate::{order, Key, Kind, Manifest, ManifestError};
use std::collections::BTreeMap;

/// Chains kept per identity when a caller does not ask for a specific number.
pub const DEFAULT_KEEP: usize = 2;

/// Seconds a chain may go without a restore or a publish.
pub const DEFAULT_MAX_IDLE_SECS: u64 = 7 * 24 * 3600;

/// Chains unused for more than `max_idle` seconds go, the newest too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdleLimit {
    /// Seconds on the same clock as `last_used`.
    pub now: u64,
    pub max_idle: u64,
    /// By sequence. A missing entry counts as used now: unknown must not delete.
    pub last_used: BTreeMap<u32, u64>,
}

impl IdleLimit {
    /// A chain counts as used when any of its layers is.
    fn expired(&self, chain: &Chain) -> bool {
        chain.layers.iter().all(|layer| {
            let last = self.last_used.get(&layer.seq).copied().unwrap_or(self.now);
            self.now.saturating_sub(last) > self.max_idle
        })
    }
}

/// One full base and the deltas stacked on it, oldest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chain {
    pub layers: Vec<Manifest>,
}

impl Chain {
    pub fn base(&self) -> &Manifest {
        &self.layers[0]
    }

    pub fn tip(&self) -> &Manifest {
        &self.layers[self.layers.len() - 1]
    }

    pub fn bytes(&self) -> u64 {
        self.layers.iter().map(|layer| layer.bytes).sum()
    }
}

/// Split one identity's ordered entries into base-anchored chains, oldest first.
pub fn chains_of(entries: &[Manifest]) -> Vec<Chain> {
    let mut built: Vec<Chain> = Vec::new();
    for manifest in order(entries) {
        if manifest.kind == Kind::Full || built.is_empty() {
            built.push(Chain {
                layers: vec![manifest],
            });
        } else {
            built.last_mut().expect("just pushed").layers.push(manifest);
        }
    }
    built
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepPlan {
    pub key: Key,
    pub keep: Vec<Manifest>,
    pub evict: Vec<Manifest>,
}

impl SweepPlan {
    pub fn empty(&self) -> bool {
        self.evict.is_empty()
    }

    pub fn kept_bytes(&self) -> u64 {
        self.keep.iter().map(|manifest| manifest.bytes).sum()
    }

    pub fn evicted_bytes(&self) -> u64 {
        self.evict.iter().map(|manifest| manifest.bytes).sum()
    }
}

/// What a sweep did, or would do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepReport {
    pub key: String,
    pub dry_run: bool,
    pub evicted: Vec<u32>,
    pub blobs_deleted: Vec<String>,
    pub bytes_freed: u64,
}

/// Digests named only by manifest records that are going away.
///
/// The manifests being evicted are still on disk when this runs, so they must be
/// excluded explicitly: counting them as references would make every eviction
/// look "still in use" and leak every blob. A digest another key still names is
/// never an orphan -- the blob store is global and content addressed.
pub fn orphan_blobs(store: &FileStore, evicted: &[Manifest]) -> Result<Vec<String>, ManifestError> {
    if evicted.is_empty() {
        return Ok(Vec::new());
    }
    let going: Vec<(String, u32)> = evicted
        .iter()
        .map(|manifest| (manifest.key.prefix(), manifest.seq))
        .collect();
    let mut still_referenced: Vec<String> = Vec::new();
    for key in store.keys()? {
        for manifest in store.entries(&key)? {
            if going.contains(&(manifest.key.prefix(), manifest.seq)) {
                continue;
            }
            if !still_referenced.contains(&manifest.digest) {
                still_referenced.push(manifest.digest);
            }
        }
    }
    Ok(evicted
        .iter()
        .filter(|manifest| !still_referenced.contains(&manifest.digest))
        .map(|manifest| manifest.digest.clone())
        .collect())
}

/// Delete the planned entries, then the blobs nobody references any more.
pub fn apply_sweep(
    store: &FileStore,
    plan: &SweepPlan,
    dry_run: bool,
) -> Result<SweepReport, ManifestError> {
    let mut report = SweepReport {
        key: plan.key.prefix(),
        dry_run,
        evicted: plan.evict.iter().map(|manifest| manifest.seq).collect(),
        blobs_deleted: Vec::new(),
        bytes_freed: 0,
    };
    if dry_run || plan.empty() {
        return Ok(report);
    }
    let orphans = orphan_blobs(store, &plan.evict)?;
    for manifest in &plan.evict {
        store.delete_manifest(manifest)?;
    }
    for digest in orphans {
        if store.delete_blob(&digest)? {
            report.blobs_deleted.push(digest);
        }
    }
    report.bytes_freed = plan.evicted_bytes();
    Ok(report)
}

/// Decide which chains of KEY survive: the newest KEEP per identity, then MAX_BYTES.
///
/// `protect` holds digests that must survive — the publishing run passes its own
/// writes, so a sweep can never evict the cache it just produced.
pub fn plan_sweep(
    entries: &[Manifest],
    key: &Key,
    keep: usize,
    max_bytes: Option<u64>,
    protect: &[String],
) -> Result<SweepPlan, ManifestError> {
    plan_sweep_idle(entries, key, keep, max_bytes, protect, None)
}

/// `plan_sweep` with an idle limit, applied before KEEP and MAX_BYTES.
pub fn plan_sweep_idle(
    entries: &[Manifest],
    key: &Key,
    keep: usize,
    max_bytes: Option<u64>,
    protect: &[String],
    idle: Option<&IdleLimit>,
) -> Result<SweepPlan, ManifestError> {
    if keep < 1 {
        return Err(ManifestError("keep must be at least 1".to_string()));
    }
    if idle.is_some_and(|limit| limit.max_idle == 0) {
        return Err(ManifestError("the idle limit must be positive".to_string()));
    }
    let ordered = order(entries);
    if ordered.is_empty() {
        return Ok(SweepPlan {
            key: key.clone(),
            keep: Vec::new(),
            evict: Vec::new(),
        });
    }

    // Identities in first-seen order, each with its chains oldest-first.
    let mut identities: Vec<String> = Vec::new();
    for manifest in &ordered {
        if !identities.contains(&manifest.identity) {
            identities.push(manifest.identity.clone());
        }
    }
    let mut by_identity: Vec<Vec<Chain>> = Vec::new();
    for identity in &identities {
        let mine: Vec<Manifest> = ordered
            .iter()
            .filter(|manifest| manifest.identity == *identity)
            .cloned()
            .collect();
        by_identity.push(chains_of(&mine));
    }

    let mut survived: Vec<u32> = Vec::new();
    let mut evicted: Vec<u32> = Vec::new();
    // Surviving chain indices per identity, newest first, so the cap can act on a
    // whole chain rather than on the oldest entries.
    let mut surviving: Vec<Vec<usize>> = Vec::new();
    let mut pinned_chains: Vec<(usize, usize)> = Vec::new();

    for (identity, chains) in by_identity.iter().enumerate() {
        let mut kept: Vec<usize> = Vec::new();
        // Counts only chains that are not expired: an expired one must not use
        // up a place of KEEP.
        let mut position = 0;
        for (index, chain) in chains.iter().enumerate().rev() {
            let pinned = chain
                .layers
                .iter()
                .any(|layer| protect.iter().any(|digest| digest == &layer.digest));
            let expired = !pinned && idle.is_some_and(|limit| limit.expired(chain));
            let within_keep = position < keep;
            if !expired {
                position += 1;
            }
            if pinned {
                pinned_chains.push((identity, index));
            }
            if !expired && (within_keep || pinned) {
                kept.push(index);
                for layer in &chain.layers {
                    if !survived.contains(&layer.seq) {
                        survived.push(layer.seq);
                    }
                }
            } else {
                for layer in &chain.layers {
                    if !evicted.contains(&layer.seq) {
                        evicted.push(layer.seq);
                    }
                }
            }
        }
        kept.sort_unstable();
        kept.reverse(); // newest first
        surviving.push(kept);
    }

    if let Some(cap) = max_bytes {
        let mut total: u64 = ordered
            .iter()
            .filter(|manifest| survived.contains(&manifest.seq))
            .map(|manifest| manifest.bytes)
            .sum();
        while total > cap {
            // Oldest surviving chain across identities; never the newest of one,
            // and never a protected one.
            let mut oldest: Option<(usize, usize)> = None;
            for (identity, indices) in surviving.iter().enumerate() {
                let eligible = indices
                    .iter()
                    .skip(1)
                    .rev()
                    .find(|index| !pinned_chains.contains(&(identity, **index)));
                if let Some(&candidate) = eligible {
                    oldest = match oldest {
                        None => Some((identity, candidate)),
                        Some((_, index)) if candidate < index => Some((identity, candidate)),
                        other => other,
                    };
                }
            }
            let Some((identity, index)) = oldest else {
                break;
            };
            surviving[identity].retain(|kept| *kept != index);
            for layer in &by_identity[identity][index].layers {
                survived.retain(|seq| *seq != layer.seq);
                if !evicted.contains(&layer.seq) {
                    evicted.push(layer.seq);
                }
                total -= layer.bytes;
            }
        }
    }

    let kept = ordered
        .iter()
        .filter(|manifest| survived.contains(&manifest.seq))
        .cloned()
        .collect();
    let gone = ordered
        .iter()
        .filter(|manifest| evicted.contains(&manifest.seq))
        .cloned()
        .collect();
    Ok(SweepPlan {
        key: key.clone(),
        keep: kept,
        evict: gone,
    })
}
