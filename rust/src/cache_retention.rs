//! Imported from forge-ci/bosn PR #921 under the MIT license (see LICENSE-bosn).

//! Pure retention policy for cache-scope storage inventories.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct CacheScope {
    pub tenant: String,
    pub repo: String,
    pub git_ref: String,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheObjectKind {
    #[default]
    Layer,
    Upper,
    Seed,
    VmTemplate,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct CacheObject {
    /// Unique within its cache scope.
    pub id: String,
    /// None identifies the shared cache.
    pub cache_scope: Option<CacheScope>,
    pub kind: CacheObjectKind,
    pub size_bytes: u64,
    /// Seconds on the same clock as the planner's `now`.
    pub last_access: u64,
    pub created: u64,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default)]
    pub in_use: bool,
    #[serde(default)]
    pub retained_seed_parent: bool,
    #[serde(default)]
    pub default_branch: bool,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ScopePolicy {
    pub byte_budget: Option<u64>,
    /// Measured since the later of creation and last access.
    pub max_age_secs: Option<u64>,
    /// Protect this many of the newest objects in the scope, including referenced objects.
    pub keep_last: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ScopeOverride {
    pub cache_scope: Option<CacheScope>,
    pub policy: ScopePolicy,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DefaultBranchPreference {
    #[default]
    PreferKeeping,
    Equal,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct CacheRetentionPolicy {
    pub defaults: ScopePolicy,
    pub default_branch_preference: DefaultBranchPreference,
    /// Overrides replace the entire default tier. The last entry for a scope wins.
    pub overrides: Vec<ScopeOverride>,
    /// Optional machine-wide target to apply under disk pressure.
    pub pressure_byte_budget: Option<u64>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EvictionReason {
    MaxAge,
    ScopeBudget,
    DiskPressure,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CacheVerdict {
    pub id: String,
    pub cache_scope: Option<CacheScope>,
    /// None means keep.
    pub evict: Option<EvictionReason>,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "limit", rename_all = "snake_case")]
pub enum BudgetLimit {
    Scope { cache_scope: Option<CacheScope> },
    DiskPressure,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BudgetWarning {
    #[serde(flatten)]
    pub limit: BudgetLimit,
    pub budget_bytes: u64,
    pub retained_bytes: u128,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CacheRetentionPlan {
    /// Evictions precede keeps, with non-default refs first and then least-recently used.
    pub verdicts: Vec<CacheVerdict>,
    pub warnings: Vec<BudgetWarning>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CacheRetentionRequest {
    pub objects: Vec<CacheObject>,
    pub policy: CacheRetentionPolicy,
    pub now: u64,
}

impl CacheRetentionRequest {
    pub fn plan(&self) -> CacheRetentionPlan {
        plan_cache_retention(&self.objects, &self.policy, self.now)
    }
}

struct Entry<'a> {
    object: &'a CacheObject,
    protected: bool,
    preferred: bool,
    evict: Option<EvictionReason>,
}

impl Entry<'_> {
    fn key(&self) -> (bool, u64, u64, &Option<CacheScope>, &str) {
        let object = self.object;
        (
            self.preferred,
            object.last_access.max(object.created),
            object.created,
            &object.cache_scope,
            &object.id,
        )
    }

    fn eligible(&self) -> bool {
        !self.protected && self.evict.is_none()
    }
}

fn apply_budget<'entry, 'object: 'entry>(
    entries: impl IntoIterator<Item = &'entry mut Entry<'object>>,
    budget: Option<u64>,
    reason: EvictionReason,
    limit: BudgetLimit,
) -> Option<BudgetWarning> {
    let budget_bytes = budget?;
    let mut entries: Vec<_> = entries.into_iter().collect();
    let mut retained_bytes: u128 = entries
        .iter()
        .filter(|entry| entry.evict.is_none())
        .map(|entry| u128::from(entry.object.size_bytes))
        .sum();
    entries.sort_unstable_by(|left, right| left.key().cmp(&right.key()));
    for entry in entries {
        if retained_bytes <= u128::from(budget_bytes) {
            break;
        }
        if entry.eligible() && entry.object.size_bytes > 0 {
            entry.evict = Some(reason);
            retained_bytes -= u128::from(entry.object.size_bytes);
        }
    }
    (retained_bytes > u128::from(budget_bytes)).then_some(BudgetWarning {
        limit,
        budget_bytes,
        retained_bytes,
    })
}

/// Plans against a snapshot. The storage owner should recheck references before deletion.
pub fn plan_cache_retention(
    objects: &[CacheObject],
    policy: &CacheRetentionPolicy,
    now: u64,
) -> CacheRetentionPlan {
    let overrides: BTreeMap<_, _> = policy
        .overrides
        .iter()
        .map(|entry| (&entry.cache_scope, entry.policy))
        .collect();
    let mut scopes: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for object in objects {
        scopes.entry(&object.cache_scope).or_default().push(Entry {
            object,
            protected: object.pinned || object.in_use || object.retained_seed_parent,
            preferred: object.default_branch
                && policy.default_branch_preference == DefaultBranchPreference::PreferKeeping,
            evict: None,
        });
    }

    let mut warnings = Vec::new();
    for (scope, entries) in &mut scopes {
        let tier = overrides.get(scope).copied().unwrap_or(policy.defaults);
        entries.sort_unstable_by_key(|entry| {
            (std::cmp::Reverse(entry.object.created), &entry.object.id)
        });
        for entry in entries.iter_mut().take(tier.keep_last) {
            entry.protected = true;
        }
        for entry in &mut *entries {
            if entry.eligible()
                && tier.max_age_secs.is_some_and(|max_age| {
                    now.saturating_sub(entry.object.last_access.max(entry.object.created)) > max_age
                })
            {
                entry.evict = Some(EvictionReason::MaxAge);
            }
        }
        warnings.extend(apply_budget(
            entries,
            tier.byte_budget,
            EvictionReason::ScopeBudget,
            BudgetLimit::Scope {
                cache_scope: (*scope).clone(),
            },
        ));
    }

    let mut entries: Vec<_> = scopes.into_values().flatten().collect();
    warnings.extend(apply_budget(
        &mut entries,
        policy.pressure_byte_budget,
        EvictionReason::DiskPressure,
        BudgetLimit::DiskPressure,
    ));
    entries.sort_unstable_by(|left, right| {
        (left.evict.is_none(), left.key()).cmp(&(right.evict.is_none(), right.key()))
    });
    let verdicts = entries
        .into_iter()
        .map(|entry| CacheVerdict {
            id: entry.object.id.clone(),
            cache_scope: entry.object.cache_scope.clone(),
            evict: entry.evict,
        })
        .collect();
    CacheRetentionPlan { verdicts, warnings }
}
