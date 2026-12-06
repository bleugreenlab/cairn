//! Projection onto movable positions, never insertion into the fleet vector.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Later fact tiers may supply other values without teaching the value scorer
/// to infer facts from prose. Milestone one supplies only the default tier.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FactTier(pub i32);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Owner {
    pub project_id: String,
    pub thread_id: Option<String>,
}

impl Owner {
    pub fn key(&self) -> String {
        // JSON preserves the distinction between absent and empty identities.
        serde_json::to_string(self).expect("owner contains only strings")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub execution_id: String,
    pub membership_id: String,
    pub owner: Owner,
    pub tier: FactTier,
    pub known: bool,
    pub seated: bool,
    pub parked: bool,
    pub pinned: bool,
    pub text_version: String,
}

/// An immutable bracket including every fleet position. Unknown entries are
/// frozen, even when their last recorded owner happens to match.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Projection {
    pub entries: Vec<Entry>,
    pub cap: usize,
}

impl Projection {
    pub fn movable_positions(&self, owner: &Owner, tier: FactTier) -> Vec<usize> {
        self.entries
            .iter()
            .enumerate()
            .filter(|(_, e)| {
                e.known
                    && !e.seated
                    && !e.parked
                    && !e.pinned
                    && &e.owner == owner
                    && e.tier == tier
            })
            .map(|(at, _)| at)
            .collect()
    }

    /// Validate a complete permutation before assigning any identities. The
    /// caller must separately revalidate this entire snapshot under queue authority.
    pub fn permute(
        &self,
        owner: &Owner,
        tier: FactTier,
        ordered: &[String],
    ) -> Result<Vec<Entry>, String> {
        let positions = self.movable_positions(owner, tier);
        let expected: HashSet<&str> = positions
            .iter()
            .map(|&at| self.entries[at].execution_id.as_str())
            .collect();
        let actual: HashSet<&str> = ordered.iter().map(String::as_str).collect();
        if positions.len() != ordered.len() || actual.len() != ordered.len() || expected != actual {
            return Err("Placement is not a permutation of the current movable positions.".into());
        }
        let by_id: HashMap<&str, &Entry> = positions
            .iter()
            .map(|&at| (self.entries[at].execution_id.as_str(), &self.entries[at]))
            .collect();
        let mut result = self.entries.clone();
        for (at, id) in positions.into_iter().zip(ordered) {
            result[at] = by_id[id.as_str()].clone();
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn owner(project: &str, thread: Option<&str>) -> Owner {
        Owner {
            project_id: project.into(),
            thread_id: thread.map(str::to_owned),
        }
    }
    fn entry(id: &str, owner: Owner) -> Entry {
        Entry {
            execution_id: id.into(),
            membership_id: format!("{id}-membership"),
            owner,
            tier: FactTier::default(),
            known: true,
            seated: false,
            parked: false,
            pinned: false,
            text_version: "v1".into(),
        }
    }
    #[test]
    fn permutation_preserves_other_owners_seats_pins_unknowns_and_tiers() {
        let a = owner("p", Some("a"));
        let b = owner("p", Some("b"));
        let mut entries = vec![
            entry("seat", a.clone()),
            entry("a1", a.clone()),
            entry("b1", b),
            entry("pin", a.clone()),
            entry("a2", a.clone()),
            entry("unknown", a.clone()),
            entry("parked", a.clone()),
            entry("tier", a.clone()),
            entry("new", a.clone()),
        ];
        entries[0].seated = true;
        entries[3].pinned = true;
        entries[5].known = false;
        entries[6].parked = true;
        entries[7].tier = FactTier(1);
        let p = Projection { entries, cap: 1 };
        let out = p
            .permute(&a, FactTier(0), &["new".into(), "a1".into(), "a2".into()])
            .unwrap();
        assert_eq!(
            out.iter()
                .map(|e| e.execution_id.as_str())
                .collect::<Vec<_>>(),
            ["seat", "new", "b1", "pin", "a1", "unknown", "parked", "tier", "a2"]
        );
        for at in [0, 2, 3, 5, 6, 7] {
            assert_eq!(out[at], p.entries[at]);
        }
        assert!(p
            .permute(&a, FactTier(0), &["new".into(), "new".into(), "a2".into()])
            .is_err());
    }
    #[test]
    fn unthreaded_owners_are_project_local_and_stale_brackets_differ() {
        let a = owner("a", None);
        let b = owner("b", None);
        assert_ne!(a.key(), b.key());
        let p = Projection {
            entries: vec![entry("a", a.clone()), entry("b", b)],
            cap: 0,
        };
        assert_eq!(p.movable_positions(&a, FactTier(0)), [0]);
        let mut next = p.clone();
        next.entries[0].membership_id = "rejoined".into();
        assert_ne!(p, next);
        next = p.clone();
        next.cap = 1;
        assert_ne!(p, next);
    }
}
