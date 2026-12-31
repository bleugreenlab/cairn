use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum HeadRank {
    #[default]
    None,
    BatchRemediation,
    MainBreakFix,
}

impl HeadRank {
    fn is_none(&self) -> bool {
        *self == Self::None
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FactTier {
    #[serde(default, skip_serializing_if = "HeadRank::is_none")]
    pub head: HeadRank,
    pub demand: u32,
    pub support: super::endorsement::Support,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Owner {
    pub project_id: String,
    pub thread_id: Option<String>,
}

impl Owner {
    pub fn key(&self) -> String {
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Projection {
    pub entries: Vec<Entry>,
    pub cap: usize,
}

impl Projection {
    pub fn movable_positions(&self, owner: &Owner, tier: FactTier) -> Vec<usize> {
        self.movable(owner, Some(tier))
    }

    pub fn movable_positions_in_every_tier(&self, owner: &Owner) -> Vec<usize> {
        self.movable(owner, None)
    }

    fn movable(&self, owner: &Owner, tier: Option<FactTier>) -> Vec<usize> {
        self.entries
            .iter()
            .enumerate()
            .filter(|(_, e)| {
                e.known
                    && !e.seated
                    && !e.parked
                    && !e.pinned
                    && &e.owner == owner
                    && tier.as_ref().is_none_or(|tier| &e.tier == tier)
            })
            .map(|(at, _)| at)
            .collect()
    }

    pub fn permute_bands(&self, owner: &Owner, ordered: &[String]) -> Result<Vec<Entry>, String> {
        let positions = self.movable_positions_in_every_tier(owner);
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
        let tiers: HashSet<FactTier> = positions
            .iter()
            .map(|&at| self.entries[at].tier.clone())
            .collect();
        for tier in tiers {
            let slots = positions
                .iter()
                .copied()
                .filter(|&at| self.entries[at].tier == tier);
            let band = ordered.iter().filter(|id| by_id[id.as_str()].tier == tier);
            for (at, id) in slots.zip(band) {
                result[at] = by_id[id.as_str()].clone();
            }
        }
        Ok(result)
    }

    pub fn lease_tier(&self, subject: Option<&str>) -> FactTier {
        subject
            .and_then(|id| self.entries.iter().find(|e| e.execution_id == id))
            .map(|e| e.tier.clone())
            .unwrap_or_default()
    }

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
