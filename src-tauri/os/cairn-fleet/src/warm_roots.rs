use std::sync::Arc;

use cairn_common::executor_protocol::{
    RepositoryIdentity, WarmRepositoryRoots, WarmRootChange, WarmRootInventory,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WarmRootSet {
    revision: u64,
    repositories: Vec<(RepositoryIdentity, Arc<[String]>)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarmRootApply {
    Applied,
    Stale,
    BaseMismatch { held: u64, base: u64 },
}

impl WarmRootSet {
    pub fn from_inventory(inventory: WarmRootInventory) -> Self {
        let mut set = Self {
            revision: inventory.revision,
            repositories: Vec::new(),
        };
        set.replace(inventory.repositories);
        set
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn holds(&self, repository: &RepositoryIdentity, commit: &str) -> bool {
        self.held(repository).is_some_and(|commits| {
            commits
                .binary_search_by(|root| root.as_str().cmp(commit))
                .is_ok()
        })
    }

    fn held(&self, repository: &RepositoryIdentity) -> Option<&Arc<[String]>> {
        self.repositories
            .iter()
            .find(|(held, _)| held == repository)
            .map(|(_, commits)| commits)
    }

    pub fn apply(&mut self, revision: u64, change: WarmRootChange) -> WarmRootApply {
        if revision <= self.revision {
            return WarmRootApply::Stale;
        }
        match change {
            WarmRootChange::Whole { repositories } => self.replace(repositories),
            WarmRootChange::Delta {
                base_revision,
                added,
                removed,
            } => {
                if base_revision != self.revision {
                    return WarmRootApply::BaseMismatch {
                        held: self.revision,
                        base: base_revision,
                    };
                }
                for group in removed {
                    // WHY: the wire does not promise order.
                    let mut gone = group.commits;
                    gone.sort_unstable();
                    self.edit(group.repository, |held| {
                        held.retain(|commit| gone.binary_search(commit).is_err())
                    });
                }
                for group in added {
                    let commits = group.commits;
                    self.edit(group.repository, |held| held.extend(commits));
                }
            }
        }
        self.revision = revision;
        WarmRootApply::Applied
    }

    fn replace(&mut self, repositories: Vec<WarmRepositoryRoots>) {
        self.repositories.clear();
        for group in repositories {
            let commits = group.commits;
            self.edit(group.repository, |held| held.extend(commits));
        }
    }

    fn edit(&mut self, repository: RepositoryIdentity, edit: impl FnOnce(&mut Vec<String>)) {
        let position = self
            .repositories
            .iter()
            .position(|(held, _)| *held == repository);
        let mut commits =
            position.map_or_else(Vec::new, |index| self.repositories[index].1.to_vec());
        edit(&mut commits);
        commits.sort_unstable();
        commits.dedup();
        match (position, commits.is_empty()) {
            (Some(index), true) => {
                self.repositories.swap_remove(index);
            }
            (Some(index), false) => self.repositories[index].1 = commits.into(),
            (None, true) => {}
            (None, false) => self.repositories.push((repository, commits.into())),
        }
    }
}
