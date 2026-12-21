use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use super::scope::{changes_between, classify, CandidateScope, GitTree, ScopeConfig};
use super::screen::{
    self, commit_tree, merge_base, merge_tree, tree_of, CandidateIdentity, MemberScreen, Merge,
    TextualCandidate,
};
use crate::config::project_settings::LandingRegenerateRule;
use crate::orchestrator::landing::bind::{self, BindError, FileEdit, GitBindTrees};
use crate::orchestrator::landing::path_matches;

pub type RegeneratedPaths = BTreeMap<String, Option<Vec<u8>>>;

pub(crate) trait CandidateRegenerator {
    fn regenerate(
        &self,
        rule: &LandingRegenerateRule,
        commit: &str,
    ) -> Result<RegeneratedPaths, String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SealRefusal {
    Binding {
        entry_id: String,
        error: String,
    },
    MemberConflict {
        entry_id: String,
        paths: Vec<String>,
    },
    Regeneration {
        rule: Vec<String>,
        error: String,
    },
    RegenerationOutside {
        rule: Vec<String>,
        paths: Vec<String>,
    },
    ScopeChanged {
        scope: Box<CandidateScope>,
    },
    BaseConfig,
    Git(String),
}

impl From<String> for SealRefusal {
    fn from(error: String) -> Self {
        SealRefusal::Git(error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SealedAllocation {
    pub kind: String,
    pub value: u64,
    pub name: String,
    pub provisional: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SealedMember {
    pub entry_id: String,
    pub head_sha: String,
    pub commit: String,
    pub allocations: Vec<SealedAllocation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SealedRegeneration {
    pub rule: Vec<String>,
    pub commit: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SealedCandidate {
    pub base: String,
    pub candidate_sha: String,
    pub tree_oid: String,
    pub members: Vec<SealedMember>,
    pub regenerations: Vec<SealedRegeneration>,
    pub scope: CandidateScope,
}

impl SealedCandidate {
    pub fn sealed_json(&self) -> String {
        serde_json::to_string(self).expect("a sealed candidate serializes")
    }
}

pub(crate) fn seal(
    git_dir: &Path,
    candidate: &TextualCandidate,
    identity: &CandidateIdentity,
    admitted: &CandidateScope,
    regenerator: &dyn CandidateRegenerator,
) -> Result<SealedCandidate, SealRefusal> {
    let base = candidate.base.as_str();
    let base_tree = GitTree::read(git_dir, base)?;
    let base_config = ScopeConfig::in_tree(&base_tree).ok_or(SealRefusal::BaseConfig)?;

    let mut tip = base.to_string();
    let mut members = Vec::new();
    for member in &candidate.members {
        let MemberScreen::Included {
            entry_id,
            head_sha,
            commit,
        } = member
        else {
            continue;
        };
        let sealed = seal_member(
            git_dir,
            base,
            &tip,
            entry_id,
            head_sha,
            commit,
            identity,
            &base_config,
        )?;
        tip = sealed.commit.clone();
        members.push(sealed);
    }

    let mut regenerations = Vec::new();
    let changed: Vec<String> = changes_between(git_dir, base, &tip)?
        .into_iter()
        .flat_map(|change| std::iter::once(change.path).chain(change.previous_path))
        .collect();
    for rule in &base_config.regenerate {
        if !changed.iter().any(|path| path_matches(&rule.paths, path)) {
            continue;
        }
        if let Some(commit) = regenerate(git_dir, &tip, rule, identity, regenerator)? {
            regenerations.push(SealedRegeneration {
                rule: rule.paths.clone(),
                commit: commit.clone(),
            });
            tip = commit;
        }
    }

    let final_tree = GitTree::read(git_dir, &tip)?;
    let candidate_config = ScopeConfig::in_tree(&final_tree);
    let scope = classify(
        git_dir,
        base,
        &tip,
        Some(&base_config),
        candidate_config.as_ref(),
    )?;
    if !scope.runs_like(admitted) {
        return Err(SealRefusal::ScopeChanged {
            scope: Box::new(scope),
        });
    }
    Ok(SealedCandidate {
        base: base.to_string(),
        tree_oid: tree_of(git_dir, &tip)?,
        candidate_sha: tip,
        members,
        regenerations,
        scope,
    })
}

fn commit_message(git_dir: &Path, commit: &str) -> Result<String, String> {
    let output = screen::run(
        screen::git(git_dir).args(["log", "-1", "--format=%B", commit]),
        "git log (seal)",
    )?;
    if !output.status.success() {
        return Err(format!(
            "git log (seal) failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .trim_end()
        .to_string())
}

#[allow(clippy::too_many_arguments)]
fn seal_member(
    git_dir: &Path,
    base: &str,
    tip: &str,
    entry_id: &str,
    head_sha: &str,
    screened: &str,
    identity: &CandidateIdentity,
    config: &ScopeConfig,
) -> Result<SealedMember, SealRefusal> {
    let fork = merge_base(git_dir, base, head_sha)?;
    let merged = match merge_tree(git_dir, Some(&fork), tip, head_sha)? {
        Merge::Clean(tree) => tree,
        Merge::Conflict(paths) => {
            return Err(SealRefusal::MemberConflict {
                entry_id: entry_id.to_string(),
                paths,
            })
        }
    };
    let message = commit_message(git_dir, screened)?;
    let unbound = commit_tree(git_dir, &merged, tip, &message, identity)?;
    let plan = bind::plan_between(
        &GitBindTrees { git_dir },
        tip,
        &unbound,
        &config.identifiers,
    )
    .map_err(|error| match error {
        BindError::Read(error) => SealRefusal::Git(error),
        BindError::Refused(error) => SealRefusal::Binding {
            entry_id: entry_id.to_string(),
            error,
        },
    })?;
    let commit = if plan.edits.is_empty() {
        unbound
    } else {
        let mut index = PrivateIndex::at(git_dir, &merged)?;
        for edit in &plan.edits {
            match edit {
                FileEdit::Rename { from, to } => index.rename(from, to)?,
                FileEdit::Rewrite { path, content } => {
                    index.write(path, Some(content.as_bytes()))?
                }
            }
        }
        let tree = index.write_tree()?;
        let message = format!("{message}\n\n{}", plan.commit_message());
        commit_tree(git_dir, &tree, tip, &message, identity)?
    };
    Ok(SealedMember {
        entry_id: entry_id.to_string(),
        head_sha: head_sha.to_string(),
        commit,
        allocations: plan
            .allocations
            .into_iter()
            .map(|allocation| SealedAllocation {
                kind: allocation.kind,
                value: allocation.value,
                name: allocation.name,
                provisional: allocation.provisional,
            })
            .collect(),
    })
}

fn regenerate(
    git_dir: &Path,
    tip: &str,
    rule: &LandingRegenerateRule,
    identity: &CandidateIdentity,
    regenerator: &dyn CandidateRegenerator,
) -> Result<Option<String>, SealRefusal> {
    let paths = regenerator
        .regenerate(rule, tip)
        .map_err(|error| SealRefusal::Regeneration {
            rule: rule.paths.clone(),
            error,
        })?;
    let outside: Vec<String> = paths
        .keys()
        .filter(|path| !path_matches(&rule.paths, path))
        .cloned()
        .collect();
    if !outside.is_empty() {
        return Err(SealRefusal::RegenerationOutside {
            rule: rule.paths.clone(),
            paths: outside,
        });
    }
    let tree = tree_of(git_dir, tip)?;
    let mut index = PrivateIndex::at(git_dir, &tree)?;
    for (path, content) in &paths {
        index.write(path, content.as_deref())?;
    }
    let regenerated = index.write_tree()?;
    if regenerated == tree {
        return Ok(None);
    }
    let message = format!("regenerate {}", rule.paths.join(" "));
    Ok(Some(commit_tree(
        git_dir,
        &regenerated,
        tip,
        &message,
        identity,
    )?))
}

struct PrivateIndex<'a> {
    git_dir: &'a Path,
    _dir: tempfile::TempDir,
    file: std::path::PathBuf,
}

impl<'a> PrivateIndex<'a> {
    fn at(git_dir: &'a Path, tree: &str) -> Result<Self, String> {
        let dir = tempfile::tempdir().map_err(|error| format!("private index: {error}"))?;
        let index = Self {
            git_dir,
            file: dir.path().join("index"),
            _dir: dir,
        };
        index.git(&["read-tree", tree], None, "git read-tree (seal)")?;
        Ok(index)
    }

    fn git(&self, args: &[&str], stdin: Option<&[u8]>, what: &str) -> Result<String, String> {
        let mut command = screen::git(self.git_dir);
        command.env("GIT_INDEX_FILE", &self.file).args(args);
        if let Some(bytes) = stdin {
            use std::io::{Seek, Write};
            let mut input = tempfile::tempfile().map_err(|error| format!("{what}: {error}"))?;
            input
                .write_all(bytes)
                .and_then(|()| input.rewind())
                .map_err(|error| format!("{what}: {error}"))?;
            command.stdin(input);
        }
        let output = screen::run(&mut command, what)?;
        if !output.status.success() {
            return Err(format!(
                "{what} failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    }

    fn entry(&self, path: &str) -> Result<Option<(String, String)>, String> {
        let listed = self.git(&["ls-files", "-s", "--", path], None, "git ls-files (seal)")?;
        Ok(listed.lines().find_map(|line| {
            let (meta, listed_path) = line.split_once('\t')?;
            let mut fields = meta.split(' ');
            let (mode, blob) = (fields.next()?, fields.next()?);
            (listed_path == path).then(|| (mode.to_string(), blob.to_string()))
        }))
    }

    fn put(&self, mode: &str, blob: &str, path: &str) -> Result<(), String> {
        let info = format!("{mode},{blob},{path}");
        self.git(
            &["update-index", "--add", "--cacheinfo", &info],
            None,
            "git update-index (seal)",
        )
        .map(drop)
    }

    fn remove(&self, path: &str) -> Result<(), String> {
        self.git(
            &["update-index", "--force-remove", "--", path],
            None,
            "git update-index --force-remove (seal)",
        )
        .map(drop)
    }

    fn rename(&mut self, from: &str, to: &str) -> Result<(), String> {
        let (mode, blob) = self
            .entry(from)?
            .ok_or_else(|| format!("`{from}` is not in the tree to move to `{to}`"))?;
        self.remove(from)?;
        self.put(&mode, &blob, to)
    }

    fn write(&mut self, path: &str, content: Option<&[u8]>) -> Result<(), String> {
        let Some(content) = content else {
            return self.remove(path);
        };
        let blob = self.git(
            &["hash-object", "-w", "--stdin"],
            Some(content),
            "git hash-object (seal)",
        )?;
        let mode = self
            .entry(path)?
            .map_or_else(|| "100644".to_string(), |(mode, _)| mode);
        self.put(&mode, &blob, path)
    }

    fn write_tree(&self) -> Result<String, String> {
        self.git(&["write-tree"], None, "git write-tree (seal)")
    }
}

#[cfg(test)]
mod tests;
