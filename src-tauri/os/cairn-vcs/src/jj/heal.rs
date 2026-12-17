use super::*;
use std::path::Path;

pub const ANCESTRY_HEAL_GUARD: &str = "ancestry heal guard:";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HealGuard {
    TipTreeChanged,
    AnnotatedTipTreeChanged,
    NoConflictedPaths { commit: String },
    RemainsConflicted { commit: String },
    ForeignConflictedHistory { commit: String },
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HealRefusal {
    pub guard: HealGuard,
    pub pre_heal_tip: String,
    pub pre_heal_tree: String,
    #[serde(default)]
    pub healed_tip: Option<String>,
    #[serde(default)]
    pub healed_tree: Option<String>,
    #[serde(default)]
    pub paths: Vec<String>,
}

impl HealRefusal {
    pub fn sentence(&self) -> String {
        let pre = format!(
            "the pre-heal tip `{}` (tree `{}`)",
            self.pre_heal_tip, self.pre_heal_tree
        );
        let healed = format!(
            "`{}` (tree `{}`)",
            self.healed_tip.as_deref().unwrap_or("?"),
            self.healed_tree.as_deref().unwrap_or("?")
        );
        let listed = |lead: &str| {
            if self.paths.is_empty() {
                String::new()
            } else {
                format!("; {lead}: {}", self.paths.join(", "))
            }
        };
        match &self.guard {
            HealGuard::TipTreeChanged => format!(
                "the healed tip {healed} does not hold the tree `{}` of the pre-heal tip `{}`{}",
                self.pre_heal_tree,
                self.pre_heal_tip,
                listed("differs in")
            ),
            HealGuard::AnnotatedTipTreeChanged => format!(
                "annotating the healed history moved the tip off its tree: {healed} does not hold \
                 the tree `{}` of the pre-heal tip `{}`{}",
                self.pre_heal_tree,
                self.pre_heal_tip,
                listed("differs in")
            ),
            HealGuard::NoConflictedPaths { commit } => format!(
                "commit `{commit}` below {pre} is conflict-flagged but names no conflicted path, \
                 so it cannot be repaired exactly"
            ),
            HealGuard::RemainsConflicted { commit } => format!(
                "commit `{commit}` below {pre} is still conflict-flagged after its conflicted \
                 paths took the tip's content{}",
                listed("conflicted in")
            ),
            HealGuard::ForeignConflictedHistory { commit } => format!(
                "commit `{commit}` below {pre} carries a recorded conflict and belongs to another \
                 branch's history, so this branch cannot heal it"
            ),
        }
    }
}

impl std::fmt::Display for HealRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{ANCESTRY_HEAL_GUARD} {}", self.sentence())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealedCommit {
    pub change_id: String,
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AncestryHeal {
    pub tip: String,
    pub healed: Vec<HealedCommit>,
    pub dropped: Vec<String>,
}

pub(super) struct ScopeCommit {
    pub(super) commit_id: String,
    pub(super) empty: bool,
    pub(super) merge: bool,
    pub(super) subject: String,
}

fn short(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

pub(super) fn scope_commits(
    jj: &JjEnv,
    store: &Path,
    revset: &str,
) -> Result<Vec<ScopeCommit>, String> {
    const TEMPLATE: &str = "commit_id ++ \"\\x1f\" ++ if(self.empty(), \"1\", \"0\") ++ \"\\x1f\" ++ if(parents.len() > 1, \"1\", \"0\") ++ \"\\x1f\" ++ description.first_line() ++ \"\\n\"";
    let out = jj.run(
        store,
        &[
            "log",
            "-r",
            revset,
            "--reversed",
            "--no-graph",
            "-T",
            TEMPLATE,
            "--ignore-working-copy",
        ],
        "jj log (ancestry heal scope)",
    )?;
    Ok(out
        .lines()
        .filter_map(|line| {
            let mut fields = line.split('\u{1f}');
            let commit_id = fields.next()?.trim().to_string();
            if commit_id.is_empty() {
                return None;
            }
            let empty = fields.next()? == "1";
            let merge = fields.next()? == "1";
            let subject = fields.next().unwrap_or_default().trim().to_string();
            Some(ScopeCommit {
                commit_id,
                empty,
                merge,
                subject,
            })
        })
        .collect())
}

pub(super) fn same_tree(jj: &JjEnv, store: &Path, from: &str, to: &str) -> Result<bool, String> {
    jj.run(
        store,
        &[
            "diff",
            "--from",
            from,
            "--to",
            to,
            "--summary",
            "--ignore-working-copy",
        ],
        "jj diff (ancestry heal tree check)",
    )
    .map(|out| out.trim().is_empty())
}

pub(super) fn heal_note(
    dest: &str,
    tip: &str,
    tip_subject: &str,
    paths: &[String],
    dropped: &[String],
) -> String {
    let paths = paths
        .iter()
        .map(|path| format!("`{path}`"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut note = format!(
        "Cairn conflict heal: rebased onto {}, this commit carried a recorded conflict in \
         {paths}. Those paths now hold the branch's committed resolution from {} \
         (\"{tip_subject}\"); the rest of the commit is unchanged.",
        short(dest),
        short(tip),
    );
    if !dropped.is_empty() {
        note.push_str(&format!(
            "\nCommits this left with no changes were dropped: {}.",
            dropped.join(", ")
        ));
    }
    note
}

pub(super) fn undo_branch_rewrite(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    pre_op: &str,
    rewrite: &str,
    reason: String,
) -> String {
    let cleanup = jj.cleanup_env();
    let jj = &cleanup;
    let undone = super::reconcile::restore_operation_and_export(
        jj,
        store,
        pre_op,
        branch,
        &format!("jj git export (refused {rewrite} undone)"),
    );
    match undone {
        Ok(()) => reason,
        Err(error) => {
            log::error!("{rewrite}: the refusal for {branch} could not be undone: {error}");
            format!(
                "{reason}\n{}",
                rollback_incomplete(&format!(
                    "the refused {rewrite} of `{branch}` could not be undone to operation \
                     {pre_op}: {error}"
                ))
            )
        }
    }
}
