use std::collections::HashSet;
use std::path::Path;

use cairn_core_base::storage::LocalDb;
use cairn_db::storage::upstream_contributions::ContributionState;
use cairn_db::storage::{fork_ledger, upstream_contributions};
use cairn_vcs::jj::{MergeTree, StoreGit};

use crate::models::{ForkSource, StackBase, StackEvidence};

const NOTHING_FILED: &str = "Nothing was filed.";

pub const CUT_ONTO_FORMS: &str = "`#<number>` or `<owner>/<repo>#<number>`";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Applied {
    Clean { tree: String },
    Conflict { at: String, paths: Vec<String> },
}

enum Replayed {
    Clean { commit: String, tree: String },
    Conflict { at: String, paths: Vec<String> },
}

fn replay(git: &StoreGit, onto: &str, commits: &[String]) -> Result<Replayed, String> {
    let mut commit = onto.to_string();
    let mut tree = git
        .output(&["rev-parse", &format!("{onto}^{{tree}}")])?
        .trim()
        .to_string();
    for landing in commits {
        match git.merge_tree(&format!("{landing}^"), &commit, landing)? {
            MergeTree::Clean { tree: merged } => {
                let message = git.output(&["log", "-1", "--format=%B", landing])?;
                let date = git.output(&["log", "-1", "--format=%ad", "--date=raw", landing])?;
                commit = git.commit_tree(&merged, &commit, &message, date.trim())?;
                tree = merged;
            }
            MergeTree::Conflicted { paths } => {
                return Ok(Replayed::Conflict {
                    at: landing.clone(),
                    paths,
                })
            }
        }
    }
    Ok(Replayed::Clean { commit, tree })
}

pub fn apply(git: &StoreGit, onto: &str, commits: &[String]) -> Result<Applied, String> {
    Ok(match replay(git, onto, commits)? {
        Replayed::Clean { tree, .. } => Applied::Clean { tree },
        Replayed::Conflict { at, paths } => Applied::Conflict { at, paths },
    })
}

pub fn build(git: &StoreGit, onto: &str, commits: &[String]) -> Result<Option<String>, String> {
    Ok(match replay(git, onto, commits)? {
        Replayed::Clean { commit, .. } => Some(commit),
        Replayed::Conflict { .. } => None,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutOntoRef {
    pub repository: Option<String>,
    pub number: i64,
}

impl CutOntoRef {
    pub fn parse(value: &serde_json::Value) -> Result<Self, String> {
        let refused = || {
            format!(
                "must name one open contribution of this project by its upstream pull request, \
                 as {CUT_ONTO_FORMS}"
            )
        };
        let text = value.as_str().ok_or_else(refused)?.trim();
        let (repository, number) = text.split_once('#').ok_or_else(refused)?;
        let number = number
            .trim()
            .parse::<i64>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(refused)?;
        let repository = repository.trim();
        if repository.is_empty() {
            return Ok(Self {
                repository: None,
                number,
            });
        }
        let plain = |part: &str| {
            !part.is_empty()
                && part
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        };
        match repository.split_once('/') {
            Some((owner, name)) if plain(owner) && plain(name) => Ok(Self {
                repository: Some(repository.to_string()),
                number,
            }),
            _ => Err(refused()),
        }
    }

    fn display(&self, upstream: &str) -> String {
        format!(
            "{}#{}",
            self.repository.as_deref().unwrap_or(upstream),
            self.number
        )
    }
}

pub struct Scope<'a> {
    pub project_id: &'a str,
    pub project_key: &'a str,
    pub upstream: &'a str,
    pub upstream_branch: &'a str,
    pub store: &'a Path,
    pub upstream_tip: &'a str,
    pub history: &'a [String],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub contribution_id: String,
    pub upstream_full_name: String,
    pub pr_number: i64,
    pub head_ref: String,
    pub head: String,
    pub sources: Vec<String>,
}

impl Candidate {
    fn of(row: upstream_contributions::ContributionRow, sources: Vec<String>) -> Option<Self> {
        Some(Self {
            pr_number: row.pr_number?,
            head: row
                .last_known_head_sha
                .filter(|head| !head.is_empty())?
                .to_ascii_lowercase(),
            contribution_id: row.id,
            upstream_full_name: row.upstream_full_name,
            head_ref: row.head_ref,
            sources,
        })
    }

    fn display(&self) -> String {
        format!("{}#{}", self.upstream_full_name, self.pr_number)
    }

    fn base(self, evidence: StackEvidence) -> StackBase {
        StackBase {
            contribution_id: self.contribution_id,
            upstream_full_name: self.upstream_full_name,
            pr_number: self.pr_number,
            head_ref: self.head_ref,
            head: self.head,
            evidence,
        }
    }
}

pub fn choose(
    git: &StoreGit,
    upstream_tip: &str,
    commits: &[String],
    before: &HashSet<String>,
    candidates: &[Candidate],
) -> Result<Option<Candidate>, String> {
    let mut best: Option<(usize, &Candidate)> = None;
    for candidate in candidates {
        if candidate.sources.is_empty()
            || !candidate
                .sources
                .iter()
                .all(|source| before.contains(source))
            || !git.has_commit(&candidate.head)?
        {
            continue;
        }
        if !matches!(apply(git, &candidate.head, commits)?, Applied::Clean { .. }) {
            continue;
        }
        let distance = distance(git, upstream_tip, &candidate.head)?;
        if best.is_none_or(|(shortest, _)| distance < shortest) {
            best = Some((distance, candidate));
        }
    }
    Ok(best.map(|(_, candidate)| candidate.clone()))
}

fn distance(git: &StoreGit, from: &str, to: &str) -> Result<usize, String> {
    let count = git.output(&["rev-list", "--count", &format!("{from}..{to}")])?;
    count
        .trim()
        .parse()
        .map_err(|error| format!("git rev-list --count answered `{}`: {error}", count.trim()))
}

fn touching(
    git: &StoreGit,
    conflicting_landing: &str,
    upstream_tip: &str,
    paths: &[String],
    before: &HashSet<String>,
) -> Result<Vec<String>, String> {
    let (range, exclude) = (
        format!("{conflicting_landing}^"),
        format!("^{upstream_tip}"),
    );
    let mut args = vec![
        "log",
        "--first-parent",
        "--reverse",
        "--format=%H",
        range.as_str(),
        exclude.as_str(),
        "--",
    ];
    args.extend(paths.iter().map(String::as_str));
    Ok(git
        .output(&args)?
        .lines()
        .map(|line| line.trim().to_ascii_lowercase())
        .filter(|commit| before.contains(commit))
        .collect())
}

fn short(sha: &str) -> &str {
    sha.get(..12).unwrap_or(sha)
}

fn landing_of<'a>(sources: &'a [ForkSource], commit: &'a str) -> String {
    match sources.iter().find(|source| source.commit == commit) {
        Some(source) => format!("{}'s landing {}", source.issue_ref, short(commit)),
        None => format!("landing {}", short(commit)),
    }
}

fn position_of(history: &[String], landing: &str) -> usize {
    history
        .iter()
        .position(|line| line == landing)
        .unwrap_or(history.len())
}

fn preceding(history: &[String], commits: &[String], landing: &str) -> Vec<String> {
    history[..position_of(history, landing)]
        .iter()
        .filter(|commit| !commits.contains(commit))
        .cloned()
        .collect()
}

async fn unmarked_before(
    db: &LocalDb,
    scope: &Scope<'_>,
    commits: &[String],
    landing: &str,
) -> Result<HashSet<String>, String> {
    let earlier = preceding(scope.history, commits, landing);
    let marks = fork_ledger::live_marks(db, scope.project_id, &earlier)
        .await
        .map_err(|error| error.to_string())?;
    Ok(earlier
        .into_iter()
        .filter(|commit| !marks.contains_key(commit))
        .collect())
}

async fn candidate_sources(db: &LocalDb, contribution_id: &str) -> Result<Vec<String>, String> {
    Ok(fork_ledger::sources(db, contribution_id)
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .map(|source| source.fork_commit)
        .collect())
}

async fn candidates(db: &LocalDb, scope: &Scope<'_>) -> Result<Vec<Candidate>, String> {
    let rows = upstream_contributions::stackable(db, scope.project_id, scope.upstream)
        .await
        .map_err(|error| error.to_string())?;
    let mut candidates = Vec::with_capacity(rows.len());
    for row in rows {
        let sources = candidate_sources(db, &row.id).await?;
        candidates.extend(Candidate::of(row, sources));
    }
    Ok(candidates)
}

async fn proposed_candidate(
    db: &LocalDb,
    scope: &Scope<'_>,
    proposed: &CutOntoRef,
    before: &HashSet<String>,
) -> Result<Candidate, String> {
    let named = proposed.display(scope.upstream);
    if let Some(repository) = &proposed.repository {
        if !repository.eq_ignore_ascii_case(scope.upstream) {
            return Err(format!(
                "`cutOnto` names {named}, but project {} contributes to {}; a cut stacks only on \
                 one of its own contributions there. {NOTHING_FILED}",
                scope.project_key, scope.upstream
            ));
        }
    }
    let row =
        upstream_contributions::find_by_pr(db, scope.project_id, scope.upstream, proposed.number)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| {
                format!(
            "`cutOnto` names {named}, which is not a contribution of project {}. {NOTHING_FILED}",
            scope.project_key
        )
            })?;
    if !matches!(
        row.state,
        ContributionState::Open | ContributionState::Draft
    ) {
        return Err(format!(
            "`cutOnto` names {named}, which is {}; a cut stacks only on an open or draft \
             contribution. {NOTHING_FILED}",
            row.state.as_str()
        ));
    }
    let id = row.id.clone();
    let sources = candidate_sources(db, &id).await?;
    if sources.is_empty() {
        return Err(format!(
            "`cutOnto` names {named}, which records no fork landings, so Cairn cannot tell that it \
             carries work landed before this cut's. {NOTHING_FILED}"
        ));
    }
    let outside: Vec<&str> = sources
        .iter()
        .filter(|source| !before.contains(*source))
        .map(|source| short(source))
        .collect();
    if !outside.is_empty() {
        return Err(format!(
            "`cutOnto` names {named}, which carries {}: not fork landings that precede this cut's \
             last landing, sit outside it, and that upstream lacks. A cut stacks only on a contribution of earlier \
             fork work. {NOTHING_FILED}",
            outside.join(", ")
        ));
    }
    Candidate::of(row, sources).ok_or_else(|| {
        format!(
            "Cairn has not observed {named}'s head yet; file again once the contribution poll has \
             read it. {NOTHING_FILED}"
        )
    })
}

async fn landing_refs(
    db: &LocalDb,
    scope: &Scope<'_>,
    commits: &[String],
) -> Result<Vec<String>, String> {
    let mut named = Vec::with_capacity(commits.len());
    for commit in commits {
        let number = db
            .query_opt(
                "SELECT i.number FROM merge_requests m JOIN issues i ON i.id = m.issue_id
                  WHERE m.project_id = ?1 AND m.status = 'merged'
                    AND lower(m.merged_commit) = ?2
                  ORDER BY m.merged_at LIMIT 1",
                (scope.project_id.to_string(), commit.clone()),
                |row| {
                    use cairn_core_base::storage::RowExt as _;
                    row.i64(0)
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        named.push(match number {
            Some(number) => format!("{}/{number} ({})", scope.project_key, short(commit)),
            None => short(commit).to_string(),
        });
    }
    Ok(named)
}

enum Probe {
    Stacks(Candidate, StackEvidence),
    Unplaced {
        at: String,
        paths: Vec<String>,
        touching: Vec<String>,
    },
}

pub async fn detect(
    db: &LocalDb,
    scope: &Scope<'_>,
    sources: &[ForkSource],
    proposed: Option<&CutOntoRef>,
) -> Result<Option<StackBase>, String> {
    let commits: Vec<String> = sources.iter().map(|source| source.commit.clone()).collect();
    if let Some(proposed) = proposed {
        let last = commits
            .iter()
            .max_by_key(|commit| position_of(scope.history, commit))
            .cloned()
            .unwrap_or_default();
        let before = unmarked_before(db, scope, &commits, &last).await?;
        let candidate = proposed_candidate(db, scope, proposed, &before).await?;
        return stack_on_proposed(scope, sources, &commits, candidate)
            .await
            .map(Some);
    }
    let (store, tip) = (scope.store.to_path_buf(), scope.upstream_tip.to_string());
    let (alone_store, alone_tip, alone_commits) = (store.clone(), tip.clone(), commits.clone());
    let conflict = tokio::task::spawn_blocking(move || -> Result<Option<_>, String> {
        let git = StoreGit::of(&alone_store)?;
        Ok(match apply(&git, &alone_tip, &alone_commits)? {
            Applied::Clean { .. } => None,
            Applied::Conflict { at, paths } => Some((at, paths)),
        })
    })
    .await
    .map_err(|error| format!("the store read failed: {error}"))??;
    let Some((at, paths)) = conflict else {
        return Ok(None);
    };
    let before = unmarked_before(db, scope, &commits, &at).await?;
    let candidates = candidates(db, scope).await?;
    let probe = tokio::task::spawn_blocking(move || -> Result<Probe, String> {
        let git = StoreGit::of(&store)?;
        if let Some(candidate) = choose(&git, &tip, &commits, &before, &candidates)? {
            return Ok(Probe::Stacks(
                candidate,
                StackEvidence::Conflict { at, paths },
            ));
        }
        let touching = touching(&git, &at, &tip, &paths, &before)?;
        Ok(Probe::Unplaced {
            at,
            paths,
            touching,
        })
    })
    .await
    .map_err(|error| format!("the store read failed: {error}"))??;
    match probe {
        Probe::Stacks(candidate, evidence) => Ok(Some(candidate.base(evidence))),
        Probe::Unplaced {
            at,
            paths,
            touching,
        } => {
            let landing = landing_of(sources, &at);
            let branch = scope.upstream_branch;
            let paths = paths.join(", ");
            let earlier = landing_refs(db, scope, &touching).await?;
            Err(if earlier.is_empty() {
                format!(
                    "{landing} does not apply on upstream's `{branch}`: it conflicts in {paths}. No \
                     earlier fork landing that upstream lacks touches those paths, so the conflict \
                     is with upstream's own changes and stacking cannot resolve it. \
                     {NOTHING_FILED}"
                )
            } else {
                format!(
                    "{landing} does not apply on upstream's `{branch}`: it conflicts in {paths}, \
                     and no open contribution of this project carries what it builds on. The \
                     earlier fork landings upstream lacks that touch those paths: {}. Cut those \
                     first, and this cut stacks on their contribution; or add them to `cutFrom`. \
                     {NOTHING_FILED}",
                    earlier.join(", ")
                )
            })
        }
    }
}

async fn stack_on_proposed(
    scope: &Scope<'_>,
    sources: &[ForkSource],
    commits: &[String],
    candidate: Candidate,
) -> Result<StackBase, String> {
    let (store, tip, probe, head) = (
        scope.store.to_path_buf(),
        scope.upstream_tip.to_string(),
        commits.to_vec(),
        candidate.head.clone(),
    );
    let (alone, on_head) = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let git = StoreGit::of(&store)?;
        if !git.has_commit(&head)? {
            return Ok((None, None));
        }
        Ok((
            Some(apply(&git, &tip, &probe)?),
            Some(apply(&git, &head, &probe)?),
        ))
    })
    .await
    .map_err(|error| format!("the store read failed: {error}"))??;
    let named = candidate.display();
    let (Some(alone), Some(on_head)) = (alone, on_head) else {
        return Err(format!(
            "`cutOnto` names {named}, whose head {} is not in this project's store. \
             {NOTHING_FILED}",
            short(&candidate.head)
        ));
    };
    if let Applied::Conflict { at, paths } = on_head {
        return Err(format!(
            "{} does not apply on {named}'s head {}: it conflicts in {}. Name the contribution \
             this cut builds on, or drop `cutOnto`. {NOTHING_FILED}",
            landing_of(sources, &at),
            short(&candidate.head),
            paths.join(", ")
        ));
    }
    let evidence = match alone {
        Applied::Conflict { at, paths } => StackEvidence::Conflict { at, paths },
        Applied::Clean { .. } => StackEvidence::ChecksClaimed,
    };
    Ok(candidate.base(evidence))
}

pub async fn stacked_unsettled(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Option<StackBase>, String> {
    let Some(onto) = super::cut::execution_cut(db, execution_id)
        .await?
        .and_then(|cut| cut.onto)
    else {
        return Ok(None);
    };
    let settled = cairn_db::storage::upstream_contribution_open::stack_settled(db, execution_id)
        .await
        .map_err(|error| error.to_string())?;
    Ok((!settled).then_some(onto))
}

pub async fn replay_released(db: &LocalDb, execution_id: &str) -> Result<bool, String> {
    cairn_db::storage::upstream_contribution_open::stack_replay_released(db, execution_id)
        .await
        .map_err(|error| error.to_string())
}

pub async fn replay_floor(db: &LocalDb, job_id: &str) -> Result<Option<String>, String> {
    let Some(execution_id) =
        crate::execution::contribution_branch::job_execution(db, job_id).await?
    else {
        return Ok(None);
    };
    let Some(onto) = stacked_unsettled(db, &execution_id).await? else {
        return Ok(None);
    };
    Ok(replay_released(db, &execution_id)
        .await?
        .then_some(onto.head))
}

pub async fn job_anchor(db: &LocalDb, job_id: &str) -> Result<Option<StackBase>, String> {
    match crate::execution::contribution_branch::job_execution(db, job_id).await? {
        Some(execution_id) => stacked_unsettled(db, &execution_id).await,
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::jj::tests::{git, git_stdout, init_project};

    struct Repo {
        _root: tempfile::TempDir,
        git: StoreGit,
        upstream: String,
        a: String,
        b: String,
        c: String,
    }

    fn commit(dir: &Path, file: &str, content: &str, message: &str) -> String {
        std::fs::write(dir.join(file), content).unwrap();
        git(dir, &["add", "-A"]);
        git(dir, &["commit", "-q", "-m", message]);
        git_stdout(dir, &["rev-parse", "HEAD"])
    }

    fn repo() -> Repo {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().to_path_buf();
        init_project(&dir);
        let upstream = commit(&dir, "f.rs", "one\ntwo\nthree\n", "upstream f");
        let a = commit(&dir, "f.rs", "one\ntwo-a\nthree\n", "landing a");
        let c = commit(&dir, "c.rs", "c\n", "landing c");
        let b = commit(&dir, "f.rs", "one\ntwo-b\nthree\n", "landing b");
        Repo {
            git: StoreGit::at(dir.join(".git")),
            _root: root,
            upstream,
            a,
            b,
            c,
        }
    }

    fn candidate(id: &str, number: i64, head: &str, sources: &[&String]) -> Candidate {
        Candidate {
            contribution_id: id.into(),
            upstream_full_name: "up/repo".into(),
            pr_number: number,
            head_ref: format!("cairn/{number}"),
            head: head.into(),
            sources: sources.iter().map(|s| s.to_string()).collect(),
        }
    }

    #[test]
    fn a_dependent_landing_conflicts_alone_and_applies_on_its_dependency() {
        let r = repo();
        let alone = apply(&r.git, &r.upstream, std::slice::from_ref(&r.b)).unwrap();
        assert_eq!(
            alone,
            Applied::Conflict {
                at: r.b.clone(),
                paths: vec!["f.rs".into()]
            }
        );
        assert!(matches!(
            apply(&r.git, &r.upstream, std::slice::from_ref(&r.c)).unwrap(),
            Applied::Clean { .. }
        ));
        let ported = build(&r.git, &r.upstream, std::slice::from_ref(&r.a))
            .unwrap()
            .unwrap();
        assert_eq!(
            build(&r.git, &r.upstream, std::slice::from_ref(&r.a)).unwrap(),
            Some(ported.clone()),
            "the same landings on the same base build the same commit"
        );
        assert!(r.git.is_ancestor(&r.upstream, &ported).unwrap());
        let Applied::Clean { tree } = apply(&r.git, &ported, std::slice::from_ref(&r.b)).unwrap()
        else {
            panic!("b applies on a's port");
        };
        let fork_tree = r
            .git
            .output(&["rev-parse", &format!("{}^{{tree}}", r.b)])
            .unwrap();
        let expected = r
            .git
            .output(&["ls-tree", fork_tree.trim(), "f.rs"])
            .unwrap();
        assert_eq!(r.git.output(&["ls-tree", &tree, "f.rs"]).unwrap(), expected);
        assert_eq!(
            build(&r.git, &r.upstream, &[r.a.clone(), r.b.clone()])
                .unwrap()
                .map(|commit| distance(&r.git, &r.upstream, &commit).unwrap()),
            Some(2)
        );
        assert_eq!(
            build(&r.git, &r.upstream, std::slice::from_ref(&r.b)).unwrap(),
            None
        );
    }

    #[test]
    fn the_smallest_contribution_that_lets_the_cut_apply_is_chosen() {
        let r = repo();
        let head = |landings: &[String]| build(&r.git, &r.upstream, landings).unwrap().unwrap();
        let a_head = head(std::slice::from_ref(&r.a));
        let c_head = head(std::slice::from_ref(&r.c));
        let ac_head = head(&[r.a.clone(), r.c.clone()]);
        let before: HashSet<String> = [r.a.clone(), r.c.clone()].into_iter().collect();
        let candidates = vec![
            candidate("unrelated", 3, &c_head, &[&r.c]),
            candidate("both", 4, &ac_head, &[&r.a, &r.c]),
            candidate("later", 5, &a_head, &[&r.a, &r.b]),
            candidate("absent", 6, &"e".repeat(40), &[&r.a]),
            candidate("a", 7, &a_head, &[&r.a]),
        ];
        let b = std::slice::from_ref(&r.b);
        let chosen = choose(&r.git, &r.upstream, b, &before, &candidates).unwrap();
        assert_eq!(chosen.map(|c| c.contribution_id), Some("a".to_string()));
        let without_a: Vec<Candidate> = candidates
            .iter()
            .filter(|c| c.contribution_id != "a")
            .cloned()
            .collect();
        let chosen = choose(&r.git, &r.upstream, b, &before, &without_a).unwrap();
        assert_eq!(chosen.map(|c| c.contribution_id), Some("both".to_string()));
        assert_eq!(
            choose(&r.git, &r.upstream, b, &before, &candidates[..1]).unwrap(),
            None
        );
        assert_eq!(
            touching(&r.git, &r.b, &r.upstream, &["f.rs".into()], &before).unwrap(),
            vec![r.a.clone()]
        );
    }

    struct Interleaved {
        _root: tempfile::TempDir,
        git: StoreGit,
        upstream: String,
        a: String,
        b: String,
        c: String,
    }

    fn interleaved() -> Interleaved {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().to_path_buf();
        init_project(&dir);
        std::fs::write(dir.join("b.rs"), "one\ntwo\nthree\n").unwrap();
        let upstream = commit(&dir, "a.rs", "a\n", "upstream");
        let a = commit(&dir, "a.rs", "a-landed\n", "landing a");
        let b = commit(&dir, "b.rs", "one\ntwo-b\nthree\n", "landing b");
        let c = commit(&dir, "b.rs", "one\ntwo-b\nthree-c\n", "landing c");
        Interleaved {
            git: StoreGit::at(dir.join(".git")),
            _root: root,
            upstream,
            a,
            b,
            c,
        }
    }

    #[test]
    fn an_interleaved_cut_stacks_on_the_contribution_between_its_landings() {
        let r = interleaved();
        let cut = [r.a.clone(), r.c.clone()];
        let history = [r.a.clone(), r.b.clone(), r.c.clone()];
        let Applied::Conflict { at, .. } = apply(&r.git, &r.upstream, &cut).unwrap() else {
            panic!("c needs b");
        };
        assert_eq!(at, r.c);
        let before: HashSet<String> = preceding(&history, &cut, &at).into_iter().collect();
        assert_eq!(before, HashSet::from([r.b.clone()]));
        let b_head = build(&r.git, &r.upstream, std::slice::from_ref(&r.b))
            .unwrap()
            .unwrap();
        let open = candidate("b", 9, &b_head, &[&r.b]);
        let chosen = choose(&r.git, &r.upstream, &cut, &before, &[open]).unwrap();
        assert_eq!(chosen.map(|c| c.contribution_id), Some("b".to_string()));
    }

    #[test]
    fn an_uncut_landing_between_a_cuts_landings_is_named_as_the_earlier_one() {
        let r = interleaved();
        let cut = [r.a.clone(), r.c.clone()];
        let history = [r.a.clone(), r.b.clone(), r.c.clone()];
        let before: HashSet<String> = preceding(&history, &cut, &r.c).into_iter().collect();
        assert_eq!(
            choose(&r.git, &r.upstream, &cut, &before, &[]).unwrap(),
            None
        );
        assert_eq!(
            touching(&r.git, &r.c, &r.upstream, &["b.rs".into()], &before).unwrap(),
            vec![r.b.clone()]
        );
    }

    #[test]
    fn cut_onto_names_one_upstream_pull_request() {
        let parse = |value: serde_json::Value| CutOntoRef::parse(&value);
        assert_eq!(
            parse(serde_json::json!("#12")).unwrap(),
            CutOntoRef {
                repository: None,
                number: 12
            }
        );
        assert_eq!(
            parse(serde_json::json!("jundot/omlx#5780")).unwrap(),
            CutOntoRef {
                repository: Some("jundot/omlx".into()),
                number: 5780
            }
        );
        for refused in [
            serde_json::json!("12"),
            serde_json::json!("#0"),
            serde_json::json!("omlx#3"),
            serde_json::json!("a b/c#3"),
            serde_json::json!(12),
        ] {
            assert!(parse(refused.clone()).is_err(), "{refused}");
        }
    }
}
