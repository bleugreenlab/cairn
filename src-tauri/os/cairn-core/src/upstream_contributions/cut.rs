//! Contributing fork work upstream (`execution.cutFrom`): a job cut from
//! upstream's default branch that ports named fork-main landings onto it.
//!
//! Filing resolves each named fork issue to every landing it has on the
//! fork's default branch, refuses anything it cannot carry, and freezes the result
//! into the execution's snapshot as an [`UpstreamCut`]. The job's branch
//! starts at upstream's tip as a read-only upstream base and catches up by
//! replay.
//!
//! Every commit on the branch names the landings it carries in a
//! `Cairn-Fork-Commit` trailer. The agent writes the trailers and Cairn
//! verifies them at the boundary, [`verify_fork_provenance`], which the PR
//! step runs before the branch can leave Cairn's store and the contribution
//! request's facts run again.
//!
//! The PR step never opens a pull request, never seeds a merge request and
//! never pushes: [`publish_step`] verifies the branch and hands it to
//! [`file_open`], the seam the `upstream_contribution` request's `open` act
//! fills.

use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};

use cairn_common::upstream_base::UpstreamBase;
use cairn_vcs::jj::StoreGit;

use crate::models::{BranchTarget, Continuity, ForkSource, StackBase, UpstreamCut};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

const NOTHING_FILED: &str = "Nothing was filed.";

/// The trailer naming the fork-main landing a cut commit carries.
pub const FORK_COMMIT_TRAILER: &str = "Cairn-Fork-Commit";

/// The forms one `execution.cutFrom` entry takes.
pub const CUT_FROM_FORMS: &str = "`<project>/<number>`, `#<number>` or `<number>`";

/// One fork issue a filer named in `execution.cutFrom`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutSourceRef {
    /// The project key when the filer wrote one; it must be the filing's own.
    pub project: Option<String>,
    pub number: i64,
}

impl CutSourceRef {
    /// Parse the `cutFrom` list. The error is the sentence after the key's
    /// name.
    pub fn parse_list(value: &serde_json::Value) -> Result<Vec<Self>, String> {
        let refused = || {
            format!(
                "must be a non-empty array naming fork issues of this project, each as \
                 {CUT_FROM_FORMS}"
            )
        };
        let entries = value.as_array().ok_or_else(refused)?;
        if entries.is_empty() {
            return Err(refused());
        }
        let mut parsed: Vec<Self> = Vec::with_capacity(entries.len());
        for entry in entries {
            let source = Self::parse_one(entry).ok_or_else(|| {
                format!("names `{entry}`, which is not an issue; write each as {CUT_FROM_FORMS}")
            })?;
            if parsed.iter().any(|seen| seen.number == source.number) {
                return Err(format!(
                    "names issue {} twice; name each fork issue once",
                    source.number
                ));
            }
            parsed.push(source);
        }
        Ok(parsed)
    }

    fn parse_one(value: &serde_json::Value) -> Option<Self> {
        let number = |raw: &str| raw.trim().parse::<i64>().ok().filter(|n| *n > 0);
        match value {
            serde_json::Value::Number(n) => Some(Self {
                project: None,
                number: n.as_i64().filter(|n| *n > 0)?,
            }),
            serde_json::Value::String(text) => {
                let text = text.trim();
                if let Some(rest) = text.strip_prefix('#') {
                    return Some(Self {
                        project: None,
                        number: number(rest)?,
                    });
                }
                match text.split_once('/') {
                    Some((project, n)) => {
                        let project = project.trim();
                        let plain = !project.is_empty()
                            && project
                                .chars()
                                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
                        plain.then_some(())?;
                        Some(Self {
                            project: Some(project.to_string()),
                            number: number(n)?,
                        })
                    }
                    None => Some(Self {
                        project: None,
                        number: number(text)?,
                    }),
                }
            }
            _ => None,
        }
    }
}

/// The launch options `cutFrom` cannot be combined with.
pub fn refuse_launch_options(
    branch: Option<BranchTarget>,
    continuity: Option<&Continuity>,
    contribution: bool,
) -> Result<(), String> {
    if contribution {
        return Err(format!(
            "`cutFrom` cannot be combined with `contribution`: one ports fork landings into a new \
             upstream contribution, the other stewards a pull request that already exists. \
             Drop one. {NOTHING_FILED}"
        ));
    }
    if branch == Some(BranchTarget::Base) {
        return Err(format!(
            "`cutFrom` cannot be combined with `branch: base`: a cut's work never lands on a \
             Cairn base; it leaves only through the contribution request. Drop `branch`. \
             {NOTHING_FILED}"
        ));
    }
    if let Some(Continuity::From(coordinate)) = continuity {
        return Err(format!(
            "`cutFrom` cannot be combined with the continuity coordinate `{coordinate}`: a cut's \
             branch starts at upstream's tip. Use `continuity: auto` or `clean`. {NOTHING_FILED}"
        ));
    }
    Ok(())
}

/// The trailer line a commit carrying `source` writes.
pub fn fork_commit_trailer(source: &ForkSource) -> String {
    format!(
        "{FORK_COMMIT_TRAILER}: {} {}",
        source.commit, source.issue_ref
    )
}

/// The project facts a cut is resolved against.
struct CutProject {
    project_id: String,
    key: String,
    upstream: String,
    upstream_branch: String,
    fork_branch: String,
    store: PathBuf,
}

async fn cut_project(orch: &Orchestrator, project_key: &str) -> Result<CutProject, String> {
    let db = orch.db.for_project(project_key).await;
    let project_id = db
        .query_opt_text(
            "SELECT id FROM projects WHERE key = ?1 COLLATE NOCASE",
            (cairn_uri::canonical_project(project_key),),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Project {project_key} not found. {NOTHING_FILED}"))?;
    let project = cairn_core_base::projects::crud::get_db(&db, &project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("Project {project_key} not found. {NOTHING_FILED}"))?;
    let key = project.key.clone();
    let Some(upstream) = project.upstream_full_name.clone() else {
        return Err(format!(
            "Project {key} records no upstream repository, so `cutFrom` has nowhere to \
             contribute. Cairn records an upstream when the project's checkout is a fork, and \
             only the operator turns upstream tracking on, in the app's project settings. \
             {NOTHING_FILED}"
        ));
    };
    if !project.upstream_tracking {
        return Err(format!(
            "Project {key} does not follow its upstream {upstream}: upstream tracking is off. \
             Only the operator turns it on, in the app's project settings. {NOTHING_FILED}"
        ));
    }
    let Some(upstream_branch) = project.upstream_default_branch.clone() else {
        return Err(format!(
            "Cairn has not observed {upstream}'s default branch yet; upstream tracking records \
             it on its next check, after which filing again is safe. {NOTHING_FILED}"
        ));
    };
    UpstreamBase::for_branch(&upstream_branch)
        .map_err(|error| format!("{error}. {NOTHING_FILED}"))?;
    let fork_branch = crate::orchestrator::base_advance::load_project_default_branch(
        &db,
        &orch.config_dir,
        &project_id,
    )
    .await?
    .ok_or_else(|| format!("Project {key} has no default branch. {NOTHING_FILED}"))?;
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&project.repo_path));
    Ok(CutProject {
        project_id,
        key,
        upstream,
        upstream_branch,
        fork_branch,
        store,
    })
}

/// A cut resolved for filing, or for a preview: it writes nothing.
#[derive(Debug, Clone)]
pub struct ResolvedCut {
    pub project_id: String,
    pub upstream: String,
    pub cut: UpstreamCut,
}

impl ResolvedCut {
    /// One sentence saying what the execution carries upstream.
    pub fn porting(&self) -> String {
        let sources: Vec<String> = self
            .cut
            .sources
            .iter()
            .map(|source| format!("{} ({})", source.issue_ref, short(&source.commit)))
            .collect();
        let start = match &self.cut.onto {
            Some(onto) => format!(
                "the branch starts at {}'s head {}, which it needs to apply, and",
                onto.display(),
                short(&onto.head)
            ),
            None => "the branch starts at upstream's tip and".to_string(),
        };
        format!(
            "Porting {} onto {}:{}; {start} its PR step files a contribution request instead of \
             opening a fork pull request.",
            sources.join(", "),
            self.upstream,
            self.cut.upstream_branch
        )
    }
}

fn short(sha: &str) -> &str {
    sha.get(..12).unwrap_or(sha)
}

/// Resolve `cutFrom` for a filing in `project_key`: every named issue to its
/// one landing on the fork's default branch, each landing reachable from the
/// fork's default branch and not yet from upstream's, in the fork's history
/// order. Reads only; a refusal names its remedy and files nothing.
/// Refuses a cut on issue `number` when it stewards an upstream pull request.
/// A cut holds no reservation, so the launch's own admission refuses it as a
/// plain launch; this answers first, before a filing writes anything, and
/// names the pull request.
pub async fn refuse_stewarded_issue(
    orch: &Orchestrator,
    project_key: &str,
    number: i32,
) -> Result<(), String> {
    let db = orch.db.for_project(project_key).await;
    let (project_id, issue_id, _) =
        crate::execution::filing::resolve_project_and_issue(&db, project_key, number).await?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &project_id)
        .await
        .map_err(|error| error.to_string())?;
    match super::filing::remembered_for_issue(&db, &issue_id)
        .await
        .map_err(|error| error.to_string())?
    {
        Some(pr) => Err(format!(
            "{project_key}/{number} stewards upstream pull request {}#{}, so it cannot also \
             carry a cut: `cutFrom` ports fork landings as new work. File the cut on its own \
             issue. {NOTHING_FILED}",
            pr.repository.as_deref().unwrap_or("upstream"),
            pr.number
        )),
        None => Ok(()),
    }
}

pub async fn resolve(
    orch: &Orchestrator,
    project_key: &str,
    named: &[CutSourceRef],
    onto: Option<&super::stack::CutOntoRef>,
    branch: Option<BranchTarget>,
    continuity: Option<&Continuity>,
    contribution: bool,
) -> Result<ResolvedCut, String> {
    refuse_launch_options(branch, continuity, contribution)?;
    if named.is_empty() {
        return Err(format!(
            "`cutFrom` names no fork issue; name at least one. {NOTHING_FILED}"
        ));
    }
    let project = cut_project(orch, project_key).await?;
    let db = orch.db.for_project(project_key).await;
    let mut sources = Vec::with_capacity(named.len());
    let mut seen = HashSet::new();
    for source in named {
        if let Some(other) = source.project.as_deref() {
            if cairn_uri::canonical_project(other) != cairn_uri::canonical_project(&project.key) {
                return Err(format!(
                    "`cutFrom` names {other}/{}, but a cut carries only this project's own \
                     landings ({}). {NOTHING_FILED}",
                    source.number, project.key
                ));
            }
        }
        if !seen.insert(source.number) {
            return Err(format!(
                "`cutFrom` names {}/{} twice; name each fork issue once. {NOTHING_FILED}",
                project.key, source.number
            ));
        }
        sources.extend(landings(&db, &project, source.number).await?);
    }
    refuse_upstreamed(&db, &project.project_id, &project.key, &sources).await?;
    let store = project.store.clone();
    let (fork_branch, upstream_branch) =
        (project.fork_branch.clone(), project.upstream_branch.clone());
    let key = project.key.clone();
    let line = tokio::task::spawn_blocking(move || {
        order_in_fork(&store, &key, &fork_branch, &upstream_branch, sources)
    })
    .await
    .map_err(|error| format!("the store read failed: {error}"))??;
    let onto = super::stack::detect(
        &db,
        &super::stack::Scope {
            project_id: &project.project_id,
            project_key: &project.key,
            upstream: &project.upstream,
            upstream_branch: &project.upstream_branch,
            store: &project.store,
            upstream_tip: &line.upstream_tip,
            history: &line.history,
        },
        &line.sources,
        onto,
    )
    .await?;
    Ok(ResolvedCut {
        project_id: project.project_id,
        upstream: project.upstream,
        cut: UpstreamCut {
            upstream_branch: project.upstream_branch,
            sources: line.sources,
            onto,
        },
    })
}

pub(super) async fn refuse_upstreamed(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    sources: &[ForkSource],
) -> Result<(), String> {
    let commits: Vec<_> = sources.iter().map(|source| source.commit.clone()).collect();
    let marks = cairn_db::storage::fork_ledger::live_marks(db, project_id, &commits)
        .await
        .map_err(|e| e.to_string())?;
    for source in sources {
        let Some(mark) = marks.get(&source.commit) else {
            continue;
        };
        let remedy = if mark.method == "manual" {
            let patch = serde_json::json!({
                "unmarkUpstreamed": {"commit": source.commit, "reason": "explain why this mark is incorrect"}
            });
            format!(
                " If the manual mark is incorrect, patch `cairn://p/{project_key}` with `{patch}`."
            )
        } else {
            String::new()
        };
        return Err(format!(
            "{}'s landing {} already has a {}. Drop {} from `cutFrom`.{remedy} {NOTHING_FILED}",
            source.issue_ref,
            short(&source.commit),
            super::ledger::describe_mark(mark),
            source.issue_ref
        ));
    }
    Ok(())
}

/// Every landing of issue `number` on the fork's default branch, one source
/// per landing commit: an issue reopened and merged again carries both.
async fn landings(
    db: &LocalDb,
    project: &CutProject,
    number: i64,
) -> Result<Vec<ForkSource>, String> {
    let issue_ref = format!("{}/{number}", project.key);
    let issue = db
        .query_opt(
            "SELECT id, title FROM issues WHERE project_id = ?1 AND number = ?2",
            (project.project_id.clone(), number),
            |row| {
                use cairn_core_base::storage::RowExt as _;
                Ok((row.text(0)?, row.text(1)?))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((issue_id, title)) = issue else {
        return Err(format!(
            "`cutFrom` names {issue_ref}, which does not exist. {NOTHING_FILED}"
        ));
    };
    let commits = db
        .query_all(
            "SELECT DISTINCT merged_commit FROM merge_requests
              WHERE issue_id = ?1 AND project_id = ?2 AND status = 'merged'
                AND target_branch = ?3 AND merged_commit IS NOT NULL
                AND merged_commit != ''",
            (
                issue_id.clone(),
                project.project_id.clone(),
                project.fork_branch.clone(),
            ),
            |row| {
                use cairn_core_base::storage::RowExt as _;
                row.text(0)
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    if commits.is_empty() {
        let fork = &project.fork_branch;
        return Err(format!(
            "{issue_ref} has no landing on `{fork}`: a cut carries work that merged into the \
             fork's default branch. Name an issue whose pull request merged. {NOTHING_FILED}"
        ));
    }
    Ok(commits
        .into_iter()
        .map(|commit| ForkSource {
            commit: commit.to_ascii_lowercase(),
            issue_id: issue_id.clone(),
            issue_ref: issue_ref.clone(),
            title: title.clone(),
        })
        .collect())
}

struct ForkLine {
    sources: Vec<ForkSource>,
    upstream_tip: String,
    history: Vec<String>,
}

/// Check every landing against the store and put them in the fork's
/// first-parent order: the order they landed on its default branch.
fn order_in_fork(
    store: &Path,
    key: &str,
    fork_branch: &str,
    upstream_branch: &str,
    mut sources: Vec<ForkSource>,
) -> Result<ForkLine, String> {
    let fork_tip = match cairn_vcs::local_bookmark_targets(store, fork_branch)?.as_slice() {
        [tip] => tip.clone(),
        _ => {
            return Err(format!(
                "`{fork_branch}` is absent or conflicted in project {key}'s store, so Cairn \
                 cannot check the landings against it. {NOTHING_FILED}"
            ))
        }
    };
    let upstream_tip = cairn_core_base::jj::remote_bookmark_target(
        store,
        cairn_core_base::jj::READ_ONLY_REMOTE,
        upstream_branch,
    )?
    .ok_or_else(|| {
        format!(
            "`{upstream_branch}@upstream` is not in the store yet: upstream tracking has \
                     not imported upstream's `{upstream_branch}`. File again once the upstream \
                     poll has fetched it. {NOTHING_FILED}"
        )
    })?;
    let git = StoreGit::of(store)?;
    for source in &sources {
        let landing = format!("{}'s landing {}", source.issue_ref, short(&source.commit));
        if !git.has_commit(&source.commit)? || !git.is_ancestor(&source.commit, &fork_tip)? {
            return Err(format!(
                "{landing} is not reachable from `{fork_branch}`: it is no longer part of the \
                 fork's history. {NOTHING_FILED}"
            ));
        }
        if git.is_ancestor(&source.commit, &upstream_tip)? {
            return Err(format!(
                "{landing} is already reachable from upstream's `{upstream_branch}`: upstream has \
                 it, so there is nothing to carry. Drop {} from `cutFrom`. {NOTHING_FILED}",
                source.issue_ref
            ));
        }
    }
    let history = git.output(&[
        "rev-list",
        "--first-parent",
        "--reverse",
        &fork_tip,
        &format!("^{upstream_tip}"),
    ])?;
    let history: Vec<String> = history
        .lines()
        .map(|line| line.trim().to_ascii_lowercase())
        .filter(|line| !line.is_empty())
        .collect();
    let position = |commit: &str| history.iter().position(|line| line == commit);
    if let Some(off_line) = sources
        .iter()
        .find(|source| position(&source.commit).is_none())
    {
        return Err(format!(
            "{}'s landing {} is not on `{fork_branch}`'s first-parent history: it entered the \
             fork through another branch's merge, so it is not a landing of its own. \
             {NOTHING_FILED}",
            off_line.issue_ref,
            short(&off_line.commit)
        ));
    }
    sources.sort_by_key(|source| position(&source.commit));
    Ok(ForkLine {
        sources,
        upstream_tip,
        history,
    })
}

/// Whether `recipe_id` can carry a cut: the shape stewardship needs (a
/// builder feeding the PR node, and a review that follows it), with the PR
/// node kept. Writes nothing.
pub async fn check_recipe(
    orch: &Orchestrator,
    project_id: &str,
    recipe_id: &str,
) -> Result<(), String> {
    let snapshot =
        crate::execution::recipe::snapshot_for_launch(orch, project_id, recipe_id).await?;
    crate::execution::branch_target::check_cut_shape(&snapshot)
}

/// One commit of a cut branch, as the verifier reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutCommit {
    pub id: String,
    pub parents: Vec<String>,
    pub message: String,
}

/// The landings one verified commit carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitProvenance {
    pub commit: String,
    pub sources: Vec<ForkSource>,
}

/// Why a cut branch's provenance does not verify.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProvenanceRefusal {
    /// The branch could not be read from the store.
    Unreadable(String),
    /// What is wrong, one sentence per problem, each naming its commit and
    /// the trailer it needs.
    Commits(Vec<String>),
}

impl fmt::Display for ProvenanceRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable(why) => write!(f, "the cut branch could not be read: {why}"),
            Self::Commits(problems) => write!(
                f,
                "the cut branch's provenance does not verify: {} Fix each commit's message \
                 (`{FORK_COMMIT_TRAILER}: <landing commit> <project>/<number>`, one line per \
                 landing it carries) and commit again; the PR step runs again on the new head.",
                problems.join(" ")
            ),
        }
    }
}

/// Verify the commits `base_tip..head` against `cut`: every commit is an
/// ordinary commit naming at least one of the cut's landings in a
/// `Cairn-Fork-Commit` trailer, every trailer names a landing of the cut with
/// its own issue, and every landing is named. The answer is the per-commit
/// mapping, oldest first.
///
/// Both ends are read live from the store, never from the job row: where the
/// branch was anchored when it was minted says nothing about where it sits
/// after a replay onto a newer upstream tip. The head must share history with
/// `upstream_tip`; given that, every commit outside `upstream_tip..head` is
/// upstream's own, so the range is the whole of what the branch adds. A branch
/// cut from the fork's own history puts the fork's commits in that range,
/// where they fail for carrying no trailer.
pub fn verify_fork_provenance(
    store: &Path,
    cut: &UpstreamCut,
    upstream_tip: &str,
    stack: Option<&StackBase>,
    head: &str,
) -> Result<Vec<CommitProvenance>, ProvenanceRefusal> {
    let git = StoreGit::of(store).map_err(ProvenanceRefusal::Unreadable)?;
    verify_in(&git, cut, upstream_tip, stack, head)
}

fn verify_in(
    git: &StoreGit,
    cut: &UpstreamCut,
    upstream_tip: &str,
    stack: Option<&StackBase>,
    head: &str,
) -> Result<Vec<CommitProvenance>, ProvenanceRefusal> {
    if git
        .merge_base(upstream_tip, head)
        .map_err(ProvenanceRefusal::Unreadable)?
        .is_none()
    {
        return Err(ProvenanceRefusal::Commits(vec![format!(
            "the branch head {} shares no history with upstream's tip {}; a cut branch starts \
             on upstream's default branch.",
            short(head),
            short(upstream_tip)
        )]));
    }
    let floor = match stack {
        Some(stack) => {
            if !git
                .is_ancestor(&stack.head, head)
                .map_err(ProvenanceRefusal::Unreadable)?
            {
                return Err(ProvenanceRefusal::Commits(vec![format!(
                    "the branch head {} does not build on {}'s head {}; a cut stacked on {} \
                     starts on that head and adds its own commits on top.",
                    short(head),
                    stack.display(),
                    short(&stack.head),
                    stack.display()
                )]));
            }
            stack.head.as_str()
        }
        None => upstream_tip,
    };
    let commits = read_cut_commits(git, floor, head).map_err(ProvenanceRefusal::Unreadable)?;
    check_provenance(cut, &commits)
}

/// The commits `base_tip..head`, oldest first.
fn read_cut_commits(git: &StoreGit, base_tip: &str, head: &str) -> Result<Vec<CutCommit>, String> {
    let log = git.output(&[
        "log",
        "-z",
        "--reverse",
        "--topo-order",
        "--format=%H%n%P%n%B",
        &format!("{base_tip}..{head}"),
    ])?;
    Ok(log
        .split('\0')
        .filter(|entry| !entry.trim().is_empty())
        .map(|entry| {
            let entry = entry.trim_start_matches('\n');
            let mut lines = entry.splitn(3, '\n');
            CutCommit {
                id: lines.next().unwrap_or_default().trim().to_string(),
                parents: lines
                    .next()
                    .unwrap_or_default()
                    .split_whitespace()
                    .map(str::to_string)
                    .collect(),
                message: lines.next().unwrap_or_default().to_string(),
            }
        })
        .collect())
}

/// [`verify_fork_provenance`] over commits already read.
pub fn check_provenance(
    cut: &UpstreamCut,
    commits: &[CutCommit],
) -> Result<Vec<CommitProvenance>, ProvenanceRefusal> {
    let mut problems = Vec::new();
    let mut named: HashSet<&str> = HashSet::new();
    let mut mapping = Vec::with_capacity(commits.len());
    let landings = || {
        cut.sources
            .iter()
            .map(|source| format!("{} {}", short(&source.commit), source.issue_ref))
            .collect::<Vec<_>>()
            .join(", ")
    };
    if commits.is_empty() {
        problems.push(
            "the branch carries no commits on top of upstream's tip; port the landings first."
                .to_string(),
        );
    }
    for commit in commits {
        let at = short(&commit.id);
        if commit.parents.len() > 1 {
            problems.push(format!(
                "{at} is a merge commit; a cut branch catches up by replay, so carry the \
                 landings as ordinary commits."
            ));
            continue;
        }
        if commit.parents.is_empty() {
            problems.push(format!(
                "{at} is a root commit: it starts a history of its own instead of building on \
                 upstream's."
            ));
            continue;
        }
        // Only the final trailer block counts. A line that begins with
        // `Cairn-Fork-Commit:` anywhere else (an example in the body, a block
        // followed by prose) is refused rather than read as provenance or
        // silently skipped; a line that only mentions the trailer, quoted or
        // mid-sentence, is ignored.
        let trailers: Vec<&str> = cairn_core_base::jj::final_trailer_block(&commit.message)
            .into_iter()
            .filter(|(key, _)| *key == FORK_COMMIT_TRAILER)
            .map(|(_, value)| value)
            .collect();
        let mentioned = commit
            .message
            .lines()
            .filter(|line| {
                line.trim()
                    .strip_prefix(FORK_COMMIT_TRAILER)
                    .is_some_and(|rest| rest.trim_start().starts_with(':'))
            })
            .count();
        if mentioned > trailers.len() {
            problems.push(format!(
                "{at} has a `{FORK_COMMIT_TRAILER}` line outside its final trailer block; only \
                 the message's last paragraph, made only of `Key: value` lines, carries \
                 provenance."
            ));
            continue;
        }
        if trailers.is_empty() {
            problems.push(format!(
                "{at} carries no `{FORK_COMMIT_TRAILER}` trailer; add one naming the landing it \
                 ports ({}).",
                landings()
            ));
            continue;
        }
        let mut carried = Vec::new();
        for value in trailers {
            let mut parts = value.split_whitespace();
            let (Some(sha), Some(issue), None) = (parts.next(), parts.next(), parts.next()) else {
                problems.push(format!(
                    "{at}'s trailer `{value}` is not `<40-hex landing commit> <project>/<number>`."
                ));
                continue;
            };
            if sha.len() != 40 || !sha.chars().all(|c| c.is_ascii_hexdigit()) {
                problems.push(format!(
                    "{at}'s trailer names `{sha}`, which is not a full 40-hex commit id."
                ));
                continue;
            }
            let Some(source) = cut
                .sources
                .iter()
                .find(|source| source.commit.eq_ignore_ascii_case(sha))
            else {
                problems.push(format!(
                    "{at} names {}, which is not one of this cut's landings ({}).",
                    short(sha),
                    landings()
                ));
                continue;
            };
            if !source.issue_ref.eq_ignore_ascii_case(issue) {
                problems.push(format!(
                    "{at} names landing {} as {issue}, but it is {}'s: write `{}`.",
                    short(sha),
                    source.issue_ref,
                    fork_commit_trailer(source)
                ));
                continue;
            }
            named.insert(source.commit.as_str());
            if !carried.contains(source) {
                carried.push(source.clone());
            }
        }
        mapping.push(CommitProvenance {
            commit: commit.id.clone(),
            sources: carried,
        });
    }
    for source in &cut.sources {
        if !commits.is_empty() && !named.contains(source.commit.as_str()) {
            problems.push(format!(
                "no commit names {}'s landing {} ('{}'); every declared landing must be ported, \
                 with `{}` on the commits that carry it.",
                source.issue_ref,
                short(&source.commit),
                source.title,
                fork_commit_trailer(source)
            ));
        }
    }
    if problems.is_empty() {
        Ok(mapping)
    } else {
        Err(ProvenanceRefusal::Commits(problems))
    }
}

/// The cut branch's head, verified, as the PR step hands it to the
/// contribution request.
#[derive(Debug, Clone)]
pub struct CutHead {
    pub project_id: String,
    pub execution_id: String,
    pub job_id: String,
    pub issue_id: Option<String>,
    /// The job's bookmark in Cairn's store. Never pushed by the PR step.
    pub branch: String,
    pub head: String,
    /// `owner/name` of the upstream repository the contribution targets.
    pub upstream_repository: String,
    pub upstream_branch: String,
    /// Upstream's tip the branch was verified against.
    pub upstream_tip: String,
    pub stack: Option<StackBase>,
    pub provenance: Vec<CommitProvenance>,
    /// The builder's PR title and body, the contribution's agent-written
    /// parts.
    pub title: String,
    pub body: Option<String>,
}

/// What filing a cut's `open` act answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenFiling {
    /// The request was filed; its URI.
    Filed { request: String },
    /// Nothing was filed, and why.
    Unavailable { reason: String },
}

pub fn fork_branch_name(prefix: Option<&str>, number: i64, title: &str) -> String {
    let mut slug = String::new();
    for word in title
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|word| !word.is_empty())
    {
        if slug.len() + word.len() + 1 > 40 {
            break;
        }
        if !slug.is_empty() {
            slug.push('-');
        }
        slug.push_str(&word.to_ascii_lowercase());
    }
    let prefix = prefix.filter(|p| !p.trim().is_empty()).unwrap_or("cairn/");
    if slug.is_empty() {
        format!("{prefix}{number}")
    } else {
        format!("{prefix}{number}-{slug}")
    }
}

async fn opened_for_execution(db: &LocalDb, execution_id: &str) -> Result<Option<String>, String> {
    db.query_opt(
        "SELECT u.upstream_full_name || '#' || u.pr_number
           FROM upstream_contribution_acts a
           JOIN upstream_contributions u ON u.id = a.contribution_id
          WHERE a.execution_id = ?1 AND a.act = 'open' AND a.outcome = 'done'
          LIMIT 1",
        (execution_id.to_string(),),
        |row| {
            use cairn_core_base::storage::RowExt as _;
            row.text(0)
        },
    )
    .await
    .map_err(|error| error.to_string())
}

/// File the `upstream_contribution` request's `open` act for a verified cut
/// head: the one seam between the PR step and the contribution request.
///
pub async fn file_open(
    orch: &Orchestrator,
    db: &LocalDb,
    cut: &CutHead,
) -> Result<OpenFiling, String> {
    use crate::models::contribution_filing::{
        self as stored, ContributionFiling, OpenSource, OpenTarget,
    };
    let unavailable = |reason: String| Ok(OpenFiling::Unavailable { reason });
    if let Some(pr) = opened_for_execution(db, &cut.execution_id).await? {
        return unavailable(format!(
            "This cut already opened {pr}; later commits reach it through the `update` act, never a \
             second pull request. Nothing was filed."
        ));
    }
    let project = cairn_core_base::projects::crud::get_db(db, &cut.project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("project {} no longer exists", cut.project_id))?;
    let checkout = PathBuf::from(&project.repo_path);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &checkout);
    if let Err(why) = crate::execution::review_verdicts::require_approval(
        db,
        &store,
        &cut.execution_id,
        &cut.project_id,
        &cut.branch,
        &cut.head,
    )
    .await
    {
        return unavailable(format!(
            "{why} The contribution request is filed once the latest review approves this head; \
             nothing was pushed."
        ));
    }
    let read = checkout.clone();
    let origin = tokio::task::spawn_blocking(move || {
        crate::github::cli::OriginRepo::of_checkout(&read).map(|origin| origin.full_name())
    })
    .await
    .map_err(|error| format!("the origin lookup failed: {error}"))??;
    let issue = match cut.issue_id.as_deref() {
        Some(issue) => db
            .query_opt(
                "SELECT number, title FROM issues WHERE id = ?1",
                (issue.to_string(),),
                |row| {
                    use cairn_core_base::storage::RowExt as _;
                    Ok((row.i64(0)?, row.text(1)?))
                },
            )
            .await
            .map_err(|error| error.to_string())?,
        None => None,
    };
    let Some((number, issue_title)) = issue else {
        return unavailable("A cut's pull request is named for its issue, and this job has none. Nothing was filed.".into());
    };
    let policy = crate::operator_requests::upstream_contribution::open::policy(
        orch,
        db,
        &cut.project_id,
        &store,
    )
    .await?
    .unwrap_or_default();
    let head_branch = fork_branch_name(
        policy.commits.branch_prefix.as_deref(),
        number,
        &issue_title,
    );
    let mut sources: Vec<OpenSource> = Vec::new();
    for source in cut.provenance.iter().flat_map(|commit| &commit.sources) {
        if !sources.iter().any(|s| s.fork_commit == source.commit) {
            sources.push(OpenSource {
                fork_commit: source.commit.clone(),
                issue_id: Some(source.issue_id.clone()),
            });
        }
    }
    let landings: Vec<String> = cut
        .provenance
        .iter()
        .flat_map(|commit| &commit.sources)
        .map(|source| source.issue_ref.clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let filing = ContributionFiling {
        act: cairn_common::requests::ContributionAct::Open,
        project_id: cut.project_id.clone(),
        execution_id: cut.execution_id.clone(),
        contribution: None,
        branch: Some(cut.branch.clone()),
        reply: None,
        open: Some(OpenTarget {
            job_id: cut.job_id.clone(),
            issue_id: cut.issue_id.clone(),
            upstream_full_name: cut.upstream_repository.clone(),
            base_ref: cut.upstream_branch.clone(),
            cut_upstream_tip: cut.upstream_tip.clone(),
            origin_repository: origin.clone(),
            head_branch: head_branch.clone(),
            sources,
        }),
    };
    let Some(run_id) = cairn_core_base::jobs::queries::latest_run_id_for_job(db, &cut.job_id).await
    else {
        return unavailable(
            "The cut's builder job has no run to file the request for. Nothing was filed.".into(),
        );
    };
    let filer = cairn_common::protocol::CallbackRequest {
        run_id: Some(run_id),
        tool: "write".into(),
        payload: serde_json::json!({}),
        ..Default::default()
    };
    let owner = origin.split('/').next().unwrap_or(&origin).to_string();
    let input = cairn_common::requests::FileOperatorRequest {
        kind: cairn_common::requests::RequestKind::UpstreamContribution,
        target: None,
        act: Some(cairn_common::requests::ContributionAct::Open),
        draft: None,
        rationale: format!(
            "Open a pull request on {} into `{}` from `{owner}:{head_branch}`, porting {}. Write \
             the fields the project reserves for you on the card; one acceptance then pushes the \
             branch to the fork and opens the pull request.",
            cut.upstream_repository,
            cut.upstream_branch,
            landings.join(", ")
        ),
        waiting: vec![],
        requirements: Default::default(),
    };
    let encoded = stored::encode(&filing)?;
    use crate::execution::checks::{
        requests::{file_check_request, CheckRequestSpec},
        CheckConsumer,
    };
    if let Err(why) = file_contribution_checks(
        orch,
        &cut.project_id,
        &project.key,
        &cut.job_id,
        &cut.execution_id,
        &cut.head,
        &policy,
    )
    .await
    {
        return unavailable(format!("{why}; nothing was pushed."));
    }
    if let Some(onto) = cut
        .stack
        .as_ref()
        .filter(|onto| matches!(onto.evidence, crate::models::StackEvidence::ChecksClaimed))
    {
        use crate::operator_requests::upstream_contribution::dependency;
        let snapshot = execution_cut(db, &cut.execution_id)
            .await?
            .ok_or("this execution no longer carries its cut")?;
        let alone = dependency::alone_commit(
            &store,
            &cut.upstream_tip,
            dependency::landings(&snapshot),
            &cut.execution_id,
        )
        .await?;
        for (suite, _) in alone
            .as_ref()
            .map(|_| dependency::contribution_suites(&policy))
            .unwrap_or_default()
        {
            if let Err(why) = file_check_request(
                orch,
                CheckRequestSpec {
                    consumer: CheckConsumer::Requested,
                    priority: cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
                    project_id: cut.project_id.clone(),
                    project_key: project.key.clone(),
                    suite: suite.clone(),
                    revision: alone.clone(),
                    subject_job_id: cut.job_id.clone(),
                    placement: None,
                    retry: false,
                    requester_ref: format!("cut-alone:{}", cut.execution_id),
                    requester_job_id: None,
                    cadence: None,
                    selection: cairn_fleet::check_declaration::RequestedSelection::Full,
                    paced_origin: false,
                },
            )
            .await
            {
                return unavailable(format!(
                    "Could not file {suite} on this cut without {}, which shows whether the cut \
                     needs it: {why}; nothing was pushed.",
                    onto.display()
                ));
            }
        }
    }
    let filed = match crate::operator_requests::file_frozen(
        orch,
        crate::operator_requests::Filer::Run(&filer),
        input,
        encoded,
    )
    .await
    {
        Ok(filed) => filed,
        Err(why) => return unavailable(format!("{why}; nothing was pushed.")),
    };
    let scrub = |mut text: String| {
        crate::security::Sanitizer::exact().text_in_place(&mut text);
        text
    };
    let canonical = filed
        .request
        .member_request_ids
        .first()
        .cloned()
        .unwrap_or_else(|| filed.request.id.clone());
    cairn_db::storage::upstream_contribution_open::record_draft(
        &orch.db.local,
        &cairn_db::storage::upstream_contribution_open::Draft {
            id: uuid::Uuid::new_v4().to_string(),
            request_id: canonical,
            contribution_id: filed.contribution_id.clone(),
            title: scrub(cut.title.clone()),
            body: scrub(cut.body.clone().unwrap_or_default()),
            created_at: chrono::Utc::now().timestamp(),
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    if let Err(error) = crate::operator_requests::refresh_facts(orch, &filed.request.id).await {
        log::debug!(
            "open {}: facts after the draft not republished: {error}",
            filed.request.id
        );
    }
    Ok(OpenFiling::Filed {
        request: filed.request.uri,
    })
}

pub async fn file_contribution_checks(
    orch: &Orchestrator,
    project_id: &str,
    project_key: &str,
    job_id: &str,
    execution_id: &str,
    head: &str,
    policy: &cairn_config::project_settings::ContributionSettings,
) -> Result<(), String> {
    use crate::execution::checks::{
        requests::{file_check_request, CheckRequestSpec},
        CheckConsumer,
    };
    for check in &policy.checks {
        let suite = format!(
            "{}{}",
            cairn_config::project_settings::CONTRIBUTION_CHECK_PREFIX,
            check.name
        );
        file_check_request(
            orch,
            CheckRequestSpec {
                consumer: CheckConsumer::Requested,
                priority: cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
                project_id: project_id.to_string(),
                project_key: project_key.to_string(),
                suite: suite.clone(),
                revision: Some(head.to_string()),
                subject_job_id: job_id.to_string(),
                placement: None,
                retry: false,
                requester_ref: format!("cut-open:{execution_id}"),
                requester_job_id: None,
                cadence: None,
                selection: cairn_fleet::check_declaration::RequestedSelection::Full,
                paced_origin: false,
            },
        )
        .await
        .map_err(|why| format!("Could not file {suite}: {why}"))?;
    }
    Ok(())
}

pub async fn rearm_contribution_step(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<(), String> {
    use cairn_workflow::pr_publish_attempts::ContributionRearm;
    let db = cairn_core_base::routing::owning_db_for_execution(&orch.db, execution_id).await?;
    if execution_cut(&db, execution_id).await?.is_none() {
        return Ok(());
    }
    let step = db
        .query_opt(
            "SELECT a.id, a.output, COALESCE(j.branch, ''), a.project_id
               FROM action_runs a JOIN jobs j ON j.id = a.parent_job_id
              WHERE a.execution_id = ?1 AND a.action_config_id = 'builtin:pr'
                AND a.status = 'blocked'
              ORDER BY a.rowid DESC LIMIT 1",
            (execution_id.to_string(),),
            |row| {
                use cairn_core_base::storage::RowExt as _;
                Ok((row.text(0)?, row.opt_text(1)?, row.text(2)?, row.text(3)?))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((action_run, output, branch, project_id)) = step else {
        return Ok(());
    };
    let Some((state, _)) = recorded_step(output.as_deref()) else {
        return Ok(());
    };
    let cause = match state.as_str() {
        "unavailable" => ContributionRearm::Unavailable,
        "filed" => ContributionRearm::RequestEnded,
        _ => return Ok(()),
    };
    let states = orch
        .db
        .local
        .query_all(
            "SELECT state FROM requests WHERE coalescing_key = ?1",
            (format!("upstream_contribution:open:{execution_id}"),),
            |row| {
                use cairn_core_base::storage::RowExt as _;
                row.text(0)
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    if states
        .iter()
        .any(|state| matches!(state.as_str(), "open" | "accepted" | "acting" | "done"))
        || (cause == ContributionRearm::RequestEnded && states.is_empty())
    {
        return Ok(());
    }
    let project = cairn_core_base::projects::crud::get_db(&db, &project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("project {project_id} no longer exists"))?;
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&project.repo_path));
    let (read_store, read_branch) = (store.clone(), branch.clone());
    let head = tokio::task::spawn_blocking(move || {
        cairn_vcs::local_bookmark_targets(&read_store, &read_branch)
    })
    .await
    .map_err(|error| format!("the store read failed: {error}"))??;
    let [head] = head.as_slice() else {
        return Ok(());
    };
    if crate::execution::review_verdicts::require_approval(
        &db,
        &store,
        execution_id,
        &project_id,
        &branch,
        head,
    )
    .await
    .is_err()
    {
        return Ok(());
    }
    cairn_workflow::pr_publish_attempts::rearm_contribution_pr_action(
        &crate::workflow_host::runtime(orch),
        &action_run,
        cause,
    )
    .await
    .map(drop)
}

pub async fn rearm_live_cuts(orch: &Orchestrator) {
    let executions = orch
        .db
        .local
        .query_all(
            "SELECT DISTINCT a.execution_id FROM action_runs a
              WHERE a.action_config_id = 'builtin:pr' AND a.status = 'blocked'
                AND json_extract(a.output, '$.contribution.state') IN ('unavailable', 'filed')",
            (),
            |row| {
                use cairn_core_base::storage::RowExt as _;
                row.text(0)
            },
        )
        .await
        .unwrap_or_default();
    for execution in executions {
        if let Err(error) = rearm_contribution_step(orch, &execution).await {
            log::warn!("Contribution step of {execution} not re-armed at startup: {error}");
        }
    }
}

/// What a cut job's PR step did: the action run's `contribution` output and
/// the publish attempt's detail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContributionStep {
    /// `filed` or `unavailable`.
    pub state: &'static str,
    pub detail: String,
    pub request: Option<String>,
}

impl ContributionStep {
    pub fn output(&self) -> serde_json::Value {
        let mut contribution = serde_json::json!({"state": self.state, "detail": self.detail});
        if let Some(request) = &self.request {
            contribution["request"] = serde_json::json!(request);
        }
        serde_json::json!({ "contribution": contribution })
    }
}

/// The hand-off a PR node's stored output records, when the node is a cut's:
/// `(state, detail)`. `None` for a node that opened a pull request.
pub fn recorded_step(output: Option<&str>) -> Option<(String, String)> {
    let value: serde_json::Value = serde_json::from_str(output?).ok()?;
    let contribution = value.get("contribution")?;
    Some((
        contribution.get("state")?.as_str()?.to_string(),
        contribution
            .get("detail")
            .and_then(|detail| detail.as_str())
            .unwrap_or_default()
            .to_string(),
    ))
}

/// One sentence for a recorded hand-off, as the node and issue reads print
/// it: never "published", and "filed" only when the request was.
pub fn describe_step(state: &str, detail: &str) -> String {
    match state {
        "filed" => format!("No pull request: the contribution request was filed. {detail}"),
        _ => format!("No pull request: the contribution request was not filed. {detail}"),
    }
}

/// The PR step of a job on a read-only upstream base: verify the branch's
/// provenance and hand its head to [`file_open`]. Never opens a pull request,
/// seeds a merge request or pushes anything.
#[allow(clippy::too_many_arguments)]
pub async fn publish_step(
    orch: &Orchestrator,
    db: &LocalDb,
    producing_job_id: &str,
    project_id: &str,
    issue_id: Option<&str>,
    branch: &str,
    base: &UpstreamBase,
    title: &str,
    body: Option<&str>,
) -> Result<ContributionStep, String> {
    let execution_id = db
        .query_opt_text(
            "SELECT COALESCE(execution_id, '') FROM jobs WHERE id = ?1",
            (producing_job_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .filter(|id| !id.is_empty())
        .ok_or_else(|| format!("job {producing_job_id} belongs to no execution"))?;
    let cut = execution_cut(db, &execution_id).await?.ok_or_else(|| {
        format!(
            "`{}` is a read-only upstream base and this job ports no fork landings \
             (`execution.cutFrom`), so its PR step has nothing to publish. Nothing was pushed.",
            base.declared()
        )
    })?;
    let project = cairn_core_base::projects::crud::get_db(db, project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("project {project_id} no longer exists"))?;
    let upstream_repository = project
        .upstream_full_name
        .ok_or("this project no longer records an upstream repository; nothing was pushed")?;
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&project.repo_path));
    let (read_store, read_branch, upstream_branch) = (
        store.clone(),
        branch.to_string(),
        cut.upstream_branch.clone(),
    );
    let stack = super::stack::stacked_unsettled(db, &execution_id).await?;
    let (read_cut, read_stack) = (cut.clone(), stack.clone());
    let (upstream_tip, head, provenance) = tokio::task::spawn_blocking(move || {
        let upstream_tip = cairn_core_base::jj::remote_bookmark_target(
            &read_store,
            cairn_core_base::jj::READ_ONLY_REMOTE,
            &upstream_branch,
        )?
        .ok_or_else(|| {
            format!("`{upstream_branch}@upstream` is not in the store; nothing was pushed")
        })?;
        let head = match cairn_vcs::local_bookmark_targets(&read_store, &read_branch)?.as_slice() {
            [head] => head.clone(),
            _ => {
                return Err(format!(
                    "the cut branch `{read_branch}` is absent or conflicted in the store; \
                     nothing was pushed"
                ))
            }
        };
        let provenance = verify_fork_provenance(
            &read_store,
            &read_cut,
            &upstream_tip,
            read_stack.as_ref(),
            &head,
        )
        .map_err(|refusal| refusal.to_string())?;
        Ok::<_, String>((upstream_tip, head, provenance))
    })
    .await
    .map_err(|error| format!("the store read failed: {error}"))??;
    let cut_head = CutHead {
        project_id: project_id.to_string(),
        execution_id,
        job_id: producing_job_id.to_string(),
        issue_id: issue_id.map(str::to_string),
        branch: branch.to_string(),
        head,
        upstream_repository,
        upstream_branch: cut.upstream_branch,
        upstream_tip,
        stack,
        provenance,
        title: title.to_string(),
        body: body.map(str::to_string),
    };
    Ok(match file_open(orch, db, &cut_head).await? {
        OpenFiling::Filed { request } => ContributionStep {
            state: "filed",
            detail: format!("Contribution request filed: {request}"),
            request: Some(request),
        },
        OpenFiling::Unavailable { reason } => ContributionStep {
            state: "unavailable",
            detail: reason,
            request: None,
        },
    })
}

/// The cut `execution_id` carries, from its snapshot.
pub async fn execution_cut(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Option<UpstreamCut>, String> {
    let execution_id = execution_id.to_string();
    db.read(move |conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            Ok(
                cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id)
                    .await?
                    .and_then(|snapshot| snapshot.cut),
            )
        })
    })
    .await
    .map_err(|error| format!("load the execution's cut: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const C: &str = "cccccccccccccccccccccccccccccccccccccccc";

    fn source(commit: &str, number: i64) -> ForkSource {
        ForkSource {
            commit: commit.to_string(),
            issue_id: format!("issue-{number}"),
            issue_ref: format!("cairn/{number}"),
            title: format!("Issue {number}"),
        }
    }

    fn cut(sources: &[(&str, i64)]) -> UpstreamCut {
        UpstreamCut {
            upstream_branch: "main".into(),
            sources: sources.iter().map(|(c, n)| source(c, *n)).collect(),
            onto: None,
        }
    }

    fn commit(id: char, parents: usize, trailers: &[&str]) -> CutCommit {
        let mut message = "Port the work\n\nBody.\n".to_string();
        if !trailers.is_empty() {
            message.push('\n');
            for trailer in trailers {
                message.push_str(&format!("{FORK_COMMIT_TRAILER}: {trailer}\n"));
            }
        }
        CutCommit {
            id: id.to_string().repeat(40),
            parents: (0..parents).map(|p| p.to_string().repeat(40)).collect(),
            message,
        }
    }

    fn problems(result: Result<Vec<CommitProvenance>, ProvenanceRefusal>) -> Vec<String> {
        match result {
            Err(ProvenanceRefusal::Commits(problems)) => problems,
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    #[test]
    fn cut_from_names_issues_of_this_project_once_each() {
        let parsed =
            CutSourceRef::parse_list(&serde_json::json!(["cairn/8601", "8605", "#8610", 7]))
                .unwrap();
        assert_eq!(
            parsed,
            vec![
                CutSourceRef {
                    project: Some("cairn".into()),
                    number: 8601
                },
                CutSourceRef {
                    project: None,
                    number: 8605
                },
                CutSourceRef {
                    project: None,
                    number: 8610
                },
                CutSourceRef {
                    project: None,
                    number: 7
                },
            ]
        );
        for refused in [
            serde_json::json!([]),
            serde_json::json!("cairn/1"),
            serde_json::json!(["cairn/x"]),
            serde_json::json!([true]),
            serde_json::json!(["a b/1"]),
        ] {
            assert!(CutSourceRef::parse_list(&refused).is_err(), "{refused}");
        }
        assert!(CutSourceRef::parse_list(&serde_json::json!(["5", "#5"]))
            .unwrap_err()
            .contains("twice"));
    }

    #[test]
    fn cut_from_refuses_contribution_base_and_a_coordinate() {
        assert!(refuse_launch_options(None, None, true)
            .unwrap_err()
            .contains("`contribution`"));
        assert!(refuse_launch_options(Some(BranchTarget::Base), None, false)
            .unwrap_err()
            .contains("`branch: base`"));
        assert!(
            refuse_launch_options(None, Some(&Continuity::From("cairn/1/2".into())), false)
                .unwrap_err()
                .contains("continuity coordinate")
        );
        assert!(
            refuse_launch_options(Some(BranchTarget::New), Some(&Continuity::Auto), false).is_ok()
        );
    }

    #[test]
    fn single_and_two_source_branches_verify() {
        let one = cut(&[(A, 1)]);
        let mapping =
            check_provenance(&one, &[commit('1', 1, &[&format!("{A} cairn/1")])]).unwrap();
        assert_eq!(mapping.len(), 1);
        assert_eq!(mapping[0].sources, vec![source(A, 1)]);

        let two = cut(&[(A, 1), (B, 2)]);
        let mapping = check_provenance(
            &two,
            &[
                commit('1', 1, &[&format!("{A} cairn/1")]),
                commit('2', 1, &[&format!("{B} cairn/2"), &format!("{A} cairn/1")]),
            ],
        )
        .unwrap();
        assert_eq!(mapping[1].sources, vec![source(B, 2), source(A, 1)]);
    }

    #[test]
    fn each_provenance_fault_is_refused_with_its_own_sentence() {
        let one = cut(&[(A, 1)]);
        let ok = format!("{A} cairn/1");
        let cases: Vec<(Vec<CutCommit>, &str)> = vec![
            (
                vec![commit('1', 1, &[&ok]), commit('2', 1, &[])],
                "carries no `Cairn-Fork-Commit`",
            ),
            (
                vec![
                    commit('1', 1, &[&ok]),
                    commit('2', 1, &[&format!("{C} cairn/1")]),
                ],
                "not one of this cut's landings",
            ),
            (
                vec![commit('1', 1, &[&format!("{A} cairn/9")])],
                "but it is cairn/1's",
            ),
            (
                vec![commit('1', 1, &[&ok]), commit('2', 2, &[&ok])],
                "is a merge commit",
            ),
            (
                vec![commit('1', 1, &[&ok]), commit('2', 1, &["abc123 cairn/1"])],
                "not a full 40-hex",
            ),
            (
                vec![commit('1', 1, &[&ok]), commit('2', 1, &[A])],
                "is not `<40-hex",
            ),
            (vec![], "carries no commits"),
        ];
        for (commits, expected) in cases {
            let found = problems(check_provenance(&one, &commits));
            assert!(
                found.iter().any(|problem| problem.contains(expected)),
                "{expected}: {found:?}"
            );
        }
        let two = cut(&[(A, 1), (B, 2)]);
        let found = problems(check_provenance(&two, &[commit('1', 1, &[&ok])]));
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(
            found[0].contains("no commit names cairn/2's landing"),
            "{found:?}"
        );
    }

    #[test]
    fn the_step_output_names_its_state_and_request() {
        let step = ContributionStep {
            state: "unavailable",
            detail: "no approval yet".into(),
            request: None,
        };
        assert_eq!(
            step.output(),
            serde_json::json!({"contribution": {"state": "unavailable", "detail": "no approval yet"}})
        );
    }

    #[test]
    fn the_fork_branch_names_its_issue_under_the_declared_prefix() {
        assert_eq!(
            fork_branch_name(None, 12, "Port the prefill cache (fast path)!"),
            "cairn/12-port-the-prefill-cache-fast-path"
        );
        assert_eq!(fork_branch_name(Some("bg/"), 3, ""), "bg/3");
        let long = fork_branch_name(None, 1, &"word ".repeat(30));
        assert!(long.len() <= "cairn/1-".len() + 40, "{long}");
    }

    #[test]
    fn a_stacked_branch_verifies_from_its_dependency_head() {
        use cairn_core_base::jj::tests::{git, git_stdout, init_project};
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        init_project(dir);
        let commit = |file: &str, message: &str| {
            std::fs::write(dir.join(file), format!("{file}\n")).unwrap();
            git(dir, &["add", "-A"]);
            git(dir, &["commit", "-q", "-m", message]);
            git_stdout(dir, &["rev-parse", "HEAD"])
        };
        let upstream = git_stdout(dir, &["rev-parse", "HEAD"]);
        let trailer = format!("Port B\n\n{FORK_COMMIT_TRAILER}: {B} cairn/2\n");
        let dependency = commit(
            "a.rs",
            &format!("Port A\n\n{FORK_COMMIT_TRAILER}: {A} cairn/1\n"),
        );
        let head = commit("b.rs", &trailer);
        git(dir, &["checkout", "-q", "-b", "elsewhere", &upstream]);
        let unstacked = commit("b.rs", &trailer);
        let store = StoreGit::at(dir.join(".git"));
        let mut stacked = cut(&[(B, 2)]);
        let onto = StackBase {
            contribution_id: "contribution-a".into(),
            upstream_full_name: "up/repo".into(),
            pr_number: 7,
            head_ref: "cairn/1-a".into(),
            head: dependency.clone(),
            evidence: crate::models::StackEvidence::ChecksClaimed,
        };
        stacked.onto = Some(onto.clone());

        let mapping = verify_in(&store, &stacked, &upstream, Some(&onto), &head).unwrap();
        assert_eq!(mapping.len(), 1);
        assert_eq!(mapping[0].commit, head);
        assert_eq!(mapping[0].sources, vec![source(B, 2)]);

        let found = problems(verify_in(&store, &stacked, &upstream, None, &head));
        assert!(
            found
                .iter()
                .any(|p| p.contains("not one of this cut's landings")),
            "{found:?}"
        );

        let found = problems(verify_in(
            &store,
            &stacked,
            &upstream,
            Some(&onto),
            &unstacked,
        ));
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(
            found[0].contains("does not build on up/repo#7's head"),
            "{found:?}"
        );
    }

    #[test]
    fn only_the_final_trailer_block_carries_provenance() {
        let one = cut(&[(A, 1)]);
        let trailer = format!("{FORK_COMMIT_TRAILER}: {A} cairn/1");
        let with = |message: String, parents: usize| CutCommit {
            id: "1".repeat(40),
            parents: (0..parents).map(|p| p.to_string().repeat(40)).collect(),
            message,
        };
        let refused = [
            // An example in the body, with no final block.
            (
                with(format!("Port\n\nFor example:\n{trailer}\nmeans this.\n"), 1),
                "outside its final trailer block",
            ),
            // A block followed by prose is not the final block.
            (
                with(format!("Port\n\n{trailer}\n\nMore prose.\n"), 1),
                "outside its final trailer block",
            ),
            // A valid trailer beside an empty one.
            (
                with(format!("Port\n\n{trailer}\n{FORK_COMMIT_TRAILER}:\n"), 1),
                "is not `<40-hex",
            ),
            // A commit with no parent starts a history of its own.
            (with(format!("Port\n\n{trailer}\n"), 0), "is a root commit"),
        ];
        for (commit, expected) in refused {
            let found = problems(check_provenance(&one, &[commit]));
            assert!(
                found.iter().any(|problem| problem.contains(expected)),
                "{expected}: {found:?}"
            );
        }
        assert!(
            check_provenance(&one, &[with(format!("Port\n\nBody.\n\n{trailer}\n"), 1)]).is_ok()
        );
    }
}
