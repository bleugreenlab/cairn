//! The `update` act: fast-forward the PR's head branch on origin to the
//! round's head, fast-forward only and conditional on the branch still being
//! exactly at the accepted tip, with the operator's git credential.
//!
//! Its facts read the PR on GitHub, origin's tip by `ls-remote` (which must be
//! GitHub's `head.sha`), and the round's head and tree from the store. The
//! head must descend from origin's tip. When the project declares identifier
//! conventions (`landing.identifiers`), a provisional `NEXT` identifier the
//! round adds is refused, since no landing binds one on this path; a project
//! that declares none is not checked and the card says nothing about it.

use std::path::Path;
use std::time::Duration;

use cairn_common::requests::{ContributionAct, RequestAttemptOutcome, UpstreamContributionAct};
use cairn_config::project_settings::IdentifierRule;
use cairn_db::storage::upstream_contributions as rows;
use cairn_vcs::foreign_push::{self, ForeignPush};
use serde_json::{json, Value};

use super::{
    blocking, git, is_ancestor, pr_document, pr_refusal, read_pr, repo, settled, short, Filing,
    Repo, CREDENTIAL_CARD, VISIBILITY,
};
use crate::operator_requests::registry::{ActorFacts, ConsumerReport};
use crate::operator_requests::AcceptedRequestContext;
use crate::orchestrator::Orchestrator;

/// How long the report waits for GitHub to show the pushed head.
const GITHUB_CONFIRM: Duration = Duration::from_secs(60);
const GITHUB_POLL: Duration = Duration::from_secs(3);
/// A diff stat longer than this is cut, saying so.
const DIFF_LIMIT: usize = 24 * 1024;
/// The most of each patch the card carries. A longer patch is cut at a line
/// boundary, and the facts say so and where the whole patch reads.
const PATCH_LIMIT: usize = 64 * 1024;

pub(crate) fn grandfathering(imported_head: &str) -> String {
    format!(
        "Commits up to {} were not produced by a Cairn job and did not pass through the fork's \
         default branch.",
        short(imported_head)
    )
}

pub(crate) fn refspec(new_head: &str, branch: &str) -> String {
    format!("{new_head}:refs/heads/{branch}")
}

async fn origin_tip(repo: &Repo, branch: &str) -> Result<String, String> {
    let (checkout, name) = (repo.checkout.clone(), branch.to_string());
    blocking("ls-remote", move || {
        foreign_push::ls_remote_branch(&checkout, &name)
    })
    .await?
    .ok_or_else(|| format!("origin ({}) no longer has `{branch}`", repo.origin))
}

pub(crate) async fn facts(orch: &Orchestrator, filing: &Filing) -> Result<ActorFacts, String> {
    let repo = repo(orch, filing).await?;
    let db = super::db(orch, filing).await?;
    let id = &filing.contribution.contribution_id;
    let row = rows::get(&db, id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("this PR's upstream contribution record no longer exists")?;
    let job_branch = filing
        .branch
        .clone()
        .ok_or("the update names no branch to push")?;
    let pr = read_pr(&repo, filing).await?;
    if let Some(why) = pr_refusal(&pr, filing, &repo) {
        return Err(why);
    }
    let branch = filing.contribution.head_ref.clone();
    let expected_old = origin_tip(&repo, &branch).await?;
    if expected_old == pr.head_sha {
        // GitHub shows origin's tip: an earlier push it had not shown is now
        // confirmed, before anything on this card counts it.
        rows::confirm_update(&db, id, &expected_old)
            .await
            .map_err(|error| error.to_string())?;
    } else if let Some(pushed) = unconfirmed_push(
        &rows::acts(&db, id)
            .await
            .map_err(|error| error.to_string())?,
    )
    .filter(|pushed| *pushed == expected_old)
    {
        // Origin holds Cairn's own push; it is never offered again.
        return Err(format!(
            "origin's `{branch}` holds {}, which Cairn pushed and GitHub has not yet shown as \
             the PR's head; the card can be accepted once GitHub shows it",
            short(&pushed)
        ));
    } else {
        return Err(format!(
            "origin's `{branch}` is at {} but GitHub reports the PR's head at {}; the card can \
             be accepted once they agree",
            short(&expected_old),
            short(&pr.head_sha)
        ));
    }
    let store = repo.store.clone();
    let read_branch = job_branch.clone();
    let targets = blocking("store read", move || {
        cairn_vcs::local_bookmark_targets(&store, &read_branch)
    })
    .await?;
    let [new_head] = targets.as_slice() else {
        return Err(format!(
            "this round's branch `{job_branch}` is absent or conflicted in the store"
        ));
    };
    let new_head = new_head.clone();
    if new_head == expected_old {
        return Err(format!(
            "this round's branch is at origin's tip {}: there is nothing to push",
            short(&new_head)
        ));
    }
    // The head the card binds must be the one the latest review approved. A
    // refusal at filing files nothing; on an open card it leaves the card
    // unavailable with this reason, so it cannot be accepted.
    let approval = crate::execution::review_verdicts::require_approval(
        &db,
        &repo.store,
        &filing.execution_id,
        &filing.project_id,
        &job_branch,
        &new_head,
    )
    .await?;
    let upstream_tip =
        cairn_vcs::resolve_coordinate(&repo.store, &format!("{}@upstream", repo.upstream_default))
            .await
            .ok();
    let rules = identifier_rules(orch, filing, &repo, &new_head).await?;
    let checkout = repo.checkout.clone();
    let shown = {
        let (old, head, upstream) = (expected_old.clone(), new_head.clone(), upstream_tip.clone());
        let default = repo.upstream_default.clone();
        let key = repo.key.clone();
        let head_ref = branch.clone();
        blocking("commit read", move || {
            read_round(
                &checkout,
                &key,
                &head_ref,
                &old,
                &head,
                upstream.as_deref(),
                &default,
                &rules,
            )
        })
        .await?
    };
    let grandfathered = (row.provenance == "imported"
        && !rows::has_done_update(&db, id)
            .await
            .map_err(|error| error.to_string())?)
    .then(|| {
        row.imported_head_sha
            .as_deref()
            .map(grandfathering)
            .unwrap_or_default()
    })
    .filter(|sentence| !sentence.is_empty());
    let checks = checks_at(&db, &filing.project_id, &new_head).await;
    let document = json!({
        "act": ContributionAct::Update.as_str(),
        "pr": pr_document(&pr, &repo.upstream),
        "commits": shown.commits,
        "commitCount": shown.commit_count,
        "netDiff": shown.net_diff,
        "roundDiff": shown.round_diff,
        "upstream": {
            "branch": format!("{}@upstream", repo.upstream_default),
            "sha": upstream_tip,
            "contained": shown.contains_upstream,
        },
        "notes": [VISIBILITY],
        "credential": CREDENTIAL_CARD,
        "grandfathered": grandfathered,
        "checks": checks,
        // `commit` differs from the pushed head only across proven-unchanged
        // base replays.
        "review": {
            "verdictUri": approval.verdict_uri,
            "version": approval.version,
            "commit": approval.commit,
            "reviewerNode": approval.reviewer_node,
        },
    });
    Ok(ActorFacts {
        document,
        running_version: None,
        main_commit: None,
        candidate_commit: None,
        base_commit: None,
        policy_project_id: None,
        drain: None,
        fenced_command: None,
        upstream_contribution: Some(UpstreamContributionAct {
            act: ContributionAct::Update,
            upstream_full_name: repo.upstream.clone(),
            pr_number: filing.contribution.pr_number,
            origin_repository: repo.origin.clone(),
            head_ref: filing.head_ref(),
            expected_old,
            refspec: Some(refspec(&new_head, &branch)),
            new_tree: Some(shown.new_tree),
            new_head: Some(new_head),
            prior_branch_head: None,
        }),
    })
}

/// The head of the newest `update` origin took that GitHub has not shown.
fn unconfirmed_push(acts: &[rows::ContributionActRow]) -> Option<String> {
    acts.iter()
        .rev()
        .find(|act| act.act == "update" && act.outcome.is_some())
        .filter(|act| act.outcome.as_deref() == Some("unconfirmed"))
        .and_then(|act| act.new_head.clone())
}

/// The identifier conventions the project itself declares, read from its
/// config as of `head`. None declared is an empty list: nothing is checked.
async fn identifier_rules(
    orch: &Orchestrator,
    filing: &Filing,
    repo: &Repo,
    head: &str,
) -> Result<Vec<(String, IdentifierRule)>, String> {
    let db = super::db(orch, filing).await?;
    let config = std::sync::Arc::new(
        crate::config::project_source_context::ProjectSourceContext::load_in(
            &db,
            &orch.config_dir,
            &filing.project_id,
        )
        .await
        .map_err(|error| format!("the project's config could not be read: {error}"))?,
    );
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let (store, head) = (repo.store.clone(), head.to_string());
    blocking("landing settings read", move || {
        crate::orchestrator::landing::identifier_rules(
            &crate::orchestrator::landing::landing_settings_at(
                &config.source(),
                &jj,
                &store,
                &head,
            ),
        )
        .map_err(|error| format!("the project's landing.identifiers could not be read: {error}"))
    })
    .await
}

/// What the card shows about the round's commits.
struct Round {
    commits: Vec<Value>,
    commit_count: usize,
    net_diff: Value,
    round_diff: Value,
    contains_upstream: Option<bool>,
    new_tree: String,
}

/// Read the round from the checkout. Refuses a head that does not descend
/// from origin's tip, and a provisional identifier the project's declared
/// rules would have bound.
#[allow(clippy::too_many_arguments)]
fn read_round(
    checkout: &Path,
    project_key: &str,
    head_ref: &str,
    old: &str,
    head: &str,
    upstream: Option<&str>,
    default: &str,
    rules: &[(String, IdentifierRule)],
) -> Result<Round, String> {
    let new_tree = git(checkout, &["rev-parse", &format!("{head}^{{tree}}")])?;
    if !is_ancestor(checkout, old, head) {
        return Err(format!(
            "this round's head {} does not descend from origin's tip {} (someone pushed to \
             `{head_ref}` since the round adopted it): Cairn pushes only a fast-forward, so this \
             cannot be accepted. Merge origin's tip into the round with\n\n{}\n\nwhich writes one \
             two-parent merge in the store and pushes nothing. The merged head needs a fresh \
             review before `update` is filed again.",
            short(head),
            short(old),
            crate::execution::contribution_branch::MERGE_ORIGIN_CALL
        ));
    }
    let base = match upstream {
        Some(upstream) => Some(git(checkout, &["merge-base", head, upstream])?),
        None => None,
    };
    if !rules.is_empty() {
        let changes = git(
            checkout,
            &[
                "diff",
                "--name-status",
                "--no-renames",
                base.as_deref().unwrap_or(old),
                head,
            ],
        )?;
        let changes = name_status(&changes);
        let text = |rev: &str, path: &str| git(checkout, &["show", &format!("{rev}:{path}")]).ok();
        let unbound = unbound_identifiers(
            rules,
            &changes,
            |path| text(head, path),
            |path| text(base.as_deref().unwrap_or(old), path),
        );
        if !unbound.is_empty() {
            return Err(format!(
                "this round adds provisional identifiers the project's landing.identifiers \
                 declares, and no landing binds them on the way upstream: {}. Number them in \
                 the round's branch and file `update` again",
                unbound.join("; ")
            ));
        }
    }
    let log = git(
        checkout,
        &[
            "log",
            "--first-parent",
            "--format=%H%x1f%P%x1f%an <%ae>%x1f%s",
            &format!("{old}..{head}"),
        ],
    )?;
    let mut commits = Vec::new();
    let mut merged_upstream = None;
    for line in log.lines().filter(|line| !line.is_empty()) {
        let mut fields = line.split('\u{1f}');
        let (sha, parents, author, subject) = (
            fields.next().unwrap_or_default(),
            fields.next().unwrap_or_default(),
            fields.next().unwrap_or_default(),
            fields.next().unwrap_or_default(),
        );
        let merged = parents.split(' ').nth(1).filter(|second| {
            upstream.is_some_and(|upstream| is_ancestor(checkout, second, upstream))
        });
        if merged_upstream.is_none() {
            merged_upstream = merged.map(str::to_string);
        }
        commits.push(json!({
            "sha": sha,
            "subject": subject,
            "author": author,
            "merge": merged.map(|second| format!("merged {default}@upstream at {}", short(second))),
        }));
    }
    let commit_count = commits.len();
    let net_diff = match &base {
        Some(base) => diff(checkout, project_key, base, head, true)?,
        None => Value::Null,
    };
    // Beyond a clean merge: the tree a merge of the newest upstream commit the
    // round brought in would give with no resolution, against the head. With
    // no merge in the round, everything since origin's tip is the round's.
    let clean = match &merged_upstream {
        Some(merged) => clean_merge_tree(checkout, old, merged)?,
        None => old.to_string(),
    };
    // A clean merge's tree is no commit, so the store's diff cannot address it.
    let mut round_diff = diff(
        checkout,
        project_key,
        &clean,
        head,
        merged_upstream.is_none(),
    )?;
    round_diff["mergedUpstream"] = json!(merged_upstream);
    Ok(Round {
        commits,
        commit_count,
        net_diff,
        round_diff,
        contains_upstream: upstream.map(|upstream| is_ancestor(checkout, upstream, head)),
        new_tree,
    })
}

fn clean_merge_tree(checkout: &Path, ours: &str, theirs: &str) -> Result<String, String> {
    // `merge-tree` exits 1 for a conflicted merge and still prints its tree
    // (with markers) first, which is what "beyond a clean merge" compares to.
    let output = cairn_platform::env::git()
        .args(["merge-tree", "--write-tree", ours, theirs])
        .current_dir(checkout)
        .output()
        .map_err(|error| format!("git merge-tree: {error}"))?;
    let tree = String::from_utf8_lossy(&output.stdout)
        .lines()
        .next()
        .unwrap_or_default()
        .trim()
        .to_string();
    if tree.is_empty() || !matches!(output.status.code(), Some(0 | 1)) {
        return Err(format!(
            "git merge-tree: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(tree)
}

/// One diff as the card shows it: its stat, its patch up to [`PATCH_LIMIT`],
/// and where the whole patch reads. `from_commit` says whether `from` is a
/// commit the store's diff can address; a tree is named by a `git diff` in
/// the project's checkout instead. The patch is display: what the act binds is
/// the head and its tree.
fn diff(
    checkout: &Path,
    project_key: &str,
    from: &str,
    to: &str,
    from_commit: bool,
) -> Result<Value, String> {
    let patch = git(
        checkout,
        &[
            "diff",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            from,
            to,
        ],
    )?;
    let bytes = patch.len();
    let (patch, truncated) = bounded(patch, PATCH_LIMIT);
    let full = if from_commit {
        json!({"uri": format!(
            "cairn://p/{project_key}/vcs/diff?from={from}&to={to}&base=from&view=patch"
        )})
    } else {
        json!({"command": format!("git diff {from} {to}")})
    };
    Ok(json!({
        "from": from,
        "to": to,
        "stat": stat(checkout, from, to)?,
        "patch": patch,
        "patchBytes": bytes,
        "patchTruncated": truncated,
        "full": full,
    }))
}

/// `text` cut to at most `limit` bytes, at the last line boundary before it
/// when there is one, and whether it was cut.
fn bounded(mut text: String, limit: usize) -> (String, bool) {
    if text.len() <= limit {
        return (text, false);
    }
    let boundary = (0..=limit)
        .rev()
        .find(|at| text.is_char_boundary(*at))
        .unwrap_or(0);
    let cut = text[..boundary].rfind('\n').unwrap_or(boundary);
    text.truncate(cut);
    (text, true)
}

fn stat(checkout: &Path, from: &str, to: &str) -> Result<String, String> {
    let text = git(checkout, &["diff", "--stat=200", "--no-color", from, to])?;
    let (mut text, cut) = bounded(text, DIFF_LIMIT);
    if cut {
        text.push_str("\n… (cut)");
    }
    Ok(text)
}

/// `git diff --name-status` lines as `(status, path)`.
fn name_status(listing: &str) -> Vec<(String, String)> {
    listing
        .lines()
        .filter_map(|line| {
            let (status, path) = line.split_once('\t')?;
            Some((status.trim().to_string(), path.trim().to_string()))
        })
        .collect()
}

/// Each provisional identifier the round adds under a declared rule: a
/// numbered file it adds whose name starts `NEXT`, or a line of a declared
/// version file naming `NEXT` that the base did not have.
pub(crate) fn unbound_identifiers(
    rules: &[(String, IdentifierRule)],
    changes: &[(String, String)],
    at_head: impl Fn(&str) -> Option<String>,
    at_base: impl Fn(&str) -> Option<String>,
) -> Vec<String> {
    let mut found = Vec::new();
    for (name, rule) in rules {
        match rule {
            IdentifierRule::NumberedFile { directory, .. } => {
                for (status, path) in changes {
                    let file = path
                        .strip_prefix(&format!("{directory}/"))
                        .filter(|file| !file.contains('/'));
                    if status.starts_with('A') && file.is_some_and(|f| f.starts_with("NEXT")) {
                        found.push(format!("{name}: {path}"));
                    }
                }
            }
            IdentifierRule::VersionHeading { file, .. } => {
                if !changes.iter().any(|(_, path)| path == file) {
                    continue;
                }
                let base = at_base(file).unwrap_or_default();
                let provisional = |line: &&str| {
                    line.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                        .any(|word| word == "NEXT")
                };
                let before: Vec<&str> = base.lines().filter(provisional).collect();
                if let Some(line) = at_head(file).and_then(|text| {
                    text.lines()
                        .filter(provisional)
                        .find(|line| !before.contains(line))
                        .map(str::to_string)
                }) {
                    found.push(format!("{name}: {file} ({})", line.trim()));
                }
            }
        }
    }
    found
}

/// The newest verdict of each check at `head`, shown and not bound.
async fn checks_at(db: &cairn_core_base::storage::LocalDb, project_id: &str, head: &str) -> Value {
    let rows = db
        .query_all(
            "SELECT a.check_name, COALESCE(o.verdict_platform, ''), o.verdict
               FROM check_result_commit_aliases a
               JOIN check_result_observations o ON o.id = a.source_observation_id
              WHERE a.project_id = ?1 AND a.commit_sha = ?2
              ORDER BY o.id DESC",
            (project_id.to_string(), head.to_string()),
            |row| {
                use cairn_core_base::storage::RowExt;
                Ok((row.text(0)?, row.text(1)?, row.text(2)?))
            },
        )
        .await
        .unwrap_or_default();
    let mut seen = std::collections::BTreeSet::new();
    Value::Array(
        rows.into_iter()
            .filter(|(check, platform, _)| seen.insert((check.clone(), platform.clone())))
            .map(|(check, platform, verdict)| {
                json!({
                    "check": check,
                    "platform": if platform.is_empty() { "absent".to_string() } else { platform },
                    "verdict": verdict,
                })
            })
            .collect(),
    )
}

/// Whether the latest review still approves the accepted head. Read after
/// every remote read the caller makes, so a verdict written while those reads
/// were outstanding is seen.
async fn still_approved(
    orch: &Orchestrator,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
) -> Result<(), String> {
    let new_head = accepted
        .new_head
        .as_deref()
        .ok_or("the accepted act names no head; nothing was pushed")?;
    let branch = filing
        .branch
        .as_deref()
        .ok_or("the update names no branch to push; nothing was pushed")?;
    let db = super::db(orch, filing).await?;
    let store = super::store_for(orch, &db, &filing.project_id).await?;
    crate::execution::review_verdicts::require_approval(
        &db,
        &store,
        &filing.execution_id,
        &filing.project_id,
        branch,
        new_head,
    )
    .await
    .map(drop)
    .map_err(|why| format!("{why} Nothing was pushed."))
}

/// A parking point after recheck's remote reads and before its approval read,
/// for a test to write a verdict while those reads are outstanding.
#[cfg(test)]
pub mod recheck_pause {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};
    use tokio::sync::Notify;

    type Pause = (Arc<Notify>, Arc<Notify>);
    static PAUSES: LazyLock<Mutex<HashMap<String, Pause>>> = LazyLock::new(Default::default);

    /// Park the next recheck of `execution_id`'s update once its remote reads
    /// return. Returns `(reached, resume)`.
    pub fn after_remote_reads(execution_id: &str) -> Pause {
        let pause = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        PAUSES
            .lock()
            .unwrap()
            .insert(execution_id.to_string(), pause.clone());
        pause
    }

    pub(super) async fn reached(execution_id: &str) {
        let pause = PAUSES.lock().unwrap().remove(execution_id);
        if let Some((reached, resume)) = pause {
            reached.notify_one();
            resume.notified().await;
        }
    }
}

/// At acceptance and at claim: the PR, its head repository, and origin's tip
/// stand as accepted, and then the latest review still approves the accepted
/// head. Anything moved re-presents the card; nothing is pushed. The approval
/// is read last, after the remote reads, and is the latest verdict's, so one
/// written before that read (changes requested, or an approval of a later
/// head) voids the acceptance. [`dispatch`] reads it once more just before it
/// pushes.
pub(crate) async fn recheck(
    orch: &Orchestrator,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
) -> Result<(), String> {
    let again = "nothing was pushed. The card is current; accept again";
    let repo = repo(orch, filing).await?;
    if !repo
        .origin
        .eq_ignore_ascii_case(&accepted.origin_repository)
    {
        return Err(format!(
            "origin is now {}, not {}; {again}",
            repo.origin, accepted.origin_repository
        ));
    }
    let pr = read_pr(&repo, filing).await?;
    if let Some(why) = pr_refusal(&pr, filing, &repo) {
        return Err(format!("{why}; nothing was pushed"));
    }
    let branch = &filing.contribution.head_ref;
    let tip = origin_tip(&repo, branch).await?;
    if tip != accepted.expected_old || pr.head_sha != accepted.expected_old {
        return Err(format!(
            "origin's `{branch}` moved from {} to {} since this was accepted; {again}",
            short(&accepted.expected_old),
            short(&tip)
        ));
    }
    #[cfg(test)]
    recheck_pause::reached(&filing.execution_id).await;
    still_approved(orch, filing, accepted).await
}

/// Push the accepted head. What is pushed is the frozen sha, never the
/// branch's head now. The approval is read one last time immediately before
/// the push starts; a verdict recorded after that read is not seen by this
/// push.
pub(crate) async fn dispatch(
    orch: &Orchestrator,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
) -> ConsumerReport {
    let document = |extra: Value| {
        let mut base = json!({"phase": "update", "pushedSha": accepted.new_head});
        if let (Some(base), Value::Object(extra)) = (base.as_object_mut(), extra) {
            base.extend(extra);
        }
        base
    };
    let repo = match repo(orch, filing).await {
        Ok(repo) => repo,
        Err(why) => {
            return settled(
                RequestAttemptOutcome::Failed,
                document(json!({"error": format!("{why}; nothing was pushed")})),
            )
        }
    };
    let Some(new_head) = accepted.new_head.clone() else {
        return settled(
            RequestAttemptOutcome::Failed,
            document(json!({"error": "the accepted act names no head; nothing was pushed"})),
        );
    };
    if let Err(why) = still_approved(orch, filing, accepted).await {
        return settled(
            RequestAttemptOutcome::Failed,
            document(json!({"error": why})),
        );
    }
    let (checkout, branch) = (repo.checkout.clone(), filing.contribution.head_ref.clone());
    let (old, upstream) = (accepted.expected_old.clone(), repo.upstream.clone());
    let pushed = blocking("push", move || {
        foreign_push::push_fast_forward_to_foreign_ref(
            &checkout, &new_head, &branch, &old, &upstream,
        )
    })
    .await;
    match pushed {
        Ok(ForeignPush::Pushed) => settled(RequestAttemptOutcome::Done, document(json!({}))),
        Ok(ForeignPush::Moved { observed }) => settled(
            RequestAttemptOutcome::Failed,
            document(json!({"error": format!(
                "origin's `{}` moved from {} to {} after acceptance; nothing was pushed. The \
                 card is current; accept again",
                filing.contribution.head_ref,
                short(&accepted.expected_old),
                observed.as_deref().map(short).unwrap_or("<absent>")
            )})),
        ),
        Err(why) if why.contains("was refused") || why.contains("nothing was pushed") => settled(
            RequestAttemptOutcome::Failed,
            document(json!({"error": why})),
        ),
        // A push that may or may not have reached origin. The report's own
        // `ls-remote` decides; the card reopens on what origin holds.
        Err(why) => settled(
            RequestAttemptOutcome::Inconclusive,
            document(json!({"error": why})),
        ),
    }
}

/// What verification can say about a dispatch. Only a push git acknowledged is
/// this act's ([`Pushed`](Settled::Pushed)), and it stands even if origin has
/// moved on since. An uncertain dispatch whose head origin now holds is an
/// observation, not attribution: the commit is there, but someone else may
/// have pushed it. A definitive refusal stays one whatever origin holds.
#[derive(Debug, PartialEq, Eq)]
enum Settled {
    Pushed,
    ObservedAtOrigin,
    AsReported,
}

fn settle(reported: &RequestAttemptOutcome, origin_at_head: bool) -> Settled {
    match reported {
        RequestAttemptOutcome::Done => Settled::Pushed,
        RequestAttemptOutcome::Inconclusive if origin_at_head => Settled::ObservedAtOrigin,
        _ => Settled::AsReported,
    }
}

/// Settle the outcome ([`settle`]). A push is `Done`: the accepted act
/// happened and is never pushed again. GitHub is then read until it reports
/// the same head, for up to a minute. A head GitHub shows is journalled
/// `done` and becomes the row's known head; one it has not shown is
/// journalled `unconfirmed`, and the row's head stays where GitHub last
/// confirmed it until a later read of the PR shows the pushed head
/// ([`rows::confirm_update`]).
pub(crate) async fn verify(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
    mut report: ConsumerReport,
) -> Result<ConsumerReport, String> {
    let new_head = accepted
        .new_head
        .clone()
        .ok_or("the accepted act names no head")?;
    let repo = repo(orch, filing).await?;
    let tip = origin_tip(&repo, &filing.contribution.head_ref).await.ok();
    match settle(&report.outcome, tip.as_deref() == Some(new_head.as_str())) {
        Settled::Pushed => {}
        Settled::AsReported => return Ok(report),
        // Stays inconclusive and is not journalled as this act's push. The
        // head is on origin, so the next card has nothing left to push.
        Settled::ObservedAtOrigin => {
            if let Value::Object(document) = &mut report.document {
                document.insert("observedAtOrigin".into(), json!(new_head));
                document.insert(
                    "note".into(),
                    json!(format!(
                        "origin's `{}` holds {}; whether this act's push put it there is \
                         not known",
                        filing.contribution.head_ref,
                        short(&new_head)
                    )),
                );
            }
            return Ok(report);
        }
    }
    report.outcome = RequestAttemptOutcome::Done;
    let deadline = tokio::time::Instant::now() + GITHUB_CONFIRM;
    let mut pr_url = None;
    let confirmed = loop {
        if let Ok(pr) = read_pr(&repo, filing).await {
            pr_url = Some(pr.url.clone());
            if pr.head_sha == new_head {
                break true;
            }
        }
        if tokio::time::Instant::now() + GITHUB_POLL > deadline {
            break false;
        }
        tokio::time::sleep(GITHUB_POLL).await;
    };
    if let Value::Object(document) = &mut report.document {
        document.insert("pushedSha".into(), json!(new_head));
        document.insert("prUrl".into(), json!(pr_url));
        document.insert("githubConfirmed".into(), json!(confirmed));
        document.remove("error");
    }
    let db = super::db(orch, filing).await?;
    let acceptance = context.acceptance();
    super::journal(
        &db,
        acceptance,
        filing,
        Some(accepted.expected_old.clone()),
        Some(new_head.clone()),
        if confirmed { "done" } else { "unconfirmed" },
    )
    .await?;
    let request_id = acceptance
        .request_ids
        .first()
        .ok_or("the acceptance names no request")?;
    rows::record_update(
        &db,
        &filing.contribution.contribution_id,
        request_id,
        confirmed.then_some(new_head.as_str()),
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn numbered() -> Vec<(String, IdentifierRule)> {
        vec![(
            "migration".into(),
            IdentifierRule::NumberedFile {
                directory: "src-tauri/turso_migrations".into(),
                width: 4,
            },
        )]
    }

    fn versioned() -> Vec<(String, IdentifierRule)> {
        vec![(
            "protocol".into(),
            IdentifierRule::VersionHeading {
                file: "src/protocol.rs".into(),
                anchor: "PROTOCOL_VERSION".into(),
            },
        )]
    }

    fn added(path: &str) -> (String, String) {
        ("A".into(), path.into())
    }

    /// With no declared conventions, a file or line that merely contains
    /// `NEXT` is not looked at: a third party's repository is not ours to
    /// number.
    #[test]
    fn without_declared_rules_nothing_is_checked() {
        let changes = [
            added("src-tauri/turso_migrations/NEXT_x.sql"),
            ("M".into(), "src/protocol.rs".into()),
        ];
        let text = |_: &str| Some("/// Version NEXT".to_string());
        assert!(unbound_identifiers(&[], &changes, text, |_| None).is_empty());
    }

    #[test]
    fn a_declared_numbered_file_added_as_next_is_refused() {
        let none = |_: &str| None;
        let found = unbound_identifiers(
            &numbered(),
            &[added("src-tauri/turso_migrations/NEXT_x.sql")],
            none,
            none,
        );
        assert_eq!(found, ["migration: src-tauri/turso_migrations/NEXT_x.sql"]);
        for change in [
            added("src-tauri/turso_migrations/0600_x.sql"),
            added("docs/NEXT_steps.md"),
            added("src-tauri/turso_migrations/sub/NEXT_x.sql"),
            ("M".into(), "src-tauri/turso_migrations/NEXT_x.sql".into()),
        ] {
            assert!(
                unbound_identifiers(&numbered(), std::slice::from_ref(&change), none, none)
                    .is_empty(),
                "{change:?}"
            );
        }
    }

    #[test]
    fn a_declared_version_heading_written_as_next_is_refused_once_new() {
        let changes = [("M".into(), "src/protocol.rs".to_string())];
        let head = |_: &str| Some("/// Version 7\n/// Version NEXT\nconst V: u32 = 8;".into());
        let base = |_: &str| Some("/// Version 7\nconst V: u32 = 7;".to_string());
        assert_eq!(
            unbound_identifiers(&versioned(), &changes, head, base),
            ["protocol: src/protocol.rs (/// Version NEXT)"]
        );
        // Already there before the round: not this round's to bind.
        assert!(unbound_identifiers(&versioned(), &changes, head, head).is_empty());
        // A word that merely contains NEXT is no provisional identifier.
        let nextish = |_: &str| Some("// NEXTGEN support".to_string());
        assert!(unbound_identifiers(&versioned(), &changes, nextish, base).is_empty());
    }

    /// A patch over the card's bound is cut at a line boundary and says so;
    /// one within it is carried whole.
    #[test]
    fn a_long_patch_is_cut_at_a_line_and_says_so() {
        let short = "+a\n+b".to_string();
        assert_eq!(bounded(short.clone(), 64), (short, false));
        let (cut, truncated) = bounded("+aaaa\n+bbbb\n+cccc".into(), 13);
        assert!(truncated);
        assert_eq!(cut, "+aaaa\n+bbbb");
        // No newline before the bound: cut at a character boundary.
        let (cut, truncated) = bounded("ééé".into(), 3);
        assert!(truncated);
        assert_eq!(cut, "é");
    }

    /// Only an acknowledged push is this act's, and it stays so after origin
    /// moves on. Origin holding the head after an uncertain dispatch is an
    /// observation, never attribution; a refusal stays a refusal.
    #[test]
    fn only_an_acknowledged_push_is_attributed_to_the_act() {
        use RequestAttemptOutcome::{Done, Failed, Inconclusive};
        assert_eq!(settle(&Failed, true), Settled::AsReported);
        assert_eq!(settle(&Failed, false), Settled::AsReported);
        assert_eq!(settle(&Inconclusive, true), Settled::ObservedAtOrigin);
        assert_eq!(settle(&Inconclusive, false), Settled::AsReported);
        assert_eq!(settle(&Done, true), Settled::Pushed);
        assert_eq!(settle(&Done, false), Settled::Pushed);
    }

    /// Only the newest settled update counts: a later done or failed one
    /// supersedes an older unconfirmed push.
    #[test]
    fn the_unconfirmed_push_is_the_newest_settled_update() {
        let act = |head: &str, outcome: &str| rows::ContributionActRow {
            id: head.into(),
            contribution_id: "c".into(),
            request_id: head.into(),
            acceptance_id: None,
            execution_id: None,
            act: "update".into(),
            old_head: None,
            new_head: Some(head.into()),
            outcome: Some(outcome.into()),
            credential: None,
            observed_github_actor: None,
            at_ms: 0,
        };
        assert_eq!(
            unconfirmed_push(&[act("a", "done"), act("u", "unconfirmed")]).as_deref(),
            Some("u")
        );
        assert_eq!(
            unconfirmed_push(&[act("u", "unconfirmed"), act("b", "done")]),
            None
        );
    }

    #[test]
    fn the_refspec_never_forces() {
        let spec = refspec(&"a".repeat(40), "perf/x");
        assert_eq!(spec, format!("{}:refs/heads/perf/x", "a".repeat(40)));
        assert!(!spec.starts_with('+'));
    }

    #[test]
    fn the_grandfathering_sentence_names_the_imported_head_and_no_author() {
        let sentence = grandfathering(&"f".repeat(40));
        assert!(sentence.starts_with(&format!(
            "Commits up to {} were not produced",
            "f".repeat(12)
        )));
        assert!(sentence.ends_with("did not pass through the fork's default branch."));
    }
}
