use std::path::Path;
use std::time::Duration;

use cairn_common::requests::{
    ContributionAct, RequestAcceptance, RequestAttemptOutcome, UpstreamContributionAct,
};
use cairn_config::project_settings::IdentifierRule;
use cairn_db::storage::upstream_contributions as rows;
use cairn_vcs::foreign_push::{self, ForeignPush};
use serde_json::{json, Value};

use super::{
    blocking, git, is_ancestor, pr_document, pr_refusal, prose, read_pr, repo, settled, short,
    Filing, Repo, CREDENTIAL_CARD, VISIBILITY,
};
use crate::gh::UpstreamRepo;
use crate::github::{self, UpstreamPr};
use crate::render;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::operator_requests::registry::{ActorFacts, ConsumerReport};
use cairn_core::operator_requests::AcceptedRequestContext;

const EDIT_VISIBILITY: &str =
    "This edit changes the title or body of a pull request upstream's reviewers see.";

const GITHUB_CONFIRM: Duration = Duration::from_secs(60);
const GITHUB_POLL: Duration = Duration::from_secs(3);
const DIFF_LIMIT: usize = 24 * 1024;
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

pub(crate) struct Edits {
    pub title: Option<String>,
    pub body: Option<render::Rendered>,
    pub account: Option<github::Account>,
    pub document: serde_json::Map<String, Value>,
}

impl Edits {
    fn any(&self) -> bool {
        self.title.is_some() || self.body.is_some()
    }
}

pub(crate) async fn edits(
    orch: &Orchestrator,
    written: &prose::Written,
    filing: &Filing,
    repo: &Repo,
    pr: &UpstreamPr,
) -> Result<Edits, String> {
    let mut edits = Edits {
        title: None,
        body: None,
        account: None,
        document: Default::default(),
    };
    let Some(draft) = written.draft.as_ref() else {
        return Ok(edits);
    };
    edits.title = Some(draft.title.trim().to_string()).filter(|title| !title.is_empty());
    if !draft.body.trim().is_empty() {
        let db = super::db(orch, filing).await?;
        let policy = super::open::policy(orch, &db, &filing.project_id, &repo.store)
            .await?
            .unwrap_or_default();
        let rendered = render::render(
            &draft.body,
            &draft.contribution_id,
            &prose::fields(&policy),
            &written.values(),
            prose::disclosure(&policy).as_ref(),
        )?;
        let sections = prose::sections_document(orch, &rendered.sections, &written.supplies).await;
        let fields = prose::field_rows(&policy, &written.current(), &rendered.agent_drafts);
        edits
            .document
            .insert("finalBody".into(), json!(rendered.body));
        edits.document.insert("segments".into(), json!(sections));
        edits.document.insert("fields".into(), json!(fields));
        edits.body = Some(rendered);
    }
    if !edits.any() {
        return Ok(edits);
    }
    edits
        .document
        .insert("currentTitle".into(), json!(pr.title));
    edits.document.insert("title".into(), json!(edits.title));
    let account = github::operator_account(&UpstreamRepo::new(&repo.upstream)?).await?;
    edits.document.insert(
        "account".into(),
        json!({"login": account.login, "id": account.id}),
    );
    edits.account = Some(account);
    Ok(edits)
}

fn edits_stand(accepted: &UpstreamContributionAct, now: &Edits) -> Result<(), String> {
    let sha = |body: Option<&String>| body.cloned();
    if accepted.title != now.title
        || sha(accepted.body.as_ref().map(|body| &body.body_sha256))
            != sha(now.body.as_ref().map(|body| &body.body_sha256))
    {
        return Err("the title or body no longer renders to what was accepted".into());
    }
    if accepted.github_account_id != now.account.as_ref().map(|account| account.id) {
        return Err("the GitHub account gh is signed in as changed".into());
    }
    if let Some(body) = &accepted.body {
        prose::refuse_unwritten(body, "editing the pull request")?;
    }
    Ok(())
}

pub(crate) async fn facts(
    orch: &Orchestrator,
    request_id: Option<&str>,
    filing: &Filing,
) -> Result<ActorFacts, String> {
    let written = prose::written(orch, request_id).await?;
    facts_from(orch, &written, request_id.is_some(), filing).await
}

pub(crate) async fn facts_from(
    orch: &Orchestrator,
    written: &prose::Written,
    drafts_known: bool,
    filing: &Filing,
) -> Result<ActorFacts, String> {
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
    let edits = edits(orch, written, filing, &repo, &pr).await?;
    let pushes = new_head != expected_old;
    if !pushes && !edits.any() && drafts_known {
        return Err(format!(
            "this round's branch is at origin's tip {}: there is nothing to push, and the \
             request drafts no title or body to edit",
            short(&new_head)
        ));
    }
    let (mut document, new_tree) = if pushes {
        let (document, tree) = round_document(
            orch,
            &db,
            filing,
            &repo,
            &row,
            &pr,
            &expected_old,
            &new_head,
            &job_branch,
        )
        .await?;
        (document, Some(tree))
    } else {
        (
            json!({
                "act": ContributionAct::Update.as_str(),
                "pr": pr_document(&pr, &repo.upstream),
                "commits": [],
                "commitCount": 0,
                "notes": [EDIT_VISIBILITY],
                "credential": CREDENTIAL_CARD,
                "checks": [],
            }),
            None,
        )
    };
    if let Value::Object(document) = &mut document {
        document.extend(edits.document);
    }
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
            refspec: pushes.then(|| refspec(&new_head, &branch)),
            new_tree,
            new_head: pushes.then_some(new_head),
            prior_branch_head: None,
            title: edits.title,
            body: edits.body.as_ref().map(prose::authorship),
            in_reply_to: None,
            thread_root: None,
            github_account_id: edits.account.map(|account| account.id),
        }),
        upstream_contribution_open: None,
    })
}

#[allow(clippy::too_many_arguments)]
async fn round_document(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    filing: &Filing,
    repo: &Repo,
    row: &rows::ContributionRow,
    pr: &UpstreamPr,
    expected_old: &str,
    new_head: &str,
    job_branch: &str,
) -> Result<(Value, String), String> {
    let id = &filing.contribution.contribution_id;
    let branch = filing.contribution.head_ref.clone();
    let approval = cairn_core::execution::review_verdicts::require_approval(
        db,
        &repo.store,
        &filing.execution_id,
        &filing.project_id,
        job_branch,
        new_head,
    )
    .await?;
    let upstream_tip =
        cairn_vcs::resolve_coordinate(&repo.store, &format!("{}@upstream", repo.upstream_default))
            .await
            .ok();
    let rules = identifier_rules(orch, filing, repo, new_head).await?;
    let checkout = repo.checkout.clone();
    let shown = {
        let (old, head, upstream) = (
            expected_old.to_string(),
            new_head.to_string(),
            upstream_tip.clone(),
        );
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
        && !rows::has_done_update(db, id)
            .await
            .map_err(|error| error.to_string())?)
    .then(|| {
        row.imported_head_sha
            .as_deref()
            .map(grandfathering)
            .unwrap_or_default()
    })
    .filter(|sentence| !sentence.is_empty());
    let checks = checks_at(db, &filing.project_id, new_head).await;
    let document = json!({
        "act": ContributionAct::Update.as_str(),
        "pr": pr_document(pr, &repo.upstream),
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
        "review": {
            "verdictUri": approval.verdict_uri,
            "version": approval.version,
            "commit": approval.commit,
            "reviewerNode": approval.reviewer_node,
        },
    });
    Ok((document, shown.new_tree))
}

fn unconfirmed_push(acts: &[rows::ContributionActRow]) -> Option<String> {
    acts.iter()
        .rev()
        .find(|act| act.act == "update" && act.new_head.is_some() && act.outcome.is_some())
        .filter(|act| act.outcome.as_deref() == Some("unconfirmed"))
        .and_then(|act| act.new_head.clone())
}

async fn identifier_rules(
    orch: &Orchestrator,
    filing: &Filing,
    repo: &Repo,
    head: &str,
) -> Result<Vec<(String, IdentifierRule)>, String> {
    let db = super::db(orch, filing).await?;
    let config = std::sync::Arc::new(
        cairn_core::config::project_source_context::ProjectSourceContext::load_in(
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
        cairn_core::internal::orchestrator::landing::identifier_rules(
            &cairn_core::internal::orchestrator::landing::landing_settings_at(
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

struct Round {
    commits: Vec<Value>,
    commit_count: usize,
    net_diff: Value,
    round_diff: Value,
    contains_upstream: Option<bool>,
    new_tree: String,
}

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
            cairn_core::execution::contribution_branch::MERGE_ORIGIN_CALL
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
    let clean = match &merged_upstream {
        Some(merged) => clean_merge_tree(checkout, old, merged)?,
        None => old.to_string(),
    };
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
    // WHY: Git merge-tree exits one on conflicts but still prints the tree with conflict markers; keep that tree for the comparison.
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

pub(super) fn diff(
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

fn name_status(listing: &str) -> Vec<(String, String)> {
    listing
        .lines()
        .filter_map(|line| {
            let (status, path) = line.split_once('\t')?;
            Some((status.trim().to_string(), path.trim().to_string()))
        })
        .collect()
}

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

pub(super) async fn checks_at(
    db: &cairn_core_base::storage::LocalDb,
    project_id: &str,
    head: &str,
) -> Value {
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
    cairn_core::execution::review_verdicts::require_approval(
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod recheck_pause {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};
    use tokio::sync::Notify;

    type Pause = (Arc<Notify>, Arc<Notify>);
    static PAUSES: LazyLock<Mutex<HashMap<String, Pause>>> = LazyLock::new(Default::default);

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

fn edits_bound(accepted: &UpstreamContributionAct) -> bool {
    accepted.title.is_some() || accepted.body.is_some()
}

fn edited_as_bound(pr: &UpstreamPr, accepted: &UpstreamContributionAct) -> bool {
    accepted
        .title
        .as_ref()
        .is_none_or(|title| pr.title == *title)
        && accepted
            .body
            .as_ref()
            .is_none_or(|body| render::sha256_hex(&prose::lf_body(&pr.body)) == body.body_sha256)
}

pub(crate) async fn recheck(
    orch: &Orchestrator,
    acceptance: &RequestAcceptance,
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
    if edits_bound(accepted) {
        let request = acceptance
            .request_ids
            .first()
            .ok_or("the acceptance names no request")?;
        let written = prose::written(orch, Some(request)).await?;
        let now = edits(orch, &written, filing, &repo, &pr).await?;
        edits_stand(accepted, &now).map_err(|why| format!("{why}; {again}"))?;
    }
    #[cfg(any(test, feature = "test-utils"))]
    recheck_pause::reached(&filing.execution_id).await;
    if accepted.new_head.is_some() {
        still_approved(orch, filing, accepted).await?;
    }
    Ok(())
}

#[doc(hidden)]
pub async fn dispatch(
    orch: &Orchestrator,
    acceptance: &RequestAcceptance,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
) -> ConsumerReport {
    let document = |pushed: bool, extra: Value| {
        let mut base = json!({"phase": "update", "pushedSha": accepted.new_head, "pushed": pushed});
        if let (Some(base), Value::Object(extra)) = (base.as_object_mut(), extra) {
            base.extend(extra);
        }
        base
    };
    let failed = |why: String| {
        settled(
            RequestAttemptOutcome::Failed,
            document(false, json!({"error": why})),
        )
    };
    let repo = match repo(orch, filing).await {
        Ok(repo) => repo,
        Err(why) => return failed(format!("{why}; nothing was pushed")),
    };
    let edit = if edits_bound(accepted) {
        let pr = match read_pr(&repo, filing).await {
            Ok(pr) => pr,
            Err(why) => return failed(format!("{why}; nothing was pushed or edited")),
        };
        let request = acceptance.request_ids.first().map(String::as_str);
        let written = match prose::written(orch, request).await {
            Ok(written) => written,
            Err(why) => return failed(format!("{why}; nothing was pushed or edited")),
        };
        let now = match edits(orch, &written, filing, &repo, &pr).await {
            Ok(now) => now,
            Err(why) => return failed(format!("{why}; nothing was pushed or edited")),
        };
        if let Err(why) = edits_stand(accepted, &now) {
            return failed(format!("{why}; nothing was pushed or edited"));
        }
        Some(now)
    } else {
        None
    };
    let pushed = match accepted.new_head.clone() {
        None => false,
        Some(new_head) => {
            if let Err(why) = still_approved(orch, filing, accepted).await {
                return failed(why);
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
                Ok(ForeignPush::Pushed) => true,
                Ok(ForeignPush::Moved { observed }) => {
                    return failed(format!(
                        "origin's `{}` moved from {} to {} after acceptance; nothing was pushed. \
                         The card is current; accept again",
                        filing.contribution.head_ref,
                        short(&accepted.expected_old),
                        observed.as_deref().map(short).unwrap_or("<absent>")
                    ))
                }
                Err(why) if why.contains("was refused") || why.contains("nothing was pushed") => {
                    return failed(why)
                }
                Err(why) => {
                    return settled(
                        RequestAttemptOutcome::Inconclusive,
                        document(false, json!({"error": why})),
                    )
                }
            }
        }
    };
    let Some(edit) = edit else {
        return settled(RequestAttemptOutcome::Done, document(pushed, json!({})));
    };
    let landed = if pushed {
        format!(
            "pushed {}, but ",
            accepted.new_head.as_deref().map(short).unwrap_or_default()
        )
    } else {
        String::new()
    };
    match edit_pr(&repo, filing, &edit).await {
        Ok(()) => settled(
            RequestAttemptOutcome::Done,
            document(pushed, json!({"edited": true})),
        ),
        Err(github::WriteError::Refused(why)) => settled(
            RequestAttemptOutcome::Failed,
            document(
                pushed,
                json!({"edited": false, "error": format!("{landed}the title and body were not edited: {why}")}),
            ),
        ),
        Err(github::WriteError::Unknown(why)) => settled(
            RequestAttemptOutcome::Inconclusive,
            document(
                pushed,
                json!({"error": format!("{landed}whether the title and body were edited is not known: {why}")}),
            ),
        ),
    }
}

async fn edit_pr(repo: &Repo, filing: &Filing, edit: &Edits) -> Result<(), github::WriteError> {
    let mut fields = serde_json::Map::new();
    if let Some(title) = &edit.title {
        fields.insert("title".into(), json!(title));
    }
    if let Some(body) = &edit.body {
        fields.insert("body".into(), json!(body.body));
    }
    let upstream = UpstreamRepo::new(&repo.upstream).map_err(github::WriteError::Refused)?;
    let input = tempfile::NamedTempFile::new()
        .and_then(|mut file| {
            std::io::Write::write_all(&mut file, Value::Object(fields).to_string().as_bytes())
                .map(|_| file)
        })
        .map_err(|error| {
            github::WriteError::Refused(format!("the edit could not be staged ({error})"))
        })?;
    github::edit_pr(upstream.pr_edit(filing.contribution.pr_number, input.path())).await
}

fn confirmed_outcome(
    reported: &RequestAttemptOutcome,
    pushes: bool,
    head_confirmed: bool,
    edits: bool,
    edit_confirmed: bool,
) -> RequestAttemptOutcome {
    match reported {
        RequestAttemptOutcome::Done if edits && !edit_confirmed => {
            RequestAttemptOutcome::Inconclusive
        }
        RequestAttemptOutcome::Inconclusive
            if edits && edit_confirmed && (!pushes || head_confirmed) =>
        {
            RequestAttemptOutcome::Done
        }
        other => other.clone(),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Settled {
    Pushed,
    ObservedAtOrigin,
    AsReported,
}

fn settle(reported: &RequestAttemptOutcome, pushed: bool, origin_at_head: bool) -> Settled {
    match reported {
        RequestAttemptOutcome::Done => Settled::Pushed,
        RequestAttemptOutcome::Failed | RequestAttemptOutcome::Inconclusive if pushed => {
            Settled::Pushed
        }
        RequestAttemptOutcome::Inconclusive if origin_at_head => Settled::ObservedAtOrigin,
        _ => Settled::AsReported,
    }
}

pub(crate) async fn verify(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    filing: &Filing,
    accepted: &UpstreamContributionAct,
    mut report: ConsumerReport,
) -> Result<ConsumerReport, String> {
    let repo = repo(orch, filing).await?;
    let pushed = report.document.get("pushed") == Some(&json!(true));
    if let Some(new_head) = accepted.new_head.clone() {
        let tip = origin_tip(&repo, &filing.contribution.head_ref).await.ok();
        match settle(
            &report.outcome,
            pushed,
            tip.as_deref() == Some(new_head.as_str()),
        ) {
            Settled::Pushed => {}
            Settled::AsReported => return Ok(report),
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
    } else if report.outcome == RequestAttemptOutcome::Failed {
        return Ok(report);
    }
    let edits = edits_bound(accepted);
    let edit_attempted = edits && report.document.get("edited") != Some(&json!(false));
    let pushes = accepted.new_head.is_some();
    let deadline = tokio::time::Instant::now() + GITHUB_CONFIRM;
    let mut pr_url = None;
    let (head_confirmed, edit_confirmed) = loop {
        let mut seen = (false, false);
        if let Ok(pr) = read_pr(&repo, filing).await {
            pr_url = Some(pr.url.clone());
            seen = (
                accepted
                    .new_head
                    .as_ref()
                    .is_none_or(|head| pr.head_sha == *head),
                edit_attempted && edited_as_bound(&pr, accepted),
            );
            if seen.0 && (seen.1 || !edit_attempted) {
                break seen;
            }
        }
        if tokio::time::Instant::now() + GITHUB_POLL > deadline {
            break seen;
        }
        tokio::time::sleep(GITHUB_POLL).await;
    };
    report.outcome = confirmed_outcome(
        &report.outcome,
        pushes,
        head_confirmed,
        edits,
        edit_confirmed,
    );
    if let Value::Object(document) = &mut report.document {
        document.insert("prUrl".into(), json!(pr_url));
        if let Some(new_head) = &accepted.new_head {
            document.insert("pushedSha".into(), json!(new_head));
            document.insert("githubConfirmed".into(), json!(head_confirmed));
        }
        if edits {
            document.insert("editConfirmed".into(), json!(edit_confirmed));
        }
        if report.outcome == RequestAttemptOutcome::Done {
            document.remove("error");
        } else if edit_attempted && !edit_confirmed && !document.contains_key("error") {
            document.insert(
                "error".into(),
                json!("GitHub did not show the edited title and body in time; whether the edit landed is not known"),
            );
        }
    }
    let outcome = match (pushes, head_confirmed, edit_confirmed) {
        (true, true, _) | (false, _, true) => "done",
        (true, false, _) => "unconfirmed",
        (false, _, false) => return Ok(report),
    };
    let recorded = super::Recorded {
        title_sha256: accepted
            .title
            .as_deref()
            .filter(|_| edit_confirmed)
            .map(render::sha256_hex),
        body_sha256: accepted
            .body
            .as_ref()
            .filter(|_| edit_confirmed)
            .map(|body| body.body_sha256.clone()),
        observed_github_actor: None,
    };
    let db = super::db(orch, filing).await?;
    let acceptance = context.acceptance();
    super::journal(
        &db,
        acceptance,
        filing,
        Some(accepted.expected_old.clone()),
        accepted.new_head.clone(),
        outcome,
        recorded,
    )
    .await?;
    if let Some(new_head) = &accepted.new_head {
        let request_id = acceptance
            .request_ids
            .first()
            .ok_or("the acceptance names no request")?;
        rows::record_update(
            &db,
            &filing.contribution.contribution_id,
            request_id,
            head_confirmed.then_some(new_head.as_str()),
        )
        .await
        .map_err(|error| error.to_string())?;
    }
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
        assert!(unbound_identifiers(&versioned(), &changes, head, head).is_empty());
        let nextish = |_: &str| Some("// NEXTGEN support".to_string());
        assert!(unbound_identifiers(&versioned(), &changes, nextish, base).is_empty());
    }

    #[test]
    fn a_long_patch_is_cut_at_a_line_and_says_so() {
        let short = "+a\n+b".to_string();
        assert_eq!(bounded(short.clone(), 64), (short, false));
        let (cut, truncated) = bounded("+aaaa\n+bbbb\n+cccc".into(), 13);
        assert!(truncated);
        assert_eq!(cut, "+aaaa\n+bbbb");
        let (cut, truncated) = bounded("ééé".into(), 3);
        assert!(truncated);
        assert_eq!(cut, "é");
    }

    #[test]
    fn only_an_acknowledged_push_is_attributed_to_the_act() {
        use RequestAttemptOutcome::{Done, Failed, Inconclusive};
        assert_eq!(settle(&Failed, false, true), Settled::AsReported);
        assert_eq!(settle(&Failed, false, false), Settled::AsReported);
        assert_eq!(
            settle(&Inconclusive, false, true),
            Settled::ObservedAtOrigin
        );
        assert_eq!(settle(&Inconclusive, false, false), Settled::AsReported);
        assert_eq!(settle(&Done, false, true), Settled::Pushed);
        assert_eq!(settle(&Done, false, false), Settled::Pushed);
        assert_eq!(settle(&Failed, true, true), Settled::Pushed);
        assert_eq!(settle(&Inconclusive, true, false), Settled::Pushed);
    }

    #[test]
    fn an_edit_is_done_only_once_github_shows_everything_it_binds() {
        use RequestAttemptOutcome::{Done, Failed, Inconclusive};
        assert_eq!(
            confirmed_outcome(&Done, true, true, true, false),
            Inconclusive
        );
        assert_eq!(
            confirmed_outcome(&Done, false, true, true, false),
            Inconclusive
        );
        assert_eq!(confirmed_outcome(&Done, true, true, true, true), Done);
        assert_eq!(confirmed_outcome(&Done, true, false, false, false), Done);
        assert_eq!(
            confirmed_outcome(&Inconclusive, true, false, true, true),
            Inconclusive
        );
        assert_eq!(
            confirmed_outcome(&Inconclusive, true, true, true, true),
            Done
        );
        assert_eq!(
            confirmed_outcome(&Inconclusive, false, true, true, true),
            Done
        );
        assert_eq!(
            confirmed_outcome(&Inconclusive, true, true, false, false),
            Inconclusive
        );
        assert_eq!(confirmed_outcome(&Failed, true, true, true, false), Failed);
    }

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
            title_sha256: None,
            body_sha256: None,
            in_reply_to: None,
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
