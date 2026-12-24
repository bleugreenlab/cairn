use std::collections::BTreeMap;

use cairn_common::requests::{
    ContributionAct, ContributionAuthorship, RequestAcceptance, RequestAttemptOutcome,
    UpstreamContributionOpen,
};
use cairn_db::storage::upstream_contribution_open as records;
use cairn_vcs::foreign_push::{self, ForeignPush};
use serde_json::{json, Value};

use super::{blocking, git, is_ancestor, settled, short, Repo, ACTOR};
use crate::models::contribution_filing::{self as stored, ContributionFiling, OpenTarget};
use crate::operator_requests::registry::{ActorFacts, ConsumerReport};
use crate::operator_requests::AcceptedRequestContext;
use crate::orchestrator::Orchestrator;
use crate::upstream_contributions::github::{self, HeadPr};
use crate::upstream_contributions::render;
use cairn_core_base::storage::LocalDb;

pub(crate) const CREDENTIAL: &str =
    "operator git credential via checkout config, remote origin; gh login for the pull request";

pub(crate) fn frozen(
    acceptance: &RequestAcceptance,
) -> Result<(ContributionFiling, &UpstreamContributionOpen), String> {
    if acceptance.actor_id != ACTOR {
        return Err("wrong physical actor for upstream_contribution".into());
    }
    let open = acceptance
        .upstream_contribution_open
        .as_ref()
        .ok_or("an open act requires the push and pull request it binds")?;
    let filing = stored::decode(acceptance.target.as_deref())?;
    let target = filing
        .open
        .as_ref()
        .filter(|_| filing.act == ContributionAct::Open)
        .ok_or("the accepted act is no open")?;
    if target.upstream_full_name != open.upstream_full_name
        || target.base_ref != open.base_ref
        || !target
            .origin_repository
            .eq_ignore_ascii_case(&open.origin_repository)
        || target.head_branch != open.head_branch
    {
        return Err("The accepted act differs from the request's frozen filing".into());
    }
    Ok((filing, open))
}

fn target(filing: &ContributionFiling) -> Result<&OpenTarget, String> {
    filing
        .open
        .as_ref()
        .ok_or_else(|| "this filing names no cut to open".to_string())
}

pub(crate) fn refuse_unready(open: &UpstreamContributionOpen) -> Result<(), String> {
    if let Some(why) = open
        .stack
        .as_ref()
        .and_then(|stack| super::dependency::refusal(stack, &open.upstream_full_name))
    {
        return Err(why);
    }
    if let Some((name, _)) = open
        .contribution_check_observations
        .iter()
        .find(|(_, id)| id.is_none())
    {
        return Err(format!(
            "Contribution check `{name}` has not passed at this cut head; nothing was accepted"
        ));
    }
    if open.title.trim().is_empty() {
        return Err("The pull request has no title yet; nothing was accepted".into());
    }
    super::prose::refuse_unwritten(&open.authorship, "opening the pull request")
}

pub(super) async fn project_repo(
    orch: &Orchestrator,
    filing: &ContributionFiling,
) -> Result<(Repo, std::sync::Arc<LocalDb>), String> {
    let target = target(filing)?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &filing.project_id)
        .await
        .map_err(|error| error.to_string())?;
    let project = cairn_core_base::projects::crud::get_db(&db, &filing.project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the project this request belongs to no longer exists")?;
    let upstream = project
        .upstream_full_name
        .ok_or("this project no longer records an upstream repository")?;
    if upstream != target.upstream_full_name {
        return Err(format!(
            "this project's upstream is now {upstream}, not {}",
            target.upstream_full_name
        ));
    }
    let checkout = std::path::PathBuf::from(&project.repo_path);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &checkout);
    let read = checkout.clone();
    let origin = blocking("origin lookup", move || {
        crate::github::cli::OriginRepo::of_checkout(&read).map(|origin| origin.full_name())
    })
    .await?;
    if !origin.eq_ignore_ascii_case(&target.origin_repository) {
        return Err(format!(
            "origin is now {origin}, not {}; the card cannot be accepted",
            target.origin_repository
        ));
    }
    Ok((
        Repo {
            key: project.key,
            checkout,
            store,
            upstream,
            upstream_default: target.base_ref.clone(),
            origin,
        },
        db,
    ))
}

fn owner(origin: &str) -> &str {
    origin.split('/').next().unwrap_or(origin)
}

async fn canonical(
    orch: &Orchestrator,
    request_id: &str,
) -> Result<cairn_common::requests::OperatorRequest, String> {
    cairn_db::storage::requests::get_request(&orch.db.local, request_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("request {request_id} does not exist"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ForkRef {
    Creates,
    Reuses,
    Updates { from: String },
}

impl ForkRef {
    fn before(&self, head: &str) -> Option<String> {
        match self {
            Self::Creates => None,
            Self::Reuses => Some(head.to_string()),
            Self::Updates { from } => Some(from.clone()),
        }
    }
}

struct Card {
    open: UpstreamContributionOpen,
    body: String,
    document: Value,
    filer_notices: Vec<(String, String, String)>,
}

pub(super) async fn settings(
    orch: &Orchestrator,
    db: &LocalDb,
    filing: &ContributionFiling,
    repo: &Repo,
) -> Result<Option<cairn_config::project_settings::ContributionSettings>, String> {
    policy(orch, db, &filing.project_id, &repo.store).await
}

pub(crate) async fn policy(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    store: &std::path::Path,
) -> Result<Option<cairn_config::project_settings::ContributionSettings>, String> {
    policy_snapshot(orch, db, project_id, store, None)
        .await
        .map(|(policy, _)| policy)
}

pub(crate) async fn policy_snapshot(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    store: &std::path::Path,
    revision: Option<&cairn_config::project_source::ConfigRevision>,
) -> Result<
    (
        Option<cairn_config::project_settings::ContributionSettings>,
        cairn_config::project_source::ConfigRevision,
    ),
    String,
> {
    use crate::config::project_source_context::ProjectSourceContext;
    let config = std::sync::Arc::new(
        match revision {
            Some(revision) => {
                ProjectSourceContext::load_at_revision(db, &orch.config_dir, project_id, revision)
                    .await
            }
            None => ProjectSourceContext::load_in(db, &orch.config_dir, project_id).await,
        }
        .map_err(|error| format!("the project's config could not be read: {error}"))?,
    );
    let sealed_tip = revision
        .and_then(|revision| revision.in_tree_commit())
        .map(str::to_owned);
    let fork = crate::orchestrator::base_advance::load_project_default_branch(
        db,
        &orch.config_dir,
        project_id,
    )
    .await?
    .ok_or("the project has no default branch to read its contribution policy from")?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = store.to_path_buf();
    blocking("contribution settings read", move || {
        let tip = match sealed_tip {
            Some(tip) => tip,
            None => match cairn_vcs::local_bookmark_targets(&store, &fork)?.as_slice() {
                [tip] => tip.clone(),
                _ => {
                    return Err(format!(
                        "the fork's `{fork}` is absent or conflicted in the store"
                    ));
                }
            },
        };
        crate::orchestrator::landing::contribution_settings_at(&config.source(), &jj, &store, &tip)
    })
    .await
}

async fn observations_at(db: &LocalDb, project_id: &str, head: &str) -> Vec<String> {
    let rows = db
        .query_all(
            "SELECT a.check_name, COALESCE(o.verdict_platform, ''), CAST(o.id AS TEXT)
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
    let mut ids: Vec<String> = rows
        .into_iter()
        .filter(|(check, platform, _)| seen.insert((check.clone(), platform.clone())))
        .map(|(_, _, id)| id)
        .collect();
    ids.sort();
    ids
}

pub(crate) fn contribution_input_hash(
    head: &str,
    suite: &str,
    command: &str,
    revision: &cairn_config::project_source::ConfigRevision,
) -> String {
    use cairn_config::project_source::ConfigRevision;
    let source = match revision {
        ConfigRevision::WorkspaceCommit { .. } => "workspace",
        ConfigRevision::InTreeCommit(_) | ConfigRevision::InTreeCheckout => "in_tree",
    };
    sha256_json(&(head, suite, command, source))
}

pub(crate) async fn requested_check(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    name: &str,
    revision: Option<&cairn_config::project_source::ConfigRevision>,
) -> Result<(String, cairn_config::project_source::ConfigRevision), String> {
    let project = cairn_core_base::projects::crud::get_db(db, project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the contribution check project no longer exists")?;
    let checkout = std::path::Path::new(&project.repo_path);
    if !crate::config::library::trust::is_trusted(checkout) {
        return Err("trust the project before running contribution checks".into());
    }
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, checkout);
    let (policy, governing) = policy_snapshot(orch, db, project_id, &store, revision).await?;
    let check = policy
        .into_iter()
        .flat_map(|policy| policy.checks)
        .find(|check| check.name == name)
        .ok_or_else(|| format!("contribution check {name:?} was not found"))?;
    Ok((check.command, governing))
}

fn sha256_json<T: serde::Serialize>(value: &T) -> String {
    render::sha256_hex(&serde_json::to_string(value).unwrap_or_default())
}

async fn contribution_observation(
    db: &LocalDb,
    project_id: &str,
    suite: &str,
    head: &str,
    hash: &str,
) -> Result<Option<(String, i64, bool)>, String> {
    db
            .query_opt(
                "SELECT CAST(id AS TEXT), number, CASE WHEN complete = 1 AND failure_kind IS NULL AND verdict = 'passed' THEN 1 ELSE 0 END
                 FROM check_result_observations WHERE project_id = ?1 AND check_name = ?2 AND commit_sha = ?3 AND input_hash = ?4 AND check_semantics_id = ?5
                 ORDER BY ran_at DESC, number DESC LIMIT 1",
                cairn_db::turso::params![project_id, suite, head, hash, cairn_checkenv::check_semantics_identity()],
                |row| {
                    use cairn_core_base::storage::RowExt;
                    Ok((row.text(0)?, row.i64(1)?, row.i64(2)? == 1))
                },
            )
            .await
            .map_err(|error| error.to_string())
}

async fn read_card(
    orch: &Orchestrator,
    request_id: Option<&str>,
    filing: &ContributionFiling,
) -> Result<Card, String> {
    let target = target(filing)?;
    let branch = filing
        .branch
        .clone()
        .ok_or("the open act names no branch to push")?;
    let (repo, db) = project_repo(orch, filing).await?;
    let request = match request_id {
        Some(id) => Some(canonical(orch, id).await?),
        None => None,
    };
    let canonical_id = request
        .as_ref()
        .and_then(|request| request.member_request_ids.first().cloned());

    let (store, read_branch) = (repo.store.clone(), branch.clone());
    let head = blocking(
        "store read",
        move || match cairn_vcs::local_bookmark_targets(&store, &read_branch)?.as_slice() {
            [head] => Ok(head.clone()),
            _ => Err(format!(
                "the cut branch `{read_branch}` is absent or conflicted in the store"
            )),
        },
    )
    .await?;
    let approval = crate::execution::review_verdicts::require_approval(
        &db,
        &repo.store,
        &filing.execution_id,
        &filing.project_id,
        &branch,
        &head,
    )
    .await?;
    let cut = crate::upstream_contributions::cut::execution_cut(&db, &filing.execution_id)
        .await?
        .ok_or("this execution no longer carries its cut")?;

    let (store, base_ref) = (repo.store.clone(), target.base_ref.clone());
    let base_sha = blocking("upstream read", move || {
        cairn_core_base::jj::remote_bookmark_target(
            &store,
            cairn_core_base::jj::READ_ONLY_REMOTE,
            &base_ref,
        )?
        .ok_or_else(|| format!("`{base_ref}@upstream` is not in the store"))
    })
    .await?;
    let checkout = repo.checkout.clone();
    let (since, now) = (target.cut_upstream_tip.clone(), base_sha.clone());
    let forward = blocking("ancestry read", move || {
        Ok(is_ancestor(&checkout, &since, &now))
    })
    .await?;
    if !forward {
        return Err(format!(
            "upstream's `{}` was force-moved from {} to {} since the cut; this card cannot be \
             accepted. Cut the landing again onto upstream's new history",
            target.base_ref,
            short(&target.cut_upstream_tip),
            short(&base_sha)
        ));
    }
    let stack =
        crate::upstream_contributions::stack::stacked_unsettled(&db, &filing.execution_id).await?;
    let (store, read_cut, read_base, read_head, read_stack) = (
        repo.store.clone(),
        cut.clone(),
        base_sha.clone(),
        head.clone(),
        stack.clone(),
    );
    let provenance = blocking("provenance read", move || {
        crate::upstream_contributions::cut::verify_fork_provenance(
            &store,
            &read_cut,
            &read_base,
            read_stack.as_ref(),
            &read_head,
        )
        .map_err(|refusal| refusal.to_string())
    })
    .await?;

    let (checkout, fork_branch) = (repo.checkout.clone(), target.head_branch.clone());
    let tip = blocking("ls-remote", move || {
        foreign_push::ls_remote_branch(&checkout, &fork_branch)
    })
    .await?;
    let pushed = match &canonical_id {
        Some(id) => records::fork_pushes(&db, id)
            .await
            .map_err(|error| error.to_string())?,
        None => Vec::new(),
    };
    let fork_ref = match tip {
        None => ForkRef::Creates,
        Some(tip) if tip == head => ForkRef::Reuses,
        Some(tip) => {
            let ours = pushed
                .iter()
                .any(|push| push.commit == tip && push.pushed_at_ms.is_some());
            let checkout = repo.checkout.clone();
            let (from, to) = (tip.clone(), head.clone());
            let descends = blocking("ancestry read", move || {
                Ok(is_ancestor(&checkout, &from, &to))
            })
            .await?;
            if !(ours && descends) {
                return Err(format!(
                    "`{}:{}` on the fork is at {}, which this request did not push. Delete that \
                     branch on GitHub if it is stale, and this card re-reads it",
                    owner(&repo.origin),
                    target.head_branch,
                    short(&tip)
                ));
            }
            ForkRef::Updates { from: tip }
        }
    };

    let upstream = crate::github::cli::UpstreamRepo::new(&repo.upstream)?;
    let existing = github::pulls_for_head(&upstream, owner(&repo.origin), &target.head_branch)
        .await
        .map_err(|why| {
            format!(
                "GitHub could not be read ({why}); the card can be accepted once GitHub answers"
            )
        })?;
    if let Some(pr) = existing.first() {
        return Err(format!(
            "{}#{} already has `{}:{}` as its head ({}); Cairn never opens a second pull \
             request from one branch",
            repo.upstream,
            pr.number,
            owner(&repo.origin),
            target.head_branch,
            pr.url
        ));
    }
    let account = github::operator_account(&upstream).await?;

    let (checkout, key, from, to) = (
        repo.checkout.clone(),
        repo.key.clone(),
        base_sha.clone(),
        head.clone(),
    );
    let (diff, head_tree) = blocking("diff read", move || {
        let tree = git(&checkout, &["rev-parse", &format!("{to}^{{tree}}")])?;
        Ok((
            super::update::diff(&checkout, &key, &from, &to, true)?,
            tree,
        ))
    })
    .await?;
    let checks = super::update::checks_at(&db, &filing.project_id, &head).await;
    let check_observations = observations_at(&db, &filing.project_id, &head).await;

    let (policy, governing) =
        policy_snapshot(orch, &db, &filing.project_id, &repo.store, None).await?;
    let policy = policy.unwrap_or_default();
    let mut contribution_check_observations = BTreeMap::new();
    let mut declared_checks = Vec::new();
    for check in &policy.checks {
        let suite = format!(
            "{}{}",
            cairn_config::project_settings::CONTRIBUTION_CHECK_PREFIX,
            check.name
        );
        let hash = contribution_input_hash(&head, &suite, &check.command, &governing);
        let observation =
            contribution_observation(&db, &filing.project_id, &suite, &head, &hash).await?;
        contribution_check_observations.insert(
            check.name.clone(),
            observation
                .as_ref()
                .filter(|(_, _, passed)| *passed)
                .map(|(id, _, _)| id.clone()),
        );
        let pending = db.query_opt(
            "SELECT 1 FROM check_requests WHERE project_id = ?1 AND suite = ?2
             AND (commit_sha = ?3 OR revision_spec = ?3) AND state IN ('accepted','queued','granted','running') LIMIT 1",
            (filing.project_id.clone(), suite, head.clone()),
            |_| Ok(()),
        ).await.map_err(|error| error.to_string())?.is_some();
        let status = match (&observation, pending) {
            (Some((_, _, true)), _) => "passed",
            (_, true) => "pending",
            (Some(_), false) => "failed",
            (None, false) => "missing",
        };
        declared_checks.push(json!({
            "name": check.name,
            "command": check.command,
            "status": status,
            "observation": observation.map(|(_, number, _)| format!("cairn://p/{}/check-observations/{number}", repo.key)),
        }));
    }
    let dependency = match &stack {
        Some(onto) => Some(
            super::dependency::read(
                orch,
                super::dependency::Inputs {
                    db: &db,
                    project_id: &filing.project_id,
                    request_id: canonical_id.as_deref(),
                    execution_id: &filing.execution_id,
                    cut: &cut,
                    onto,
                    head: &head,
                    store: &repo.store,
                    cut_upstream_tip: &target.cut_upstream_tip,
                    suites: &super::dependency::contribution_suites(&policy),
                    governing: &governing,
                },
            )
            .await?,
        ),
        None => None,
    };
    let filer_notices = match (&request, &dependency) {
        (Some(request), Some(dependency)) => dependency
            .filer_notice(&request.uri)
            .map(|(key, content)| {
                request
                    .requesters
                    .iter()
                    .filter(|c| c.active && !c.run_id.is_empty())
                    .map(|c| (c.run_id.clone(), key.clone(), content.clone()))
                    .collect()
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    };
    let fields = super::prose::fields(&policy);
    let disclosure = super::prose::disclosure(&policy);
    let written = super::prose::written(orch, request_id).await?;
    let current = written.current();
    let values = written.values();
    let draft_flag = policy.draft;
    let (title, body, author) = written
        .draft
        .as_ref()
        .map(|d| (d.title.clone(), d.body.clone(), d.contribution_id.clone()))
        .unwrap_or_default();
    let rendered = render::render(&body, &author, &fields, &values, disclosure.as_ref())?;
    let rendered = match dependency
        .as_ref()
        .and_then(|d| super::dependency::depends_on_line(&d.binding, &repo.upstream))
    {
        Some(line) => render::lead(rendered, line),
        None => rendered,
    };
    let template = match (policy.body.source, policy.body.path.as_deref()) {
        (cairn_config::project_settings::ContributionBodySource::Freeform, _) | (_, None) => None,
        (_, Some(path)) => {
            let (checkout, spec) = (repo.checkout.clone(), format!("{base_sha}:{path}"));
            blocking("template read", move || {
                Ok(git(&checkout, &["show", &spec]).ok())
            })
            .await?
        }
    };
    let compliance = render::compliance(template.as_deref(), &rendered);

    let open = UpstreamContributionOpen {
        upstream_full_name: repo.upstream.clone(),
        base_ref: target.base_ref.clone(),
        base_sha: base_sha.clone(),
        origin_repository: target.origin_repository.clone(),
        head_branch: target.head_branch.clone(),
        head_sha: head.clone(),
        head_tree,
        fork_ref_before: fork_ref.before(&head),
        title_sha256: render::sha256_hex(&title),
        title: title.clone(),
        draft: draft_flag,
        github_account_id: account.id,
        github_login: account.login.clone(),
        review_verdict_uri: approval.verdict_uri.clone(),
        check_observations,
        contribution_check_observations,
        authorship: ContributionAuthorship {
            body_sha256: rendered.body_sha256.clone(),
            segments: rendered.segments.clone(),
        },
        stack: dependency.as_ref().map(|d| d.binding.clone()),
    };
    let sections =
        super::prose::sections_document(orch, &rendered.sections, &written.supplies).await;
    let field_rows = super::prose::field_rows(&policy, &current, &rendered.agent_drafts);
    let document = json!({
        "act": ContributionAct::Open.as_str(),
        "refs": {
            "upstream": repo.upstream,
            "base": target.base_ref,
            "baseSha": base_sha,
            "origin": repo.origin,
            "owner": owner(&repo.origin),
            "headBranch": target.head_branch,
            "head": head,
            "branch": branch,
        },
        "forkRef": match &fork_ref {
            ForkRef::Creates => json!({"action": "creates"}),
            ForkRef::Reuses => json!({"action": "reuses"}),
            ForkRef::Updates { from } => json!({"action": "updates", "from": from}),
        },
        "upstreamMoved": {
            "since": target.cut_upstream_tip,
            "now": base_sha,
            "moved": target.cut_upstream_tip != base_sha,
        },
        "diff": diff,
        "provenance": provenance.iter().map(|p| json!({
            "commit": p.commit,
            "sources": p.sources.iter().map(|s| json!({"commit": s.commit, "issue": s.issue_ref})).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "review": {
            "verdictUri": approval.verdict_uri,
            "version": approval.version,
            "commit": approval.commit,
            "reviewerNode": approval.reviewer_node,
        },
        "checks": checks,
        "declaredChecks": declared_checks,
        "dependency": dependency.as_ref().map(super::dependency::Dependency::document),
        "compliance": compliance,
        "account": {"login": account.login, "id": account.id},
        "title": title,
        "draft": draft_flag,
        "finalBody": rendered.body,
        "segments": sections,
        "fields": field_rows,
        "requestedBy": request
            .as_ref()
            .map(|request| request.requesters.iter().filter(|c| c.active).map(|c| c.origin_uri.clone()).collect::<Vec<_>>())
            .unwrap_or_default(),
    });
    Ok(Card {
        open,
        body: rendered.body,
        document,
        filer_notices,
    })
}

pub(crate) async fn facts(
    orch: &Orchestrator,
    request_id: Option<&str>,
    filing: &ContributionFiling,
) -> Result<ActorFacts, String> {
    let card = read_card(orch, request_id, filing).await?;
    for (run_id, key, content) in &card.filer_notices {
        if let Err(error) = super::super::delivery::notify_filer(orch, run_id, key, content).await {
            log::warn!("open {key}: dependency notice not delivered: {error}");
        }
    }
    Ok(ActorFacts {
        document: card.document,
        running_version: None,
        main_commit: None,
        candidate_commit: None,
        base_commit: None,
        policy_project_id: None,
        drain: None,
        fenced_command: None,
        upstream_contribution: None,
        upstream_contribution_open: Some(card.open),
    })
}

fn still_stands(
    accepted: &UpstreamContributionOpen,
    now: &UpstreamContributionOpen,
    checkout: &std::path::Path,
) -> Result<(), String> {
    let again = "nothing was pushed. The card is current; accept again";
    if now.github_account_id != accepted.github_account_id {
        return Err(format!(
            "the GitHub account changed from @{} to @{}; {again}",
            accepted.github_login, now.github_login
        ));
    }
    if now.head_sha != accepted.head_sha || now.head_tree != accepted.head_tree {
        return Err(format!(
            "the cut branch moved from {} to {}; {again}",
            short(&accepted.head_sha),
            short(&now.head_sha)
        ));
    }
    refuse_unready(now)?;
    if now.contribution_check_observations != accepted.contribution_check_observations {
        return Err(format!("contribution check evidence changed; {again}"));
    }
    if now.stack != accepted.stack {
        return Err(format!(
            "the contribution this cut stacks on, or the choice to stack on it, changed; {again}"
        ));
    }
    if now.fork_ref_before != accepted.fork_ref_before {
        return Err(format!(
            "`{}` on the fork moved since this was accepted; {again}",
            accepted.head_branch
        ));
    }
    if now.title_sha256 != accepted.title_sha256
        || now.authorship.body_sha256 != accepted.authorship.body_sha256
    {
        return Err(format!(
            "the pull request's title or body no longer renders to what was accepted; {again}"
        ));
    }
    if now.base_sha != accepted.base_sha
        && !is_ancestor(checkout, &accepted.base_sha, &now.base_sha)
    {
        return Err(format!(
            "upstream's `{}` was force-moved from {}; {again}",
            accepted.base_ref,
            short(&accepted.base_sha)
        ));
    }
    Ok(())
}

pub(crate) async fn recheck(
    orch: &Orchestrator,
    acceptance: &RequestAcceptance,
) -> Result<(), String> {
    let (filing, accepted) = frozen(acceptance)?;
    refuse_unready(accepted)?;
    let request = acceptance
        .request_ids
        .first()
        .ok_or("the acceptance names no request")?;
    let card = read_card(orch, Some(request), &filing).await?;
    let (repo, _) = project_repo(orch, &filing).await?;
    still_stands(accepted, &card.open, &repo.checkout)
}

fn failed(why: impl Into<String>) -> ConsumerReport {
    settled(
        RequestAttemptOutcome::Failed,
        json!({"phase": "open", "error": why.into()}),
    )
}

fn inconclusive(why: impl Into<String>) -> ConsumerReport {
    settled(
        RequestAttemptOutcome::Inconclusive,
        json!({"phase": "open", "error": why.into()}),
    )
}

fn unlike(pr: &HeadPr, accepted: &UpstreamContributionOpen) -> Option<String> {
    let why = if pr.state != "open" || pr.merged {
        "it is closed or merged".to_string()
    } else if pr.head_sha != accepted.head_sha {
        format!(
            "its head is {}, not {}",
            short(&pr.head_sha),
            short(&accepted.head_sha)
        )
    } else if pr.author_id != accepted.github_account_id {
        format!(
            "@{} opened it, not @{}",
            pr.author_login, accepted.github_login
        )
    } else if pr.base_ref != accepted.base_ref {
        format!("it targets `{}`, not `{}`", pr.base_ref, accepted.base_ref)
    } else if pr.draft != accepted.draft {
        if accepted.draft {
            "it is ready, not a draft"
        } else {
            "it is a draft"
        }
        .to_string()
    } else if pr.title != accepted.title {
        "its title differs".to_string()
    } else if render::sha256_hex(&super::prose::lf_body(&pr.body))
        != accepted.authorship.body_sha256
    {
        "its body differs".to_string()
    } else {
        return None;
    };
    Some(why)
}

fn ours<'a>(listed: &'a [HeadPr], accepted: &UpstreamContributionOpen) -> Option<&'a HeadPr> {
    match listed {
        [pr] if unlike(pr, accepted).is_none() => Some(pr),
        _ => None,
    }
}

fn none_ours(listed: &[HeadPr], accepted: &UpstreamContributionOpen) -> String {
    if listed.len() > 1 {
        return format!(
            "GitHub lists {} pull requests from `{}`, so none is credited to this act",
            listed.len(),
            accepted.head_branch
        );
    }
    listed
        .iter()
        .map(|pr| {
            format!(
                "{} is not this act's pull request: {}",
                pr.url,
                unlike(pr, accepted).unwrap_or_default()
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

async fn attempted_create(
    db: &LocalDb,
    acceptance: &RequestAcceptance,
    head: &str,
) -> Result<bool, String> {
    let request_id = acceptance
        .request_ids
        .first()
        .ok_or("the acceptance names no request")?;
    Ok(records::fork_pushes(db, request_id)
        .await
        .map_err(|error| error.to_string())?
        .iter()
        .any(|push| {
            push.commit == head && push.create_attempt_id.as_deref() == Some(&acceptance.attempt_id)
        }))
}

pub(crate) async fn dispatch(
    orch: &Orchestrator,
    acceptance: &RequestAcceptance,
) -> ConsumerReport {
    let (filing, accepted) = match frozen(acceptance) {
        Ok(frozen) => frozen,
        Err(why) => return failed(why),
    };
    let accepted = accepted.clone();
    let Some(request_id) = acceptance.request_ids.first().cloned() else {
        return failed("the acceptance names no request");
    };
    let (repo, db) = match project_repo(orch, &filing).await {
        Ok(found) => found,
        Err(why) => return failed(format!("{why}; nothing was pushed")),
    };
    let upstream = match crate::github::cli::UpstreamRepo::new(&repo.upstream) {
        Ok(upstream) => upstream,
        Err(why) => return failed(why),
    };
    match github::operator_account(&upstream).await {
        Ok(account) if account.id == accepted.github_account_id => {}
        Ok(account) => {
            return failed(format!(
                "the GitHub account changed from @{} to @{}; nothing was pushed and no pull \
                 request was opened",
                accepted.github_login, account.login
            ))
        }
        Err(why) => return failed(format!("{why}; nothing was pushed")),
    }
    let card = match read_card(orch, Some(&request_id), &filing).await {
        Ok(card) => card,
        Err(why) => return failed(format!("{why}; nothing was pushed")),
    };
    if let Err(why) = still_stands(&accepted, &card.open, &repo.checkout) {
        return failed(why);
    }
    if render::sha256_hex(&card.body) != accepted.authorship.body_sha256 {
        return failed("the body no longer renders to what was accepted; nothing was pushed");
    }

    let head = accepted.head_sha.clone();
    let branch = accepted.head_branch.clone();
    let now = chrono::Utc::now().timestamp_millis();
    let intent = records::ForkPush {
        request_id: request_id.clone(),
        execution_id: filing.execution_id.clone(),
        origin_repository: accepted.origin_repository.clone(),
        head_branch: branch.clone(),
        commit: head.clone(),
        intended_at_ms: now,
        pushed_at_ms: None,
        released_at_ms: None,
        create_attempt_id: None,
    };
    if let Err(error) = records::intend_fork_push(&db, &intent).await {
        return failed(format!(
            "the push could not be recorded ({error}); nothing was pushed"
        ));
    }
    // WHY: a branch already at the head is reused without a push; its intent
    // row still guards replays, and only a push git acknowledged is stamped.
    if accepted.fork_ref_before.as_deref() != Some(head.as_str()) {
        let (checkout, sha, name, up) = (
            repo.checkout.clone(),
            head.clone(),
            branch.clone(),
            repo.upstream.clone(),
        );
        let from = accepted.fork_ref_before.clone();
        let pushed = blocking("push", move || match from {
            None => foreign_push::push_create_foreign_ref(&checkout, &sha, &name, &up),
            Some(from) => {
                foreign_push::push_fast_forward_to_foreign_ref(&checkout, &sha, &name, &from, &up)
            }
        })
        .await;
        match pushed {
            Ok(ForeignPush::Pushed) => {
                let at = chrono::Utc::now().timestamp_millis();
                if let Err(error) = records::mark_fork_pushed(&db, &request_id, &head, at).await {
                    log::warn!("open {request_id}: push of {head} not stamped: {error}");
                }
            }
            Ok(ForeignPush::Moved { observed }) => {
                return failed(format!(
                    "`{branch}` on the fork moved to {} after acceptance; nothing was pushed. The \
                     card is current; accept again",
                    observed.as_deref().map(short).unwrap_or("<absent>")
                ))
            }
            Err(why) if why.contains("nothing was pushed") => return failed(why),
            Err(why) => return inconclusive(why),
        }
    }

    if let Err(error) =
        records::intend_create(&db, &request_id, &head, &acceptance.attempt_id).await
    {
        return failed(format!(
            "the create could not be recorded ({error}); no pull request was opened and the \
             branch stays on the fork"
        ));
    }
    let body_file = match tempfile::NamedTempFile::new().and_then(|mut file| {
        std::io::Write::write_all(&mut file, card.body.as_bytes()).map(|_| file)
    }) {
        Ok(file) => file,
        Err(error) => {
            return failed(format!(
                "the body could not be staged ({error}); the branch stays on the fork"
            ))
        }
    };
    let created = github::create_pr(upstream.pr_create(
        &accepted.base_ref,
        owner(&repo.origin),
        &branch,
        &accepted.title,
        body_file.path(),
        accepted.draft,
    ))
    .await;
    drop(body_file);

    let listed = github::pulls_for_head(&upstream, owner(&repo.origin), &branch).await;
    match (listed, created) {
        (Ok(listed), created) => match ours(&listed, &accepted) {
            Some(pr) => match record(orch, &db, acceptance, &filing, &accepted, pr).await {
                Ok(()) => done(pr, &accepted),
                Err(why) => inconclusive(format!(
                    "{} opened, but its record was not written: {why}",
                    pr.url
                )),
            },
            None if created.is_err() && listed.is_empty() => failed(format!(
                "{}; no pull request exists from `{}:{branch}`, which stays on the fork for a retry",
                created.err().unwrap_or_default(),
                owner(&repo.origin)
            )),
            None => inconclusive(none_ours(&listed, &accepted)),
        },
        (Err(why), _) => inconclusive(format!(
            "GitHub could not be read back after creating ({why}); whether the pull request \
             exists is not known"
        )),
    }
}

fn done(pr: &HeadPr, accepted: &UpstreamContributionOpen) -> ConsumerReport {
    settled(
        RequestAttemptOutcome::Done,
        json!({
            "phase": "open",
            "prUrl": pr.url,
            "number": pr.number,
            "headSha": accepted.head_sha,
        }),
    )
}

async fn record(
    orch: &Orchestrator,
    db: &LocalDb,
    acceptance: &RequestAcceptance,
    filing: &ContributionFiling,
    accepted: &UpstreamContributionOpen,
    pr: &HeadPr,
) -> Result<(), String> {
    let target = target(filing)?;
    let request_id = acceptance
        .request_ids
        .first()
        .ok_or("the acceptance names no request")?;
    let actor = cairn_common::identity::PrincipalRef::External {
        provider: "github".into(),
        namespace: "user".into(),
        id: accepted.github_account_id.to_string(),
    };
    let observed = json!({"principal": actor, "login": pr.author_login}).to_string();
    let row = records::record_opened(
        db,
        &records::Opened {
            id: uuid::Uuid::new_v4().to_string(),
            project_id: filing.project_id.clone(),
            upstream_full_name: accepted.upstream_full_name.clone(),
            pr_number: pr.number,
            head_repository: accepted.origin_repository.clone(),
            head_ref: accepted.head_branch.clone(),
            base_ref: accepted.base_ref.clone(),
            base_sha_at_open: accepted.base_sha.clone(),
            request_id: request_id.clone(),
            acceptance_id: acceptance.attempt_id.clone(),
            execution_id: filing.execution_id.clone(),
            filing_issue_id: target.issue_id.clone(),
            state: if pr.draft {
                cairn_db::storage::upstream_contributions::ContributionState::Draft
            } else {
                cairn_db::storage::upstream_contributions::ContributionState::Open
            },
            head_sha: accepted.head_sha.clone(),
            title_sha256: accepted.title_sha256.clone(),
            body_sha256: accepted.authorship.body_sha256.clone(),
            credential: CREDENTIAL.into(),
            observed_github_actor: observed,
            sources: target
                .sources
                .iter()
                .map(|source| cairn_db::storage::fork_ledger::Source {
                    fork_commit: source.fork_commit.clone(),
                    issue_id: source.issue_id.clone(),
                })
                .collect(),
            at_ms: chrono::Utc::now().timestamp_millis(),
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    if let Err(error) = crate::upstream_contributions::poll::reference_sources(orch, db, &row).await
    {
        log::warn!("open {}: source issues not referenced yet: {error}", row.id);
    }
    Ok(())
}

pub(crate) async fn verify(
    orch: &Orchestrator,
    context: &AcceptedRequestContext,
    mut report: ConsumerReport,
) -> Result<ConsumerReport, String> {
    let acceptance = context.acceptance();
    let (filing, accepted) = frozen(acceptance)?;
    let (repo, db) = project_repo(orch, &filing).await?;
    let upstream = crate::github::cli::UpstreamRepo::new(&repo.upstream)?;
    if !attempted_create(&db, acceptance, &accepted.head_sha).await? {
        if report.outcome == RequestAttemptOutcome::Done {
            return Err("a Done open names no create this attempt recorded".into());
        }
        return Ok(report);
    }
    let listed =
        github::pulls_for_head(&upstream, owner(&repo.origin), &accepted.head_branch).await;
    match listed {
        Err(why) => {
            report.outcome = RequestAttemptOutcome::Inconclusive;
            if let Value::Object(document) = &mut report.document {
                document.insert(
                    "verification".into(),
                    json!(format!("GitHub could not be read to verify ({why})")),
                );
            }
            Ok(report)
        }
        Ok(listed) => match ours(&listed, accepted) {
            Some(pr) => {
                record(orch, &db, acceptance, &filing, accepted, pr).await?;
                Ok(done(pr, accepted))
            }
            None if listed.is_empty() => {
                if report.outcome == RequestAttemptOutcome::Done {
                    return Err("a Done open names a pull request GitHub does not list".into());
                }
                report.outcome = RequestAttemptOutcome::Failed;
                Ok(report)
            }
            None => {
                report.outcome = RequestAttemptOutcome::Inconclusive;
                if let Value::Object(document) = &mut report.document {
                    document.insert("verification".into(), json!(none_ours(&listed, accepted)));
                }
                Ok(report)
            }
        },
    }
}

#[doc(hidden)]
pub async fn recover_interrupted(orch: &Orchestrator) -> Result<(), String> {
    let adapter = orch.operator_requests.consumer(super::KIND)?;
    let _gate = adapter.exclusion().await;
    let attempts = cairn_db::storage::requests::unresolved_claims(
        &orch.db.local,
        cairn_common::requests::RequestKind::UpstreamContribution,
    )
    .await
    .map_err(|error| error.to_string())?;
    let mut first_error = None;
    for attempt in attempts.into_iter().filter(|attempt| {
        attempt.state == cairn_common::requests::RequestState::Acting
            && attempt.acceptance.upstream_contribution_open.is_some()
    }) {
        let result = async {
            let context = crate::operator_requests::recover_claimed_request(
                orch,
                &attempt.authorization_event_id,
                &attempt.acceptance,
                adapter.clone(),
            )
            .await?;
            let (filing, accepted) = frozen(context.acceptance())?;
            let (repo, _) = project_repo(orch, &filing).await?;
            let upstream = crate::github::cli::UpstreamRepo::new(&repo.upstream)?;
            github::pulls_for_head(&upstream, owner(&repo.origin), &accepted.head_branch)
                .await
                .map_err(|why| format!("GitHub could not be read ({why}); still acting"))?;
            context
                .report(
                    orch,
                    &format!("open-recovered:{}", attempt.id),
                    inconclusive("the runner stopped while this act was running"),
                )
                .await?;
            for id in &context.acceptance().request_ids {
                if let Err(error) = crate::operator_requests::refresh_facts(orch, id).await {
                    log::debug!("open {id}: recovered facts not republished: {error}");
                }
            }
            Ok::<_, String>(())
        }
        .await;
        if let Err(error) = result {
            first_error.get_or_insert(format!("attempt {}: {error}", attempt.id));
        }
    }
    first_error.map_or(Ok(()), Err)
}

async fn release_cut_alone_ref(orch: &Orchestrator, request_id: &str) {
    use cairn_common::requests::RequestState;
    let Ok(Some(request)) =
        cairn_db::storage::requests::get_request(&orch.db.local, request_id).await
    else {
        return;
    };
    if !matches!(
        request.state,
        RequestState::Done
            | RequestState::Declined
            | RequestState::Withdrawn
            | RequestState::Failed
    ) {
        return;
    }
    let Ok(filing) = stored::decode(request.target.as_deref()) else {
        return;
    };
    if filing.act != ContributionAct::Open {
        return;
    }
    let released = async {
        let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &filing.project_id)
            .await
            .map_err(|error| error.to_string())?;
        let store = super::store_for(orch, &db, &filing.project_id).await?;
        super::dependency::release_alone_ref(&store, &filing.execution_id).await
    }
    .await;
    if let Err(error) = released {
        log::warn!(
            "cut-alone ref of {} not released: {error}",
            filing.execution_id
        );
    }
}

#[doc(hidden)]
pub async fn request_settled(
    orch: &Orchestrator,
    request_id: &str,
    outcome: cairn_db::storage::requests::SettlementOutcome,
) -> Result<(), String> {
    use cairn_db::storage::requests::SettlementOutcome;
    release_cut_alone_ref(orch, request_id).await;
    if matches!(outcome, SettlementOutcome::Done) {
        return Ok(());
    }
    let Some(request) = cairn_db::storage::requests::get_request(&orch.db.local, request_id)
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(());
    };
    use cairn_common::requests::RequestState;
    if !matches!(
        request.state,
        RequestState::Declined | RequestState::Withdrawn | RequestState::Failed
    ) {
        return Ok(());
    }
    let Ok(filing) = stored::decode(request.target.as_deref()) else {
        return Ok(());
    };
    if filing.act != ContributionAct::Open {
        return Ok(());
    }
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &filing.project_id)
        .await
        .map_err(|error| error.to_string())?;
    let canonical = request
        .member_request_ids
        .first()
        .cloned()
        .unwrap_or_else(|| request_id.to_string());
    if records::opened_by_request(&db, &canonical)
        .await
        .map_err(|error| error.to_string())?
        .is_some()
    {
        return Ok(());
    }
    let released =
        records::release_fork_pushes(&db, &canonical, chrono::Utc::now().timestamp_millis())
            .await
            .map_err(|error| error.to_string())?;
    if let Some(last) = released
        .iter()
        .rev()
        .find(|push| push.pushed_at_ms.is_some())
    {
        let content = remaining_branch(
            owner(&last.origin_repository),
            &last.head_branch,
            &last.commit,
        );
        for contribution in request.requesters.iter().filter(|c| !c.run_id.is_empty()) {
            if let Err(error) = super::super::delivery::notify_filer(
                orch,
                &contribution.run_id,
                &format!("open-released:{canonical}"),
                &format!(
                    "Operator request {} ended without a pull request. {content}",
                    request.uri
                ),
            )
            .await
            {
                log::warn!("open {canonical}: remaining-branch notice not delivered: {error}");
            }
        }
    }
    crate::upstream_contributions::cut::rearm_contribution_step(orch, &filing.execution_id).await
}

pub(crate) fn remaining_branch(owner: &str, branch: &str, sha: &str) -> String {
    format!(
        "`{owner}:{branch}` remains on the fork at {}; Cairn does not delete it.",
        short(sha)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::requests::{BodySegment, SegmentAuthor, SegmentPart};

    fn accepted() -> UpstreamContributionOpen {
        UpstreamContributionOpen {
            upstream_full_name: "jundot/omlx".into(),
            base_ref: "main".into(),
            base_sha: "a".repeat(40),
            origin_repository: "bleugreen/omlx".into(),
            head_branch: "cairn/12-prefill".into(),
            head_sha: "b".repeat(40),
            head_tree: "c".repeat(40),
            fork_ref_before: None,
            title: "Prefill".into(),
            title_sha256: render::sha256_hex("Prefill"),
            draft: false,
            github_account_id: 42,
            github_login: "bleugreen".into(),
            review_verdict_uri: "cairn://p/omlx/3/1/reviewer/verdict".into(),
            check_observations: vec![],
            contribution_check_observations: Default::default(),
            authorship: ContributionAuthorship {
                body_sha256: "1".repeat(64),
                segments: vec![BodySegment {
                    part: SegmentPart::Field {
                        name: "tldr".into(),
                        required: true,
                    },
                    sha256: "2".repeat(64),
                    author: None,
                }],
            },
            stack: None,
        }
    }

    #[test]
    fn a_dependent_card_is_ready_only_stacked_on_a_dependency_that_stands() {
        use cairn_common::requests::{
            DependencyEvidence as Evidence, DependencyStanding as Standing, StackBinding,
            StackChoice as Choice,
        };
        let mut open = accepted();
        open.authorship.segments[0].author = Some(SegmentAuthor::Supply {
            event_id: "s".into(),
        });
        open.stack = Some(StackBinding {
            depends_on: 12,
            dependency_head: "e".repeat(40),
            review_last: 2,
            choice: Some(Choice::Stack),
            evidence: Evidence::Conflict,
            standing: Standing::Open,
        });
        assert!(refuse_unready(&open).is_ok());
        type Case = (&'static str, fn(&mut StackBinding), Option<&'static str>);
        let cases: Vec<Case> = vec![
            ("no choice", |s| s.choice = None, Some("choose to stack")),
            (
                "parked",
                |s| s.choice = Some(Choice::Wait),
                Some("waits for"),
            ),
            (
                "pending",
                |s| s.evidence = Evidence::Pending,
                Some("have not reported"),
            ),
            (
                "refuted",
                |s| s.evidence = Evidence::Refuted,
                Some("does not depend"),
            ),
            ("verified", |s| s.evidence = Evidence::Verified, None),
            (
                "moved",
                |s| {
                    s.standing = Standing::Moved {
                        head: "f".repeat(40),
                    }
                },
                Some("head moved"),
            ),
            (
                "merged",
                |s| s.standing = Standing::Merged,
                Some("has merged"),
            ),
            (
                "closed",
                |s| s.standing = Standing::Closed,
                Some("without merging"),
            ),
        ];
        for (case, mutate, refused) in cases {
            let mut changed = open.clone();
            mutate(changed.stack.as_mut().unwrap());
            match (refuse_unready(&changed), refused) {
                (Ok(()), None) => {}
                (Err(why), Some(expected)) => {
                    assert!(why.contains(expected), "{case}: {why}");
                    assert!(why.contains("jundot/omlx#12"), "{case}: {why}");
                }
                (ready, _) => panic!("{case}: {ready:?}"),
            }
        }

        let checkout = std::path::Path::new(".");
        assert!(still_stands(&open, &open.clone(), checkout).is_ok());
        let mut longer = open.clone();
        longer.stack.as_mut().unwrap().review_last = 3;
        assert!(still_stands(&open, &longer, checkout)
            .unwrap_err()
            .contains("stacks on"));
        let mut independent = open.clone();
        independent.stack = None;
        assert!(still_stands(&open, &independent, checkout).is_err());
    }

    #[tokio::test]
    async fn same_tree_and_changed_command_do_not_reuse_contribution_observations() {
        let db = cairn_core_base::storage::migrated_test_db("contribution-observations.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                VALUES('p','w','P','proj','/unused',1,1);",
        )
        .await
        .unwrap();
        let suite = "contribution:lint";
        let revision = cairn_config::project_source::ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: "config".into(),
        };
        let key =
            |head: &str, command: &str| contribution_input_hash(head, suite, command, &revision);
        let original = key("head", "lint");
        let unrelated_edit = cairn_config::project_source::ConfigRevision::WorkspaceCommit {
            project_id: "p".into(),
            sha: "another-config".into(),
        };
        assert_eq!(
            original,
            contribution_input_hash("head", suite, "lint", &unrelated_edit)
        );
        let amended = key("amend", "lint");
        let changed = key("head", "lint --all");
        for (id, head, hash, verdict, time) in [
            ("z-red", "head", &original, "failed", 1_i64),
            ("a-green", "head", &original, "passed", 2),
            ("amend-green", "amend", &amended, "passed", 3),
        ] {
            db.execute(
                "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                    environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,
                    ran_at,duration_ms,cadence,output_tail,public_handle,check_semantics_id)
                 VALUES(?1,'p',?2,'same-tree',?3,?4,'env',0,?5,1,1,1,1,?6,1,'manual','',?1,?7)",
                cairn_db::turso::params![
                    id, head, suite, hash.as_str(), verdict, time,
                    cairn_checkenv::check_semantics_identity()
                ],
            )
            .await
            .unwrap();
            let (found, _, passed) = contribution_observation(&db, "p", suite, head, hash)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(found, id);
            assert_eq!(passed, verdict == "passed");
            assert!(contribution_observation(&db, "p", suite, "head", &changed)
                .await
                .unwrap()
                .is_none());
            if head == "head" {
                assert!(contribution_observation(&db, "p", suite, "amend", &amended)
                    .await
                    .unwrap()
                    .is_none());
            }
        }
    }

    #[test]
    fn open_requires_every_contribution_check_and_binds_the_cut_head() {
        let mut open = accepted();
        open.authorship.segments[0].author = Some(SegmentAuthor::Supply {
            event_id: "s".into(),
        });
        open.contribution_check_observations =
            [("lint".into(), None), ("test".into(), None)].into();
        assert!(refuse_unready(&open).unwrap_err().contains("lint"));
        open.contribution_check_observations
            .insert("lint".into(), Some("lint-observation".into()));
        assert!(refuse_unready(&open).unwrap_err().contains("test"));
        open.contribution_check_observations
            .insert("test".into(), Some("test-observation".into()));
        assert!(refuse_unready(&open).is_ok());

        let mut moved = open.clone();
        moved.head_sha = "d".repeat(40);
        assert_eq!(moved.head_tree, open.head_tree);
        assert!(still_stands(&open, &moved, std::path::Path::new("."))
            .unwrap_err()
            .contains("cut branch moved"));

        let revision = cairn_config::project_source::ConfigRevision::WorkspaceCommit {
            project_id: "project".into(),
            sha: "a".repeat(40),
        };
        let key = |head: &str, command: &str| {
            contribution_input_hash(head, "contribution:lint", command, &revision)
        };
        assert_ne!(key(&open.head_sha, "lint"), key(&moved.head_sha, "lint"));
        assert_ne!(
            key(&open.head_sha, "lint"),
            key(&open.head_sha, "lint --all")
        );
    }

    #[test]
    fn a_required_field_left_unwritten_refuses_the_card() {
        let mut open = accepted();
        let why = refuse_unready(&open).unwrap_err();
        assert!(why.contains("`tldr`"), "{why}");
        open.authorship.segments[0].author = Some(SegmentAuthor::Supply {
            event_id: "s".into(),
        });
        assert!(refuse_unready(&open).is_ok());
        open.title = " ".into();
        assert!(refuse_unready(&open).is_err());
    }

    fn pr(head: &str, author: i64) -> HeadPr {
        HeadPr {
            number: 7,
            url: "https://github.com/jundot/omlx/pull/7".into(),
            title: "Prefill".into(),
            body: "Body.\r\n".into(),
            state: "open".into(),
            draft: false,
            merged: false,
            head_sha: head.into(),
            base_ref: "main".into(),
            author_id: author,
            author_login: "bleugreen".into(),
        }
    }

    #[test]
    fn only_the_accepted_act_reconciles() {
        let mut open = accepted();
        open.authorship.body_sha256 = render::sha256_hex("Body.\n");
        assert!(ours(&[pr(&"b".repeat(40), 42)], &open).is_some());
        let mut retitled = pr(&"b".repeat(40), 42);
        retitled.title = "Something else".into();
        assert!(ours(&[retitled], &open).is_none());
        let mut rewritten = pr(&"b".repeat(40), 42);
        rewritten.body = "Another body.".into();
        assert!(ours(&[rewritten], &open).is_none());
        assert!(ours(&[pr(&"e".repeat(40), 42)], &open).is_none());
        assert!(ours(&[pr(&"b".repeat(40), 43)], &open).is_none());
        assert!(ours(&[pr(&"b".repeat(40), 42), pr(&"b".repeat(40), 42)], &open).is_none());
        assert!(ours(&[], &open).is_none());

        let mut elsewhere = pr(&"b".repeat(40), 42);
        elsewhere.base_ref = "release".into();
        assert_eq!(
            unlike(&elsewhere, &open).as_deref(),
            Some("it targets `release`, not `main`")
        );
        let mut drafted = pr(&"b".repeat(40), 42);
        drafted.draft = true;
        assert_eq!(unlike(&drafted, &open).as_deref(), Some("it is a draft"));
        open.draft = true;
        assert_eq!(
            unlike(&pr(&"b".repeat(40), 42), &open).as_deref(),
            Some("it is ready, not a draft")
        );
        assert!(ours(&[drafted], &open).is_some());
        open.draft = false;
        let mut closed = pr(&"b".repeat(40), 42);
        closed.state = "closed".into();
        assert!(ours(&[closed], &open).is_none());
        let mut merged = pr(&"b".repeat(40), 42);
        merged.merged = true;
        assert!(ours(&[merged], &open).is_none());
    }

    #[test]
    fn the_remaining_branch_sentence_names_owner_branch_and_commit() {
        assert_eq!(
            remaining_branch("bleugreen", "cairn/12-prefill", &"f".repeat(40)),
            "`bleugreen:cairn/12-prefill` remains on the fork at ffffffffffff; Cairn does not delete it."
        );
    }
}
