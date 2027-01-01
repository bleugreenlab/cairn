use std::path::Path;
use std::time::Duration;

use cairn_core_base::landing::{Publication, PublicationShape, PullRequestPublication};
use cairn_core_base::storage::LocalDb;
use cairn_db::models::HumanBaseMergePolicyReadState;
use cairn_db::turso::params;

use super::bind;
use super::head_seal::{self, HeadSeal};
use super::transaction::{
    admit_landing_writers, pin_landing, publication_shape, record_accepted_publication,
    unpin_landing, Attempt, Landed, Prospect, Publish, Store, UPSTREAM_MERGE_METHOD,
};
use crate::github::api::{self, MergeAnswer, MergeMethod, MergePullRequest};
use crate::github::credentials::{get_github_credentials, get_owner_repo_for_pr};
use crate::orchestrator::base_branch_sync::{
    fetch_origin_observation_serialized, FetchRecord, Source,
};
use crate::orchestrator::{BranchReservation, JjStoreGuard, Orchestrator, StoreLockClass};
use crate::security::broker::github::{
    app_authority, installation_authority, InstallationAuthority,
};
use cairn_core_base::merge_requests::context::LandingSubject;
use cairn_core_base::merge_requests::landing_journal::{
    attempt_initiator, journal_publication_outcome, journal_pull_request_publication,
    pending_publications, short, MergeAttemptJournal, PendingPublication, PublicationInFlight,
    PublishedLanding,
};
use cairn_core_base::merge_requests::landing_policy::{
    judge_base_merge, load_base_merge_authority, load_stored_base_merge_policy, BaseMergeGate,
    RESERVED_FOR_OPERATOR,
};

const READY_POLLS: usize = 30;
const READY_POLL_PAUSE: Duration = Duration::from_secs(1);
const MERGE_CALLS: usize = 3;

pub(super) struct PullRequestLanding<'a> {
    pub orch: &'a Orchestrator,
    pub subject: &'a LandingSubject,
    pub method: &'a str,
    pub store: &'a Store,
    pub prospect: &'a Prospect,
    pub preview_relevant: Option<bool>,
    pub reservation: &'a BranchReservation,
    pub journal: &'a MergeAttemptJournal<'a>,
}

struct Forge<'a> {
    orch: &'a Orchestrator,
    auth: InstallationAuthority,
    owner: String,
    repo: String,
    number: i32,
    target: &'a str,
    base: &'a str,
    head: &'a str,
    app_login: String,
    db: &'a LocalDb,
    project_id: &'a str,
    attempt_id: &'a str,
}

enum Ready {
    Yes,
    BaseMoved(String),
    No(String),
}

enum Merged {
    Ours(String),
    Outside(String),
    Not(Publish),
}

impl Forge<'_> {
    async fn state(&self) -> Result<api::PullRequestMergeState, String> {
        api::fetch_pr_merge_state(
            &*self.orch.services.http,
            &self.auth,
            &self.owner,
            &self.repo,
            self.number,
        )
        .await
    }

    async fn base_now(&self) -> Result<String, String> {
        api::fetch_branch_head(
            &*self.orch.services.http,
            &self.auth,
            &self.owner,
            &self.repo,
            self.target,
        )
        .await
    }

    // WHY: GitHub's merge pins only the head, and the operator can tighten either merge policy
    // while this waits without the store lock, so every send is admitted here first.
    async fn ready(&self) -> Result<Ready, String> {
        let mut waiting = String::new();
        for poll in 0..READY_POLLS {
            if poll > 0 {
                tokio::time::sleep(READY_POLL_PAUSE).await;
            }
            let state = self.state().await?;
            if state.merged {
                return Ok(Ready::No(format!(
                    "pull request #{} is already merged on GitHub; refresh it so Cairn records \
                     that merge",
                    self.number
                )));
            }
            if state.state != "open" {
                return Ok(Ready::No(format!(
                    "pull request #{} is closed",
                    self.number
                )));
            }
            if !state.targets(self.target) {
                return Ok(Ready::No(format!(
                    "pull request #{} now merges into {} on GitHub, not `{}`; change its base back \
                     first",
                    self.number,
                    state.target_label(),
                    self.target
                )));
            }
            waiting = if state.head.sha != self.head {
                format!(
                    "still shows {}, not {}",
                    short(&state.head.sha),
                    short(self.head)
                )
            } else if state.mergeable.is_none() {
                "is still working out whether it can be merged".to_string()
            } else {
                policy_still_admits(self.db, self.project_id, self.attempt_id).await?;
                let base = self.base_now().await?;
                return Ok(if base == self.base {
                    Ready::Yes
                } else {
                    Ready::BaseMoved(base)
                });
            };
        }
        Ok(Ready::No(format!(
            "GitHub {waiting} for pull request #{}; merge again in a moment",
            self.number
        )))
    }

    async fn merge(&self, method: MergeMethod, title: &str, message: &str) -> Merged {
        let request = MergePullRequest {
            number: self.number,
            head: self.head,
            method,
            title,
            message,
        };
        for call in 1..=MERGE_CALLS {
            let answer = api::merge_pull_request(
                &*self.orch.services.http,
                &self.auth,
                &self.owner,
                &self.repo,
                &request,
            )
            .await;
            let (reason, unknown) = match &answer {
                MergeAnswer::Merged { commit } => return self.answered_merged(commit).await,
                MergeAnswer::NotSent(reason) => {
                    return Merged::Not(Publish::Refused(reason.clone()))
                }
                MergeAnswer::Unknown(reason) => (reason.clone(), true),
                MergeAnswer::HeadMismatch(reason)
                | MergeAnswer::NotMergeable(reason)
                | MergeAnswer::Refused(reason) => (reason.clone(), false),
            };
            let state = match self.state().await {
                Ok(state) => state,
                Err(_) if !unknown => return Merged::Not(Publish::Refused(reason)),
                Err(unread) => {
                    return Merged::Not(Publish::Unknown(format!(
                        "{reason}; the pull request could not be read afterwards ({unread})"
                    )))
                }
            };
            if state.merged {
                return self.attributed(state);
            }
            if unknown {
                return Merged::Not(Publish::Unknown(reason));
            }
            let retry = match &answer {
                MergeAnswer::HeadMismatch(_) => state.head.sha == self.head,
                MergeAnswer::NotMergeable(_) => match self.base_now().await {
                    Ok(base) if base != self.base => return self.target_moved(base),
                    Ok(_) => reason.contains("Base branch was modified"),
                    Err(_) => false,
                },
                _ => false,
            };
            if !retry || call == MERGE_CALLS {
                return Merged::Not(Publish::Refused(reason));
            }
            tokio::time::sleep(READY_POLL_PAUSE).await;
            match self.ready().await {
                Ok(Ready::Yes) => {}
                Ok(Ready::BaseMoved(base)) => return self.target_moved(base),
                Ok(Ready::No(why)) | Err(why) => {
                    return Merged::Not(Publish::Refused(format!("{reason}; then {why}")))
                }
            }
        }
        unreachable!("the last call always answers")
    }

    fn target_moved(&self, base: String) -> Merged {
        Merged::Not(Publish::TargetMoved {
            error: format!(
                "target moved: `{}` is {base}, not the prepared {}; nothing was merged",
                self.target, self.base
            ),
            observed: Some(base),
        })
    }

    // WHY: GitHub also answers 200 for a pull request someone else merged first, so its answer
    // alone never says whose merge landed.
    async fn answered_merged(&self, commit: &str) -> Merged {
        let mut unread = String::new();
        for read in 0..MERGE_CALLS {
            if read > 0 {
                tokio::time::sleep(READY_POLL_PAUSE).await;
            }
            match self.state().await {
                Ok(state) if state.merged && state.merged_by.is_some() => {
                    return self.attributed(state)
                }
                Ok(_) => unread = "it does not show who merged it yet".to_string(),
                Err(error) => unread = error,
            }
        }
        Merged::Not(Publish::Unknown(format!(
            "GitHub answered that the pull request is merged as {commit}, but {unread}"
        )))
    }

    fn attributed(&self, state: api::PullRequestMergeState) -> Merged {
        let elsewhere = (!state.targets(self.target)).then(|| state.target_label());
        let Some(commit) = state.merge_commit_sha else {
            return Merged::Not(Publish::Unknown(
                "GitHub shows the pull request merged but names no merge commit".to_string(),
            ));
        };
        if let Some(elsewhere) = elsewhere {
            return Merged::Outside(format!(
                "its base was changed on GitHub, which merged pull request #{} into {elsewhere} as \
                 {}, so `{}` never received it",
                self.number,
                short(&commit),
                self.target
            ));
        }
        let by = state.merged_by.map(|user| user.login);
        if state.head.sha == self.head && by.as_deref() == Some(self.app_login.as_str()) {
            return Merged::Ours(commit);
        }
        Merged::Outside(format!(
            "{} merged pull request #{} on GitHub as {} first. Refresh the pull request so Cairn \
             records that merge",
            by.as_deref().unwrap_or("someone GitHub does not name"),
            self.number,
            short(&commit)
        ))
    }
}

pub async fn app_login(orch: &Orchestrator) -> Result<String, String> {
    let db = &orch.db.local;
    let slug = match get_github_credentials(db).await?.app_slug {
        Some(slug) => slug,
        None => api::fetch_app_slug(&*orch.services.http, &app_authority(db).await?)
            .await
            .map_err(|error| format!("GitHub did not name Cairn's App ({error})"))?,
    };
    Ok(format!("{slug}[bot]"))
}

async fn policy_still_admits(
    db: &LocalDb,
    project_id: &str,
    attempt_id: &str,
) -> Result<(), String> {
    let stored = load_stored_base_merge_policy(db, project_id).await?;
    let authority = load_base_merge_authority(db, project_id).await?;
    let merged_by = attempt_initiator(db, attempt_id, "landing-recheck").await?;
    match judge_base_merge(
        &HumanBaseMergePolicyReadState::from_stored(&stored),
        authority,
        merged_by.as_ref(),
        true,
    ) {
        BaseMergeGate::Disabled | BaseMergeGate::NotApplicable => Ok(()),
        BaseMergeGate::Unavailable(refusal) => Err(refusal),
        BaseMergeGate::ReservedForOperator => Err(RESERVED_FOR_OPERATOR.to_string()),
        BaseMergeGate::RequiresHumanApproval { .. } => Err(
            "this project requires phone approval for merges into its base branch; merge again to \
             ask for it"
                .to_string(),
        ),
    }
}

pub enum PullRequestMerge {
    Ours(String),
    NotOurs(String),
    Unmerged(String),
    MovedTo(String),
    TargetNotHeld,
}

pub async fn attribute_pull_request_merge(
    orch: &Orchestrator,
    repo_path: &str,
    pending: &PendingPublication,
    merge: &PullRequestPublication,
) -> Result<PullRequestMerge, String> {
    let target = pending.publication.target_branch.as_str();
    let (owner, repo) = get_owner_repo_for_pr(&merge.url, repo_path)?;
    let auth = installation_authority(&orch.db.local, &owner).await?;
    let http = &*orch.services.http;
    let state = api::fetch_pr_merge_state(http, &auth, &owner, &repo, merge.number).await?;
    if !state.merged {
        return Ok(if state.state == "closed" {
            PullRequestMerge::NotOurs("the pull request was closed without merging".into())
        } else if state.head.sha != merge.head {
            PullRequestMerge::MovedTo(state.head.sha)
        } else {
            PullRequestMerge::Unmerged("the pull request has not merged".into())
        });
    }
    if !state.targets(target) {
        return Ok(PullRequestMerge::NotOurs(format!(
            "GitHub merged the pull request into {}, not `{target}`",
            state.target_label()
        )));
    }
    if !merge.merged {
        let by = state.merged_by.map(|user| user.login);
        let app = app_login(orch).await?;
        if by.as_deref() != Some(app.as_str()) {
            return Ok(PullRequestMerge::NotOurs(format!(
                "{} merged the pull request on GitHub",
                by.as_deref().unwrap_or("someone GitHub does not name")
            )));
        }
    }
    let commit = state
        .merge_commit_sha
        .ok_or_else(|| "GitHub names no merge commit".to_string())?;
    if !merge.merged && state.head.sha != merge.head {
        let shape = api::fetch_commit_shape(http, &auth, &owner, &repo, &commit).await?;
        let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &pending.project_id)
            .await
            .map_err(|error| error.to_string())?;
        let seals =
            head_seal::recorded(&db, &pending.project_id, &pending.publication.source_branch)
                .await?;
        let landed = super::lost_merge::lost_head_landed(
            orch,
            repo_path,
            pending,
            merge,
            &state.head.sha,
            &commit,
            &shape,
            &seals,
        )?;
        let Some(landed) = landed else {
            return Ok(PullRequestMerge::TargetNotHeld);
        };
        if !landed {
            return Ok(PullRequestMerge::NotOurs(format!(
                "GitHub merged {}, a head this attempt never sent",
                short(&state.head.sha)
            )));
        }
    }
    Ok(PullRequestMerge::Ours(commit))
}

// WHY: a fetch attributes the landings it brings, so attribution itself never fetches.
pub async fn attribute_with_target(
    orch: &Orchestrator,
    repo_path: &str,
    pending: &PendingPublication,
    merge: &PullRequestPublication,
) -> Result<PullRequestMerge, String> {
    let merged = attribute_pull_request_merge(orch, repo_path, pending, merge).await?;
    if !matches!(merged, PullRequestMerge::TargetNotHeld) {
        return Ok(merged);
    }
    fetch_origin_observation_serialized(
        orch,
        Path::new(repo_path),
        &pending.publication.target_branch,
        FetchRecord {
            project_id: &pending.project_id,
            source: Source::Fetch,
        },
    )
    .await?;
    attribute_pull_request_merge(orch, repo_path, pending, merge).await
}

fn landing_pins(repo_path: &Path) -> Result<Vec<String>, String> {
    let prefix = super::transaction::landing_pin_ref("");
    let pins = crate::env::git()
        .args(["for-each-ref", "--format=%(refname)", &prefix])
        .current_dir(repo_path)
        .output()
        .map_err(|error| format!("landing pins could not be read: {error}"))?;
    if !pins.status.success() {
        return Err(format!(
            "landing pins could not be read: {}",
            String::from_utf8_lossy(&pins.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&pins.stdout)
        .lines()
        .filter_map(|pin| pin.strip_prefix(&prefix))
        .map(str::to_string)
        .collect())
}

pub(crate) fn has_landing_pins(orch: &Orchestrator, repo_path: &Path) -> Result<bool, String> {
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    Ok(cairn_core_base::jj::is_jj_dir(&store) && !landing_pins(repo_path)?.is_empty())
}

// WHY: once a landing is left unsettled nothing reserves its target, so an ordinary fetch can bring
// GitHub's merge before recovery runs. An equal parent and tree cannot tell two landings apart, so
// a link is written only for the attempt the journal or GitHub names.
pub(crate) async fn link_pending_landings(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &Path,
    target: &str,
    tip: &str,
) -> Result<(), String> {
    let pins = landing_pins(repo_path)?;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let repo = repo_path.to_string_lossy();
    for pending in pending_publications(&db, None).await? {
        let publication = &pending.publication;
        let Some(merge) = pending.pull_request.as_ref().filter(|_| {
            pending.project_id == project_id
                && publication.target_branch == target
                && publication.shape == PublicationShape::Squash
                && pins.contains(&pending.attempt_id)
        }) else {
            continue;
        };
        let base = publication.expected_old.as_str();
        let Some(landed) = cairn_core_base::jj::first_commit_above(&jj, &store, base, tip)? else {
            continue;
        };
        let shape = cairn_core_base::jj::git_commit_shape(&jj, &store, &landed)?;
        if shape.parents != [base]
            || shape.tree != publication.landing_tree
            || cairn_core_base::jj::has_landed_receipts(&jj, &store, &landed)?
        {
            continue;
        }
        let ours = if merge.merged {
            publication.landing_commit == landed
        } else {
            let merged = attribute_pull_request_merge(orch, &repo, &pending, merge)
                .await
                .map_err(|error| {
                    format!(
                        "{landed} may be Cairn's unsettled merge of pull request #{}, and GitHub \
                         could not say whose it is ({error})",
                        merge.number
                    )
                })?;
            if matches!(merged, PullRequestMerge::TargetNotHeld) {
                return Err(format!(
                    "{landed} may be Cairn's unsettled merge of pull request #{}, and its base is \
                     not in the store",
                    merge.number
                ));
            }
            matches!(merged, PullRequestMerge::Ours(commit) if commit == landed)
        };
        if ours {
            link_pinned_receipts(&jj, &store, &repo, &pending.attempt_id, &landed)?;
        }
    }
    Ok(())
}

pub async fn adopt_recovered_merge(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &str,
    target: &str,
    attempt_id: &str,
    commit: &str,
) -> Result<(), String> {
    use crate::orchestrator::base_branch_sync::sync;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(repo_path));
    if !cairn_core_base::jj::is_jj_dir(&store) {
        sync(orch, project_id, target).await;
        return Ok(());
    }
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    // WHY: the sync publishes the new target to everything cut from it, so the receipts that work
    // needs are linked first, from a fetch the store does not import.
    fetch_origin_observation_serialized(
        orch,
        Path::new(repo_path),
        target,
        FetchRecord {
            project_id,
            source: Source::Fetch,
        },
    )
    .await?;
    link_pinned_receipts(&jj, &store, repo_path, attempt_id, commit)?;
    sync(orch, project_id, target).await;
    let why = orch
        .base_branch_sync
        .snapshot(project_id, target)
        .and_then(|state| state.last_error)
        .map(|error| format!("; its last sync failed: {}", error.message))
        .unwrap_or_default();
    let held = cairn_core_base::jj::revset_commit_checked(
        &jj,
        &store,
        &format!(
            "{commit} & ::(bookmarks(exact:{target:?}) | \
             remote_bookmarks(exact:{target:?}, exact:\"origin\"))"
        ),
    )
    .map_err(|error| format!("GitHub's merge {commit} is not in the store yet ({error}){why}"))?;
    if held.is_none() {
        return Err(format!(
            "the store's `{target}` does not hold GitHub's merge {commit} yet{why}"
        ));
    }
    Ok(())
}

fn link_pinned_receipts(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    repo_path: &str,
    attempt_id: &str,
    commit: &str,
) -> Result<(), String> {
    let pin = super::transaction::landing_pin_ref(attempt_id);
    let pinned = crate::env::git()
        .args(["rev-parse", "--verify", "--quiet", &pin])
        .current_dir(repo_path)
        .output()
        .map_err(|error| format!("the landing's pin could not be read: {error}"))?;
    if !pinned.status.success() {
        return Ok(());
    }
    let validated = String::from_utf8_lossy(&pinned.stdout).trim().to_string();
    cairn_core_base::jj::link_landed_receipts(jj, store, commit, &validated)
        .map(|_| ())
        .map_err(|error| format!("{commit} could not be linked to its receipts: {error}"))
}

fn commit_title(title: &str, number: i32) -> String {
    let suffix = format!("(#{number})");
    if title.trim_end().ends_with(&suffix) {
        title.trim_end().to_string()
    } else {
        format!("{} {suffix}", title.trim_end())
    }
}

async fn commit_message(db: &LocalDb, mr_id: Option<&str>) -> Result<String, String> {
    db.query_opt_text(
        "SELECT COALESCE(body, '') FROM merge_requests WHERE id = ?1",
        params![mr_id.unwrap_or_default().to_string()],
    )
    .await
    .map(Option::unwrap_or_default)
    .map_err(|error| format!("the pull request's description is unreadable: {error}"))
}

async fn sealed_head(
    landing: &PullRequestLanding<'_>,
    db: &LocalDb,
    on_origin: Option<&str>,
) -> Result<String, String> {
    let PullRequestLanding {
        subject,
        store,
        prospect,
        ..
    } = landing;
    let source = prospect.prepared.head_after.as_str();
    let (project, branch) = (subject.project_id.as_str(), subject.source_branch.as_str());
    let merges = landing.method == UPSTREAM_MERGE_METHOD;
    let tree = prospect.merge.tree_hash.as_str();
    let seals = head_seal::recorded(db, project, branch).await?;
    let reusable = seals.iter().find(|seal| {
        Some(seal.sealed_head.as_str()) == on_origin
            && !head_seal::is_retired(&seals, &seal.sealed_head)
            && seal.source_head == source
            && seal.base_commit == prospect.prepared.base_commit
            && seal.tree == tree
    });
    if let Some(seal) = reusable {
        return Ok(seal.sealed_head.clone());
    }
    let plain = !merges && prospect.plan.edits.is_empty();
    if plain && !head_seal::is_retired(&seals, source) {
        return Ok(source.to_string());
    }
    let mut sealed = if plain {
        source.to_string()
    } else if merges {
        prospect.merge.commit_id.clone()
    } else {
        let edits = prospect
            .plan
            .edits
            .iter()
            .map(bind::FileEdit::landing_tree_edit)
            .collect::<Vec<_>>();
        let candidate = cairn_core_base::jj::compute_default_landing(
            &store.jj,
            &store.path,
            branch,
            source,
            &prospect.prepared.base_commit,
            &prospect.plan.commit_message(),
            cairn_core_base::jj::DetachedShape::Head,
            &edits,
        )?;
        let sealed_tree = cairn_core_base::jj::sealed_tree_hash_via_git(
            &store.jj.at_operation(&candidate.operation),
            &store.path,
            &candidate.commit,
        )?;
        if sealed_tree != tree {
            return Err(format!(
                "the head sealed for GitHub has tree {sealed_tree}, not the validated {tree}"
            ));
        }
        candidate.commit
    };
    // WHY: a lost merge pinned to a retired head could land if the pull request took it back.
    let mut retires_head = None;
    if head_seal::is_retired(&seals, &sealed) {
        let fresh = cairn_core_base::jj::write_empty_child(
            &store.jj,
            &store.path,
            &sealed,
            "Merge again after an unconfirmed merge",
        )?;
        retires_head = Some(std::mem::replace(&mut sealed, fresh));
    }
    head_seal::record(
        db,
        project,
        branch,
        &HeadSeal {
            sealed_head: sealed.clone(),
            source_head: source.to_string(),
            base_commit: prospect.prepared.base_commit.clone(),
            tree: tree.to_string(),
            retires_head,
        },
    )
    .await?;
    Ok(sealed)
}

async fn push_head(
    landing: &PullRequestLanding<'_>,
    db: &LocalDb,
    on_origin: Option<String>,
    head: &str,
) -> Result<(), String> {
    use cairn_core_base::jj::LeasedPushError;
    let PullRequestLanding {
        orch,
        subject,
        store,
        prospect,
        reservation,
        ..
    } = landing;
    let branch = subject.source_branch.as_str();
    let source = prospect.prepared.head_after.as_str();
    let send = |lease: Option<String>| {
        let (jj, path) = (store.jj.clone(), store.path.clone());
        let (branch, source, sealed) = (branch.to_string(), source.to_string(), head.to_string());
        async move {
            tokio::task::spawn_blocking(move || {
                cairn_core_base::jj::push_sealed_head_unrecorded(
                    &jj,
                    &path,
                    &branch,
                    lease.as_deref(),
                    &source,
                    &sealed,
                )
            })
            .await
            .unwrap_or_else(|error| {
                Err(LeasedPushError::Unknown(format!(
                    "the push worker did not finish: {error}"
                )))
            })
        }
    };
    let mut sent = send(on_origin).await;
    if let Err(LeasedPushError::SourceMoved {
        observed: Some(observed),
        ..
    }) = &sent
    {
        // WHY: a seal pushed by an attempt that stopped before recording it is still Cairn's own.
        let ours = observed == source
            || head_seal::source_of(db, &subject.project_id, branch, observed)
                .await?
                .is_some();
        if ours {
            let lease = observed.clone();
            sent = send(Some(lease)).await;
        }
    }
    let accepted = sent.map_err(|error| {
        format!("its prepared head did not reach `{branch}` on origin: {error}")
    })?;
    let guard = orch
        .acquire_jj_store_lock(
            &store.path,
            StoreLockClass::Foreground,
            format!("record the prepared head of {branch}"),
        )
        .await;
    admit_landing_writers(orch, &guard, reservation, subject).await?;
    guard.blocking_phase("record the prepared head", || {
        cairn_core_base::jj::in_place_blocking(|| {
            if head == source {
                cairn_core_base::jj::record_leased_push(&store.jj, &store.path, &accepted)
            } else {
                cairn_core_base::jj::record_origin_observation(
                    &store.jj,
                    &store.path,
                    branch,
                    head,
                    source,
                )
            }
        })
    })
}

pub(super) async fn land(
    landing: PullRequestLanding<'_>,
    guard: JjStoreGuard,
) -> Result<Attempt, String> {
    let PullRequestLanding {
        orch,
        subject,
        method,
        store,
        prospect,
        preview_relevant,
        journal,
        ..
    } = landing;
    let (source, target) = (
        subject.source_branch.as_str(),
        subject.target_branch.as_str(),
    );
    let refused = |why: String| {
        format!("Refusing to merge `{source}` into `{target}`: {why}. Nothing was merged.")
    };
    let Some(pull_request) = subject.pull_request.as_ref() else {
        return Err(refused(
            "it has no pull request on GitHub to merge; publish it first".to_string(),
        ));
    };
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &subject.project_id)
        .await
        .map_err(|error| refused(format!("the project's database is unavailable: {error}")))?;
    let base = prospect.prepared.base_commit.as_str();
    let validated = prospect.merge.commit_id.as_str();

    let on_origin = cairn_core_base::jj::read_local_branch_state(&store.path, source)
        .map_err(refused)?
        .origin;
    let head = sealed_head(&landing, &db, on_origin.as_deref())
        .await
        .map_err(refused)?;
    // WHY: Neither the push nor any call to GitHub may hold the store lock.
    drop(guard);
    if on_origin.as_deref() != Some(head.as_str()) {
        push_head(&landing, &db, on_origin, &head)
            .await
            .map_err(refused)?;
    }

    let (owner, repo) =
        get_owner_repo_for_pr(&pull_request.url, &subject.repo_path).map_err(refused)?;
    let forge = Forge {
        auth: installation_authority(&orch.db.local, &owner)
            .await
            .map_err(refused)?,
        app_login: app_login(orch).await.map_err(refused)?,
        db: &db,
        project_id: &subject.project_id,
        attempt_id: journal.attempt_id,
        orch,
        owner,
        repo,
        number: pull_request.number,
        target,
        base,
        head: &head,
    };
    match forge.ready().await.map_err(refused)? {
        Ready::Yes => {}
        Ready::BaseMoved(now) => {
            log::info!(
                "landing: origin's `{target}` is {now}, not the prepared {base}; preparing again"
            );
            return Ok(Attempt::OriginMoved);
        }
        Ready::No(why) => return Err(refused(why)),
    }
    let message = commit_message(&db, subject.merge_request_id())
        .await
        .map_err(refused)?;
    let title = commit_title(&subject.title, pull_request.number);
    let merge_method = if method == UPSTREAM_MERGE_METHOD {
        MergeMethod::Merge
    } else {
        MergeMethod::Squash
    };

    let intent = Publication {
        target_branch: target.to_string(),
        expected_old: base.to_string(),
        target_before: base.to_string(),
        landing_commit: validated.to_string(),
        landing_tree: prospect.merge.tree_hash.clone(),
        source_branch: source.to_string(),
        source_before: prospect.prepared.head_after.clone(),
        source_after: validated.to_string(),
        shape: publication_shape(method),
        merge_parent: prospect.upstream_parent.clone(),
    };
    let published_as = |merged: bool| PullRequestPublication {
        number: pull_request.number,
        url: pull_request.url.clone(),
        head: head.clone(),
        merged,
    };
    let repo_path = subject.repo_path.as_str();
    let driving = PublicationInFlight::enter(&db, journal.attempt_id).map_err(refused)?;
    pin_landing(repo_path, journal.attempt_id, validated)?;
    if let Err(error) = journal_pull_request_publication(
        &db,
        journal,
        &intent,
        published_as(false),
        preview_relevant,
    )
    .await
    {
        unpin_landing(repo_path, journal.attempt_id);
        return Err(refused(format!(
            "the merge could not be journaled before it was sent ({error})"
        )));
    }

    let publishing = cairn_core_base::merge_requests::merge_metrics::time(
        cairn_core_base::merge_requests::merge_metrics::Phase::Publish,
    );
    #[cfg(any(test, feature = "test-utils"))]
    {
        let path = store.path.clone();
        let _ = tokio::task::spawn_blocking(move || {
            super::transaction::publication_barrier::reached(&path)
        })
        .await;
    }
    let merged = forge.merge(merge_method, &title, &message).await;
    drop(publishing);
    let commit = match merged {
        Merged::Ours(commit) => commit,
        Merged::Not(publish) => {
            let unknown = match &publish {
                Publish::Unknown(error) => Some(super::lost_merge::unknown_merge(
                    source,
                    target,
                    pull_request.number,
                    error,
                )),
                _ => None,
            };
            let Ok(settled) = publish.unaccepted(source, target, validated) else {
                unreachable!("an unmerged answer is never an acceptance")
            };
            if !settled.keeps_pin {
                unpin_landing(repo_path, journal.attempt_id);
            }
            if let Err(error) =
                journal_publication_outcome(&db, journal, &intent, &settled.outcome).await
            {
                log::warn!("landing: the merge's outcome was not journaled: {error}");
            }
            return unknown.map_or(settled.result, Err);
        }
        Merged::Outside(why) => {
            unpin_landing(repo_path, journal.attempt_id);
            if let Err(error) = journal_publication_outcome(
                &db,
                journal,
                &intent,
                &cairn_core_base::merge_requests::landing_journal::PublicationOutcome::Refused(
                    why.clone(),
                ),
            )
            .await
            {
                log::warn!("landing: the merge's outcome was not journaled: {error}");
            }
            return Err(format!(
                "Cairn did not merge `{source}` into `{target}`: {why}."
            ));
        }
    };

    let publication = Publication {
        landing_commit: commit.clone(),
        source_after: commit.clone(),
        ..intent
    };
    let journaled = journal_pull_request_publication(
        &db,
        journal,
        &publication,
        published_as(true),
        preview_relevant,
    )
    .await
    .err()
    .map(|error| format!("GitHub's merge commit was not journaled: {error}"));
    let (recorded, notice) = record_merge(&landing, &publication, validated, &head).await;
    let recording_pending = match (journaled, recorded) {
        (Some(journaled), Some(recorded)) => Some(format!("{journaled}; {recorded}")),
        (journaled, recorded) => journaled.or(recorded),
    };
    // WHY: recovery reads the validated commit back from the pin to link its receipts.
    if recording_pending.is_none() {
        unpin_landing(repo_path, journal.attempt_id);
    }
    if let Some(error) = &recording_pending {
        log::warn!(
            "landing: GitHub merged {commit} into `{target}`, but recording it did not complete: \
             {error}"
        );
    }
    Ok(Attempt::Landed(Box::new(Landed {
        commit: Some(commit),
        published: Some(PublishedLanding {
            publication,
            attempt_id: journal.attempt_id.to_string(),
            recording_pending,
            _driving: driving,
        }),
        notice,
    })))
}

async fn record_merge(
    landing: &PullRequestLanding<'_>,
    publication: &Publication,
    validated: &str,
    head: &str,
) -> (Option<String>, Option<String>) {
    let PullRequestLanding {
        orch,
        subject,
        store,
        reservation,
        ..
    } = landing;
    let commit = publication.landing_commit.as_str();
    let observed = fetch_origin_observation_serialized(
        orch,
        Path::new(&subject.repo_path),
        &subject.target_branch,
        FetchRecord {
            project_id: &subject.project_id,
            source: Source::Fetch,
        },
    )
    .await;
    let observed = match observed {
        Ok(Some(observed)) => observed,
        Ok(None) => return (Some("origin has no target branch".to_string()), None),
        Err(error) => return (Some(error), None),
    };
    let guard = orch
        .acquire_jj_store_lock(
            &store.path,
            StoreLockClass::Foreground,
            format!("record GitHub's merge of {}", subject.source_branch),
        )
        .await;
    let expected_parents = if landing.method == UPSTREAM_MERGE_METHOD {
        vec![publication.expected_old.clone(), head.to_string()]
    } else {
        vec![publication.expected_old.clone()]
    };
    let notice = match cairn_core_base::jj::git_commit_shape(&store.jj, &store.path, commit) {
        Ok(shape)
            if shape.parents == expected_parents && shape.tree == publication.landing_tree =>
        {
            None
        }
        Ok(shape) => Some(format!(
            "`{}` moved just before GitHub merged this, so {} landed on {} instead of the \
             validated {}. Its combined result was not validated: check the target's build, and \
             any migration or protocol number this landing bound.",
            subject.target_branch,
            short(commit),
            shape
                .parents
                .first()
                .map_or("no parent", |parent| short(parent)),
            short(&publication.expected_old),
        )),
        Err(error) => return (Some(error), None),
    };
    if notice.is_none() && landing.method != UPSTREAM_MERGE_METHOD {
        if let Err(error) =
            cairn_core_base::jj::link_landed_receipts(&store.jj, &store.path, commit, validated)
        {
            return (
                Some(format!(
                    "{commit} could not be linked to its receipts: {error}"
                )),
                None,
            );
        }
    }
    let heads = cairn_core_base::jj::AcceptedHeads {
        refs: vec![cairn_core_base::jj::AcceptedRef {
            branch: publication.target_branch.clone(),
            expected_old: Some(publication.expected_old.clone()),
            commit: Some(commit.to_string()),
        }],
    };
    let recorded = record_accepted_publication(
        orch,
        store,
        subject,
        &guard,
        reservation,
        publication,
        &heads,
        Ok(observed == commit),
    )
    .await;
    (recorded, notice)
}

#[cfg(test)]
mod tests {
    use super::commit_title;

    #[test]
    fn the_merge_title_names_its_pull_request_once() {
        assert_eq!(commit_title("Fix it", 7), "Fix it (#7)");
        assert_eq!(commit_title("Fix it (#7) ", 7), "Fix it (#7)");
        assert_eq!(commit_title("Fix it (#6)", 7), "Fix it (#6) (#7)");
    }
}
