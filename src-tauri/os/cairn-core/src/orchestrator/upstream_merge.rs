use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::notifications::{ExpectedRelease, Hold, HoldSource, HOLDS_TABLE, RECENT_WINDOW_SECS};
use crate::orchestrator::landing::transaction::{RequestLandingError, SyncShape};
use crate::orchestrator::upstream_sync::{UpstreamSyncRegistry, UPSTREAM_REMOTE};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_platform::stack::off_frame;

const HOLD_SOURCE: &str = "upstream-sync";

pub const SYNC_ISSUE_LABEL: &str = "upstream-sync";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum Blocked {
    Conflicted,
    Unrelated,
    Policy,
    Failed,
}

impl Blocked {
    #[doc(hidden)]
    pub fn as_str(self) -> &'static str {
        match self {
            Blocked::Conflicted => "conflicted",
            Blocked::Unrelated => "unrelated",
            Blocked::Policy => "policy",
            Blocked::Failed => "failed",
        }
    }

    #[doc(hidden)]
    pub fn settles_its_pair(state: &str, can_land: bool) -> bool {
        match state {
            "conflicted" | "unrelated" => true,
            "policy" => !can_land,
            _ => false,
        }
    }
}

pub(crate) type SyncAdmission = tokio::sync::OwnedMutexGuard<()>;

// WHY: the landing takes this gate before the store lock, the order every holder of the
// gate takes them in.
pub(crate) async fn admit_publication(
    orch: &Orchestrator,
    project_id: &str,
    sync: &cairn_core_base::merge_requests::context::UpstreamSyncLanding,
) -> Result<SyncAdmission, String> {
    #[cfg(any(test, feature = "test-utils"))]
    admission_barrier::reached(project_id);
    let guard = orch.upstream_sync.gate(project_id).lock_owned().await;
    let refused = |why: &str| {
        format!(
            "Refusing to publish upstream sync {}: {why}. Nothing was pushed.",
            sync.attempt_id
        )
    };
    if orch.upstream_sync.generation(project_id) != sync.generation {
        return Err(refused(
            "an upstream switch changed after the sync was sealed",
        ));
    }
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| refused(&format!("the project's database is unavailable: {error}")))?;
    match load_consent(&db, project_id).await {
        None => Err(refused("automatic sync with upstream is off")),
        Some(consent) if !consent.can_land => Err(refused(POLICY_REASON)),
        Some(_) => Ok(guard),
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod admission_barrier {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    type Hook = Box<dyn FnMut() + Send>;

    fn hooks() -> &'static Mutex<HashMap<String, Hook>> {
        static HOOKS: OnceLock<Mutex<HashMap<String, Hook>>> = OnceLock::new();
        HOOKS.get_or_init(Default::default)
    }

    pub fn set(project_id: &str, hook: impl FnMut() + Send + 'static) {
        hooks()
            .lock()
            .unwrap()
            .insert(project_id.to_string(), Box::new(hook));
    }

    pub fn clear(project_id: &str) {
        hooks().lock().unwrap().remove(project_id);
    }

    pub(super) fn reached(project_id: &str) {
        if let Some(hook) = hooks().lock().unwrap().get_mut(project_id) {
            hook();
        }
    }
}

const POLICY_REASON: &str = "the project requires provably-human approval to merge into its base \
                             branch, and an automatic upstream sync never takes that ceremony";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncStatus {
    pub state: &'static str,
    pub reason: Option<String>,
    pub issue_uri: Option<String>,
    pub last_synced_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
struct HoldView {
    id: String,
    reason: String,
    issue_uri: Option<String>,
    opened_at: i64,
    released_at: Option<i64>,
}

#[derive(Default)]
pub(crate) struct SyncRegistry {
    in_flight: Mutex<HashSet<String>>,
    rerun: Mutex<HashSet<String>>,
    attempted: Mutex<HashMap<String, (String, String, bool)>>,
    holds: Mutex<HashMap<String, HoldView>>,
    last_synced: Mutex<HashMap<String, DateTime<Utc>>>,
}

impl SyncRegistry {
    fn begin_or_rerun(&self, project_id: &str) -> bool {
        let mut in_flight = self.in_flight.lock().unwrap();
        if in_flight.insert(project_id.to_string()) {
            return true;
        }
        self.rerun.lock().unwrap().insert(project_id.to_string());
        false
    }

    fn rerun_or_end(&self, project_id: &str) -> bool {
        let mut in_flight = self.in_flight.lock().unwrap();
        if self.rerun.lock().unwrap().remove(project_id) {
            return true;
        }
        in_flight.remove(project_id);
        false
    }

    fn syncing(&self, project_id: &str) -> bool {
        self.in_flight.lock().unwrap().contains(project_id)
    }

    fn claim_pair(&self, project_id: &str, pair: (&str, &str), can_land: bool) -> bool {
        let mut attempted = self.attempted.lock().unwrap();
        if attempted
            .get(project_id)
            .is_some_and(|(fork, upstream, landable)| {
                (fork.as_str(), upstream.as_str(), *landable) == (pair.0, pair.1, can_land)
            })
        {
            return false;
        }
        attempted.insert(
            project_id.to_string(),
            (pair.0.to_string(), pair.1.to_string(), can_land),
        );
        true
    }

    fn forget_pair(&self, project_id: &str) {
        self.attempted.lock().unwrap().remove(project_id);
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl UpstreamSyncRegistry {
    pub fn sync_forget_for_test(&self, project_id: &str) {
        self.sync.forget_pair(project_id);
    }

    pub fn sync_in_flight_for_test(&self, project_id: &str) -> bool {
        self.sync.syncing(project_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct Consent {
    #[doc(hidden)]
    pub key: String,
    #[doc(hidden)]
    pub repo: PathBuf,
    #[doc(hidden)]
    pub full_name: String,
    #[doc(hidden)]
    pub branch: String,
    #[doc(hidden)]
    pub can_land: bool,
}

async fn load_consent(db: &LocalDb, project_id: &str) -> Option<Consent> {
    let project = cairn_core_base::projects::crud::get_db(db, project_id)
        .await
        .ok()
        .flatten()?;
    if !project.upstream_tracking || !project.upstream_auto_sync || project.repo_path.is_empty() {
        return None;
    }
    Some(Consent {
        can_land: policy_lets_sync_land(&project.human_base_merge_policy),
        key: project.key,
        repo: PathBuf::from(project.repo_path),
        full_name: project.upstream_full_name?,
        branch: project.upstream_default_branch?,
    })
}

#[doc(hidden)]
pub fn policy_lets_sync_land(stored: &str) -> bool {
    use cairn_db::models::{HumanBaseMergePolicyReadState, HumanBaseMergePolicyState};
    matches!(
        HumanBaseMergePolicyReadState::from_stored(stored),
        HumanBaseMergePolicyReadState::Available { policy }
            if policy.state == HumanBaseMergePolicyState::Disabled
    )
}

fn short(oid: &str) -> &str {
    &oid[..oid.len().min(12)]
}

fn now_secs() -> i64 {
    Utc::now().timestamp()
}

pub(crate) fn spawn_attempt(orch: &Orchestrator, db: &Arc<LocalDb>, project_id: &str) {
    if !orch.upstream_sync.sync.begin_or_rerun(project_id) {
        return;
    }
    let (orch, db, project_id) = (orch.clone(), db.clone(), project_id.to_string());
    cairn_common::task::spawn(async move {
        struct Syncing(Arc<UpstreamSyncRegistry>, String, bool);
        impl Drop for Syncing {
            fn drop(&mut self) {
                if !self.2 {
                    self.0.sync.in_flight.lock().unwrap().remove(&self.1);
                }
            }
        }
        let mut syncing = Syncing(orch.upstream_sync.clone(), project_id.clone(), false);
        loop {
            if let Err(error) = attempt(&orch, &db, &project_id).await {
                log::warn!("upstream sync of project {project_id}: {error}");
            }
            if !orch.upstream_sync.sync.rerun_or_end(&project_id) {
                syncing.2 = true;
                break;
            }
        }
    });
}

enum Attempted {
    Done,
    Again,
}

pub async fn attempt(orch: &Orchestrator, db: &LocalDb, project_id: &str) -> Result<(), String> {
    for _ in 0..2 {
        if let Attempted::Done = off_frame(|| attempt_once(orch, db, project_id)).await? {
            break;
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Relation {
    Current,
    Behind,
    Diverged,
    Unrelated,
}

enum Unsealed {
    Moved,
    Conflicted(Vec<String>),
}

async fn attempt_once(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
) -> Result<Attempted, String> {
    let registry = &orch.upstream_sync;
    let Some(consent) = load_consent(db, project_id).await else {
        return Ok(Attempted::Done);
    };
    let Some(default) = crate::orchestrator::base_advance::load_project_default_branch(
        db,
        &orch.config_dir,
        project_id,
    )
    .await?
    else {
        return Ok(Attempted::Done);
    };
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &consent.repo);
    if !cairn_core_base::jj::is_jj_dir(&store) {
        return Ok(Attempted::Done);
    }
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    off_frame(|| sweep_orphans(orch, db, project_id, &jj, &store, &default, &consent.branch)).await;

    let (generation, fork, upstream) = {
        let gate = registry.gate(project_id);
        let _gate = gate.lock().await;
        let generation = registry.generation(project_id);
        if load_consent(db, project_id).await.as_ref() != Some(&consent) {
            return Ok(Attempted::Done);
        }
        let _guard = orch
            .acquire_jj_store_lock(
                &store,
                crate::orchestrator::StoreLockClass::Background,
                format!("read {}@upstream to sync `{default}`", consent.branch),
            )
            .await;
        let (read_store, read_jj, branch, target) = (
            store.clone(),
            jj.clone(),
            consent.branch.clone(),
            default.clone(),
        );
        let (fork, upstream) = tokio::task::spawn_blocking(move || {
            let upstream =
                cairn_core_base::jj::remote_bookmark_target(&read_store, UPSTREAM_REMOTE, &branch)?;
            Ok::<_, String>((
                cairn_core_base::jj::default_base_commit(&read_jj, &read_store, &target)?,
                upstream,
            ))
        })
        .await
        .map_err(|error| format!("the sync's read did not finish: {error}"))??;
        (generation, fork, upstream)
    };
    let (Some(fork), Some(upstream)) = (fork, upstream) else {
        return Ok(Attempted::Done);
    };
    if registry.observed_tip(project_id).as_deref() != Some(upstream.as_str()) {
        return Ok(Attempted::Done);
    }
    let pair = (fork.as_str(), upstream.as_str());
    if let Some(open) = open_episode(db, project_id).await? {
        if let Some(issue) = open.issue_id.as_deref() {
            let _gate = registry.gate(project_id).lock_owned().await;
            if off_frame(|| {
                super::upstream_resolution::recorded_issue_landing(
                    db, &store, &open.id, project_id, issue, &default, &fork,
                )
            })
            .await?
            {
                close_episode(orch, db, project_id, Some(&open.id)).await;
                registry.sync.forget_pair(project_id);
            }
        }
    }
    if let Some(mut open) = open_episode(db, project_id).await? {
        remember_hold(orch, db, project_id, &open).await;
        if (open.last_fork.as_str(), open.last_upstream.as_str()) == pair
            && Blocked::settles_its_pair(&open.state, consent.can_land)
        {
            let gate = registry.gate(project_id);
            let _gate = gate.lock().await;
            let paths = open.paths.clone();
            let pair = Pair {
                fork: &fork,
                upstream: &upstream,
            };
            let (consent, default, episode, paths) = (&consent, &default, &mut open, &paths);
            off_frame(move || {
                settle_effects(
                    orch, db, project_id, consent, default, episode, pair, paths, false,
                )
            })
            .await?;
            remember_hold(orch, db, project_id, &open).await;
            return Ok(Attempted::Done);
        }
    }
    if !registry.sync.claim_pair(project_id, pair, consent.can_land) {
        return Ok(Attempted::Done);
    }

    let relation = {
        let (jj, store, fork, upstream) =
            (jj.clone(), store.clone(), fork.clone(), upstream.clone());
        tokio::task::spawn_blocking(move || -> Result<Relation, String> {
            let contains = |ancestor: &str, descendant: &str| {
                ancestor == descendant
                    || cairn_core_base::jj::revset_commit(
                        &jj,
                        &store,
                        &format!("{ancestor} & ::{descendant}"),
                    )
                    .is_some()
            };
            if contains(&upstream, &fork) {
                return Ok(Relation::Current);
            }
            if contains(&fork, &upstream) {
                return Ok(Relation::Behind);
            }
            // WHY: jj's virtual root is every commit's ancestor, so it is no evidence
            // of a shared history.
            let shared = cairn_core_base::jj::revset_commit(
                &jj,
                &store,
                &format!("latest((::{fork} & ::{upstream}) ~ root())"),
            );
            Ok(if shared.is_none() {
                Relation::Unrelated
            } else {
                Relation::Diverged
            })
        })
        .await
        .map_err(|error| format!("the sync's ancestry read did not finish: {error}"))??
    };
    let attempt = Pair {
        fork: &fork,
        upstream: &upstream,
    };
    match relation {
        Relation::Current => {
            retire_episode(
                orch,
                db,
                project_id,
                "the fork's default branch now contains upstream's tip",
            )
            .await;
            return Ok(Attempted::Done);
        }
        Relation::Unrelated => {
            let reason = format!(
                "`{default}` and {}'s `{}` share no common ancestor; Cairn will not merge \
                 unrelated histories",
                consent.full_name, consent.branch
            );
            off_frame(|| {
                block(
                    orch,
                    db,
                    project_id,
                    &consent,
                    &default,
                    Blocked::Unrelated,
                    reason,
                    attempt,
                    &[],
                )
            })
            .await?;
            return Ok(Attempted::Done);
        }
        Relation::Behind | Relation::Diverged => {}
    }
    if !consent.can_land {
        off_frame(|| {
            block(
                orch,
                db,
                project_id,
                &consent,
                &default,
                Blocked::Policy,
                POLICY_REASON.to_string(),
                attempt,
                &[],
            )
        })
        .await?;
        return Ok(Attempted::Done);
    }

    let attempt_id = format!(
        "{}{}",
        cairn_core_base::jj::UPSTREAM_SYNC_ATTEMPT_PREFIX,
        uuid::Uuid::new_v4()
    );
    let branch = cairn_core_base::jj::request_branch(&attempt_id);
    let title = format!(
        "Merge {} {} ({}) into {default}",
        consent.full_name,
        consent.branch,
        short(&upstream)
    );
    let message = format!(
        "{title}\n\nCairn-Upstream-Sync: {upstream}\n{}",
        cairn_core_base::jj::request_attempt_trailer(&attempt_id)
    );
    let sealed = off_frame(|| {
        crate::orchestrator::landing::request_branch::seal_request_head(
            orch,
            project_id,
            &branch,
            &default,
            |jj, store, base| {
                if base != fork {
                    return Ok(Err(Unsealed::Moved));
                }
                if relation == Relation::Behind {
                    return Ok(Ok(upstream.clone()));
                }
                Ok(
                    match cairn_core_base::jj::plan_upstream_merge(
                        jj, store, base, &upstream, &message,
                    )? {
                        cairn_core_base::jj::UpstreamMerge::Clean { commit } => Ok(commit),
                        cairn_core_base::jj::UpstreamMerge::Conflicted { paths } => {
                            Err(Unsealed::Conflicted(paths))
                        }
                    },
                )
            },
        )
    })
    .await;
    let sealed = match sealed {
        Ok(Ok(sealed)) => sealed,
        Ok(Err(Unsealed::Moved)) => return Ok(Attempted::Again),
        Ok(Err(Unsealed::Conflicted(paths))) => {
            let reason = format!(
                "{}'s `{}` at {} conflicts with `{default}` in {}",
                consent.full_name,
                consent.branch,
                short(&upstream),
                paths
                    .iter()
                    .map(|path| format!("`{path}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            off_frame(|| {
                block(
                    orch,
                    db,
                    project_id,
                    &consent,
                    &default,
                    Blocked::Conflicted,
                    reason,
                    attempt,
                    &paths,
                )
            })
            .await?;
            return Ok(Attempted::Done);
        }
        Err(error) => {
            let reason = format!("the sync could not be prepared: {error}");
            off_frame(|| {
                block(
                    orch,
                    db,
                    project_id,
                    &consent,
                    &default,
                    Blocked::Failed,
                    reason,
                    attempt,
                    &[],
                )
            })
            .await?;
            return Ok(Attempted::Done);
        }
    };

    {
        let gate = registry.gate(project_id);
        let _gate = gate.lock().await;
        if registry.generation(project_id) != generation
            || load_consent(db, project_id).await.as_ref() != Some(&consent)
        {
            discard(
                orch,
                db,
                project_id,
                &attempt_id,
                &branch,
                &sealed.commit,
                &consent.branch,
            )
            .await;
            return Ok(Attempted::Done);
        }
    }

    let shape = match relation {
        Relation::Behind => SyncShape::FastForward,
        _ => SyncShape::Merge,
    };
    let landed = off_frame(|| {
        crate::orchestrator::landing::transaction::land_upstream_sync(
            orch,
            project_id,
            &attempt_id,
            &branch,
            &upstream,
            &sealed.commit,
            generation,
            shape,
            &title,
        )
    })
    .await;
    match landed {
        Ok(landed) => {
            if let Err(error) = off_frame(|| {
                crate::orchestrator::landing::request_branch::retire_request_branch(
                    orch,
                    project_id,
                    &branch,
                    &default,
                    &landed.landed_commit,
                )
            })
            .await
            {
                log::warn!("upstream sync {attempt_id}: {error}");
            }
            log::info!(
                "upstream sync {attempt_id}: `{default}` of project {project_id} took {}'s {} as {}",
                consent.full_name,
                short(&upstream),
                short(&landed.landed_commit)
            );
            registry
                .sync
                .last_synced
                .lock()
                .unwrap()
                .insert(project_id.to_string(), Utc::now());
            close_episode_settled_by(orch, db, project_id, &landed.landed_commit).await;
            Ok(Attempted::Done)
        }
        Err(RequestLandingError::BaseMoved(why)) => {
            log::info!("upstream sync {attempt_id}: {why}");
            discard(
                orch,
                db,
                project_id,
                &attempt_id,
                &branch,
                &sealed.commit,
                &consent.branch,
            )
            .await;
            Ok(Attempted::Again)
        }
        Err(RequestLandingError::PolicyRefused(why)) => {
            discard(
                orch,
                db,
                project_id,
                &attempt_id,
                &branch,
                &sealed.commit,
                &consent.branch,
            )
            .await;
            off_frame(|| {
                block(
                    orch,
                    db,
                    project_id,
                    &consent,
                    &default,
                    Blocked::Policy,
                    why,
                    attempt,
                    &[],
                )
            })
            .await?;
            Ok(Attempted::Done)
        }
        Err(RequestLandingError::Failed(why)) => {
            discard(
                orch,
                db,
                project_id,
                &attempt_id,
                &branch,
                &sealed.commit,
                &consent.branch,
            )
            .await;
            off_frame(|| {
                block(
                    orch,
                    db,
                    project_id,
                    &consent,
                    &default,
                    Blocked::Failed,
                    why,
                    attempt,
                    &[],
                )
            })
            .await?;
            Ok(Attempted::Done)
        }
    }
}

#[derive(Clone, Copy)]
#[doc(hidden)]
pub struct Pair<'a> {
    #[doc(hidden)]
    pub fork: &'a str,
    #[doc(hidden)]
    pub upstream: &'a str,
}

async fn discard(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    attempt_id: &str,
    branch: &str,
    head: &str,
    upstream_branch: &str,
) {
    match cairn_core_base::merge_requests::landing_journal::sync_publication_pending(db, attempt_id)
        .await
    {
        Ok(false) => {}
        Ok(true) => return,
        Err(error) => {
            log::warn!("upstream sync {attempt_id}: {error}; its branch is kept for recovery");
            return;
        }
    }
    if let Err(error) = crate::orchestrator::landing::request_branch::discard_sync_branch(
        orch,
        project_id,
        branch,
        head,
        Some(upstream_branch),
    )
    .await
    {
        log::warn!("upstream sync {attempt_id}: {error}");
    }
}

pub async fn discard_sync_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    head: &str,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let upstream_branch = cairn_core_base::projects::crud::get_db(&db, project_id)
        .await
        .map_err(|error| error.to_string())?
        .and_then(|project| project.upstream_default_branch);
    crate::orchestrator::landing::request_branch::discard_sync_branch(
        orch,
        project_id,
        branch,
        head,
        upstream_branch.as_deref(),
    )
    .await
}

pub async fn after_recovered_landing(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    landed: &str,
) {
    orch.upstream_sync
        .sync
        .last_synced
        .lock()
        .unwrap()
        .insert(project_id.to_string(), Utc::now());
    close_episode_settled_by(orch, db, project_id, landed).await;
}

async fn close_episode_settled_by(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    landed: &str,
) {
    let Ok(Some(open)) = open_episode(db, project_id).await else {
        return;
    };
    let settled = open.last_upstream == landed || {
        let repo = cairn_core_base::projects::crud::get_db(db, project_id)
            .await
            .ok()
            .flatten()
            .map(|project| project.repo_path)
            .filter(|repo| !repo.is_empty());
        match repo {
            Some(repo) => {
                let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
                let store =
                    cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo));
                let (tip, landed) = (open.last_upstream.clone(), landed.to_string());
                tokio::task::spawn_blocking(move || {
                    cairn_core_base::jj::revset_commit(&jj, &store, &format!("{tip} & ::{landed}"))
                        .is_some()
                })
                .await
                .unwrap_or(false)
            }
            None => false,
        }
    };
    if settled {
        retire_episode(
            orch,
            db,
            project_id,
            "the fork's default branch now contains upstream's tip",
        )
        .await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn sweep_orphans(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    default: &str,
    upstream_branch: &str,
) {
    let pattern = format!(
        "glob:{}",
        cairn_core_base::jj::request_branch(&format!(
            "{}*",
            cairn_core_base::jj::UPSTREAM_SYNC_ATTEMPT_PREFIX
        ))
    );
    let listed = jj.run(
        store,
        &[
            "bookmark",
            "list",
            "--ignore-working-copy",
            "-T",
            "name ++ \"\\n\"",
            &pattern,
        ],
        "list upstream sync branches",
    );
    let Ok(listed) = listed else {
        return;
    };
    let mut names: Vec<&str> = listed
        .lines()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .collect();
    names.dedup();
    for name in names {
        let Some(attempt) = cairn_core_base::jj::request_attempt_of(name)
            .filter(|attempt| cairn_core_base::jj::is_upstream_sync_attempt(attempt))
        else {
            continue;
        };
        if !matches!(
            cairn_core_base::merge_requests::landing_journal::sync_publication_pending(db, attempt)
                .await,
            Ok(false)
        ) {
            continue;
        }
        let Some(head) = cairn_core_base::jj::bookmark_commit(jj, store, name) else {
            continue;
        };
        let ended = if cairn_core_base::jj::bookmark_landed_in(jj, store, name, default) {
            crate::orchestrator::landing::request_branch::retire_request_branch(
                orch, project_id, name, default, &head,
            )
            .await
        } else {
            crate::orchestrator::landing::request_branch::discard_sync_branch(
                orch,
                project_id,
                name,
                &head,
                Some(upstream_branch),
            )
            .await
        };
        match ended {
            Ok(()) => log::info!("upstream sync of project {project_id}: ended leftover `{name}`"),
            Err(error) => log::warn!("upstream sync of project {project_id}: {error}"),
        }
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct EpisodeRow {
    #[doc(hidden)]
    pub id: String,
    #[doc(hidden)]
    pub state: String,
    #[doc(hidden)]
    pub reason: String,
    #[doc(hidden)]
    pub opened_at: i64,
    #[doc(hidden)]
    pub issue_id: Option<String>,
    #[doc(hidden)]
    pub posted_at: Option<i64>,
    #[doc(hidden)]
    pub last_fork: String,
    #[doc(hidden)]
    pub last_upstream: String,
    #[doc(hidden)]
    pub paths: Vec<String>,
    #[doc(hidden)]
    pub issue_requested_at: Option<i64>,
}

async fn open_episode(db: &LocalDb, project_id: &str) -> Result<Option<EpisodeRow>, String> {
    db.query_opt(
        "SELECT id, state, reason, opened_at, issue_id, posted_at, last_attempt_fork,
                last_attempt_upstream, paths_json, issue_requested_at
           FROM upstream_sync_episodes WHERE project_id = ?1 AND closed_at IS NULL",
        params![project_id],
        |row| {
            Ok(EpisodeRow {
                id: row.text(0)?,
                state: row.text(1)?,
                reason: row.text(2)?,
                opened_at: row.i64(3)?,
                issue_id: row.opt_text(4)?,
                posted_at: row.opt_i64(5)?,
                last_fork: row.text(6)?,
                last_upstream: row.text(7)?,
                paths: serde_json::from_str(&row.text(8)?).unwrap_or_default(),
                issue_requested_at: row.opt_i64(9)?,
            })
        },
    )
    .await
    .map_err(|error| format!("the upstream sync episode is unreadable: {error}"))
}

async fn issue_uri(db: &LocalDb, issue_id: &str) -> Option<String> {
    db.query_opt(
        "SELECT p.key, i.number FROM issues i JOIN projects p ON p.id = i.project_id
          WHERE i.id = ?1",
        params![issue_id],
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await
    .ok()
    .flatten()
    .map(|(key, number)| cairn_uri::build_issue_uri(&key, number as i32))
}

async fn issue_open(db: &LocalDb, issue_id: &str) -> bool {
    db.query_opt_text("SELECT status FROM issues WHERE id = ?1", params![issue_id])
        .await
        .ok()
        .flatten()
        .is_some_and(|status| !matches!(status.as_str(), "merged" | "closed" | "done"))
}

pub async fn is_sync_issue(db: &LocalDb, project_id: &str, issue_id: &str) -> Result<bool, String> {
    db.query_opt_i64(
        "SELECT 1 FROM upstream_sync_episodes
          WHERE project_id = ?1 AND issue_id = ?2 AND closed_at IS NULL LIMIT 1",
        params![project_id, issue_id],
    )
    .await
    .map(|found| found.is_some())
    .map_err(|error| format!("whether this is the Sync with upstream issue is unreadable: {error}"))
}

async fn remember_hold(orch: &Orchestrator, db: &LocalDb, project_id: &str, episode: &EpisodeRow) {
    let issue_uri = match episode.issue_id.as_deref() {
        Some(issue) => issue_uri(db, issue).await,
        None => None,
    };
    let view = HoldView {
        id: format!("{HOLD_SOURCE}:{project_id}:{}", episode.id),
        reason: format!("Sync with upstream blocked: {}.", episode.reason),
        issue_uri,
        opened_at: episode.opened_at,
        released_at: None,
    };
    let changed = {
        let mut holds = orch.upstream_sync.sync.holds.lock().unwrap();
        let changed = holds.get(project_id).is_none_or(|held| {
            held.id != view.id || held.reason != view.reason || held.issue_uri != view.issue_uri
        });
        holds.insert(project_id.to_string(), view);
        changed
    };
    if changed {
        register(orch);
        announce(orch, project_id);
    }
}

async fn close_episode(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    episode_id: Option<&str>,
) {
    let now = now_secs();
    let closed = db
        .execute(
            "UPDATE upstream_sync_episodes SET closed_at = ?1
              WHERE project_id = ?2 AND closed_at IS NULL AND (?3 IS NULL OR id = ?3)",
            params![now, project_id, episode_id],
        )
        .await;
    match closed {
        Ok(0) if episode_id.is_some() => return,
        Ok(0) => {}
        Ok(_) => log::info!("upstream sync of project {project_id}: no longer blocked"),
        Err(error) => {
            log::warn!(
                "upstream sync of project {project_id}: the episode was not closed: {error}"
            );
            return;
        }
    }
    let released = {
        let mut holds = orch.upstream_sync.sync.holds.lock().unwrap();
        match holds.get_mut(project_id) {
            Some(held) if held.released_at.is_none() => {
                held.released_at = Some(now);
                true
            }
            _ => false,
        }
    };
    if released {
        announce(orch, project_id);
    }
}

pub(crate) async fn stand_down(orch: &Orchestrator, db: &LocalDb, project_id: &str, why: &str) {
    orch.upstream_sync.sync.forget_pair(project_id);
    retire_episode(orch, db, project_id, why).await;
}

async fn retire_episode(orch: &Orchestrator, db: &LocalDb, project_id: &str, why: &str) {
    if let Ok(Some(open)) = open_episode(db, project_id).await {
        if let Some(issue) = open.issue_id.as_deref() {
            if issue_open(db, issue).await {
                crate::orchestrator::landing::record::comment_on_issue(
                    orch,
                    db,
                    issue,
                    &format!("Closed by Cairn: {why}, so this sync issue is no longer wanted."),
                )
                .await;
                if let Err(refusal) = crate::issues::status::update_status(
                    orch,
                    issue,
                    "closed",
                    crate::issues::status::ResolutionActor::System,
                )
                .await
                {
                    log::warn!(
                        "upstream sync of project {project_id}: its issue {issue} was not \
                         closed: {refusal:?}"
                    );
                }
            }
        }
    }
    close_episode(orch, db, project_id, None).await;
}

pub(crate) async fn upstream_gone(orch: &Orchestrator, db: &LocalDb, project_id: &str, why: &str) {
    if matches!(open_episode(db, project_id).await, Ok(Some(_))) {
        stand_down(orch, db, project_id, why).await;
    }
}

pub(crate) fn consent_given(orch: &Orchestrator, db: &Arc<LocalDb>, project_id: &str) {
    orch.upstream_sync.sync.forget_pair(project_id);
    spawn_attempt(orch, db, project_id);
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn block(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    consent: &Consent,
    default: &str,
    state: Blocked,
    reason: String,
    pair: Pair<'_>,
    paths: &[String],
) -> Result<(), String> {
    let gate = orch.upstream_sync.gate(project_id);
    let _gate = gate.lock().await;
    if load_consent(db, project_id).await.as_ref() != Some(consent) {
        return Ok(());
    }
    log::info!(
        "upstream sync of project {project_id} blocked ({}): {reason}",
        state.as_str()
    );
    let now = now_secs();
    let paths_json = serde_json::to_string(paths).map_err(|error| error.to_string())?;
    let episode = match open_episode(db, project_id).await? {
        Some(open) => {
            db.execute(
                "UPDATE upstream_sync_episodes
                    SET state = ?1, reason = ?2, upstream_tip = ?3, fork_tip = ?4, paths_json = ?5,
                        last_attempt_fork = ?4, last_attempt_upstream = ?3
                  WHERE id = ?6",
                params![
                    state.as_str(),
                    reason.as_str(),
                    pair.upstream,
                    pair.fork,
                    paths_json.as_str(),
                    open.id.as_str()
                ],
            )
            .await
            .map_err(|error| format!("the upstream sync episode was not updated: {error}"))?;
            EpisodeRow {
                state: state.as_str().to_string(),
                reason: reason.clone(),
                last_fork: pair.fork.to_string(),
                last_upstream: pair.upstream.to_string(),
                paths: paths.to_vec(),
                ..open
            }
        }
        None => {
            let id = uuid::Uuid::new_v4().to_string();
            db.execute(
                "INSERT INTO upstream_sync_episodes
                    (id, project_id, opened_at, state, reason, upstream_tip, fork_tip, paths_json,
                     last_attempt_fork, last_attempt_upstream)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?7, ?6)",
                params![
                    id.as_str(),
                    project_id,
                    now,
                    state.as_str(),
                    reason.as_str(),
                    pair.upstream,
                    pair.fork,
                    paths_json.as_str()
                ],
            )
            .await
            .map_err(|error| format!("the upstream sync episode was not opened: {error}"))?;
            EpisodeRow {
                id,
                state: state.as_str().to_string(),
                reason: reason.clone(),
                opened_at: now,
                issue_id: None,
                issue_requested_at: None,
                posted_at: None,
                last_fork: pair.fork.to_string(),
                last_upstream: pair.upstream.to_string(),
                paths: paths.to_vec(),
            }
        }
    };

    let mut episode = episode;
    settle_effects(
        orch,
        db,
        project_id,
        consent,
        default,
        &mut episode,
        pair,
        paths,
        true,
    )
    .await?;
    remember_hold(orch, db, project_id, &episode).await;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn settle_effects(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    consent: &Consent,
    default: &str,
    episode: &mut EpisodeRow,
    pair: Pair<'_>,
    paths: &[String],
    advanced: bool,
) -> Result<(), String> {
    if episode.state == Blocked::Conflicted.as_str() {
        let issue = sync_issue(
            orch, db, project_id, consent, default, episode, pair, paths, advanced,
        )
        .await?;
        if let Some(issue) = issue.filter(|issue| episode.issue_id.as_deref() != Some(issue)) {
            db.execute(
                "UPDATE upstream_sync_episodes SET issue_id = ?1 WHERE id = ?2",
                params![issue.as_str(), episode.id.as_str()],
            )
            .await
            .map_err(|error| format!("the Sync with upstream issue was not recorded: {error}"))?;
            episode.issue_id = Some(issue);
        }
    }
    if episode.state != Blocked::Policy.as_str() && episode.posted_at.is_none() {
        let now = now_secs();
        let claimed = db
            .execute(
                "UPDATE upstream_sync_episodes SET posted_at = ?1
                  WHERE id = ?2 AND posted_at IS NULL",
                params![now, episode.id.as_str()],
            )
            .await
            .map_err(|error| format!("the upstream sync post was not claimed: {error}"))?;
        if claimed == 1 {
            episode.posted_at = Some(now);
            let posted =
                off_frame(|| post(orch, db, project_id, consent, default, &*episode, pair)).await;
            if posted == Posted::Failed {
                db.execute(
                    "UPDATE upstream_sync_episodes SET posted_at = NULL WHERE id = ?1",
                    params![episode.id.as_str()],
                )
                .await
                .map_err(|error| format!("the upstream sync post was not released: {error}"))?;
                episode.posted_at = None;
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn sync_issue(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    consent: &Consent,
    default: &str,
    episode: &EpisodeRow,
    pair: Pair<'_>,
    paths: &[String],
    advanced: bool,
) -> Result<Option<String>, String> {
    let title = format!(
        "Sync with upstream: merge {}@{} into {default}",
        consent.full_name, consent.branch
    );
    if let Some(issue) = episode.issue_id.as_deref() {
        match off_frame(|| repair_sync_issue(db, &episode.id, issue)).await? {
            false => return Ok(None),
            true if advanced => {
                let comment = format!(
                    "The observed sync pair changed and still conflicts: {}'s `{}` at `{}` and \
                     the fork's `{default}` at `{}`. Conflicted paths:\n\n{}\n\n\
                     Read `cairn:~/upstream-sync` for the current inputs and reuse assessment. Apply \
                     there if the fork moved or you want to take newer upstream. A newer upstream \
                     tip alone does not invalidate a sealed sync. This supersedes earlier manual \
                     merge instructions.",
                    consent.full_name,
                    consent.branch,
                    pair.upstream,
                    pair.fork,
                    path_list(paths),
                );
                crate::orchestrator::landing::record::comment_on_issue(orch, db, issue, &comment)
                    .await;
            }
            true => {}
        }
        return Ok(Some(issue.to_string()));
    }
    let authorship = cairn_core_base::issues::authorship::installation_machine_authorship(
        orch.anon_device_manager.device_id(),
        orch.services.clock.now(),
    )
    .map_err(|error| error.to_string())?;
    if episode.issue_requested_at.is_some() {
        if let Some(filed) =
            filed_unlinked(db, project_id, &episode.id, &title, &authorship).await?
        {
            return Ok(Some(filed));
        }
    }
    db.execute(
        "UPDATE upstream_sync_episodes SET issue_requested_at = ?1 WHERE id = ?2",
        params![now_secs(), episode.id.as_str()],
    )
    .await
    .map_err(|error| format!("the Sync with upstream issue request was not recorded: {error}"))?;
    let created = off_frame(|| {
        crate::issues::mutations::create_issue_in_project(
            orch,
            &consent.key,
            title.clone(),
            Some(sync_issue_description(consent, default, pair, paths)),
            Some(vec![SYNC_ISSUE_LABEL.to_string()]),
            Some(crate::issues::mutations::CreateExecutionSpec {
                request: crate::models::ExecutionSettings {
                    addons: Some(crate::models::ExecutionChoice::Value(Vec::new())),
                    review: Some(crate::models::ExecutionChoice::Value(
                        crate::models::ExecutionReview::Enabled(false),
                    )),
                    ..Default::default()
                }
                .into(),
                ..Default::default()
            }),
            None,
            None,
            authorship.clone(),
        )
    })
    .await;
    match created {
        Ok(created) => Ok(Some(created.issue_id)),
        Err(error) => {
            log::warn!("upstream sync of project {project_id}: {error}");
            filed_unlinked(db, project_id, &episode.id, &title, &authorship)
                .await?
                .map(Some)
                .ok_or(error)
        }
    }
}

async fn filed_unlinked(
    db: &LocalDb,
    project_id: &str,
    episode_id: &str,
    title: &str,
    authorship: &cairn_core_base::issues::authorship::IssueAuthorship,
) -> Result<Option<String>, String> {
    let (author, _) = cairn_core_base::issues::authorship::encode_issue_authorship(authorship)
        .map_err(|error| error.to_string())?;
    db.query_opt_text(
        "SELECT i.id FROM issues i
          WHERE i.project_id = ?1 AND i.title = ?2 AND i.author_principal_json = ?3
            AND i.status NOT IN ('merged', 'closed', 'done')
            AND NOT EXISTS (SELECT 1 FROM upstream_sync_episodes e
                             WHERE e.issue_id = i.id AND e.id <> ?4)
          ORDER BY i.created_at DESC LIMIT 1",
        params![project_id, title, author.as_str(), episode_id],
    )
    .await
    .map_err(|error| format!("the filed Sync with upstream issue is unreadable: {error}"))
}

fn path_list(paths: &[String]) -> String {
    if paths.is_empty() {
        return "- (git named no paths)".to_string();
    }
    paths
        .iter()
        .map(|path| format!("- `{path}`"))
        .collect::<Vec<_>>()
        .join("\n")
}

const SYNC_INSTRUCTIONS: &str = "## What to do\n\n\
    From this issue's builder, read `cairn:~/upstream-sync` for the current heads, conflicted \
    paths and sides. Patch that resource with the coordinate it shows and your conflict \
    decisions. Declare each deliberate edit outside the conflicts with its reason. Cairn starts \
    from the automatic merge and seals the result. Run checks and open the pull request as usual.\n\n\
    If checks reveal another fix, use the same action again, even on the unchanged pair, to \
    correct a resolution or declare an extra edit. If the fork moves before landing, read and \
    apply again. You can also elect to take newer upstream, but it is not required: a newer \
    upstream tip alone does not stop a sealed merge from landing. Review the reuse assessment \
    and supply fresh decisions for changed inputs.\n\n\
    ## How it lands\n\n\
    The pull request lands the sealed tree with the fork's default tip first and the sealed \
    upstream tip second. The PR lists declared edits and their reasons. This resource supersedes \
    any earlier manual merge instructions in issue comments.";

fn repaired_sync_description(description: &str) -> Option<String> {
    static LEGACY: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        let template = "## What to do\n\n\
         Make the merge inside this issue's branch, resolve every conflicted path, and open \
         the pull request as usual. In the branch run\n\n\
         ```\njj new @ LEGACY_VALUE\n```\n\n\
         (`jj new LEGACY_VALUE LEGACY_VALUE` makes the same merge from the fork's tip). The commit is \
         already in the project's store as `LEGACY_VALUE@upstream`.\n\n\
         ## How it lands\n\n\
         This issue's pull request lands on `LEGACY_VALUE` as a two-parent merge whose second \
         parent is the upstream commit the branch merged, never as a squash, so upstream's \
         history stays an ancestor of `LEGACY_VALUE` and the next sync merges only what is new. \
         A branch that does not merge upstream is refused with what to do.\n\n\
         If `LEGACY_VALUE` advances before this lands, merge it into the branch as well \
         (`jj new @ LEGACY_VALUE`), never rebase: upstream's commits are immutable in the store, \
         so the landing cannot carry a branch holding them onto a newer `LEGACY_VALUE` (cairn/9039) \
         and refuses it until `LEGACY_VALUE` is merged in.\n\n\
         When upstream advances again before this lands, Cairn adds a comment here naming the \
         new tip and its conflicted paths; you may merge that tip in too.";
        let pattern = regex::escape(template).replace("LEGACY_VALUE", r"[^\x60\s]+");
        regex::Regex::new(&format!(r"(?m)^{pattern}$")).expect("legacy sync instructions")
    });
    let legacy = LEGACY.find(description)?;
    let mut repaired = description.to_string();
    repaired.replace_range(legacy.range(), SYNC_INSTRUCTIONS);
    Some(repaired)
}

async fn repair_sync_issue(db: &LocalDb, episode: &str, issue: &str) -> Result<bool, String> {
    let description = db
        .query_opt_text(
            "SELECT COALESCE(description, '') FROM issues WHERE id = ?1
                AND status NOT IN ('merged', 'closed', 'done')",
            params![issue],
        )
        .await
        .map_err(|error| format!("the Sync with upstream issue is unreadable: {error}"))?;
    let Some(description) = description else {
        return Ok(false);
    };
    if let Some(repaired) = repaired_sync_description(&description) {
        db.execute(
            "UPDATE issues SET description = ?1, updated_at = ?2
                WHERE id = ?3 AND description = ?4 AND status NOT IN ('merged', 'closed', 'done')
                  AND EXISTS (SELECT 1 FROM upstream_sync_episodes WHERE id = ?5
                                AND issue_id = ?3 AND closed_at IS NULL)",
            params![
                repaired.as_str(),
                now_secs(),
                issue,
                description.as_str(),
                episode
            ],
        )
        .await
        .map_err(|error| {
            format!("the Sync with upstream instructions were not repaired: {error}")
        })?;
    }
    Ok(true)
}

fn sync_issue_description(
    consent: &Consent,
    default: &str,
    pair: Pair<'_>,
    paths: &[String],
) -> String {
    format!(
        "Cairn could not merge {full}'s `{branch}` into this fork's `{default}` automatically: \
         the merge conflicts.\n\n\
         - Upstream's tip: `{upstream}`\n\
         - The fork's `{default}` when the merge was tried: `{fork}`\n\
         - Conflicted paths:\n\n{paths}\n\n\
         {SYNC_INSTRUCTIONS}\n\n\
         ## Upstreamed work\n\n\
         If upstream already took a fork landing in edited form, resolve the conflict or duplicate \
         in the merge, then patch the project with `markUpstreamed: {{commit, upstreamSha, reason}}`. \
         Name the fork landing, the upstream commit that took its work, and why they correspond.",
        full = consent.full_name,
        branch = consent.branch,
        upstream = pair.upstream,
        fork = pair.fork,
        paths = path_list(paths),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Posted {
    Delivered,
    NoThread,
    Failed,
}

async fn post(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    consent: &Consent,
    default: &str,
    episode: &EpisodeRow,
    pair: Pair<'_>,
) -> Posted {
    let thread_id = match crate::threads::oldest_open_thread(db, project_id).await {
        Ok(Some(thread)) => thread.thread_id,
        Ok(None) => {
            log::info!("upstream sync of project {project_id} blocked; no open thread to tell");
            return Posted::NoThread;
        }
        Err(error) => {
            log::warn!(
                "upstream sync of project {project_id}: its open threads are unreadable: {error}"
            );
            return Posted::Failed;
        }
    };
    let issue = match episode.issue_id.as_deref() {
        Some(issue) => issue_uri(db, issue)
            .await
            .map(|uri| format!(" Resolving it is {uri}, which has started a build."))
            .unwrap_or_default(),
        None => String::new(),
    };
    let content = format!(
        "Syncing `{default}` with {}'s `{}` is blocked: {}. Upstream is at `{}`; `{default}` \
         was left at `{}`.{issue} Cairn tells this thread once until the sync succeeds again.",
        consent.full_name, consent.branch, episode.reason, pair.upstream, pair.fork
    );
    let reporter = &crate::messages::reporters::UPSTREAM_SYNC;
    match crate::messages::delivery::append_thread_message(
        orch,
        db,
        &thread_id,
        crate::messages::delivery::ThreadSender::System {
            name: reporter.name,
            uri: reporter.uri,
        },
        &content,
        reporter.urgency,
    )
    .await
    {
        Ok(_) => Posted::Delivered,
        Err(error) => {
            log::warn!(
                "upstream sync of project {project_id}: its oldest open thread was not told: {error}"
            );
            Posted::Failed
        }
    }
}

pub(crate) async fn sync_status(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    auto_sync: bool,
) -> Option<SyncStatus> {
    if !auto_sync {
        return None;
    }
    let last_synced_at = orch
        .upstream_sync
        .sync
        .last_synced
        .lock()
        .unwrap()
        .get(project_id)
        .copied();
    let open = open_episode(db, project_id).await.ok().flatten();
    if let Some(open) = &open {
        remember_hold(orch, db, project_id, open).await;
    }
    if orch.upstream_sync.sync.syncing(project_id) {
        return Some(SyncStatus {
            state: "syncing",
            reason: None,
            issue_uri: None,
            last_synced_at,
        });
    }
    Some(match open {
        Some(open) => SyncStatus {
            state: "blocked",
            issue_uri: match open.issue_id.as_deref() {
                Some(issue) => issue_uri(db, issue).await,
                None => None,
            },
            reason: Some(open.reason),
            last_synced_at,
        },
        None => SyncStatus {
            state: "synced",
            reason: None,
            issue_uri: None,
            last_synced_at,
        },
    })
}

fn announce(orch: &Orchestrator, project_id: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({ "table": HOLDS_TABLE, "projectId": project_id }),
    );
}

fn register(orch: &Orchestrator) {
    orch.register_hold_source(Arc::new(Notices {
        registry: Arc::downgrade(&orch.upstream_sync),
    }));
}

struct Notices {
    registry: std::sync::Weak<UpstreamSyncRegistry>,
}

impl HoldSource for Notices {
    fn name(&self) -> &'static str {
        HOLD_SOURCE
    }

    fn holds(&self, project_id: &str) -> Vec<Hold> {
        let Some(registry) = self.registry.upgrade() else {
            return Vec::new();
        };
        let now = now_secs();
        let holds = registry.sync.holds.lock().unwrap();
        holds
            .get(project_id)
            .filter(|held| {
                held.released_at
                    .is_none_or(|at| now - at < RECENT_WINDOW_SECS)
            })
            .map(|held| Hold {
                id: held.id.clone(),
                project_id: Some(project_id.to_string()),
                reason: held.reason.clone(),
                expected_release: Some(ExpectedRelease::Text(
                    "When the fork's default branch contains upstream's tip: the next clean sync, \
                     or the Sync with upstream issue's pull request landing"
                        .to_string(),
                )),
                override_label: None,
                source_uri: held.issue_uri.clone(),
                opened_at: held.opened_at,
                released_at: held.released_at,
            })
            .into_iter()
            .collect()
    }
}
