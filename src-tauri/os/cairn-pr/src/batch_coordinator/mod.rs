use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use cairn_core::execution::batched_merge::batched_merge_settings;
use cairn_core::execution::cache::resolve_job_logical_head;
use cairn_core::execution::checks::handoff;
use cairn_core::execution::checks_status::{armed_merge_checks_at_head, current_base_conflict};
use cairn_core::execution::recipe::{
    prepare_pull_request_launch, start_prepared_execution, LaunchIntent,
};
use cairn_core::execution::review_verdicts::carry_in_flight;
use cairn_core::internal::orchestrator::landing::batch_facts::{self, PullFacts};
use cairn_core::internal::orchestrator::landing::batch_seal::{
    self, BaseConflict, Residue, SealCandidate,
};
use cairn_core::internal::orchestrator::landing::checkout::resolve_project_default_branch;
use cairn_core::internal::orchestrator::{base_advance, shared_keyed_lock, Orchestrator};
use cairn_core::models::{TriggerType, WaitingPull};
use cairn_core_base::batch_merge_members::{self as members, BatchMember, MemberStatus};
use cairn_core_base::merge_batches::{self as batches, BatchState, MergeBatch};
use cairn_core_base::merge_intents::{self, MergeIntentState};
use cairn_core_base::merge_requests::resolution::PrResolutionAttribution;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use crate::actions::resolution::resolve_batched_member;
use crate::actions::{resolve_mr_context_for_job, settle_github_after_landing};
use crate::armed_merge::{self, ArmMerge};
use crate::batch_members;

pub(crate) mod guard;
mod policy;
mod records;
mod remediation;

pub(crate) const SURFACE: &str = "batch-coordinator";
const TICK: Duration = Duration::from_secs(60);
const LANE_RETRIES: i64 = 3;
const REARM_AFTER_SECS: i64 = 600;

type ProjectLocks = Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>;
static PROJECT_LOCKS: LazyLock<ProjectLocks> = LazyLock::new(Default::default);

type Measured = HashMap<String, (String, PullFacts, BTreeSet<String>)>;
static MEASURED: LazyLock<Mutex<HashMap<String, Measured>>> = LazyLock::new(Default::default);

type Probed = HashMap<String, (String, BTreeSet<String>)>;
static PROBED: LazyLock<Mutex<Probed>> = LazyLock::new(Default::default);

pub fn spawn(orch: &Orchestrator) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mut ticks = tokio::time::interval(TICK);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            reconcile_all(&orch).await;
        }
    });
}

async fn reconcile_all(orch: &Orchestrator) {
    for db in orch.db.all_dbs().await {
        let projects = db
            .query_all(
                "SELECT project_id FROM batch_merge_members WHERE status = 'batched'
                 UNION
                 SELECT project_id FROM merge_batches WHERE state IN ('sealing', 'active')",
                (),
                |row| row.text(0),
            )
            .await;
        match projects {
            Ok(projects) => {
                for project in projects {
                    if let Err(error) = reconcile_project(orch, &project).await {
                        log::warn!("Merge batches of project {project}: {error}");
                    }
                }
            }
            Err(error) => log::warn!("Merge batches could not be listed: {error}"),
        }
    }
}

pub(crate) fn kick(orch: &Orchestrator, job_id: &str) {
    let worker = orch.clone();
    let job = job_id.to_owned();
    let unstarted = job.clone();
    let work = async move {
        let project = async {
            let db = cairn_core_base::routing::owning_db_for_job(&worker.db, &job)
                .await
                .map_err(|error| error.to_string())?;
            db.query_opt_text(
                "SELECT project_id FROM jobs WHERE id = ?1",
                params![job.as_str()],
            )
            .await
            .map_err(|error| error.to_string())
        }
        .await;
        let reconciled = match project {
            Ok(Some(project)) => reconcile_project(&worker, &project).await,
            Ok(None) => Ok(()),
            Err(error) => Err(error),
        };
        if let Err(error) = reconciled {
            log::warn!("Merge batches after a change to {job}: {error}");
        }
    };
    orch.spawn_detached_or(work, move || {
        log::warn!(
            "Merge batches were not judged after a change to {unstarted}; the next pass does"
        )
    });
}

#[doc(hidden)]
pub async fn reconcile_project(orch: &Orchestrator, project_id: &str) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let lock = shared_keyed_lock(&PROJECT_LOCKS, project_id.to_owned());
    let _guard = lock.lock().await;
    let project = Project::load(orch, db, project_id).await?;
    if let Err(error) = project.return_conflicting_members().await {
        log::warn!("Waiting members of {project_id} were not compared with their base: {error}");
    }
    match batches::open(&project.db, project_id).await? {
        Some(batch) if batch.state == BatchState::Sealing => project.seal(&batch).await,
        Some(batch) => {
            if project.advance(&batch).await? == Standing::Ended {
                project.start_when_due().await?;
            }
            Ok(())
        }
        None => project.start_when_due().await,
    }
}

#[derive(PartialEq, Eq)]
enum Standing {
    Open,
    Ended,
}

struct Project<'a> {
    orch: &'a Orchestrator,
    db: Arc<LocalDb>,
    id: &'a str,
    key: String,
    target: String,
}

#[derive(Clone)]
pub(crate) struct BatchPull {
    pub(crate) id: String,
    pub(crate) job_id: String,
    pub(crate) status: String,
    pub(crate) head: String,
    pub(crate) merged_commit: Option<String>,
}

pub(crate) async fn batch_pull(
    db: &LocalDb,
    issue_id: &str,
    branch: &str,
) -> Result<Option<BatchPull>, String> {
    db.query_opt(
        "SELECT id, job_id, status, COALESCE(head_sha, ''), merged_commit FROM merge_requests
          WHERE issue_id = ?1 AND source_branch = ?2
          ORDER BY status = 'merged' DESC, opened_at DESC, updated_at DESC LIMIT 1",
        params![issue_id, branch],
        |row| {
            Ok(BatchPull {
                id: row.text(0)?,
                job_id: row.text(1)?,
                status: row.text(2)?,
                head: row.text(3)?,
                merged_commit: row.opt_text(4)?,
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

fn ended_with_a_commit(member: &BatchMember) -> bool {
    matches!(
        member.status,
        MemberStatus::Ejected | MemberStatus::Cancelled
    ) && member.squash_commit_sha.is_some()
}

pub(crate) async fn standing_residues(
    orch: &Orchestrator,
    batch: &MergeBatch,
    members: &[BatchMember],
    head: &str,
    landed: Option<&str>,
) -> Result<Vec<(BatchMember, Residue)>, String> {
    let ended: Vec<&BatchMember> = members
        .iter()
        .filter(|member| ended_with_a_commit(member))
        .collect();
    if ended.is_empty() {
        return Ok(Vec::new());
    }
    let commits = ended
        .iter()
        .filter_map(|member| {
            let commit = member.squash_commit_sha.clone()?;
            Some((member.request.id.clone(), commit))
        })
        .collect();
    let project = &batch.project_id;
    let fork = match landed {
        // WHY: after a merge commit the target contains the head, so the base is read from the
        // target as it was before. A missing answer only leaves a conflicting removal unsettled.
        Some(commit) => batch_facts::fork_point(orch, project, head, &format!("{commit}^"))
            .await
            .unwrap_or_else(|error| {
                log::warn!("{}: its base before {commit}: {error}", batch.branch);
                None
            }),
        None => {
            let target = resolve_project_default_branch(orch, project, "").await?;
            let tip = batch_facts::target_tip(orch, project, &target).await?;
            batch_facts::fork_point(orch, project, head, &tip).await?
        }
    };
    let residues = batch_seal::residues(orch, project, head, fork, commits).await?;
    Ok(residues
        .into_iter()
        .filter(|(_, residue)| *residue != Residue::Gone)
        .filter_map(|(id, residue)| {
            let member = ended.iter().find(|member| member.request.id == id)?;
            Some(((*member).clone(), residue))
        })
        .collect())
}

impl<'a> Project<'a> {
    async fn load(
        orch: &'a Orchestrator,
        db: Arc<LocalDb>,
        id: &'a str,
    ) -> Result<Project<'a>, String> {
        let key = cairn_core_base::projects::crud::get_db(&db, id)
            .await
            .map_err(|error| error.to_string())?
            .map(|project| project.key)
            .ok_or_else(|| format!("project {id} not found"))?;
        let target = resolve_project_default_branch(orch, id, "").await?;
        Ok(Self {
            orch,
            db,
            id,
            key,
            target,
        })
    }

    async fn return_conflicting_members(&self) -> Result<(), String> {
        let waiting = members::waiting(&self.db, self.id).await?;
        if waiting.is_empty() {
            return Ok(());
        }
        let tip = batch_facts::target_tip(self.orch, self.id, &self.target).await?;
        let heads: BTreeSet<String> = waiting
            .iter()
            .map(|member| member.request.head_sha.clone())
            .collect();
        let seen = (tip, heads);
        if lock(&PROBED).get(self.id) == Some(&seen) {
            return Ok(());
        }
        let conflicts = batch_seal::base_conflicts(
            self.orch,
            self.id,
            &self.target,
            waiting
                .iter()
                .map(|member| (member.request.id.clone(), member.request.head_sha.clone()))
                .collect(),
        )
        .await?;
        if self.rebase(&waiting, &conflicts).await {
            lock(&PROBED).insert(self.id.to_owned(), seen);
        }
        Ok(())
    }

    async fn rebase(&self, waiting: &[BatchMember], conflicts: &[BaseConflict]) -> bool {
        let mut all_returned = true;
        for conflict in conflicts {
            let Some(member) = waiting
                .iter()
                .find(|member| member.request.id == conflict.member_id)
            else {
                continue;
            };
            let text = format!(
                "It conflicts with `{}` at {} in {}.",
                self.target,
                conflict.base,
                conflict
                    .paths
                    .iter()
                    .map(|path| format!("`{path}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            let mr = &member.request.merge_request_id;
            if let Err(error) = batch_members::begin_rebasing(self.orch, &self.db, mr, &text).await
            {
                all_returned = false;
                log::warn!(
                    "Batch member {} was not returned: {error}",
                    conflict.member_id
                );
            }
        }
        all_returned
    }

    async fn measure(&self, waiting: &[BatchMember]) -> Result<Vec<WaitingPull>, String> {
        let tip = batch_facts::target_tip(self.orch, self.id, &self.target).await?;
        let mut known = lock(&MEASURED).remove(self.id).unwrap_or_default();
        let (mut kept, mut pulls) = (Measured::new(), Vec::new());
        for member in waiting {
            let head = &member.request.head_sha;
            let measured = match known.remove(head).filter(|(base, ..)| *base == tip) {
                Some(measured) => Ok(measured),
                None => {
                    async {
                        let facts = batch_facts::pull_facts(self.orch, self.id, &tip, head).await?;
                        let suites =
                            handoff::member_batch_suites(self.orch, &member.job_id, head).await?;
                        Ok::<_, String>((tip.clone(), facts, suites.into_iter().collect()))
                    }
                    .await
                }
            };
            match measured {
                Ok(measured) => {
                    pulls.push(WaitingPull {
                        id: member.request.id.clone(),
                        enrolled_at: member.enrolled_at,
                        lines: measured.1.lines,
                        suites: measured.2.clone(),
                        areas: measured.1.areas.clone(),
                    });
                    kept.insert(head.clone(), measured);
                }
                // WHY: one unreadable pull request must not hold back every other one.
                Err(error) => log::warn!(
                    "Batch member {} is left out of this pass: {error}",
                    member.request.id
                ),
            }
        }
        lock(&MEASURED).insert(self.id.to_owned(), kept);
        Ok(pulls)
    }

    async fn start_when_due(&self) -> Result<(), String> {
        let settings = batched_merge_settings(self.orch, self.id).await?;
        if !settings.enabled {
            return Ok(());
        }
        let waiting = members::waiting(&self.db, self.id).await?;
        if waiting.is_empty() {
            return Ok(());
        }
        let pulls = self.measure(&waiting).await?;
        if !settings.due(&pulls, self.orch.services.clock.now()) {
            return Ok(());
        }
        let Some(seed) = settings.pack(&pulls).into_iter().next() else {
            return Ok(());
        };
        let seed = waiting.iter().find(|member| member.request.id == seed);
        let parent = match seed {
            Some(seed) => self.parent_of(&seed.job_id).await?.map(|(id, _)| id),
            None => None,
        };
        match batches::begin(&self.db, self.id, &self.key, parent.as_deref()).await? {
            Some(batch) => self.seal(&batch).await,
            None => Ok(()),
        }
    }

    async fn seal(&self, batch: &MergeBatch) -> Result<(), String> {
        let settings = batched_merge_settings(self.orch, self.id).await?;
        let waiting = members::waiting(&self.db, self.id).await?;
        let picked = settings.pack(&self.measure(&waiting).await?);
        let mut candidates = Vec::with_capacity(picked.len());
        for id in &picked {
            if let Some(member) = waiting.iter().find(|member| member.request.id == *id) {
                candidates.push(SealCandidate {
                    member_id: id.clone(),
                    head: member.request.head_sha.clone(),
                    title: self.title(&member.request.merge_request_id).await?,
                });
            }
        }
        let sealed =
            batch_seal::seal_batch(self.orch, self.id, &batch.branch, &self.target, &candidates)
                .await?;
        self.rebase(&waiting, &sealed.conflicts).await;
        if sealed.sealed.is_empty() {
            batches::abandon(&self.db, &batch.id).await?;
            return Ok(());
        }
        let issue = match &batch.issue_id {
            Some(issue) => issue.clone(),
            None => {
                let lines = self.member_lines(&waiting, &sealed.sealed).await?;
                let issue = self.file_issue(batch, &lines).await?;
                batches::name_issue(&self.db, &batch.id, &issue).await?;
                issue
            }
        };
        let execution = cairn_common::ids::mint_child(&issue);
        if !batches::seal(&self.db, batch, &execution, &sealed.sealed).await? {
            log::info!(
                "{}: a member changed while it was sealed; sealing again",
                batch.branch
            );
            return Ok(());
        }
        batch_seal::dispatch_regenerations(
            self.orch,
            self.db.clone(),
            self.id,
            &sealed.regenerations,
        );
        for member in members::of_batch(&self.db, &issue).await? {
            armed_merge::announce(self.orch, &self.db, &member.job_id).await;
        }
        log::info!(
            "{}: sealed {} pull request(s) onto {}",
            batch.branch,
            sealed.sealed.len(),
            sealed.base
        );
        if let Some(batch) = batches::get(&self.db, &batch.id).await? {
            self.advance(&batch).await?;
        }
        Ok(())
    }

    async fn title(&self, mr_id: &str) -> Result<String, String> {
        self.db
            .query_opt_text(
                "SELECT title FROM merge_requests WHERE id = ?1",
                params![mr_id],
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("merge request {mr_id} no longer exists"))
    }

    async fn member_lines(
        &self,
        waiting: &[BatchMember],
        sealed: &[batches::SealedMember],
    ) -> Result<String, String> {
        let mut lines = Vec::new();
        for sealed in sealed {
            if let Some(member) = waiting
                .iter()
                .find(|member| member.request.id == sealed.member_id)
            {
                lines.push(self.describe(member).await?);
            }
        }
        Ok(lines.join("\n"))
    }

    async fn describe(&self, member: &BatchMember) -> Result<String, String> {
        let title = self.title(&member.request.merge_request_id).await?;
        let number = self
            .db
            .query_opt_i64(
                "SELECT github_pr_number FROM merge_requests
                  WHERE id = ?1 AND github_pr_number IS NOT NULL",
                params![member.request.merge_request_id.as_str()],
            )
            .await
            .map_err(|error| error.to_string())?;
        let home = cairn_db::lineage::home_uri_for_job(&self.db, &member.job_id)
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_else(|| member.job_id.clone());
        let number = number.map(|n| format!(" (#{n})")).unwrap_or_default();
        Ok(format!("- {title}{number}: {home}/create-pr"))
    }

    async fn file_issue(&self, batch: &MergeBatch, lines: &str) -> Result<String, String> {
        use cairn_core_base::issues::authorship::{
            encode_issue_authorship, installation_machine_authorship,
        };
        let title = format!("Batch merge #{}", batch.seq);
        let authorship = installation_machine_authorship(
            self.orch.anon_device_manager.device_id(),
            self.orch.services.clock.now(),
        )
        .map_err(|error| error.to_string())?;
        let (author, _) =
            encode_issue_authorship(&authorship).map_err(|error| error.to_string())?;
        let filed = self
            .db
            .query_opt_text(
                "SELECT i.id FROM issues i
                  WHERE i.project_id = ?1 AND i.title = ?2 AND i.author_principal_json = ?3
                    AND NOT EXISTS (SELECT 1 FROM merge_batches b
                                     WHERE b.issue_id = i.id AND b.issue_id IS NOT NULL)
                  ORDER BY i.created_at DESC LIMIT 1",
                params![self.id, title.as_str(), author.as_str()],
            )
            .await
            .map_err(|error| error.to_string())?;
        if let Some(filed) = filed {
            return Ok(filed);
        }
        let parent = match &batch.parent_thread_id {
            Some(thread) => self.thread_uri(thread).await?,
            None => None,
        };
        let description = format!(
            "These pull requests passed their own review and checks and are merged together, so \
             the batch checks run once for all of them. Each is one commit on `{}`. When this \
             batch's pull request merges, theirs close and their issues resolve as merged.\n\n{lines}",
            batch.branch
        );
        cairn_core::issues::mutations::create_issue_in_project(
            self.orch,
            &self.key,
            title,
            Some(description),
            None,
            None,
            parent,
            None,
            authorship,
        )
        .await
        .map(|created| created.issue_id)
    }

    async fn advance(&self, batch: &MergeBatch) -> Result<Standing, String> {
        let (Some(issue), Some(first)) = (&batch.issue_id, &batch.execution_id) else {
            return Err(format!("{} has no issue or execution", batch.branch));
        };
        let members = members::of_batch(&self.db, issue).await?;
        let pull = batch_pull(&self.db, issue, &batch.branch).await?;
        if let Some(pull) = pull.as_ref().filter(|pull| pull.status == "merged") {
            return self.fan_out(batch, issue, &members, pull).await;
        }
        if pull.as_ref().is_some_and(|pull| pull.status != "open")
            || self.issue_is_resolved(issue).await?
        {
            return self.abandon(batch, &members).await;
        }
        if !self.execution_exists(first).await? {
            let launch = prepare_pull_request_launch(
                self.id,
                &batch.branch,
                self.orch.services.clock.now(),
            )?;
            self.launch(first, issue, launch).await?;
        }
        let Some(pull) = pull else {
            return Ok(Standing::Open);
        };
        if members
            .iter()
            .all(|member| member.status != MemberStatus::Sealed)
        {
            return self.close_empty(batch, &members, &pull).await;
        }
        if let Some(execution) = &batch.remediation_execution_id {
            if !self.execution_exists(execution).await? {
                remediation::start(self, batch, issue, execution, &members, &pull).await?;
            }
            if self.submitted(execution, &pull).await? {
                self.keep_armed(batch, issue, &members, &pull).await?;
            }
            return Ok(Standing::Open);
        }
        let live = resolve_job_logical_head(self.orch, &pull.job_id)
            .await
            .map_err(|error| error.to_string())?;
        let standing = standing_residues(self.orch, batch, &members, &live, None).await?;
        if let Some((member, residue)) = standing.into_iter().next() {
            return match residue {
                Residue::Present { without } => {
                    self.remove(batch, issue, &member, &pull, &live, &without)
                        .await?;
                    Ok(Standing::Open)
                }
                _ => {
                    remediation::begin(self, batch, issue, &members, &pull).await?;
                    Ok(Standing::Open)
                }
            };
        }
        if live != pull.head {
            if !carry_in_flight(&self.db, self.id, &batch.branch, &pull.head, &live).await? {
                self.publish(batch, &pull, &live).await?;
            }
            return Ok(Standing::Open);
        }
        self.keep_armed(batch, issue, &members, &pull).await?;
        Ok(Standing::Open)
    }

    async fn keep_armed(
        &self,
        batch: &MergeBatch,
        issue: &str,
        members: &[BatchMember],
        pull: &BatchPull,
    ) -> Result<(), String> {
        let carried_by_an_agent = batch.remediation_execution_id.is_some();
        let intent = merge_intents::get(&self.db, &pull.id).await?;
        let settled = intent
            .as_ref()
            .is_none_or(|intent| intent.state == MergeIntentState::Settled);
        if settled {
            if let Some(refusal) = self.arming_refusal(pull).await? {
                return self
                    .leave_to_a_person(batch, issue, members, pull, &refusal)
                    .await;
            }
        }
        match intent {
            Some(intent) if intent.state != MergeIntentState::Settled => {
                if carried_by_an_agent || intent.request.head_sha != pull.head {
                    return Ok(());
                }
                self.replace_lost_lanes(batch, issue, pull).await
            }
            Some(intent) if intent.request.head_sha == pull.head => {
                if carried_by_an_agent {
                    return Ok(());
                }
                let checks =
                    armed_merge_checks_at_head(self.orch, &pull.job_id, &pull.head).await?;
                if !checks.failed.is_empty()
                    || current_base_conflict(self.orch, &pull.job_id)
                        .await
                        .is_some()
                {
                    return remediation::begin(self, batch, issue, members, pull).await;
                }
                let outcome = intent.outcome.unwrap_or_default();
                let settled = intent.settled_at.unwrap_or(0);
                if armed_merge::was_cancelled(&outcome)
                    || self.orch.services.clock.now() < settled + REARM_AFTER_SECS
                {
                    return Ok(());
                }
                self.tell_parent(
                    batch,
                    &format!("batch-disarmed:{}:{}", batch.id, pull.head),
                    &format!(
                        "{} did not merge although its checks passed, and is tried again: {outcome}",
                        self.address(issue).await?
                    ),
                )
                .await;
                self.arm(pull).await
            }
            Some(_) | None => {
                if !carried_by_an_agent {
                    handoff::file_missing_lanes(self.orch, &pull.job_id, &pull.head).await?;
                }
                self.arm(pull).await
            }
        }
    }

    async fn arm(&self, pull: &BatchPull) -> Result<(), String> {
        let context = resolve_mr_context_for_job(&self.db, &pull.job_id).await?;
        let armed = armed_merge::arm(
            self.orch,
            &self.db,
            &context,
            ArmMerge {
                method: None,
                precondition: None,
                attribution: PrResolutionAttribution::internal(SURFACE, pull.id.as_str()),
                subscriber_job_id: None,
                response_run_id: None,
            },
        )
        .await?;
        log::info!("Batch pull request {}: {armed}", pull.id);
        Ok(())
    }

    async fn replace_lost_lanes(
        &self,
        batch: &MergeBatch,
        issue: &str,
        pull: &BatchPull,
    ) -> Result<(), String> {
        let retries = batch.lane_retries_at(&pull.head);
        if retries > LANE_RETRIES {
            return Ok(());
        }
        if retries == LANE_RETRIES {
            let lost: Vec<_> = handoff::missing_lanes(self.orch, &pull.job_id, &pull.head)
                .await?
                .iter()
                .map(|suite| format!("`{suite}`"))
                .collect();
            if !lost.is_empty() && batches::note_lane_retry(&self.db, batch, &pull.head).await? {
                self.tell_parent(
                    batch,
                    &format!("batch-lanes:{}:{}", batch.id, pull.head),
                    &format!(
                        "{} cannot merge: {} ended without a verdict {LANE_RETRIES} times and is \
                         not requested again. Request it on that pull request once its machine is \
                         healthy, or close the batch to return its pull requests to the line.",
                        self.address(issue).await?,
                        lost.join(", ")
                    ),
                )
                .await;
            }
            return Ok(());
        }
        let filed = handoff::file_missing_lanes(self.orch, &pull.job_id, &pull.head).await?;
        if !filed.is_empty() {
            batches::note_lane_retry(&self.db, batch, &pull.head).await?;
            log::info!("{}: requested again: {}", batch.branch, filed.join(", "));
        }
        Ok(())
    }

    async fn remove(
        &self,
        batch: &MergeBatch,
        issue: &str,
        member: &BatchMember,
        pull: &BatchPull,
        head: &str,
        without: &str,
    ) -> Result<(), String> {
        // WHY: an armed landing holds the merge intent's lock and then the batch's, so the intent is
        // cancelled before the batch is held.
        armed_merge::cancel(
            self.orch,
            &self.db,
            &pull.id,
            Some("a pull request left this batch"),
        )
        .await?;
        let commit = {
            let _held = guard::hold(issue).await;
            let still_open = batch_pull(&self.db, issue, &batch.branch)
                .await?
                .is_some_and(|pull| pull.status == "open");
            if !still_open {
                return Ok(());
            }
            let title = self.title(&member.request.merge_request_id).await?;
            batch_seal::append_tree(
                self.orch,
                self.id,
                &batch.branch,
                head,
                without,
                &format!(
                    "Remove \"{title}\" from the batch\n\n{}",
                    member.outcome.as_deref().unwrap_or_default()
                ),
            )
            .await?
        };
        self.publish(batch, pull, &commit).await?;
        let pull = BatchPull {
            head: commit,
            ..pull.clone()
        };
        handoff::file_missing_lanes(self.orch, &pull.job_id, &pull.head).await?;
        if self.arming_refusal(&pull).await?.is_some() {
            return Ok(());
        }
        self.arm(&pull).await
    }

    async fn publish(
        &self,
        batch: &MergeBatch,
        pull: &BatchPull,
        head: &str,
    ) -> Result<(), String> {
        let context = resolve_mr_context_for_job(&self.db, &pull.job_id).await?;
        if !context.is_local {
            let store = cairn_core_base::jj::project_store_dir(
                &self.orch.config_dir,
                std::path::Path::new(&context.repo_path),
            );
            base_advance::publish_managed_branch_from_host(self.orch, &store, &batch.branch)
                .await?;
        }
        cairn_core_base::merge_requests::queries::update_accepted_branch_head(
            &self.db,
            self.id,
            &batch.branch,
            head,
        )
        .await
        .map_err(|error| error.to_string())?;
        self.orch
            .invalidate_node_check_status(&pull.job_id, "the batch branch moved");
        Ok(())
    }

    async fn fan_out(
        &self,
        batch: &MergeBatch,
        issue: &str,
        members: &[BatchMember],
        pull: &BatchPull,
    ) -> Result<Standing, String> {
        let commit = pull
            .merged_commit
            .as_deref()
            .ok_or_else(|| format!("{} merged without a recorded commit", batch.branch))?;
        let address = self.address(issue).await?;
        let standing =
            standing_residues(self.orch, batch, members, &pull.head, Some(commit)).await?;
        for (member, _) in standing {
            self.report_landed_anyway(batch, &member, &address, commit)
                .await?;
        }
        for member in members {
            if member.status == MemberStatus::Sealed {
                resolve_batched_member(
                    self.orch,
                    &member.job_id,
                    &member.request.head_sha,
                    commit,
                    &address,
                )
                .await?;
                if let Err(error) = settle_github_after_landing(self.orch, &member.job_id).await {
                    log::warn!(
                        "Batch member {} is merged, but GitHub was not told: {error}",
                        member.request.id
                    );
                }
            }
        }
        if !batches::finish_merged(&self.db, &batch.id).await? {
            return Err(format!(
                "{address} merged, and some of its pull requests are not yet recorded as merged"
            ));
        }
        Ok(Standing::Ended)
    }

    async fn report_landed_anyway(
        &self,
        batch: &MergeBatch,
        member: &BatchMember,
        address: &str,
        commit: &str,
    ) -> Result<(), String> {
        let text = format!(
            "{address} merged as {commit} while it still held a change that had left the batch, so \
             that change is on `{}` now:\n\n{}\n\nIt had left because: {}\n\nIts pull request and \
             issue are still open. Revert the change if it should not stand.",
            self.target,
            self.describe(member).await?,
            member.outcome.as_deref().unwrap_or("no reason was recorded")
        );
        let key = format!("batch-landed-cancelled:{}", member.request.id);
        let own = self.parent_of(&member.job_id).await?.map(|(id, _)| id);
        let threads: BTreeSet<String> = batch
            .parent_thread_id
            .clone()
            .into_iter()
            .chain(own)
            .collect();
        for thread in threads {
            self.tell_thread(&thread, &format!("{key}:{thread}"), &text)
                .await?;
        }
        Ok(())
    }

    async fn close_empty(
        &self,
        batch: &MergeBatch,
        members: &[BatchMember],
        pull: &BatchPull,
    ) -> Result<Standing, String> {
        if let Some(execution) = &batch.remediation_execution_id {
            let working = self
                .db
                .query_opt_i64(
                    "SELECT 1 FROM jobs WHERE execution_id = ?1
                        AND COALESCE(head_turn, 'idle') <> 'idle' LIMIT 1",
                    params![execution.as_str()],
                )
                .await
                .map_err(|error| error.to_string())?;
            if working.is_some() {
                return Ok(Standing::Open);
            }
        }
        armed_merge::cancel(
            self.orch,
            &self.db,
            &pull.id,
            Some("every pull request left this batch"),
        )
        .await?;
        crate::close::close_pr_for_job(
            self.orch,
            &pull.job_id,
            Some(PrResolutionAttribution::internal(SURFACE, pull.id.as_str())),
        )
        .await?;
        self.abandon(batch, members).await
    }

    async fn abandon(
        &self,
        batch: &MergeBatch,
        members: &[BatchMember],
    ) -> Result<Standing, String> {
        batches::abandon(&self.db, &batch.id).await?;
        for member in members {
            armed_merge::announce(self.orch, &self.db, &member.job_id).await;
        }
        Ok(Standing::Ended)
    }

    async fn launch(
        &self,
        execution: &str,
        issue: &str,
        launch: (
            cairn_core::models::Recipe,
            cairn_core::models::ExecutionSnapshot,
        ),
    ) -> Result<(), String> {
        let launched = start_prepared_execution(
            self.orch,
            execution.to_owned(),
            issue,
            Box::new(launch),
            self.id,
            None,
            TriggerType::Manual,
            LaunchIntent::NewAttempt,
        )
        .await?;
        if launched.execution.id == execution {
            Ok(())
        } else {
            Err(format!(
                "the execution started as {}, not {execution}",
                launched.execution.id
            ))
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
