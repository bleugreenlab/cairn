use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use cairn_core_base::jj::{
    assess_paths, ConflictCondition, ConflictDiagnostic, DroppedWork, IncomingClassification,
    IncomingCommit, JjEnv, PathAssessment, RestoreVerdict,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

pub(crate) const MAX_ASSESSED_PATHS: usize = 25;

const ASSESSMENT_JOIN_GRACE: std::time::Duration = std::time::Duration::from_secs(1);

const SLOW_ASSESSMENT: std::time::Duration = std::time::Duration::from_secs(1);

pub(crate) const SLOW_ASSESSMENT_LOG_TARGET: &str = "cairn::slow_store_assessment";

pub struct AssessmentScope<'a> {
    pub phase: &'static str,
    pub branch: &'a str,
    pub candidate_paths: usize,
}

pub async fn bounded_store_assessment<T, F>(
    jj: &JjEnv,
    budget: impl Into<cairn_core_base::jj::ComputeBudget>,
    scope: AssessmentScope<'_>,
    work: F,
) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce(&JjEnv) -> Result<T, String> + Send + 'static,
{
    bounded_store_assessment_measured(jj, budget, scope, work)
        .await
        .outcome
}

pub(crate) struct StoreAssessment<T> {
    pub(crate) outcome: Result<T, String>,
    pub(crate) elapsed: std::time::Duration,
    pub(crate) completed_work: Option<std::time::Duration>,
}

pub(crate) async fn bounded_store_assessment_measured<T, F>(
    jj: &JjEnv,
    budget: impl Into<cairn_core_base::jj::ComputeBudget>,
    scope: AssessmentScope<'_>,
    work: F,
) -> StoreAssessment<T>
where
    T: Send + 'static,
    F: FnOnce(&JjEnv) -> Result<T, String> + Send + 'static,
{
    let started = std::time::Instant::now();
    let budget = budget.into();
    let budgeted = budget.scope(jj);
    let worker = tokio::task::spawn_blocking(move || {
        let started = std::time::Instant::now();
        let result = work(&budgeted);
        (result, started.elapsed())
    });
    let mut completed_work = None;
    let joined = match budget.duration() {
        Some(duration) => tokio::time::timeout(duration + ASSESSMENT_JOIN_GRACE, worker).await,
        None => Ok(worker.await),
    };
    let outcome = match joined {
        Ok(Ok((result, elapsed))) => {
            if result.is_ok() {
                completed_work = Some(elapsed);
            }
            result
        }
        Ok(Err(error)) => Err(format!(
            "{} worker for `{}` failed: {error}",
            scope.phase, scope.branch
        )),
        Err(_) => Err(format!(
            "{} for `{}` timed out: operation budget exhausted ({} candidate path(s)); its \
             read-only worker was not waited for past {:.1}s",
            scope.phase,
            scope.branch,
            scope.candidate_paths,
            (budget.duration().expect("a timeout has a finite budget") + ASSESSMENT_JOIN_GRACE)
                .as_secs_f64()
        )),
    };
    let elapsed = started.elapsed();
    if elapsed > SLOW_ASSESSMENT {
        log::warn!(
            target: SLOW_ASSESSMENT_LOG_TARGET,
            "slow {}: branch={} candidate_paths={} elapsed={:.1}s budget={:.1}s outcome={}",
            scope.phase,
            scope.branch,
            scope.candidate_paths,
            elapsed.as_secs_f64(),
            budget.duration().map_or(f64::INFINITY, |duration| duration.as_secs_f64()),
            match &outcome {
                Ok(_) => "completed",
                Err(error) if cairn_core_base::jj::is_jj_timeout_error(error) => "timed out",
                Err(_) => "failed",
            }
        );
    }
    StoreAssessment {
        outcome,
        elapsed,
        completed_work,
    }
}

pub const CONFLICT_DIAGNOSTIC_VERSION: i64 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MarkerState {
    #[default]
    NotMaterialized,
    Pending,
    Materialized,
    Failed,
}

impl MarkerState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::NotMaterialized => "not_materialized",
            Self::Pending => "pending",
            Self::Materialized => "materialized",
            Self::Failed => "failed",
        }
    }

    fn parse(value: Option<&str>) -> Self {
        match value {
            Some("pending") => Self::Pending,
            Some("materialized") => Self::Materialized,
            Some("failed") => Self::Failed,
            _ => Self::NotMaterialized,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ResolutionState {
    #[default]
    Open,
    Resolved,
    Superseded,
}

impl ResolutionState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Resolved => "resolved",
            Self::Superseded => "superseded",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct IncomingIdentity {
    pub base_branch: String,
    pub pr_number: Option<i64>,
    pub issue: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionFile {
    pub path: String,
    pub status: String,
    #[doc(hidden)]
    pub classification: String,
    pub marker_disposition: Option<String>,
}

impl SessionFile {
    pub(crate) fn is_conflicting(&self) -> bool {
        self.classification == IncomingClassification::Conflicting.as_str()
    }
}

#[derive(Debug, Clone)]
pub struct ConflictSession {
    pub intent_id: String,
    pub bookmark: String,
    pub project_id: String,
    pub store_path: String,
    pub target_branch: String,
    pub destination_commit: String,
    pub diagnostic_version: i64,
    pub condition: String,
    pub base: Option<String>,
    pub ours: Option<String>,
    pub theirs: Option<String>,
    pub conflicted_tip: Option<String>,
    pub incoming: IncomingIdentity,
    pub marker_state: MarkerState,
    pub marker_diagnostic: Option<String>,
    pub resolution_state: Option<String>,
    pub updated_at: i64,
    pub replay_requested_at: Option<i64>,
    pub files: Vec<SessionFile>,
    pub resolution_basis: ResolutionBasis,
    pub replay_requested_tip: Option<String>,
    pub replay_requested_destination: Option<String>,
    pub heal_refusal: Option<RecordedHealRefusal>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RecordedHealRefusal {
    pub refusal: cairn_core_base::jj::HealRefusal,
    pub head: String,
    pub destination: String,
    pub resolution: String,
    pub engine_version: u32,
}

pub fn heal_refused_finding(refusal: &cairn_core_base::jj::HealRefusal) -> String {
    format!("The ancestry heal guard found that {}.", refusal.sentence())
}

pub const HEAL_REPEAT_RULE: &str = "The heal is deterministic, so an identical replay is \
     refused before it computes until the branch has a new commit, it carries a different \
     resolution, or the replay engine changes. Waiting for the base to move does not change it: a \
     take-committed-tip replay lands on the base this session recorded, which a base advance \
     leaves the same.";

pub(crate) fn heal_refused_condition(refusal: &cairn_core_base::jj::HealRefusal) -> String {
    format!(
        "Condition: ancestry heal refused. {}",
        heal_refused_finding(refusal)
    )
}

impl RecordedHealRefusal {
    pub(crate) fn refuses(&self, head: &str, destination: &str, resolution: &str) -> bool {
        self.engine_version == cairn_core_base::jj::REPLAY_ENGINE_VERSION
            && self.head == head
            && self.destination == destination
            && self.resolution == resolution
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReplayPass {
    pub item_status: Option<String>,
    pub intent_status: Option<String>,
    pub outcome_kind: Option<String>,
    pub failure_kind: Option<String>,
    pub diagnostic: Option<String>,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayScope {
    Carry,
    CatchUpMerge,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ResolvedSide {
    #[doc(hidden)]
    pub base: String,
    pub theirs: String,
    pub attested: Option<String>,
}

impl ResolvedSide {
    fn is_against(&self, base: &str, theirs: &str) -> bool {
        self.base == base && self.theirs == theirs
    }
}

#[doc(hidden)]
pub type ResolutionBasis = BTreeMap<String, ResolvedSide>;

#[derive(serde::Serialize, serde::Deserialize)]
struct StoredPathBasis {
    path: String,
    base: String,
    theirs: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    attested: Option<String>,
}

#[doc(hidden)]
pub fn encode_basis(basis: &ResolutionBasis) -> Result<Option<String>, String> {
    if basis.is_empty() {
        return Ok(None);
    }
    let rows: Vec<StoredPathBasis> = basis
        .iter()
        .map(|(path, side)| StoredPathBasis {
            path: path.clone(),
            base: side.base.clone(),
            theirs: side.theirs.clone(),
            attested: side.attested.clone(),
        })
        .collect();
    serde_json::to_string(&rows)
        .map(Some)
        .map_err(|error| format!("encode resolution basis: {error}"))
}

#[doc(hidden)]
pub fn drop_superseded(basis: ResolutionBasis, contained: &BTreeSet<String>) -> ResolutionBasis {
    basis
        .into_iter()
        .filter(|(_, side)| !contained.contains(&side.theirs))
        .collect()
}

#[doc(hidden)]
pub fn decode_basis(json: Option<&str>) -> ResolutionBasis {
    json.and_then(|json| serde_json::from_str::<Vec<StoredPathBasis>>(json).ok())
        .unwrap_or_default()
        .into_iter()
        .map(|row| {
            (
                row.path,
                ResolvedSide {
                    base: row.base,
                    theirs: row.theirs,
                    attested: row.attested,
                },
            )
        })
        .collect()
}

impl ConflictSession {
    pub fn fingerprint(&self) -> String {
        let field = |value: &Option<String>| value.clone().unwrap_or_else(|| "?".to_string());
        format!(
            "{}:{}:{}",
            field(&self.base),
            field(&self.ours),
            field(&self.theirs)
        )
    }

    pub fn conflicting(&self) -> impl Iterator<Item = &SessionFile> {
        self.files.iter().filter(|file| file.is_conflicting())
    }

    pub fn clean_on_retry(&self) -> impl Iterator<Item = &SessionFile> {
        self.files.iter().filter(|file| !file.is_conflicting())
    }

    pub fn is_base_drift(&self) -> bool {
        self.condition == ConflictCondition::BaseDrift.as_str()
    }

    pub fn is_unparseable(&self) -> bool {
        self.condition == ConflictCondition::Unparseable.as_str()
    }

    pub fn is_duplicated(&self) -> bool {
        self.condition == ConflictCondition::Duplicated.as_str()
    }

    pub fn is_heal_refused(&self) -> bool {
        self.condition == ConflictCondition::HealRefused.as_str()
    }

    pub fn is_open(&self) -> bool {
        self.resolution_state.as_deref() == Some(ResolutionState::Open.as_str())
    }

    #[doc(hidden)]
    pub fn basis_after(
        &self,
        resolved: &BTreeSet<String>,
        still_deleted: &BTreeSet<String>,
    ) -> ResolutionBasis {
        let mut basis = self.resolution_basis.clone();
        if let (Some(base), Some(theirs)) = (self.base.as_ref(), self.theirs.as_ref()) {
            for file in self
                .conflicting()
                .filter(|file| resolved.contains(&file.path))
            {
                let attested_here = basis
                    .get(&file.path)
                    .is_some_and(|side| side.attested.is_some() && side.is_against(base, theirs));
                if attested_here && still_deleted.contains(&file.path) {
                    continue;
                }
                basis.insert(
                    file.path.clone(),
                    ResolvedSide {
                        base: base.clone(),
                        theirs: theirs.clone(),
                        attested: None,
                    },
                );
            }
        }
        basis
    }

    #[doc(hidden)]
    pub fn attest(
        &self,
        mut basis: ResolutionBasis,
        attestable: &BTreeSet<String>,
        reason: &str,
        scope: ReplayScope,
    ) -> (ResolutionBasis, Vec<String>) {
        let (false, Some(base), Some(theirs)) = (
            self.is_base_drift(),
            self.base.as_deref(),
            self.theirs.as_deref(),
        ) else {
            return (basis, Vec::new());
        };
        let mut attested = Vec::new();
        for path in self.replay_paths(&basis, scope) {
            let covered = basis
                .get(&path)
                .is_some_and(|side| side.attested.is_some() && side.is_against(base, theirs));
            if !attestable.contains(&path) || covered {
                continue;
            }
            basis.insert(
                path.clone(),
                ResolvedSide {
                    base: base.to_string(),
                    theirs: theirs.to_string(),
                    attested: Some(reason.to_string()),
                },
            );
            attested.push(path);
        }
        (basis, attested)
    }

    pub(crate) fn deleted_at(
        &self,
        jj: &JjEnv,
        store: &Path,
        tip: &str,
        paths: &[String],
    ) -> Result<BTreeSet<String>, String> {
        let Some(theirs) = self.theirs.as_deref() else {
            return Ok(BTreeSet::new());
        };
        let at_theirs = cairn_core_base::jj::paths_present_at(jj, store, theirs, paths)?;
        let at_tip = cairn_core_base::jj::paths_present_at(jj, store, tip, paths)?;
        Ok(at_theirs.difference(&at_tip).cloned().collect())
    }

    pub(crate) fn added_on_both_sides_at(
        &self,
        jj: &JjEnv,
        store: &Path,
        tip: &str,
        paths: &[String],
    ) -> Result<BTreeSet<String>, String> {
        let (Some(base), Some(theirs)) = (self.base.as_deref(), self.theirs.as_deref()) else {
            return Ok(BTreeSet::new());
        };
        let at_base = cairn_core_base::jj::paths_present_at(jj, store, base, paths)?;
        let at_theirs = cairn_core_base::jj::paths_present_at(jj, store, theirs, paths)?;
        let at_tip = cairn_core_base::jj::paths_present_at(jj, store, tip, paths)?;
        Ok(at_theirs
            .intersection(&at_tip)
            .filter(|path| !at_base.contains(*path))
            .cloned()
            .collect())
    }

    pub fn resolution_basis_at(
        &self,
        jj: &JjEnv,
        store: &Path,
        tip: &str,
    ) -> Result<ResolutionBasis, String> {
        let Some(ours) = self.ours.as_deref() else {
            return self.without_superseded(jj, store, self.resolution_basis.clone());
        };
        let paths: Vec<String> = self.conflicting().map(|file| file.path.clone()).collect();
        let mut resolved =
            cairn_core_base::jj::paths_changed_between(jj, store, ours, tip, &paths)?;
        if let (false, Some(base), Some(theirs)) = (
            self.is_base_drift(),
            self.base.as_deref(),
            self.theirs.as_deref(),
        ) {
            let unchanged: Vec<String> = paths
                .iter()
                .filter(|path| !resolved.contains(*path))
                .cloned()
                .collect();
            resolved.extend(cairn_core_base::jj::paths_holding_incoming_side(
                jj, store, base, tip, theirs, &unchanged,
            )?);
        }
        let attested_here: Vec<String> = match (self.base.as_deref(), self.theirs.as_deref()) {
            (Some(base), Some(theirs)) => resolved
                .iter()
                .filter(|path| {
                    self.resolution_basis.get(*path).is_some_and(|side| {
                        side.attested.is_some() && side.is_against(base, theirs)
                    })
                })
                .cloned()
                .collect(),
            _ => Vec::new(),
        };
        let still_deleted = if attested_here.is_empty() {
            BTreeSet::new()
        } else {
            let present = cairn_core_base::jj::paths_present_at(jj, store, tip, &attested_here)?;
            attested_here
                .into_iter()
                .filter(|path| !present.contains(path))
                .collect()
        };
        self.without_superseded(jj, store, self.basis_after(&resolved, &still_deleted))
    }

    pub(crate) fn without_superseded(
        &self,
        jj: &JjEnv,
        store: &Path,
        basis: ResolutionBasis,
    ) -> Result<ResolutionBasis, String> {
        let Some(base) = self.base.as_deref() else {
            return Ok(basis);
        };
        let sides: Vec<String> = basis
            .values()
            .map(|side| side.theirs.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        match cairn_core_base::jj::commits_contained_in(jj, store, &sides, base) {
            Ok(contained) => Ok(drop_superseded(basis, &contained)),
            Err(error) if cairn_core_base::jj::is_jj_timeout_error(&error) => Err(error),
            Err(error) => {
                log::warn!(
                    "conflict session for `{}`: which resolved sides `{base}` contains could not \
                     be read ({error}); keeping every resolution basis entry",
                    self.bookmark
                );
                Ok(basis)
            }
        }
    }

    #[doc(hidden)]
    pub fn replay_paths(&self, basis: &ResolutionBasis, scope: ReplayScope) -> Vec<String> {
        let conflicting = self.conflicting().map(|file| file.path.clone());
        let paths: BTreeSet<String> = match scope {
            ReplayScope::Carry => conflicting.chain(basis.keys().cloned()).collect(),
            ReplayScope::CatchUpMerge => conflicting.collect(),
        };
        paths.into_iter().collect()
    }

    pub fn version_is_current(&self) -> bool {
        self.diagnostic_version == CONFLICT_DIAGNOSTIC_VERSION
    }
}

#[derive(Debug, Clone)]
pub struct TipAssessment {
    pub tip: String,
    pub paths: Vec<PathAssessment>,
    pub truncated: usize,
    pub unresolved: Vec<String>,
    #[doc(hidden)]
    pub conflicting: usize,
    #[doc(hidden)]
    pub recorded: RecordedConflict,
    #[doc(hidden)]
    pub deletions: BTreeMap<String, DeletionStanding>,
    #[doc(hidden)]
    pub uncovered_deletions: usize,
    #[doc(hidden)]
    pub additions: BTreeMap<String, AdditionStanding>,
    #[doc(hidden)]
    pub attested: BTreeMap<String, ResolvedSide>,
    #[doc(hidden)]
    pub newly_attested: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum DeletionStanding {
    Attested,
    Outpaced(OutpacedDeletion),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum AdditionStanding {
    Attested,
    Unattested,
}

pub(crate) fn both_added_remedy(theirs: &str) -> String {
    format!(
        "your branch and `{theirs}` both added this file after your branch forked, so there is \
         no earlier version to merge from: a merged view can only set the two whole files \
         against each other, and your file counts as resolved by content only if it keeps \
         every line of `{theirs}`'s in order. If yours was made from `{theirs}`'s (its lines \
         plus your edits), request the replay with `drop_incoming_reason:\"…\"` saying so: the \
         statement is recorded as this file's resolution against `{theirs}`, and the replay \
         carries your file forward from there"
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutpacedDeletion {
    #[doc(hidden)]
    pub from: String,
    #[doc(hidden)]
    pub attested: Option<String>,
    pub to: String,
    #[doc(hidden)]
    pub commits: Result<Vec<IncomingCommit>, String>,
}

const DELETION_COMMITS_LISTED: usize = 10;

pub fn describe_outpaced_deletion(deletion: &OutpacedDeletion) -> String {
    let OutpacedDeletion {
        from,
        attested,
        to,
        commits,
    } = deletion;
    let mut out = match attested {
        Some(reason) => format!(
            "your branch deletes this file. Your statement (\"{reason}\") covered the base's \
             version of it at `{from}`, and the base has changed it again since, up to `{to}`"
        ),
        None => format!(
            "your branch deletes this file, and the base changed it between `{from}` and `{to}`; \
             nothing records those changes as carried into whatever replaced it"
        ),
    };
    match commits {
        Ok(commits) if commits.is_empty() => out.push_str(
            ". No commit in that range changes it under this name, so the change arrived under \
             another one",
        ),
        Ok(commits) => {
            out.push_str(", in:\n");
            for commit in commits.iter().take(DELETION_COMMITS_LISTED) {
                out.push_str(&format!("  - `{}` {}\n", commit.id, commit.subject));
            }
            if commits.len() > DELETION_COMMITS_LISTED {
                out.push_str(&format!(
                    "  - and {} more\n",
                    commits.len() - DELETION_COMMITS_LISTED
                ));
            }
            return out;
        }
        Err(error) => out.push_str(&format!(". The commits could not be listed ({error})")),
    }
    out.push('\n');
    out
}

pub fn deletion_remedy(to: &str) -> String {
    format!(
        "Carry those changes into whatever replaced each file, or confirm they are moot, then \
         request again with `drop_incoming_reason:\"…\"` saying where they went. The reason is \
         recorded as that deletion's resolution against `{to}` and shown on `cairn:~/rebase`."
    )
}

#[derive(Debug, Clone, Default)]
#[doc(hidden)]
pub struct RecordedConflict {
    #[doc(hidden)]
    pub ours: Option<String>,
    #[doc(hidden)]
    pub theirs: String,
    #[doc(hidden)]
    pub at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unproven {
    Drops(DroppedWork),
    Unjudged(String),
    DeletionOutpaced(OutpacedDeletion),
}

impl TipAssessment {
    pub fn unproven(&self) -> Vec<(&str, Unproven)> {
        self.paths
            .iter()
            .filter_map(|assessment| {
                if self.additions.get(&assessment.path) == Some(&AdditionStanding::Attested) {
                    return None;
                }
                let reason = match (self.deletions.get(&assessment.path), &assessment.verdict) {
                    (Some(DeletionStanding::Attested), _) => return None,
                    (Some(DeletionStanding::Outpaced(deletion)), _) => {
                        Unproven::DeletionOutpaced(deletion.clone())
                    }
                    (None, RestoreVerdict::Lossless) => return None,
                    (None, RestoreVerdict::Lossy(dropped)) => Unproven::Drops(dropped.clone()),
                    (None, RestoreVerdict::NotAssessed(reason)) => {
                        Unproven::Unjudged(reason.clone())
                    }
                };
                Some((assessment.path.as_str(), reason))
            })
            .collect()
    }

    pub(crate) fn outpaced_deletions(&self) -> Vec<(&str, &OutpacedDeletion)> {
        self.deletions
            .iter()
            .filter_map(|(path, standing)| match standing {
                DeletionStanding::Outpaced(deletion) => Some((path.as_str(), deletion)),
                DeletionStanding::Attested => None,
            })
            .collect()
    }

    pub fn every_path_is_resolved(&self) -> bool {
        self.truncated == 0
            && self.unresolved.is_empty()
            && !self.paths.is_empty()
            && self.unproven().is_empty()
    }

    pub fn resolves_nothing(&self) -> bool {
        !self.unresolved.is_empty()
            && self.unresolved.len() + self.uncovered_deletions == self.conflicting
    }

    pub fn what_resolves(&self, rebase: &str) -> String {
        let recorded = crate::clock::stamp(self.recorded.at)
            .map(|at| format!(" (recorded {at})"))
            .unwrap_or_default();
        let commit = match self.recorded.ours.as_deref() {
            Some(ours) => format!(
                "a commit that changes it on top of `{ours}`, your branch's tip when this \
                 conflict was recorded{recorded}"
            ),
            None => format!("a commit that changes it after this conflict was recorded{recorded}"),
        };
        let mut out = format!(
            "A conflicting file counts as resolved once your branch has {commit}, or once its \
             committed content already holds both sides — the incoming `{theirs}` inside every \
             conflicting region as well as outside it. Not yet resolved:\n\n",
            theirs = self.recorded.theirs,
        );
        for path in &self.unresolved {
            if self.additions.contains_key(path) {
                out.push_str(&format!(
                    "- `{path}` — {}.\n",
                    both_added_remedy(&self.recorded.theirs)
                ));
                continue;
            }
            out.push_str(&format!(
                "- `{path}` — commit `{rebase}?view=merged&file={path}`, the complete merged \
                 file, or your own resolution of it.\n"
            ));
        }
        out
    }
}

pub fn assess_session_tip(
    jj: &JjEnv,
    store: &Path,
    session: &ConflictSession,
    scope: ReplayScope,
) -> Option<TipAssessment> {
    assess_session_tip_within(jj, store, session, scope, Some(MAX_ASSESSED_PATHS))
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub enum RestoreProof {
    NothingToProve,
    Assessed(Box<TipAssessment>),
    Unavailable(String),
}

#[doc(hidden)]
pub fn assess_session_tip_exhaustively(
    jj: &JjEnv,
    store: &Path,
    session: &ConflictSession,
    attestation: Option<&str>,
    scope: ReplayScope,
) -> RestoreProof {
    if session.is_base_drift() {
        return RestoreProof::NothingToProve;
    }
    let (Some(base), Some(_)) = (session.base.as_deref(), session.theirs.as_deref()) else {
        return RestoreProof::Unavailable(
            "this session did not record both outer coordinates of the merge, so the restore \
             cannot be checked against what arrived"
                .to_string(),
        );
    };
    let Some(tip) = cairn_core_base::jj::bookmark_commit(jj, store, &session.bookmark) else {
        return RestoreProof::Unavailable(format!(
            "the branch bookmark `{}` did not resolve to a commit, so there is no committed tip to \
             check",
            session.bookmark
        ));
    };
    let basis = match session.resolution_basis_at(jj, store, &tip) {
        Ok(basis) => basis,
        Err(error) => {
            return RestoreProof::Unavailable(format!(
                "which conflicting files changed since the conflict was recorded could not be \
                 read ({error})"
            ))
        }
    };
    let replay_paths = session.replay_paths(&basis, scope);
    let deleted = match session.deleted_at(jj, store, &tip, &replay_paths) {
        Ok(deleted) => deleted,
        Err(error) => {
            return RestoreProof::Unavailable(format!(
                "which files your branch deletes could not be read ({error})"
            ))
        }
    };
    let added = match session.added_on_both_sides_at(jj, store, &tip, &replay_paths) {
        Ok(added) => added,
        Err(error) => {
            return RestoreProof::Unavailable(format!(
                "which files both your branch and the base added could not be read ({error})"
            ))
        }
    };
    let (basis, newly_attested) = match attestation {
        Some(reason) => {
            let attestable: BTreeSet<String> = deleted
                .iter()
                .chain(added.iter().filter(|path| !basis.contains_key(*path)))
                .cloned()
                .collect();
            session.attest(basis, &attestable, reason, scope)
        }
        None => (basis, Vec::new()),
    };
    let mut assessment = assess_against_basis(
        jj, store, session, base, &basis, &deleted, &added, tip, scope, None,
    );
    assessment.newly_attested = newly_attested;
    RestoreProof::Assessed(Box::new(assessment))
}

fn assess_session_tip_within(
    jj: &JjEnv,
    store: &Path,
    session: &ConflictSession,
    scope: ReplayScope,
    limit: Option<usize>,
) -> Option<TipAssessment> {
    if session.is_base_drift() {
        return None;
    }
    session.theirs.as_deref()?;
    let base = session.base.as_deref()?;
    let tip = cairn_core_base::jj::bookmark_commit(jj, store, &session.bookmark)?;
    let basis = session
        .resolution_basis_at(jj, store, &tip)
        .unwrap_or_else(|_| session.resolution_basis.clone());
    let replay_paths = session.replay_paths(&basis, scope);
    let deleted = session
        .deleted_at(jj, store, &tip, &replay_paths)
        .unwrap_or_default();
    let added = session
        .added_on_both_sides_at(jj, store, &tip, &replay_paths)
        .unwrap_or_default();
    Some(assess_against_basis(
        jj, store, session, base, &basis, &deleted, &added, tip, scope, limit,
    ))
}

#[allow(clippy::too_many_arguments)]
fn assess_against_basis(
    jj: &JjEnv,
    store: &Path,
    session: &ConflictSession,
    session_base: &str,
    basis: &ResolutionBasis,
    deleted: &BTreeSet<String>,
    added: &BTreeSet<String>,
    tip: String,
    scope: ReplayScope,
    limit: Option<usize>,
) -> TipAssessment {
    let all = session.replay_paths(basis, scope);
    let limit = limit.unwrap_or(all.len());
    let truncated = all.len().saturating_sub(limit);
    let session_theirs = session.theirs.clone().unwrap_or_default();
    let mut groups: BTreeMap<(&str, &str), Vec<String>> = BTreeMap::new();
    for path in all.iter().take(limit) {
        let sides = basis
            .get(path)
            .map_or((session_base, session_theirs.as_str()), |side| {
                (side.base.as_str(), side.theirs.as_str())
            });
        groups.entry(sides).or_default().push(path.clone());
    }
    let mut verdicts: std::collections::HashMap<String, PathAssessment> = groups
        .into_iter()
        .flat_map(|((base, theirs), paths)| assess_paths(jj, store, base, &tip, theirs, &paths))
        .map(|assessment| (assessment.path.clone(), assessment))
        .collect();

    let assessed: Vec<String> = all.iter().take(limit).cloned().collect();
    let deletions = deletion_standings(
        &assessed,
        basis,
        deleted,
        session_base,
        &session_theirs,
        |from, path| {
            cairn_core_base::jj::commits_changing_path(jj, store, from, &session_theirs, path)
        },
    );

    let unresolved: Vec<String> = session
        .conflicting()
        .filter(|file| !basis.contains_key(&file.path) && !deleted.contains(&file.path))
        .map(|file| file.path.clone())
        .collect();
    let uncovered_deletions = session
        .conflicting()
        .filter(|file| !basis.contains_key(&file.path) && deleted.contains(&file.path))
        .count();
    let additions = added
        .iter()
        .map(|path| {
            let attested = basis.get(path).is_some_and(|side| {
                side.attested.is_some() && side.is_against(session_base, &session_theirs)
            });
            let standing = if attested {
                AdditionStanding::Attested
            } else {
                AdditionStanding::Unattested
            };
            (path.clone(), standing)
        })
        .collect();
    TipAssessment {
        paths: all
            .iter()
            .take(limit)
            .filter_map(|path| verdicts.remove(path))
            .collect(),
        truncated,
        tip,
        unresolved,
        conflicting: session.conflicting().count(),
        recorded: RecordedConflict {
            ours: session.ours.clone(),
            theirs: session_theirs,
            at: session.updated_at,
        },
        deletions,
        uncovered_deletions,
        additions,
        attested: basis
            .iter()
            .filter(|(_, side)| side.attested.is_some())
            .map(|(path, side)| (path.clone(), side.clone()))
            .collect(),
        newly_attested: Vec::new(),
    }
}

#[doc(hidden)]
pub fn deletion_standings(
    paths: &[String],
    basis: &ResolutionBasis,
    deleted: &BTreeSet<String>,
    session_base: &str,
    session_theirs: &str,
    mut commits_since: impl FnMut(&str, &str) -> Result<Vec<IncomingCommit>, String>,
) -> BTreeMap<String, DeletionStanding> {
    paths
        .iter()
        .filter(|path| deleted.contains(*path))
        .map(|path| {
            let attested = basis
                .get(path)
                .and_then(|side| side.attested.as_ref().map(|reason| (side, reason)));
            let standing = match attested {
                Some((side, _)) if side.is_against(session_base, session_theirs) => {
                    DeletionStanding::Attested
                }
                _ => {
                    let from = attested
                        .map_or(session_base, |(side, _)| side.theirs.as_str())
                        .to_string();
                    let commits = commits_since(&from, path);
                    DeletionStanding::Outpaced(OutpacedDeletion {
                        from,
                        attested: attested.map(|(_, reason)| reason.clone()),
                        to: session_theirs.to_string(),
                        commits,
                    })
                }
            };
            (path.clone(), standing)
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum ReplayDecision {
    Proceed,
    Refuse(String),
    ProceedOnStatedReason(String),
}

#[doc(hidden)]
pub fn decide_replay(proof: &RestoreProof, stated_reason: Option<&str>) -> ReplayDecision {
    let blocker = match proof {
        RestoreProof::NothingToProve => return ReplayDecision::Proceed,
        RestoreProof::Assessed(assessment) if assessment.resolves_nothing() => {
            let mut refusal = format!(
                "Refusing this replay: your committed tip `{tip}` resolves none of this \
                 conflict's files against `{theirs}`, so there is no resolution to take. \
                 `resolution:\"take-committed-tip\"` would land each conflicting file as simply \
                 your side of the conflict.\n\n{what}\nCommit those and request again. To move the \
                 branch without taking content from either side, request a plain \
                 `{{action:\"replay\"}}` instead.",
                tip = assessment.tip,
                theirs = assessment.recorded.theirs,
                what = assessment.what_resolves("cairn:~/rebase"),
            );
            let deletions = assessment.outpaced_deletions();
            if !deletions.is_empty() {
                refusal.push_str("\n\n");
                refusal.push_str(&outpaced_deletions_section(
                    &deletions,
                    &assessment.recorded.theirs,
                ));
            }
            return ReplayDecision::Refuse(refusal);
        }
        RestoreProof::Unavailable(why) => format!(
            "Refusing this replay: `resolution:\"take-committed-tip\"` restores each conflicting \
             file WHOLE from your branch's committed tip, and whether that keeps everything both \
             sides have could not be established — {why}.\n\nThis is not a finding about your \
             resolution; it is the absence of one. Re-reading `cairn:~/rebase` and requesting \
             again is worth trying, since some of these are transient."
        ),
        RestoreProof::Assessed(assessment) if assessment.truncated > 0 => format!(
            "Refusing this replay: only {} of {} conflicting file(s) were checked for dropped \
             work, and a replay is not accepted on an answer about some of them. This is a defect \
             in the guard rather than anything about your branch — please report it.",
            assessment.paths.len(),
            assessment.paths.len() + assessment.truncated
        ),
        RestoreProof::Assessed(assessment) => {
            let unproven = assessment.unproven();
            if unproven.is_empty() {
                return ReplayDecision::Proceed;
            }
            unproven_refusal(&unproven)
        }
    };
    match stated_reason {
        None => ReplayDecision::Refuse(blocker),
        Some(reason) => ReplayDecision::ProceedOnStatedReason(format!(
            "You accepted a whole-file restore that was not proven to keep everything both sides \
             have, because: {reason}. That is recorded in the runner log."
        )),
    }
}

fn unproven_refusal(unproven: &[(&str, Unproven)]) -> String {
    let mut out = format!(
        "Refusing this replay: `resolution:\"take-committed-tip\"` restores each conflicting file \
         WHOLE from your branch's committed tip, and for {} of them that restore cannot be shown \
         to keep everything both sides have. Requesting it as-is could throw work away with \
         nothing saying so.\n\n",
        unproven.len()
    );

    let drops: Vec<(&str, &DroppedWork)> = unproven
        .iter()
        .filter_map(|(path, reason)| match reason {
            Unproven::Drops(dropped) => Some((*path, dropped)),
            Unproven::Unjudged(_) | Unproven::DeletionOutpaced(_) => None,
        })
        .collect();
    if !drops.is_empty() {
        out.push_str("Incoming work that WOULD be dropped:\n\n");
        for (path, dropped) in &drops {
            out.push_str(&format!(
                "- `{path}` — {} hunk(s), {} line(s). Read \
                 `cairn:~/rebase?view=merged&file={path}`.\n\n```diff\n{}\n```\n\n",
                dropped.hunks,
                dropped.added_lines,
                refusal_excerpt(&dropped.diff)
            ));
        }
        out.push_str(
            "Each of those reads gives you the COMPLETE merged file: your resolution kept where \
             both sides changed the same lines, both sides' lines kept where each only inserted \
             at the same spot, the incoming hunks carried everywhere else, and no conflict \
             markers. Commit it and request the replay again — it is accepted then, because your \
             tip genuinely contains both sides and the whole-file restore is exactly right.\n\n",
        );
    }

    let deletions: Vec<(&str, &OutpacedDeletion)> = unproven
        .iter()
        .filter_map(|(path, reason)| match reason {
            Unproven::DeletionOutpaced(deletion) => Some((*path, deletion)),
            Unproven::Drops(_) | Unproven::Unjudged(_) => None,
        })
        .collect();
    if let Some((_, first)) = deletions.first() {
        out.push_str(&outpaced_deletions_section(&deletions, &first.to));
        out.push_str("\n\n");
    }

    let unjudged: Vec<(&str, &str)> = unproven
        .iter()
        .filter_map(|(path, reason)| match reason {
            Unproven::Unjudged(reason) => Some((*path, reason.as_str())),
            Unproven::Drops(_) | Unproven::DeletionOutpaced(_) => None,
        })
        .collect();
    if !unjudged.is_empty() {
        out.push_str("Paths this merge could not judge, which the restore still covers:\n\n");
        for (path, reason) in &unjudged {
            out.push_str(&format!("- `{path}` — {reason}.\n"));
        }
        out.push_str(
            "\nThere is no merged file to hand you for these: the decision is yours. Read both \
             sides, and if keeping your committed version is right, say so below.\n\n",
        );
    }

    out.push_str(
        "If proceeding is deliberate, say why and the request goes through: add \
         `drop_incoming_reason:\"…\"` to this payload. The reason is recorded.",
    );
    out
}

fn outpaced_deletions_section(deletions: &[(&str, &OutpacedDeletion)], to: &str) -> String {
    let mut out = String::from("Files your branch deletes that the base has edited since:\n\n");
    for (path, deletion) in deletions {
        out.push_str(&format!(
            "- `{path}` — {}",
            describe_outpaced_deletion(deletion)
        ));
    }
    out.push('\n');
    out.push_str(&deletion_remedy(to));
    out
}

const REFUSAL_DIFF_LINES: usize = 24;

#[doc(hidden)]
pub fn refusal_excerpt(diff: &str) -> String {
    let lines: Vec<&str> = diff.lines().collect();
    if lines.len() <= REFUSAL_DIFF_LINES {
        return lines.join("\n");
    }
    format!(
        "{}\n… {} more line(s) in the merged view",
        lines[..REFUSAL_DIFF_LINES].join("\n"),
        lines.len() - REFUSAL_DIFF_LINES
    )
}

#[doc(hidden)]
pub async fn record_conflict_session(
    db: &LocalDb,
    intent_id: &str,
    bookmark: &str,
    diagnostic: &ConflictDiagnostic,
    incoming: &IncomingIdentity,
    basis: &ResolutionBasis,
    heal_refusal: Option<&RecordedHealRefusal>,
) -> Result<(), String> {
    let basis_json = encode_basis(basis)?;
    let heal_refusal_json = heal_refusal
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| format!("encode heal refusal: {error}"))?;
    db.execute(
        "UPDATE jj_reconcile_items SET
           diagnostic_version = ?3,
           conflict_condition = ?4,
           base_commit = ?5,
           ours_commit = ?6,
           theirs_commit = ?7,
           conflicted_tip = ?8,
           incoming_pr_number = ?9,
           incoming_issue = ?10,
           incoming_base_branch = ?11,
           marker_state = COALESCE(marker_state, ?12),
           resolution_state = ?13,
           -- A fresh conflict means any earlier replay request has resolved into
           -- a new situation, so a surviving timestamp would describe a request
           -- nobody is waiting on. An unserved typed request is the exception:
           -- only the pass that serves it may withdraw it.
           replay_requested_at = CASE WHEN replay_request_id IS NOT NULL
             AND replay_served_at IS NULL THEN replay_requested_at END,
           replay_requested_tip = CASE WHEN replay_request_id IS NOT NULL
             AND replay_served_at IS NULL THEN replay_requested_tip END,
           replay_requested_destination = CASE WHEN replay_request_id IS NOT NULL
             AND replay_served_at IS NULL THEN replay_requested_destination END,
           resolution_basis_json = ?14,
           heal_refusal_json = ?15
         WHERE intent_id = ?1 AND bookmark = ?2",
        params![
            intent_id,
            bookmark,
            CONFLICT_DIAGNOSTIC_VERSION,
            diagnostic.condition.as_str(),
            diagnostic.base.as_deref(),
            diagnostic.ours.as_deref(),
            diagnostic.theirs.as_deref(),
            diagnostic.conflicted_tip.as_deref(),
            incoming.pr_number,
            incoming.issue.as_deref(),
            incoming.base_branch.as_str(),
            MarkerState::NotMaterialized.as_str(),
            ResolutionState::Open.as_str(),
            basis_json.as_deref(),
            heal_refusal_json.as_deref(),
        ],
    )
    .await
    .map_err(|error| format!("persist conflict session: {error}"))?;

    db.execute(
        "DELETE FROM jj_reconcile_incoming_files WHERE intent_id = ?1 AND bookmark = ?2",
        params![intent_id, bookmark],
    )
    .await
    .map_err(|error| format!("clear conflict session inventory: {error}"))?;

    for file in &diagnostic.incoming {
        db.execute(
            "INSERT INTO jj_reconcile_incoming_files
               (intent_id, bookmark, path, status, classification)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(intent_id, bookmark, path) DO UPDATE SET
               status = excluded.status,
               classification = excluded.classification",
            params![
                intent_id,
                bookmark,
                file.path.as_str(),
                file.status.as_str(),
                file.classification.as_str(),
            ],
        )
        .await
        .map_err(|error| format!("persist conflict session inventory: {error}"))?;
    }
    Ok(())
}

pub(crate) async fn record_attested_basis(
    db: &LocalDb,
    intent_id: &str,
    bookmark: &str,
    basis: &ResolutionBasis,
) -> Result<(), String> {
    let basis_json = encode_basis(basis)?;
    db.execute(
        "UPDATE jj_reconcile_items SET resolution_basis_json = ?3
         WHERE intent_id = ?1 AND bookmark = ?2",
        params![intent_id, bookmark, basis_json.as_deref()],
    )
    .await
    .map_err(|error| format!("record attested deletions: {error}"))?;
    Ok(())
}

const REPLAY_RESOLUTION_PLAIN: &str = "plain";
const REPLAY_RESOLUTION_TAKE_COMMITTED_TIP: &str = "take-committed-tip";

fn parse_replay_resolution(
    request_id: &str,
    bookmark: &str,
    resolution: Option<&str>,
) -> Result<bool, String> {
    match resolution {
        Some(REPLAY_RESOLUTION_TAKE_COMMITTED_TIP) => Ok(true),
        Some(REPLAY_RESOLUTION_PLAIN) => Ok(false),
        other => Err(format!(
            "pending replay request `{request_id}` for `{bookmark}` has an unknown resolution \
             {other:?}"
        )),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct PendingReplayRequest {
    #[doc(hidden)]
    pub id: String,
    #[doc(hidden)]
    pub intent_id: String,
    pub(crate) project_id: String,
    pub(crate) store_path: String,
    pub(crate) target_branch: String,
    #[doc(hidden)]
    pub destination_commit: String,
    #[doc(hidden)]
    pub bookmark: String,
    pub(crate) requested_tip: Option<String>,
    #[doc(hidden)]
    pub take_committed_tip: bool,
    #[doc(hidden)]
    pub drop_incoming_reason: Option<String>,
    #[doc(hidden)]
    pub withdrawal: Option<cairn_core_base::jj::IntegrationWithdrawal>,
    pub(crate) requested_at: i64,
    pub(crate) parent_request_id: Option<String>,
}

#[cfg(any(test, feature = "test-utils"))]
#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn queue_replay_request(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    target_branch: &str,
    destination: &str,
    bookmark: &str,
    tip: Option<&str>,
    take_committed_tip: bool,
    drop_incoming_reason: Option<&str>,
) -> Result<PendingReplayRequest, String> {
    queue_replay_with_withdrawal(
        db,
        project_id,
        store,
        target_branch,
        destination,
        bookmark,
        tip,
        take_committed_tip,
        drop_incoming_reason,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn queue_replay_with_withdrawal(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    target_branch: &str,
    destination: &str,
    bookmark: &str,
    tip: Option<&str>,
    take_committed_tip: bool,
    drop_incoming_reason: Option<&str>,
    withdrawal: Option<&cairn_core_base::jj::IntegrationWithdrawal>,
) -> Result<PendingReplayRequest, String> {
    queue_request(
        db,
        project_id,
        store,
        target_branch,
        destination,
        bookmark,
        tip,
        take_committed_tip,
        drop_incoming_reason,
        withdrawal,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn queue_increment_request(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    target_branch: &str,
    destination: &str,
    bookmark: &str,
    tip: &str,
    parent: &PendingReplayRequest,
) -> Result<PendingReplayRequest, String> {
    queue_request(
        db,
        project_id,
        store,
        target_branch,
        destination,
        bookmark,
        Some(tip),
        false,
        None,
        None,
        Some(parent),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn queue_request(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    target_branch: &str,
    destination: &str,
    bookmark: &str,
    tip: Option<&str>,
    take_committed_tip: bool,
    drop_incoming_reason: Option<&str>,
    withdrawal: Option<&cairn_core_base::jj::IntegrationWithdrawal>,
    parent: Option<&PendingReplayRequest>,
) -> Result<PendingReplayRequest, String> {
    let request_id = uuid::Uuid::new_v4().to_string();
    let fresh_intent_id = uuid::Uuid::new_v4().to_string();
    let requested_at = chrono::Utc::now().timestamp();
    let resolution = if take_committed_tip {
        REPLAY_RESOLUTION_TAKE_COMMITTED_TIP
    } else {
        REPLAY_RESOLUTION_PLAIN
    };
    let source = match parent {
        Some(parent) => format!(
            "increment after landing {} (request {})",
            parent.destination_commit, parent.id
        ),
        None => format!("replay requested for {bookmark}"),
    };
    let sources = serde_json::to_string(&[source])
        .map_err(|error| format!("encode replay request source: {error}"))?;
    let mut request = PendingReplayRequest {
        id: request_id,
        intent_id: String::new(),
        project_id: project_id.to_string(),
        store_path: store.to_string_lossy().into_owned(),
        target_branch: target_branch.to_string(),
        destination_commit: destination.to_string(),
        bookmark: bookmark.to_string(),
        requested_tip: tip.map(str::to_string),
        take_committed_tip,
        drop_incoming_reason: drop_incoming_reason.map(str::to_string),
        withdrawal: withdrawal.cloned(),
        requested_at,
        parent_request_id: parent.map(|parent| parent.id.clone()),
    };
    let withdrawal_json = withdrawal
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| error.to_string())?;
    let queued = request.clone();
    let intent_id = db
        .write(|conn| {
            let request = queued.clone();
            let fresh_intent_id = fresh_intent_id.clone();
            let sources = sources.clone();
            let withdrawal_json = withdrawal_json.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO jj_reconcile_intents
                       (id, project_id, store_path, target_branch, destination_commit,
                        trigger_sources_json, status, created_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'completed', ?7, ?7)
                     ON CONFLICT(project_id, store_path, target_branch, destination_commit)
                     DO NOTHING",
                    params![
                        fresh_intent_id.as_str(),
                        request.project_id.as_str(),
                        request.store_path.as_str(),
                        request.target_branch.as_str(),
                        request.destination_commit.as_str(),
                        sources.as_str(),
                        request.requested_at
                    ],
                )
                .await?;
                let mut rows = conn
                    .query(
                        "SELECT id FROM jj_reconcile_intents
                         WHERE project_id = ?1 AND store_path = ?2
                           AND target_branch = ?3 AND destination_commit = ?4",
                        params![
                            request.project_id.as_str(),
                            request.store_path.as_str(),
                            request.target_branch.as_str(),
                            request.destination_commit.as_str()
                        ],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let intent_id = row.text(0)?;
                drop(rows);

                conn.execute(
                    "UPDATE jj_reconcile_items SET replay_served_at = ?3
                     WHERE bookmark = ?1
                       AND replay_request_id IS NOT NULL AND replay_served_at IS NULL
                       AND intent_id IN (SELECT id FROM jj_reconcile_intents WHERE store_path = ?2)",
                    params![
                        request.bookmark.as_str(),
                        request.store_path.as_str(),
                        request.requested_at
                    ],
                )
                .await?;

                conn.execute(
                    "INSERT INTO jj_reconcile_items
                       (intent_id, bookmark, observed_tip, status, updated_at,
                        replay_request_id, replay_resolution, replay_drop_incoming_reason,
                        replay_served_at, replay_requested_at, replay_requested_tip,
                        replay_requested_destination, replay_parent_request_id, replay_withdrawal_json)
                     VALUES (?1, ?2, ?3, 'pending', ?4, ?5, ?6, ?7, NULL, ?4, ?3, ?8, ?9, ?10)
                     ON CONFLICT(intent_id, bookmark) DO UPDATE SET
                       replay_request_id = excluded.replay_request_id,
                       replay_parent_request_id = excluded.replay_parent_request_id,
                       replay_resolution = excluded.replay_resolution,
                       replay_drop_incoming_reason = excluded.replay_drop_incoming_reason,
                       replay_withdrawal_json = excluded.replay_withdrawal_json,
                       replay_served_at = NULL,
                       replay_result_json = NULL,
                       replay_requested_at = excluded.replay_requested_at,
                       replay_requested_tip = excluded.replay_requested_tip,
                       replay_requested_destination = excluded.replay_requested_destination",
                    params![
                        intent_id.as_str(),
                        request.bookmark.as_str(),
                        request.requested_tip.as_deref(),
                        request.requested_at,
                        request.id.as_str(),
                        resolution,
                        request.drop_incoming_reason.as_deref(),
                        request.destination_commit.as_str(),
                        request.parent_request_id.as_deref(),
                        withdrawal_json.as_deref()
                    ],
                )
                .await?;
                Ok(Some(intent_id))
            })
        })
        .await
        .map_err(|error| format!("queue replay request: {error}"))?;
    request.intent_id = intent_id.ok_or_else(|| {
        format!(
            "queue replay request for `{bookmark}`: the reconcile intent at `{destination}` \
             vanished while it was being ensured"
        )
    })?;
    Ok(request)
}

const PENDING_REQUEST_COLUMNS: &str = "i.replay_request_id, i.intent_id, n.project_id, \
     n.store_path, n.target_branch, n.destination_commit, i.bookmark, i.replay_requested_tip, \
     i.replay_resolution, i.replay_drop_incoming_reason, i.replay_requested_at, \
     i.replay_parent_request_id, i.replay_withdrawal_json";

struct StoredReplayRequest {
    request: PendingReplayRequest,
    resolution: Option<String>,
    withdrawal: Option<String>,
}

fn pending_request_row(
    row: &cairn_db::turso::Row,
) -> cairn_db::storage::DbResult<StoredReplayRequest> {
    Ok(StoredReplayRequest {
        request: PendingReplayRequest {
            id: row.text(0)?,
            intent_id: row.text(1)?,
            project_id: row.text(2)?,
            store_path: row.text(3)?,
            target_branch: row.text(4)?,
            destination_commit: row.text(5)?,
            bookmark: row.text(6)?,
            requested_tip: row.opt_text(7)?,
            take_committed_tip: false,
            drop_incoming_reason: row.opt_text(9)?,
            requested_at: row.opt_i64(10)?.unwrap_or(0),
            parent_request_id: row.opt_text(11)?,
            withdrawal: None,
        },
        resolution: row.opt_text(8)?,
        withdrawal: row.opt_text(12)?,
    })
}

fn judged_request(stored: StoredReplayRequest) -> Result<PendingReplayRequest, String> {
    let mut request = stored.request;
    request.take_committed_tip =
        parse_replay_resolution(&request.id, &request.bookmark, stored.resolution.as_deref())?;
    request.withdrawal = stored
        .withdrawal
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|error| {
            format!(
                "replay request {} has an invalid integration withdrawal: {error}",
                request.id
            )
        })?;
    Ok(request)
}

#[doc(hidden)]
pub async fn load_pending_replay_request(
    db: &LocalDb,
    store: &Path,
    bookmark: &str,
) -> Result<Option<PendingReplayRequest>, String> {
    let store = store.to_string_lossy().into_owned();
    let bookmark = bookmark.to_string();
    db.read(move |conn| {
        let (store, bookmark) = (store.clone(), bookmark.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT {PENDING_REQUEST_COLUMNS}
                         FROM jj_reconcile_items i
                         JOIN jj_reconcile_intents n ON n.id = i.intent_id
                         WHERE i.bookmark = ?1 AND n.store_path = ?2
                           AND i.replay_request_id IS NOT NULL AND i.replay_served_at IS NULL
                           AND i.replay_requested_at IS NOT NULL
                         ORDER BY i.replay_requested_at DESC, i.rowid DESC LIMIT 1"
                    ),
                    params![bookmark, store],
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(pending_request_row(&row)?)),
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|error| format!("load pending replay request: {error}"))?
    .map(judged_request)
    .transpose()
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct ListedReplayRequest {
    #[doc(hidden)]
    pub id: String,
    pub(crate) store_path: String,
    #[doc(hidden)]
    pub bookmark: String,
    #[doc(hidden)]
    pub request: Result<PendingReplayRequest, String>,
}

#[doc(hidden)]
pub async fn list_pending_replay_requests(
    db: &LocalDb,
) -> Result<Vec<ListedReplayRequest>, String> {
    let rows = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT {PENDING_REQUEST_COLUMNS}
                             FROM jj_reconcile_items i
                             JOIN jj_reconcile_intents n ON n.id = i.intent_id
                             WHERE i.replay_request_id IS NOT NULL
                               AND i.replay_served_at IS NULL
                               AND i.replay_requested_at IS NOT NULL
                             ORDER BY n.store_path, i.bookmark,
                                      i.replay_requested_at DESC, i.rowid DESC"
                        ),
                        (),
                    )
                    .await?;
                let mut all = Vec::new();
                while let Some(row) = rows.next().await? {
                    all.push(pending_request_row(&row)?);
                }
                Ok(all)
            })
        })
        .await
        .map_err(|error| format!("list pending replay requests: {error}"))?;
    let mut newest = Vec::new();
    let mut seen = BTreeSet::new();
    for row in rows {
        if seen.insert((row.request.store_path.clone(), row.request.bookmark.clone())) {
            newest.push(ListedReplayRequest {
                id: row.request.id.clone(),
                store_path: row.request.store_path.clone(),
                bookmark: row.request.bookmark.clone(),
                request: judged_request(row),
            });
        }
    }
    Ok(newest)
}

#[doc(hidden)]
pub async fn replay_request_destination(
    db: &LocalDb,
    request_id: &str,
) -> Result<Option<String>, String> {
    db.query_text(
        "SELECT n.destination_commit FROM jj_reconcile_items i
           JOIN jj_reconcile_intents n ON n.id = i.intent_id
          WHERE i.replay_request_id = ?1 LIMIT 1",
        (request_id.to_string(),),
    )
    .await
    .map_err(|error| format!("read replay request `{request_id}`: {error}"))
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct ServedReplay {
    pass: ReplayPass,
    destination: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayRequestState {
    Pending,
    Served {
        pass: ReplayPass,
        destination: String,
    },
    Superseded,
}

#[doc(hidden)]
pub async fn mark_replay_request_served(
    db: &LocalDb,
    request: &PendingReplayRequest,
    current_intent_id: &str,
) -> Result<bool, String> {
    let request = request.clone();
    let current_intent_id = current_intent_id.to_string();
    db.write(|conn| {
        let request = request.clone();
        let current_intent_id = current_intent_id.clone();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp();
            let mut rows = conn
                .query(
                    "SELECT i.status, n.status, i.outcome_kind, i.failure_kind,
                            i.last_diagnostic, i.updated_at, n.destination_commit
                     FROM jj_reconcile_items i
                     JOIN jj_reconcile_intents n ON n.id = i.intent_id
                     WHERE i.intent_id = ?1 AND i.bookmark = ?2",
                    params![current_intent_id.as_str(), request.bookmark.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(Err(format!(
                    "mark replay request `{}` served: the serving pass `{current_intent_id}` \
                     recorded nothing for `{}`; the request stays pending",
                    request.id, request.bookmark
                )));
            };
            let served = ServedReplay {
                pass: ReplayPass {
                    item_status: row.opt_text(0)?,
                    intent_status: row.opt_text(1)?,
                    outcome_kind: row.opt_text(2)?,
                    failure_kind: row.opt_text(3)?,
                    diagnostic: row.opt_text(4)?,
                    updated_at: row.opt_i64(5)?.unwrap_or(now),
                },
                destination: row.text(6)?,
            };
            drop(rows);
            if served.pass.outcome_kind.is_none() && served.pass.failure_kind.is_none() {
                return Ok(Err(format!(
                    "mark replay request `{}` served: the serving pass `{current_intent_id}` \
                     has no terminal outcome for `{}`; the request stays pending",
                    request.id, request.bookmark
                )));
            }
            let served = serde_json::to_string(&served).unwrap_or_default();
            let consumed = conn
                .execute(
                    "UPDATE jj_reconcile_items SET replay_served_at = ?4, replay_result_json = ?5
                     WHERE intent_id = ?1 AND bookmark = ?2 AND replay_request_id = ?3
                       AND replay_served_at IS NULL",
                    params![
                        request.intent_id.as_str(),
                        request.bookmark.as_str(),
                        request.id.as_str(),
                        now,
                        served.as_str()
                    ],
                )
                .await?;
            Ok(Ok(consumed > 0))
        })
    })
    .await
    .map_err(|error| format!("mark replay request served: {error}"))?
}

#[doc(hidden)]
pub async fn close_replay_request(
    db: &LocalDb,
    request_id: &str,
    bookmark: &str,
    failure_kind: &str,
    diagnostic: &str,
) -> Result<bool, String> {
    let (request_id, bookmark) = (request_id.to_string(), bookmark.to_string());
    let (failure_kind, diagnostic) = (failure_kind.to_string(), diagnostic.to_string());
    db.write(|conn| {
        let (request_id, bookmark) = (request_id.clone(), bookmark.clone());
        let (failure_kind, diagnostic) = (failure_kind.clone(), diagnostic.clone());
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp();
            let mut rows = conn
                .query(
                    "SELECT n.destination_commit FROM jj_reconcile_items i
                     JOIN jj_reconcile_intents n ON n.id = i.intent_id
                     WHERE i.bookmark = ?1 AND i.replay_request_id = ?2
                       AND i.replay_served_at IS NULL",
                    params![bookmark.as_str(), request_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(false);
            };
            let served = ServedReplay {
                pass: ReplayPass {
                    failure_kind: Some(failure_kind),
                    diagnostic: Some(diagnostic),
                    updated_at: now,
                    ..ReplayPass::default()
                },
                destination: row.text(0)?,
            };
            drop(rows);
            let served = serde_json::to_string(&served).unwrap_or_default();
            let closed = conn
                .execute(
                    "UPDATE jj_reconcile_items SET replay_served_at = ?3, replay_result_json = ?4
                     WHERE bookmark = ?1 AND replay_request_id = ?2
                       AND replay_served_at IS NULL",
                    params![bookmark.as_str(), request_id.as_str(), now, served.as_str()],
                )
                .await?;
            Ok(closed > 0)
        })
    })
    .await
    .map_err(|error| format!("close replay request: {error}"))
}

pub(crate) async fn note_replay_request(
    db: &LocalDb,
    request: &PendingReplayRequest,
    diagnostic: &str,
) -> Result<(), String> {
    db.execute(
        "UPDATE jj_reconcile_items SET last_diagnostic = ?4
         WHERE intent_id = ?1 AND bookmark = ?2 AND replay_request_id = ?3
           AND replay_served_at IS NULL",
        params![
            request.intent_id.as_str(),
            request.bookmark.as_str(),
            request.id.as_str(),
            diagnostic
        ],
    )
    .await
    .map_err(|error| format!("note replay request: {error}"))?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LatestReplayRequest {
    pub id: String,
    pub requested_at: i64,
    pub requested_tip: Option<String>,
    pub target_branch: String,
    pub destination_commit: String,
    pub state: ReplayRequestState,
    pub opened_by: Option<(String, String)>,
}

pub async fn latest_replay_request(
    db: &LocalDb,
    job_id: &str,
    bookmark: &str,
) -> Result<Option<LatestReplayRequest>, String> {
    let (job_id, bookmark) = (job_id.to_string(), bookmark.to_string());
    let row = db
        .read(move |conn| {
            let (job_id, bookmark) = (job_id.clone(), bookmark.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT i.replay_request_id, i.replay_requested_at, i.replay_served_at,
                                i.replay_result_json, i.replay_requested_tip, n.target_branch,
                                n.destination_commit, i.replay_parent_request_id,
                                (SELECT pn.destination_commit FROM jj_reconcile_items pi
                                   JOIN jj_reconcile_intents pn ON pn.id = pi.intent_id
                                  WHERE pi.replay_request_id = i.replay_parent_request_id
                                  LIMIT 1)
                         FROM jj_reconcile_items i
                         JOIN jj_reconcile_intents n ON n.id = i.intent_id
                         WHERE i.bookmark = ?2 AND i.replay_request_id IS NOT NULL
                           AND n.project_id = (SELECT project_id FROM jobs WHERE id = ?1)
                         ORDER BY i.replay_requested_at DESC, i.rowid DESC LIMIT 1",
                        params![job_id, bookmark],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some((
                    row.text(0)?,
                    row.opt_i64(1)?.unwrap_or(0),
                    row.opt_i64(2)?,
                    row.opt_text(3)?,
                    row.opt_text(4)?,
                    row.text(5)?,
                    row.text(6)?,
                    row.opt_text(7)?.zip(row.opt_text(8)?),
                )))
            })
        })
        .await
        .map_err(|error| format!("load the latest replay request: {error}"))?;
    let Some((
        id,
        requested_at,
        served_at,
        result,
        requested_tip,
        target_branch,
        destination,
        opened_by,
    )) = row
    else {
        return Ok(None);
    };
    let state = match (served_at, result) {
        (None, _) => ReplayRequestState::Pending,
        (Some(_), None) => ReplayRequestState::Superseded,
        (Some(_), Some(result)) => {
            let served: ServedReplay = serde_json::from_str(&result).map_err(|error| {
                format!("replay request `{id}` has an unreadable result: {error}")
            })?;
            ReplayRequestState::Served {
                pass: served.pass,
                destination: served.destination,
            }
        }
    };
    Ok(Some(LatestReplayRequest {
        id,
        requested_at,
        requested_tip,
        target_branch,
        destination_commit: destination,
        state,
        opened_by,
    }))
}

#[doc(hidden)]
pub async fn replay_request_state(
    db: &LocalDb,
    request: &PendingReplayRequest,
) -> Result<ReplayRequestState, String> {
    let (intent_id, bookmark) = (request.intent_id.clone(), request.bookmark.clone());
    let row = db
        .read(move |conn| {
            let (intent_id, bookmark) = (intent_id.clone(), bookmark.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT replay_request_id, replay_served_at, replay_result_json
                         FROM jj_reconcile_items WHERE intent_id = ?1 AND bookmark = ?2",
                        params![intent_id, bookmark],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some((row.opt_text(0)?, row.opt_i64(1)?, row.opt_text(2)?)))
            })
        })
        .await
        .map_err(|error| format!("load replay request state: {error}"))?;
    let Some((Some(id), served_at, result)) = row else {
        return Ok(ReplayRequestState::Superseded);
    };
    if id != request.id {
        return Ok(ReplayRequestState::Superseded);
    }
    if served_at.is_none() {
        return Ok(ReplayRequestState::Pending);
    }
    let Some(result) = result else {
        return Ok(ReplayRequestState::Superseded);
    };
    let served: ServedReplay = serde_json::from_str(&result).map_err(|error| {
        format!(
            "replay request `{}` for `{}` has an unreadable result: {error}",
            request.id, request.bookmark
        )
    })?;
    Ok(ReplayRequestState::Served {
        pass: served.pass,
        destination: served.destination,
    })
}

pub(crate) async fn supersede_stale_sessions(
    db: &LocalDb,
    bookmark: &str,
    keep_intent_id: &str,
) -> Result<(), String> {
    db.execute(
        "UPDATE jj_reconcile_items SET resolution_state = ?3
         WHERE bookmark = ?1 AND intent_id <> ?2 AND resolution_state = ?4",
        params![
            bookmark,
            keep_intent_id,
            ResolutionState::Superseded.as_str(),
            ResolutionState::Open.as_str()
        ],
    )
    .await
    .map_err(|error| format!("supersede stale conflict sessions: {error}"))?;
    Ok(())
}

const SESSION_COLUMNS: &str = "i.intent_id, i.bookmark, n.project_id, n.store_path, \
     n.target_branch, n.destination_commit, i.diagnostic_version, i.conflict_condition, \
     i.base_commit, i.ours_commit, i.theirs_commit, i.conflicted_tip, i.incoming_pr_number, \
     i.incoming_issue, i.incoming_base_branch, i.marker_state, i.marker_diagnostic, \
     i.resolution_state, i.updated_at, i.replay_requested_at, i.resolution_basis_json, \
     i.replay_requested_tip, i.replay_requested_destination, i.heal_refusal_json";

pub async fn load_active_session(
    db: &LocalDb,
    bookmark: &str,
) -> Result<Option<ConflictSession>, String> {
    load_session(db, bookmark, true).await
}

#[doc(hidden)]
pub async fn pending_conflict_paths(
    db: &LocalDb,
    bookmark: &str,
) -> Result<BTreeSet<String>, String> {
    Ok(load_active_session(db, bookmark)
        .await?
        .map(|session| {
            session
                .conflicting()
                .map(|file| file.path.clone())
                .collect()
        })
        .unwrap_or_default())
}

pub async fn load_latest_session(
    db: &LocalDb,
    bookmark: &str,
) -> Result<Option<ConflictSession>, String> {
    load_session(db, bookmark, false).await
}

pub(crate) async fn load_session_for_request(
    db: &LocalDb,
    request: &PendingReplayRequest,
) -> Result<Option<ConflictSession>, String> {
    let session =
        load_session_where(db, &request.bookmark, Some(&request.intent_id), false).await?;
    Ok(session.filter(|session| {
        matches!(
            session.resolution_state.as_deref(),
            Some(state) if state == ResolutionState::Open.as_str()
                || state == ResolutionState::Superseded.as_str()
        )
    }))
}

async fn load_session(
    db: &LocalDb,
    bookmark: &str,
    open_only: bool,
) -> Result<Option<ConflictSession>, String> {
    load_session_where(db, bookmark, None, open_only).await
}

async fn load_session_where(
    db: &LocalDb,
    bookmark: &str,
    intent_id: Option<&str>,
    open_only: bool,
) -> Result<Option<ConflictSession>, String> {
    let bookmark_owned = bookmark.to_string();
    let intent_owned = intent_id.unwrap_or_default().to_string();
    let open_filter = if open_only {
        format!(
            "AND i.resolution_state = '{}'",
            ResolutionState::Open.as_str()
        )
    } else {
        String::new()
    };
    let intent_filter = if intent_id.is_some() {
        "AND i.intent_id = ?2"
    } else {
        "AND ?2 = ?2"
    };
    let sql = format!(
        "SELECT {SESSION_COLUMNS}
         FROM jj_reconcile_items i
         JOIN jj_reconcile_intents n ON n.id = i.intent_id
         WHERE i.bookmark = ?1 {open_filter} {intent_filter}
           AND i.diagnostic_version IS NOT NULL
         ORDER BY i.updated_at DESC LIMIT 1"
    );
    let mut session = db
        .read(move |conn| {
            let bookmark = bookmark_owned.clone();
            let intent = intent_owned.clone();
            let sql = sql.clone();
            Box::pin(async move {
                let mut rows = conn.query(&sql, params![bookmark, intent]).await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some(ConflictSession {
                    intent_id: row.text(0)?,
                    bookmark: row.text(1)?,
                    project_id: row.text(2)?,
                    store_path: row.text(3)?,
                    target_branch: row.text(4)?,
                    destination_commit: row.text(5)?,
                    diagnostic_version: row.opt_i64(6)?.unwrap_or(0),
                    condition: row
                        .opt_text(7)?
                        .unwrap_or_else(|| ConflictCondition::ContentConflict.as_str().to_string()),
                    base: row.opt_text(8)?,
                    ours: row.opt_text(9)?,
                    theirs: row.opt_text(10)?,
                    conflicted_tip: row.opt_text(11)?,
                    incoming: IncomingIdentity {
                        pr_number: row.opt_i64(12)?,
                        issue: row.opt_text(13)?,
                        base_branch: row.opt_text(14)?.unwrap_or_default(),
                    },
                    marker_state: MarkerState::parse(row.opt_text(15)?.as_deref()),
                    marker_diagnostic: row.opt_text(16)?,
                    resolution_state: row.opt_text(17)?,
                    updated_at: row.opt_i64(18)?.unwrap_or(0),
                    replay_requested_at: row.opt_i64(19)?,
                    files: Vec::new(),
                    resolution_basis: decode_basis(row.opt_text(20)?.as_deref()),
                    replay_requested_tip: row.opt_text(21)?,
                    replay_requested_destination: row.opt_text(22)?,
                    heal_refusal: row
                        .opt_text(23)?
                        .and_then(|json| serde_json::from_str(&json).ok()),
                }))
            })
        })
        .await
        .map_err(|error| format!("load conflict session: {error}"))?;

    if let Some(session) = session.as_mut() {
        session.files = load_session_files(db, &session.intent_id, &session.bookmark).await?;
    }
    Ok(session)
}

pub async fn load_reconcile_pass(
    db: &LocalDb,
    bookmark: &str,
    store_path: &str,
    destination: &str,
) -> Result<Option<ReplayPass>, String> {
    let (bookmark, store_path, destination) = (
        bookmark.to_string(),
        store_path.to_string(),
        destination.to_string(),
    );
    db.read(move |conn| {
        let (bookmark, store_path, destination) =
            (bookmark.clone(), store_path.clone(), destination.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT i.status, n.status, i.outcome_kind, i.failure_kind, i.last_diagnostic,
                            i.updated_at
                     FROM jj_reconcile_items i
                     JOIN jj_reconcile_intents n ON n.id = i.intent_id
                     WHERE i.bookmark = ?1 AND n.store_path = ?2 AND n.destination_commit = ?3
                     ORDER BY i.updated_at DESC LIMIT 1",
                    params![bookmark, store_path, destination],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            Ok(Some(ReplayPass {
                item_status: row.opt_text(0)?,
                intent_status: row.opt_text(1)?,
                outcome_kind: row.opt_text(2)?,
                failure_kind: row.opt_text(3)?,
                diagnostic: row.opt_text(4)?,
                updated_at: row.opt_i64(5)?.unwrap_or(0),
            }))
        })
    })
    .await
    .map_err(|error| format!("load replay pass: {error}"))
}

pub(crate) async fn load_session_files(
    db: &LocalDb,
    intent_id: &str,
    bookmark: &str,
) -> Result<Vec<SessionFile>, String> {
    let intent_id = intent_id.to_string();
    let bookmark = bookmark.to_string();
    db.read(move |conn| {
        let intent_id = intent_id.clone();
        let bookmark = bookmark.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT path, status, classification, marker_disposition
                     FROM jj_reconcile_incoming_files
                     WHERE intent_id = ?1 AND bookmark = ?2
                     ORDER BY path",
                    params![intent_id, bookmark],
                )
                .await?;
            let mut files = Vec::new();
            while let Some(row) = rows.next().await? {
                files.push(SessionFile {
                    path: row.text(0)?,
                    status: row.text(1)?,
                    classification: row.text(2)?,
                    marker_disposition: row.opt_text(3)?,
                });
            }
            Ok(files)
        })
    })
    .await
    .map_err(|error| format!("load conflict session inventory: {error}"))
}

pub(crate) async fn record_marker_state(
    db: &LocalDb,
    intent_id: &str,
    bookmark: &str,
    state: MarkerState,
    diagnostic: Option<&str>,
    dispositions: &[(String, String)],
) -> Result<(), String> {
    db.execute(
        "UPDATE jj_reconcile_items SET marker_state = ?3, marker_diagnostic = ?4
         WHERE intent_id = ?1 AND bookmark = ?2",
        params![intent_id, bookmark, state.as_str(), diagnostic],
    )
    .await
    .map_err(|error| format!("record marker state: {error}"))?;
    for (path, disposition) in dispositions {
        db.execute(
            "UPDATE jj_reconcile_incoming_files SET marker_disposition = ?4
             WHERE intent_id = ?1 AND bookmark = ?2 AND path = ?3",
            params![intent_id, bookmark, path.as_str(), disposition.as_str()],
        )
        .await
        .map_err(|error| format!("record marker disposition: {error}"))?;
    }
    Ok(())
}

pub(crate) async fn close_open_sessions_for_branch(
    db: &LocalDb,
    bookmark: &str,
) -> Result<(), String> {
    db.execute(
        "UPDATE jj_reconcile_items SET resolution_state = ?2, marker_state = ?3
         WHERE bookmark = ?1 AND resolution_state = ?4",
        params![
            bookmark,
            ResolutionState::Resolved.as_str(),
            MarkerState::NotMaterialized.as_str(),
            ResolutionState::Open.as_str()
        ],
    )
    .await
    .map_err(|error| format!("close open conflict sessions: {error}"))?;
    Ok(())
}
