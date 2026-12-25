use std::collections::{BTreeMap, BTreeSet};

use cairn_db::turso::params;
use cairn_inference::{
    Deployment, DeploymentId, InferenceProfile, InferenceProfileId, Inventory, ProfileOrigin,
};
use serde_json::Value;

use super::{list_generations, runnable_surface, surface_digest, GenerationRow};
use crate::orchestrator::inference::{load_inventory, INVENTORY};
use crate::orchestrator::inference_reverify::{self, PinMove};
use crate::orchestrator::inference_verify::{digest, load_verifications, VerificationRow};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

#[doc(hidden)]
pub const VERIFIED: &str = "verified";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Owned {
    pub profile: String,
    pub generation: String,
    pub revision: i64,
    pub profile_digest: String,
    pub surface_digest: String,
    pub promoted: Option<String>,
    pub active: bool,
}

const COLUMNS: &str = "profile_id, generation_id, revision, profile_digest, surface_digest, \
     promoted_verification_id, active";

fn owned_of(row: &cairn_db::turso::Row) -> DbResult<Owned> {
    Ok(Owned {
        profile: row.text(0)?,
        generation: row.text(1)?,
        revision: row.i64(2)?,
        profile_digest: row.text(3)?,
        surface_digest: row.text(4)?,
        promoted: row.opt_text(5)?,
        active: row.i64(6)? != 0,
    })
}

pub async fn load_owned(db: &LocalDb) -> Result<BTreeMap<String, Owned>, String> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM inference_generated_profiles"),
        (),
        owned_of,
    )
    .await
    .map(|rows| {
        rows.into_iter()
            .map(|owned| (owned.profile.clone(), owned))
            .collect()
    })
    .map_err(|error| format!("read inference_generated_profiles: {error}"))
}

pub fn surface_of(profile: &InferenceProfile) -> String {
    surface_digest(&runnable_surface(profile).unwrap_or(Value::Null))
}

#[derive(Debug, Clone, PartialEq)]
pub enum Admission {
    Ordinary,
    Draft(Binding),
    Replay(Box<VerificationRow>),
    Reverify(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
    pub generation: String,
    pub profile: String,
    pub revision: i64,
    pub profile_digest: String,
    pub surface_digest: String,
}

#[derive(Debug, Clone, Default)]
pub struct Gate {
    owned: BTreeMap<String, Owned>,
    generations: BTreeMap<String, GenerationRow>,
    drafted: BTreeSet<String>,
    verifications: Vec<VerificationRow>,
    moves: Vec<PinMove>,
}

fn drafted(generation: &GenerationRow, owned: &Owned) -> bool {
    generation.id == owned.generation
        && generation.draft_profile.as_deref() == Some(owned.profile.as_str())
        && generation.draft_revision == owned.revision
        && generation.draft_digest.as_deref() == Some(owned.profile_digest.as_str())
}

fn bound(generation: &GenerationRow, owned: &Owned) -> bool {
    drafted(generation, owned)
        && generation.profile_confirmed_at.is_some()
        && generation.profile_revision == Some(owned.revision)
        && generation.profile_surface_digest.as_deref() == Some(owned.surface_digest.as_str())
        && generation.verification_id.is_some()
        && generation.profile_verification_id == generation.verification_id
}

impl Gate {
    pub async fn load(db: &LocalDb) -> Result<Self, String> {
        let mut gate = Self::of(
            load_owned(db).await?,
            list_generations(db).await?,
            load_verifications(db).await?,
        );
        gate.moves = inference_reverify::load_moves(db).await?;
        Ok(gate)
    }

    pub fn of(
        owned: BTreeMap<String, Owned>,
        generations: Vec<GenerationRow>,
        verifications: Vec<VerificationRow>,
    ) -> Self {
        let drafted = generations
            .iter()
            .filter_map(|generation| generation.draft_profile.clone())
            .collect();
        Self {
            owned,
            generations: generations
                .into_iter()
                .map(|generation| (generation.id.clone(), generation))
                .collect(),
            drafted,
            verifications,
            moves: Vec::new(),
        }
    }

    fn verification(&self, id: &str) -> Option<&VerificationRow> {
        self.verifications.iter().find(|row| row.id == id)
    }

    pub fn owned(&self, id: &str) -> Option<&Owned> {
        self.owned.get(id)
    }

    fn reverify_of_candidate(&self, id: &str) -> Option<&PinMove> {
        self.moves.iter().find(|m| m.candidate == id)
    }

    pub fn moves_of<'s>(&'s self, id: &'s str) -> impl Iterator<Item = &'s PinMove> + 's {
        self.moves.iter().filter(move |m| m.profile == id)
    }

    fn busy(&self, id: &str, owner: Option<&str>) -> Option<String> {
        let naming = |generation: &&GenerationRow| {
            Some(generation.id.as_str()) == owner || generation.draft_profile.as_deref() == Some(id)
        };
        if let Some(open) = self
            .generations
            .values()
            .filter(naming)
            .find(|generation| generation.is_open())
        {
            return Some(format!(
                "generation {} is still working on profile {id}",
                open.id
            ));
        }
        if let Some(pending) = self
            .generations
            .values()
            .filter(naming)
            .find(|generation| generation.cleanup_pending)
        {
            return Some(format!(
                "generation {}'s cleanup of profile {id} is still pending",
                pending.id
            ));
        }
        if let Some(running) = self
            .verifications
            .iter()
            .find(|row| row.profile == id && row.outcome == "running")
        {
            return Some(format!(
                "verification {} of profile {id} is still running",
                running.id
            ));
        }
        if let Some(m) = self
            .moves_of(id)
            .find(|m| m.state == inference_reverify::VERIFYING)
        {
            return Some(format!(
                "re-verify {} of profile {id} onto {} is still running on pool {}",
                m.id, m.to, m.pool
            ));
        }
        None
    }

    pub fn reverify_refusal(&self, profile: &InferenceProfile) -> Option<String> {
        let id = profile.id.as_str();
        if let Some(m) = self.reverify_of_candidate(id) {
            return Some(format!(
                "profile {id} is the candidate of re-verify {} of profile {}",
                m.id, m.profile
            ));
        }
        if self.governs(profile) {
            if let Some(why) = self.unpromoted(profile) {
                return Some(format!(
                    "{why}; a generated profile moves onto a new engine only while it is promoted as it stands"
                ));
            }
            if !self.owned.contains_key(id) {
                return Some(format!(
                    "no generation's ownership of profile {id} is recorded yet, so its promotion could not be carried onto the new engine"
                ));
            }
        }
        self.busy(
            id,
            self.owned.get(id).map(|owned| owned.generation.as_str()),
        )
    }

    pub fn governs(&self, profile: &InferenceProfile) -> bool {
        let id = profile.id.as_str();
        self.owned.contains_key(id)
            || self.drafted.contains(id)
            || self.reverify_of_candidate(id).is_some()
            || matches!(
                profile.origin,
                ProfileOrigin::Generated { run: Some(_), .. }
            )
    }

    fn unpromoted(&self, profile: &InferenceProfile) -> Option<String> {
        let id = profile.id.as_str();
        if let Some(m) = self.reverify_of_candidate(id) {
            return Some(format!(
                "profile {id} is the candidate engine of re-verify {} of profile {}, which only that re-verify's own verification runs",
                m.id, m.profile
            ));
        }
        let current = digest(profile);
        let Some(owned) = self.owned.get(id) else {
            let vouched = self.verifications.iter().any(|row| {
                row.profile == id && row.outcome == "passed" && row.profile_digest == current
            });
            return (!vouched).then(|| {
                format!(
                    "profile {id} was generated, and no verification has passed it as it stands"
                )
            });
        };
        let Some(verification) = owned.promoted.as_deref() else {
            return Some(format!(
                "profile {id} is revision {} of generation {}'s draft, and no verification of it has passed",
                owned.revision, owned.generation
            ));
        };
        (owned.profile_digest != current || owned.surface_digest != surface_of(profile)).then(|| {
            format!(
                "profile {id} has changed since verification {verification} passed revision {} of generation {}'s draft, and what it is now has not passed",
                owned.revision, owned.generation
            )
        })
    }

    pub fn admitted_claim(
        &self,
        profile: &InferenceProfile,
        deployment: &Deployment,
    ) -> Option<&VerificationRow> {
        let id = profile.id.as_str();
        if let Some(m) = self.reverify_of_candidate(id) {
            return self.reverify_claim(m, profile, deployment);
        }
        let owned = self.owned.get(id).filter(|owned| owned.active)?;
        let current = digest(profile);
        if owned.profile_digest != current || owned.surface_digest != surface_of(profile) {
            return None;
        }
        let generation = self.generations.get(&owned.generation)?;
        if !generation.is_open() || !drafted(generation, owned) {
            return None;
        }
        let claim = self.verification(generation.verification_id.as_deref()?)?;
        (claim.outcome == "running"
            && claim.profile == id
            && claim.profile_digest == current
            && claim.pool == generation.pool
            && claim.deployment == deployment.id.as_str())
        .then_some(claim)
    }

    pub fn trial_of(
        &self,
        profile: &InferenceProfile,
        deployment: &Deployment,
    ) -> Option<&VerificationRow> {
        let id = profile.id.as_str();
        let owned = self.owned.get(id).filter(|owned| owned.active)?;
        let current = digest(profile);
        if owned.profile_digest != current || owned.surface_digest != surface_of(profile) {
            return None;
        }
        let generation = self.generations.get(&owned.generation)?;
        if !generation.is_open() || !drafted(generation, owned) {
            return None;
        }
        let pass = self.verification(generation.verification_id.as_deref()?)?;
        (pass.outcome == "passed"
            && pass.profile == id
            && pass.profile_digest == current
            && pass.pool == generation.pool
            && pass.deployment == deployment.id.as_str())
        .then_some(pass)
    }

    pub fn trial_generation(&self, inventory: &Inventory, deployment: &Deployment) -> Option<&str> {
        let profile = inventory.profiles.get(&deployment.profile)?;
        self.unpromoted(profile)?;
        let pass = self.trial_of(profile, deployment)?;
        self.generations
            .values()
            .find(|generation| generation.verification_id.as_deref() == Some(pass.id.as_str()))
            .map(|generation| generation.id.as_str())
    }

    pub fn draft_owner(&self, inventory: &Inventory, deployment: &Deployment) -> Option<&str> {
        let profile = inventory.profiles.get(&deployment.profile)?;
        if !self.governs(profile) {
            return None;
        }
        self.unpromoted(profile)?;
        self.owned
            .get(profile.id.as_str())
            .map(|owned| owned.generation.as_str())
    }

    fn reverify_claim(
        &self,
        m: &PinMove,
        profile: &InferenceProfile,
        deployment: &Deployment,
    ) -> Option<&VerificationRow> {
        if m.state != inference_reverify::VERIFYING {
            return None;
        }
        let current = digest(profile);
        if m.governed && (m.candidate_digest != current || m.surface_digest != surface_of(profile))
        {
            return None;
        }
        let claim = self.verification(m.verification.as_deref()?)?;
        (claim.outcome == "running"
            && claim.profile == m.candidate
            && claim.profile_digest == current
            && claim.pool == m.pool
            && claim.deployment == deployment.id.as_str())
        .then_some(claim)
    }

    pub fn start_refusal(&self, inventory: &Inventory, deployment: &Deployment) -> Option<String> {
        let profile = inventory.profiles.get(&deployment.profile)?;
        if !self.governs(profile) {
            return None;
        }
        let why = self.unpromoted(profile)?;
        if self
            .admitted_claim(profile, deployment)
            .or_else(|| self.trial_of(profile, deployment))
            .is_some()
        {
            return None;
        }
        Some(format!(
            "{why}. A generated profile starts only once the operator confirmed the profile of a verification pass of it as it stands, or as its own generation's verification, or as the trial that pass kept loaded while its profile awaits confirmation"
        ))
    }

    pub fn unpromoted_profiles(&self, inventory: &Inventory) -> BTreeSet<String> {
        inventory
            .profiles
            .values()
            .filter(|profile| self.governs(profile) && self.unpromoted(profile).is_some())
            .map(|profile| profile.id.to_string())
            .collect()
    }

    pub fn replacement_refusal(&self, profile: &InferenceProfile) -> Option<String> {
        let id = profile.id.as_str();
        let Some(owned) = self.owned.get(id) else {
            return Some(format!("no generation owns profile {id}"));
        };
        let Some(owner) = self.generations.get(&owned.generation) else {
            return Some(format!(
                "generation {} that owns profile {id} is not recorded",
                owned.generation
            ));
        };
        if let Some(why) = owner_refusal(owner, &profile.origin, profile.model.name.as_str(), id) {
            return Some(why);
        }
        if self.unpromoted(profile).is_none() {
            return Some(format!(
                "profile {id} is promoted as it stands and needs no regeneration"
            ));
        }
        self.busy(id, Some(owned.generation.as_str()))
    }

    pub fn regenerable_profiles(&self, inventory: &Inventory) -> BTreeSet<String> {
        inventory
            .profiles
            .values()
            .filter(|profile| self.replacement_refusal(profile).is_none())
            .map(|profile| profile.id.to_string())
            .collect()
    }

    pub fn verification_admission(
        &self,
        profile: &InferenceProfile,
        pool: &str,
    ) -> Result<Admission, String> {
        if !self.governs(profile) || self.unpromoted(profile).is_none() {
            return Ok(Admission::Ordinary);
        }
        let id = profile.id.as_str();
        let refuse = |why: String| Err(format!("profile {id} cannot be verified: {why}"));
        if let Some(m) = self.reverify_of_candidate(id) {
            if m.state != inference_reverify::VERIFYING {
                return refuse(format!(
                    "it is the candidate of re-verify {} of profile {}, which {}",
                    m.id, m.profile, m.state
                ));
            }
            if m.pool != pool {
                return refuse(format!(
                    "it is the candidate of re-verify {} of profile {}, which verifies it on pool {}, not {pool}",
                    m.id, m.profile, m.pool
                ));
            }
            if m.governed {
                if m.candidate_digest != digest(profile) || m.surface_digest != surface_of(profile)
                {
                    return refuse(format!(
                        "it has changed since the operator approved re-verify {} of profile {}",
                        m.id, m.profile
                    ));
                }
                if let Some(claimed) = m.verification.as_deref() {
                    return match self.verification(claimed) {
                        Some(row) if row.outcome == "running" => {
                            Ok(Admission::Replay(Box::new(row.clone())))
                        }
                        _ => refuse(format!(
                            "re-verify {} already had its one verification, {claimed}",
                            m.id
                        )),
                    };
                }
            }
            return Ok(Admission::Reverify(m.id.clone()));
        }
        let Some(owned) = self.owned.get(id) else {
            return refuse(
                "it was generated, and no generation owns it as it stands; generate a profile for its model anew".into(),
            );
        };
        let Some(generation) = self.generations.get(&owned.generation) else {
            return refuse(format!(
                "generation {} that wrote it is no longer recorded",
                owned.generation
            ));
        };
        if !generation.is_open() {
            return refuse(format!(
                "generation {} ended {}, and its draft is not verified after its generation ends",
                generation.id, generation.state
            ));
        }
        if !owned.active
            || generation.draft_profile.as_deref() != Some(id)
            || generation.draft_revision != owned.revision
        {
            return refuse(format!(
                "it is no longer generation {}'s current draft",
                generation.id
            ));
        }
        if owned.profile_digest != digest(profile) || owned.surface_digest != surface_of(profile) {
            return refuse(format!(
                "it has changed since generation {} wrote revision {}",
                generation.id, owned.revision
            ));
        }
        if generation.pool != pool {
            return refuse(format!(
                "generation {} verifies its draft on pool {}, not {pool}",
                generation.id, generation.pool
            ));
        }
        if let Some(claimed) = generation.verification_id.as_deref() {
            match self.verification(claimed) {
                Some(row) if row.outcome == "running" => {
                    return Ok(Admission::Replay(Box::new(row.clone())))
                }
                Some(row) if row.infrastructure_failure() => {}
                Some(row) => {
                    return refuse(format!(
                        "revision {} already had its one verification, {claimed}, which {} because of the profile; write a revised draft",
                        owned.revision, row.outcome
                    ))
                }
                None => {
                    return refuse(format!(
                        "revision {} already had its one verification, {claimed}",
                        owned.revision
                    ))
                }
            }
        }
        Ok(Admission::Draft(Binding {
            generation: generation.id.clone(),
            profile: id.to_string(),
            revision: owned.revision,
            profile_digest: owned.profile_digest.clone(),
            surface_digest: owned.surface_digest.clone(),
        }))
    }

    #[doc(hidden)]
    pub fn promotion(&self, inventory: &Inventory, verification: &str) -> Option<&Owned> {
        let row = self
            .verification(verification)
            .filter(|row| row.outcome == "passed")?;
        let owned = self
            .owned
            .get(&row.profile)
            .filter(|owned| owned.active && owned.promoted.is_none())?;
        let profile = inventory
            .profiles
            .get(&InferenceProfileId::from(row.profile.as_str()))?;
        let current = digest(profile);
        let generation = self.generations.get(&owned.generation)?;
        let settled = generation.is_open() || generation.state == VERIFIED;
        (settled
            && bound(generation, owned)
            && generation.verification_id.as_deref() == Some(verification)
            && row.pool == generation.pool
            && row.profile_digest == current
            && owned.profile_digest == current
            && owned.surface_digest == surface_of(profile))
        .then_some(owned)
    }
}

pub(crate) fn owner_refusal(
    owner: &GenerationRow,
    origin: &ProfileOrigin,
    model: &str,
    id: &str,
) -> Option<String> {
    if owner.state == super::RUNNING || owner.state == super::launch::STARTING {
        return Some(format!(
            "generation {} is still working on profile {id}",
            owner.id
        ));
    }
    let ProfileOrigin::Generated { run: Some(run), .. } = origin else {
        return Some(format!(
            "profile {id} is no longer a generation's draft as it stands; it is the operator's own"
        ));
    };
    if run != &owner.node_uri {
        return Some(format!(
            "profile {id} says {run} generated it, not generation {}'s agent",
            owner.id
        ));
    }
    if owner.model != model {
        return Some(format!(
            "profile {id} serves {model}, and generation {} generated for {}",
            owner.id, owner.model
        ));
    }
    None
}

#[doc(hidden)]
pub fn refusals(
    owned: &BTreeMap<String, Owned>,
    running: &[VerificationRow],
    current: &Inventory,
    next: &Inventory,
    generation: Option<&str>,
) -> Vec<String> {
    let mut refusals = Vec::new();
    for claim in running
        .iter()
        .filter(|row| owned.contains_key(&row.profile))
    {
        let profile = InferenceProfileId::from(claim.profile.as_str());
        if current.profiles.get(&profile) != next.profiles.get(&profile) {
            refusals.push(format!(
                "profile {} is a generation's draft that verification {} is running now; it is not changed or removed until that verification ends",
                claim.profile, claim.id
            ));
        }
        let deployment = DeploymentId::from(claim.deployment.as_str());
        if current.deployments.get(&deployment) != next.deployments.get(&deployment) {
            refusals.push(format!(
                "deployment {} belongs to verification {} of a generation's draft; it is not changed or removed until that verification ends",
                claim.deployment, claim.id
            ));
        }
    }
    if generation.is_none() {
        for (id, profile) in &next.profiles {
            if !matches!(profile.origin, ProfileOrigin::Generated { .. }) {
                continue;
            }
            if current.profiles.get(id).map(|before| &before.origin) == Some(&profile.origin) {
                continue;
            }
            refusals.push(format!(
                "profile {id} says it was generated, and only a generation's own draft writes a generated profile; a copy or an edit of one is the operator's own, written with no origin"
            ));
        }
    }
    refusals
}

pub(crate) async fn inventory_refusals(
    db: &LocalDb,
    current: &Inventory,
    next: &Inventory,
    generation: Option<&str>,
) -> Result<Vec<String>, String> {
    if current.profiles == next.profiles && current.deployments == next.deployments {
        return Ok(Vec::new());
    }
    let owned = load_owned(db).await?;
    let running: Vec<VerificationRow> = load_verifications(db)
        .await?
        .into_iter()
        .filter(|row| row.outcome == "running")
        .collect();
    Ok(refusals(&owned, &running, current, next, generation))
}

pub async fn settle(db: &LocalDb, verification: &str) -> Result<Option<String>, String> {
    let _held = INVENTORY.lock().await;
    let inventory = load_inventory(db).await?;
    let gate = Gate::load(db).await?;
    let Some(owned) = gate.promotion(&inventory, verification).cloned() else {
        return Ok(None);
    };
    let verification = verification.to_string();
    let promoted = db
        .write(move |conn| {
            let (owned, verification) = (owned.clone(), verification.clone());
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "UPDATE inference_generated_profiles SET promoted_verification_id = ?1
                          WHERE profile_id = ?2 AND generation_id = ?3 AND revision = ?4
                            AND profile_digest = ?5 AND surface_digest = ?6 AND active = 1
                            AND promoted_verification_id IS NULL",
                        params![
                            verification,
                            owned.profile.as_str(),
                            owned.generation.as_str(),
                            owned.revision,
                            owned.profile_digest.as_str(),
                            owned.surface_digest.as_str()
                        ],
                    )
                    .await?;
                Ok((changed > 0).then_some(owned.profile))
            })
        })
        .await
        .map_err(|error| format!("write inference_generated_profiles: {error}"))?;
    if let Some(profile) = &promoted {
        log::info!("inference: verification promoted generated profile {profile}");
    }
    Ok(promoted)
}

pub async fn settled(db: &LocalDb, verification: &str) {
    super::verification_settled(db, verification).await;
}

pub async fn reconcile(db: &LocalDb) -> Result<(), String> {
    {
        let _held = INVENTORY.lock().await;
        let inventory = load_inventory(db).await?;
        let gate = Gate::load(db).await?;
        let rows = backfill_rows(&gate, &inventory);
        if !rows.is_empty() {
            let count = rows.len();
            db.write(move |conn| {
                let rows = rows.clone();
                Box::pin(async move {
                    for row in rows {
                        conn.execute(
                            "INSERT INTO inference_generated_profiles
                               (profile_id, generation_id, revision, profile_digest, surface_digest,
                                promoted_verification_id, active)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                             ON CONFLICT(profile_id) DO NOTHING",
                            params![
                                row.profile,
                                row.generation,
                                row.revision,
                                row.profile_digest,
                                row.surface_digest,
                                row.promoted,
                                i64::from(row.active)
                            ],
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
            .map_err(|error| format!("write inference_generated_profiles: {error}"))?;
            log::info!("inference: recorded ownership of {count} generated profile(s)");
        }
    }
    let claimed: Vec<String> = list_generations(db)
        .await?
        .into_iter()
        .filter_map(|generation| generation.verification_id)
        .collect();
    for verification in claimed {
        settle(db, &verification).await?;
    }
    Ok(())
}

#[doc(hidden)]
pub fn backfill_rows(gate: &Gate, inventory: &Inventory) -> Vec<Owned> {
    inventory
        .profiles
        .values()
        .filter(|profile| {
            let id = profile.id.as_str();
            !gate.owned.contains_key(id)
                && gate.reverify_of_candidate(id).is_none()
                && gate.governs(profile)
        })
        .map(|profile| {
            let id = profile.id.as_str();
            let current = digest(profile);
            let generation = gate
                .generations
                .values()
                .filter(|generation| generation.draft_profile.as_deref() == Some(id))
                .max_by_key(|generation| generation.started_at);
            let run = match &profile.origin {
                ProfileOrigin::Generated { run: Some(run), .. } => run.clone(),
                _ => String::new(),
            };
            Owned {
                profile: id.to_string(),
                generation: generation.map_or(run, |generation| generation.id.clone()),
                revision: generation.map_or(0, |generation| generation.draft_revision),
                profile_digest: current.clone(),
                surface_digest: surface_of(profile),
                promoted: gate
                    .verifications
                    .iter()
                    .find(|row| {
                        row.profile == id
                            && row.outcome == "passed"
                            && row.profile_digest == current
                    })
                    .map(|row| row.id.clone()),
                active: generation.is_some_and(GenerationRow::is_open),
            }
        })
        .collect()
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn owned(profile: &InferenceProfile, revision: i64) -> Owned {
    Owned {
        profile: profile.id.to_string(),
        generation: "g".into(),
        revision,
        profile_digest: digest(profile),
        surface_digest: surface_of(profile),
        promoted: None,
        active: true,
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn generation(owned: &Owned, claim: Option<&str>) -> GenerationRow {
    GenerationRow {
        id: "g".into(),
        project_id: "p".into(),
        issue_id: None,
        job_id: "job".into(),
        mode: "agent".into(),
        execution_id: Some("exec".into()),
        attempts: 1,
        draft_revision: owned.revision,
        draft_digest: Some(owned.profile_digest.clone()),
        verification_id: claim.map(str::to_string),
        cleanup_pending: false,
        node_uri: "cairn://p/x/1/1/agent".into(),
        model: "chat/Model".into(),
        pool: "box".into(),
        state: super::RUNNING.into(),
        draft_profile: Some(owned.profile.clone()),
        draft_written_at: Some(1),
        profile_artifact_id: claim.map(|_| "artifact".into()),
        profile_revision: claim.map(|_| owned.revision),
        profile_surface_digest: claim.map(|_| owned.surface_digest.clone()),
        profile_verification_id: claim.map(str::to_string),
        profile_confirmed_at: claim.map(|_| 3),
        hardware: BTreeMap::new(),
        outcome: None,
        started_at: 0,
        finished_at: None,
    }
}
