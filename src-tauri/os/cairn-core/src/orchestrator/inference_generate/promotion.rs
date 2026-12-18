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

const VERIFIED: &str = "verified";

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

    fn promotion(&self, inventory: &Inventory, verification: &str) -> Option<&Owned> {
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

pub(crate) fn refusals(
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

fn backfill_rows(gate: &Gate, inventory: &Inventory) -> Vec<Owned> {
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn profile(id: &str, image_tag: &str, run: Option<&str>) -> InferenceProfile {
        let yaml = format!(
            r#"
id: {id}
model:
  name: chat/Model
  weights: [{{repo: chat/Model, revision: abc, path: m.gguf, sha256: {SHA}}}]
servedName: chat/Model
engine:
  kind: container
  image: "ghcr.io/ggml-org/llama.cpp@sha256:{SHA}"
  server: llamaCpp
  args: [-m, "{{weights}}", --alias, "{image_tag}"]
requirements: {{machines: 1}}
"#
        );
        let mut profile: InferenceProfile = serde_yaml::from_str(&yaml).unwrap();
        if let Some(run) = run {
            profile.origin = ProfileOrigin::Generated {
                run: Some(run.to_string()),
                model_revision: "abc".into(),
                starting_template: None,
                sources: Vec::new(),
                answers: Vec::new(),
            };
        }
        profile
    }

    fn deployment(id: &str, profile: &str) -> Deployment {
        serde_yaml::from_str(&format!(
            "{{id: {id}, profile: {profile}, machines: [box], head: box, apiPort: 8090, apiPath: /v1, healthPath: /v1/models}}"
        ))
        .unwrap()
    }

    fn inventory(profiles: &[&InferenceProfile], deployments: &[Deployment]) -> Inventory {
        let mut inventory = Inventory::default();
        for profile in profiles {
            inventory.insert_profile((*profile).clone());
        }
        for deployment in deployments {
            inventory.insert_deployment(deployment.clone());
        }
        inventory
    }

    pub(crate) fn owned(profile: &InferenceProfile, revision: i64) -> Owned {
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

    pub(crate) fn generation(owned: &Owned, claim: Option<&str>) -> GenerationRow {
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
            state: super::super::RUNNING.into(),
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

    fn verification(id: &str, profile: &InferenceProfile, outcome: &str) -> VerificationRow {
        VerificationRow {
            id: id.into(),
            profile: profile.id.to_string(),
            profile_digest: digest(profile),
            pool: "box".into(),
            deployment: format!("verify-{}-box", profile.id),
            machines: vec!["box".into()],
            requested_by: "operator".into(),
            started_at: 2,
            finished_at: None,
            outcome: outcome.into(),
            stage: "start".into(),
            reason: None,
            load_ms: None,
            footprint: None,
            footprint_source: None,
            timing: None,
            context_tokens: None,
            endpoint_max_tokens: None,
            kv_tokens: None,
            ttft_ms: None,
            decode_tps: None,
            prefill_tps: None,
            embed_tps: None,
            decide_ms: None,
            engine_version: None,
            generation_id: None,
            run_id: None,
            created_deployment: false,
            cause: None,
        }
    }

    fn gate(
        owned: &[Owned],
        generations: Vec<GenerationRow>,
        verifications: Vec<VerificationRow>,
    ) -> Gate {
        Gate::of(
            owned
                .iter()
                .map(|owned| (owned.profile.clone(), owned.clone()))
                .collect(),
            generations,
            verifications,
        )
    }

    #[test]
    fn only_an_owned_unpromoted_profile_nothing_works_on_is_regenerable() {
        const AGENT: &str = "cairn://p/x/1/1/agent";
        let verified = profile("d", "one", Some(AGENT));
        let mut row = owned(&verified, 1);
        row.promoted = Some("v".into());
        row.active = false;
        let mut ended = generation(&row, Some("v"));
        ended.state = VERIFIED.into();
        let edited = profile("d", "two", Some(AGENT));
        let claims_origin = profile("x", "one", Some(AGENT));
        let authored = profile("a", "one", None);

        let settled = gate(
            std::slice::from_ref(&row),
            vec![ended.clone()],
            vec![verification("v", &verified, "passed")],
        );
        assert_eq!(settled.replacement_refusal(&edited), None);
        assert!(settled.replacement_refusal(&verified).is_some());
        assert!(settled.replacement_refusal(&claims_origin).is_some());
        assert!(settled.replacement_refusal(&authored).is_some());
        assert_eq!(
            settled.regenerable_profiles(&inventory(&[&edited, &claims_origin, &authored], &[])),
            BTreeSet::from(["d".to_string()])
        );

        let mut open = generation(&row, None);
        open.id = "g2".into();
        let regenerating = gate(
            std::slice::from_ref(&row),
            vec![ended.clone(), open],
            Vec::new(),
        );
        assert!(regenerating.replacement_refusal(&edited).is_some());

        let mut cleaning = ended.clone();
        cleaning.cleanup_pending = true;
        let held = gate(std::slice::from_ref(&row), vec![cleaning], Vec::new());
        assert!(held.replacement_refusal(&edited).is_some());

        let verifying = gate(
            std::slice::from_ref(&row),
            vec![ended],
            vec![verification("v2", &edited, "running")],
        );
        assert!(verifying.replacement_refusal(&edited).is_some());
    }

    #[test]
    fn a_regeneration_target_is_its_recorded_ended_owners_own_generated_draft() {
        const AGENT: &str = "cairn://p/x/1/1/agent";
        let generated = profile("d", "one", Some(AGENT));
        let row = owned(&generated, 1);
        let mut ended = generation(&row, None);
        ended.state = "failed".into();
        let edited = profile("d", "two", Some(AGENT));
        let settled = gate(std::slice::from_ref(&row), vec![ended.clone()], Vec::new());
        assert_eq!(settled.replacement_refusal(&edited), None);

        let orphaned = gate(std::slice::from_ref(&row), Vec::new(), Vec::new());
        let why = orphaned.replacement_refusal(&edited).unwrap();
        assert!(why.contains("not recorded"), "{why}");

        let authored = profile("d", "two", None);
        let why = settled.replacement_refusal(&authored).unwrap();
        assert!(why.contains("operator's own"), "{why}");
        let mut imported = edited.clone();
        imported.origin = ProfileOrigin::Imported {
            url: "https://github.com/o/r".into(),
            commit: "c".into(),
            compose: "compose.yaml".into(),
            service: "llm".into(),
        };
        assert!(settled.replacement_refusal(&imported).is_some());
        let mut matched = edited.clone();
        matched.origin = ProfileOrigin::Generated {
            run: None,
            model_revision: "abc".into(),
            starting_template: None,
            sources: Vec::new(),
            answers: Vec::new(),
        };
        assert!(settled.replacement_refusal(&matched).is_some());

        let elsewhere = profile("d", "two", Some("cairn://p/x/2/1/agent"));
        let why = settled.replacement_refusal(&elsewhere).unwrap();
        assert!(why.contains("not generation g's agent"), "{why}");
        let mut remodelled = edited.clone();
        remodelled.model.name = "chat/Other".into();
        let why = settled.replacement_refusal(&remodelled).unwrap();
        assert!(why.contains("generated for chat/Model"), "{why}");

        let mut starting = ended;
        starting.state = super::super::launch::STARTING.into();
        let launching = gate(std::slice::from_ref(&row), vec![starting], Vec::new());
        assert!(launching.replacement_refusal(&edited).is_some());
    }

    #[test]
    fn an_unpromoted_draft_never_starts_and_only_its_running_claim_does() {
        let draft = profile("d", "one", Some("run"));
        let row = owned(&draft, 1);
        let claim = deployment("verify-d-box", "d");
        let stale = deployment("d-box", "d");
        let records = inventory(&[&draft], &[claim.clone(), stale.clone()]);

        let unclaimed = gate(
            std::slice::from_ref(&row),
            vec![generation(&row, None)],
            Vec::new(),
        );
        assert!(unclaimed.start_refusal(&records, &claim).is_some());
        assert!(unclaimed.start_refusal(&records, &stale).is_some());

        let claimed = gate(
            std::slice::from_ref(&row),
            vec![generation(&row, Some("v"))],
            vec![verification("v", &draft, "running")],
        );
        assert_eq!(claimed.start_refusal(&records, &claim), None);
        assert!(claimed.start_refusal(&records, &stale).is_some());

        let mut unconfirmed = generation(&row, Some("v"));
        unconfirmed.profile_confirmed_at = None;
        unconfirmed.profile_verification_id = None;
        let trial = gate(
            std::slice::from_ref(&row),
            vec![unconfirmed],
            vec![verification("v", &draft, "running")],
        );
        assert_eq!(trial.start_refusal(&records, &claim), None);

        let mut moved = generation(&row, Some("v"));
        moved.draft_revision = 0;
        let refused = gate(
            std::slice::from_ref(&row),
            vec![moved],
            vec![verification("v", &draft, "running")],
        );
        assert!(refused.start_refusal(&records, &claim).is_some());

        let mut ended = generation(&row, Some("v"));
        ended.state = "cancelled".into();
        assert!(gate(
            std::slice::from_ref(&row),
            vec![ended],
            vec![verification("v", &draft, "running")]
        )
        .start_refusal(&records, &claim)
        .is_some());
        assert!(gate(
            std::slice::from_ref(&row),
            vec![generation(&row, Some("v"))],
            vec![verification("v", &draft, "failed")]
        )
        .start_refusal(&records, &claim)
        .is_some());
    }

    #[test]
    fn a_passed_trial_stays_startable_only_while_its_generation_awaits_confirmation_of_it() {
        let draft = profile("d", "one", Some("run"));
        let row = owned(&draft, 1);
        let trial = deployment("verify-d-box", "d");
        let other = deployment("d-box", "d");
        let records = inventory(&[&draft], &[trial.clone(), other.clone()]);
        let mut awaiting = generation(&row, Some("v"));
        awaiting.profile_confirmed_at = None;
        awaiting.profile_verification_id = None;
        awaiting.profile_artifact_id = None;
        let passed = gate(
            std::slice::from_ref(&row),
            vec![awaiting.clone()],
            vec![verification("v", &draft, "passed")],
        );
        assert_eq!(
            passed.trial_of(&draft, &trial).map(|pass| pass.id.as_str()),
            Some("v")
        );
        assert_eq!(passed.start_refusal(&records, &trial), None);
        assert_eq!(passed.trial_generation(&records, &trial), Some("g"));
        assert!(passed.trial_of(&draft, &other).is_none());
        assert!(passed.start_refusal(&records, &other).is_some());

        let failed = gate(
            std::slice::from_ref(&row),
            vec![awaiting.clone()],
            vec![verification("v", &draft, "failed")],
        );
        assert!(failed.trial_of(&draft, &trial).is_none());
        assert!(failed.start_refusal(&records, &trial).is_some());

        let mut revised = awaiting.clone();
        revised.draft_revision = 2;
        assert!(gate(
            std::slice::from_ref(&row),
            vec![revised],
            vec![verification("v", &draft, "passed")]
        )
        .trial_of(&draft, &trial)
        .is_none());

        let edited = profile("d", "two", Some("run"));
        assert!(passed.trial_of(&edited, &trial).is_none());
        assert!(passed
            .start_refusal(&inventory(&[&edited], std::slice::from_ref(&trial)), &trial)
            .is_some());

        let mut ended = awaiting;
        ended.state = "cancelled".into();
        assert!(gate(
            std::slice::from_ref(&row),
            vec![ended],
            vec![verification("v", &draft, "passed")]
        )
        .trial_of(&draft, &trial)
        .is_none());
    }

    #[test]
    fn a_promoted_draft_starts_until_it_is_rewritten_or_its_origin_is_erased() {
        let draft = profile("d", "one", Some("run"));
        let mut row = owned(&draft, 1);
        row.promoted = Some("v".into());
        let stale = deployment("d-box", "d");
        let promoted = gate(
            std::slice::from_ref(&row),
            vec![generation(&row, Some("v"))],
            Vec::new(),
        );
        assert_eq!(
            promoted.start_refusal(&inventory(&[&draft], std::slice::from_ref(&stale)), &stale),
            None
        );

        let rewritten = profile("d", "two", Some("run"));
        let why = promoted
            .start_refusal(
                &inventory(&[&rewritten], std::slice::from_ref(&stale)),
                &stale,
            )
            .unwrap();
        assert!(
            why.contains("has changed since verification v passed"),
            "{why}"
        );

        let mut erased = rewritten.clone();
        erased.origin = ProfileOrigin::Authored;
        assert!(promoted
            .start_refusal(&inventory(&[&erased], std::slice::from_ref(&stale)), &stale)
            .is_some());
        let named = gate(&[], vec![generation(&owned(&erased, 1), None)], Vec::new());
        assert!(named
            .start_refusal(&inventory(&[&erased], std::slice::from_ref(&stale)), &stale)
            .is_some());
    }

    #[test]
    fn a_profile_generated_before_ownership_was_recorded_starts_only_on_a_pass_of_it_as_it_stands()
    {
        let legacy = profile("l", "one", Some("run"));
        let run = deployment("l-box", "l");
        let records = inventory(&[&legacy], std::slice::from_ref(&run));
        assert!(gate(&[], Vec::new(), Vec::new())
            .start_refusal(&records, &run)
            .is_some());
        let passed = gate(&[], Vec::new(), vec![verification("v", &legacy, "passed")]);
        assert_eq!(passed.start_refusal(&records, &run), None);
        let edited = profile("l", "two", Some("run"));
        assert!(passed
            .start_refusal(&inventory(&[&edited], std::slice::from_ref(&run)), &run)
            .is_some());
        let mut template = profile("t", "one", None);
        template.origin = ProfileOrigin::Generated {
            run: None,
            model_revision: "abc".into(),
            starting_template: Some("llama".into()),
            sources: Vec::new(),
            answers: Vec::new(),
        };
        let t = deployment("t-box", "t");
        assert_eq!(
            gate(&[], Vec::new(), Vec::new())
                .start_refusal(&inventory(&[&template], std::slice::from_ref(&t)), &t),
            None
        );

        let rows = backfill_rows(&passed, &records);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].promoted.as_deref(), Some("v"));
        assert!(!rows[0].active);
        assert!(
            backfill_rows(&gate(&[], Vec::new(), Vec::new()), &records)[0]
                .promoted
                .is_none()
        );
    }

    #[test]
    fn a_draft_is_verified_once_per_revision_on_its_pool_with_no_approval_first() {
        let draft = profile("d", "one", Some("run"));
        let row = owned(&draft, 2);
        let admitted = gate(
            std::slice::from_ref(&row),
            vec![generation(&row, None)],
            Vec::new(),
        );
        assert_eq!(
            admitted.verification_admission(&draft, "box"),
            Ok(Admission::Draft(Binding {
                generation: "g".into(),
                profile: "d".into(),
                revision: 2,
                profile_digest: digest(&draft),
                surface_digest: surface_of(&draft),
            }))
        );
        let why = admitted
            .verification_admission(&draft, "other")
            .unwrap_err();
        assert!(why.contains("on pool box, not other"), "{why}");

        let changed = profile("d", "two", Some("run"));
        let why = admitted
            .verification_admission(&changed, "box")
            .unwrap_err();
        assert!(
            why.contains("changed since generation g wrote revision 2"),
            "{why}"
        );

        let running = gate(
            std::slice::from_ref(&row),
            vec![generation(&row, Some("v"))],
            vec![verification("v", &draft, "running")],
        );
        assert!(matches!(
            running.verification_admission(&draft, "box"),
            Ok(Admission::Replay(claim)) if claim.id == "v"
        ));
        let spent = gate(
            std::slice::from_ref(&row),
            vec![generation(&row, Some("v"))],
            vec![verification("v", &draft, "failed")],
        );
        let why = spent.verification_admission(&draft, "box").unwrap_err();
        assert!(why.contains("already had its one verification, v"), "{why}");

        let mut ended = generation(&row, None);
        ended.state = "gaveUp".into();
        assert!(gate(std::slice::from_ref(&row), vec![ended], Vec::new())
            .verification_admission(&draft, "box")
            .is_err());
        let forged = profile("f", "one", Some("run"));
        assert!(admitted.verification_admission(&forged, "box").is_err());
        let ordinary = profile("o", "one", None);
        assert_eq!(
            admitted.verification_admission(&ordinary, "box"),
            Ok(Admission::Ordinary)
        );
    }

    #[test]
    fn only_the_bound_claims_pass_of_the_draft_as_it_stands_promotes_it() {
        let draft = profile("d", "one", Some("run"));
        let row = owned(&draft, 1);
        let records = inventory(&[&draft], &[]);
        let bound_pass = gate(
            std::slice::from_ref(&row),
            vec![generation(&row, Some("v"))],
            vec![verification("v", &draft, "passed")],
        );
        assert_eq!(bound_pass.promotion(&records, "v"), Some(&row));
        let mut shown = generation(&row, Some("v"));
        shown.profile_confirmed_at = None;
        let unconfirmed = gate(
            std::slice::from_ref(&row),
            vec![shown],
            vec![verification("v", &draft, "passed")],
        );
        assert_eq!(unconfirmed.promotion(&records, "v"), None);
        let mut elsewhere = generation(&row, Some("v"));
        elsewhere.profile_surface_digest = Some("another-surface".into());
        let other_surface = gate(
            std::slice::from_ref(&row),
            vec![elsewhere],
            vec![verification("v", &draft, "passed")],
        );
        assert_eq!(other_surface.promotion(&records, "v"), None);
        let other = gate(
            std::slice::from_ref(&row),
            vec![generation(&row, Some("w"))],
            vec![verification("v", &draft, "passed")],
        );
        assert_eq!(other.promotion(&records, "v"), None);
        let rewritten = profile("d", "two", Some("run"));
        assert_eq!(
            bound_pass.promotion(&inventory(&[&rewritten], &[]), "v"),
            None
        );
        let mut cancelled = generation(&row, Some("v"));
        cancelled.state = "cancelled".into();
        assert_eq!(
            gate(
                std::slice::from_ref(&row),
                vec![cancelled],
                vec![verification("v", &draft, "passed")]
            )
            .promotion(&records, "v"),
            None
        );
        assert_eq!(
            gate(
                std::slice::from_ref(&row),
                vec![generation(&row, Some("v"))],
                vec![verification("v", &draft, "failed")]
            )
            .promotion(&records, "v"),
            None
        );
    }

    #[test]
    fn a_draft_under_verification_is_not_rewritten_removed_or_forged() {
        let draft = profile("d", "one", Some("run"));
        let row = owned(&draft, 1);
        let owned: BTreeMap<String, Owned> = [("d".to_string(), row)].into();
        let claim = deployment("verify-d-box", "d");
        let running = vec![verification("v", &draft, "running")];
        let current = inventory(&[&draft], std::slice::from_ref(&claim));

        let rewritten = inventory(
            &[&profile("d", "two", Some("run"))],
            std::slice::from_ref(&claim),
        );
        let why = refusals(&owned, &running, &current, &rewritten, Some("g"));
        assert_eq!(why.len(), 1, "{why:?}");
        assert!(why[0].contains("verification v is running"), "{why:?}");
        let removed = inventory(&[], &[]);
        assert_eq!(
            refusals(&owned, &running, &current, &removed, None).len(),
            2
        );
        assert!(refusals(&owned, &[], &current, &rewritten, Some("g")).is_empty());

        let plain = profile("p", "one", None);
        let base = inventory(&[&plain, &draft], &[]);
        let forged = inventory(&[&profile("p", "one", Some("run")), &draft], &[]);
        assert_eq!(refusals(&owned, &[], &base, &forged, None).len(), 1);
        let copied = inventory(&[&plain, &draft, &profile("c", "one", Some("run"))], &[]);
        assert_eq!(refusals(&owned, &[], &base, &copied, None).len(), 1);
        let edited = inventory(&[&plain, &profile("d", "two", Some("run"))], &[]);
        assert!(refusals(&owned, &[], &base, &edited, None).is_empty());
    }
}
