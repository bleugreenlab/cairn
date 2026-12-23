use std::collections::{HashMap, HashSet};

use cairn_core_base::storage::{check_lane_adoptions as store, DbError, LocalDb};

use crate::{purpose, RequestIdentity};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdoptionOwner {
    MainCadence,
    CheckRequest,
    OperatorAct,
}

#[derive(Default)]
pub struct DurableCheckAdoptions {
    pub claims: HashMap<RequestIdentity, store::Claim>,
    pub consumers: HashMap<RequestIdentity, Vec<store::Waiter>>,
    pub reloaded: HashSet<RequestIdentity>,
}

impl DurableCheckAdoptions {
    pub fn install_reload(
        &mut self,
        loaded: Result<Vec<(store::Claim, Vec<store::Waiter>)>, DbError>,
    ) {
        match loaded {
            Ok(loaded) => {
                for (claim, consumers) in loaded {
                    let key = (claim.request_id.clone(), claim.attempt_id.clone());
                    self.reloaded.insert(key.clone());
                    self.consumers.insert(key.clone(), consumers);
                    self.claims.insert(key, claim);
                }
            }
            Err(error) => log::error!(
                "check_lane_adoptions boot preload failed: {error}; post-boot accounts use the existing Cancel path"
            ),
        }
    }

    pub fn owner(&self, identity: &RequestIdentity) -> Option<AdoptionOwner> {
        let claim = self.claims.get(identity)?;
        if !can_adopt_claim(claim) {
            return None;
        }
        let waiters = self.consumers.get(identity)?;
        if waiters.iter().any(|waiter| waiter.is_cadence_adopter()) {
            Some(AdoptionOwner::MainCadence)
        } else if waiters.iter().any(|waiter| waiter.is_request_adopter()) {
            Some(AdoptionOwner::CheckRequest)
        } else {
            None
        }
    }

    pub fn reloaded_request_adopters(&self) -> Vec<store::Waiter> {
        self.reloaded
            .iter()
            .filter_map(|key| self.consumers.get(key))
            .flatten()
            .filter(|waiter| waiter.is_request_adopter())
            .cloned()
            .collect()
    }

    pub fn purpose_rows(&self) -> Vec<purpose::PurposeDebtRow> {
        adoption_purpose_rows(&self.claims, &self.consumers)
    }
}

pub async fn load_check_adoptions(
    db: &LocalDb,
) -> Result<Vec<(store::Claim, Vec<store::Waiter>)>, DbError> {
    let claims = store::open(db).await?;
    let mut loaded = Vec::with_capacity(claims.len());
    for claim in claims {
        let consumers = store::waiters(db, &claim.request_id, &claim.attempt_id).await?;
        loaded.push((claim, consumers));
    }
    Ok(loaded)
}

pub fn adoption_purpose_rows(
    claims: &HashMap<RequestIdentity, store::Claim>,
    consumers: &HashMap<RequestIdentity, Vec<store::Waiter>>,
) -> Vec<purpose::PurposeDebtRow> {
    claims
        .iter()
        .filter(|(_, claim)| can_adopt_claim(claim))
        .flat_map(|(key, claim)| {
            consumers
                .get(key)
                .into_iter()
                .flatten()
                .filter_map(move |waiter| {
                    let purpose_key =
                        if waiter.is_request_adopter() && waiter.consumer_ref.starts_with("mq:") {
                            purpose::merge_queue_lane_purpose(&waiter.consumer_ref)
                        } else if waiter.is_cadence_adopter() {
                            purpose::PurposeKey::from_persisted(waiter.consumer_ref.clone())
                        } else {
                            return None;
                        };
                    Some(purpose::PurposeDebtRow {
                        key: purpose_key,
                        request: key.clone(),
                        state: purpose::DebtRowState::Live,
                        phase: purpose::ItemPhase::Dispatched,
                        placement: purpose::DebtPlacement {
                            executor_id: claim.executor_id.clone(),
                            generation: 0,
                            dispatched_at_unix_ms: claim.granted_at_ms as u64,
                            awaiting_post_boot_account: true,
                        },
                        cause: None,
                        confirmation: None,
                        retired_at_unix_ms: None,
                    })
                })
        })
        .collect()
}

pub fn can_adopt_claim(claim: &store::Claim) -> bool {
    !claim.check_names.is_empty()
        && claim.recording_plans.len() == claim.check_names.len()
        && claim.recording_plans.iter().all(|plan| !plan.is_null())
        && !claim
            .evidence
            .as_deref()
            .is_some_and(|evidence| evidence.starts_with("not adoptable:"))
        && serde_json::to_vec(&claim.recording_plans).is_ok_and(|plans| plans.len() <= 256 * 1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claim(consumer: &str, state: &str) -> store::Claim {
        store::Claim {
            executor_protocol_version: None,
            request_id: "remote-request".into(),
            attempt_id: "remote-attempt".into(),
            project_id: "project".into(),
            check_names: vec!["rust-tests".into()],
            platform: "linux".into(),
            commit_sha: "original-commit".into(),
            input_hashes: vec!["original-input".into()],
            recording_plans: vec![serde_json::json!({"fixture": true})],
            consumer: consumer.into(),
            consumer_ref: purpose::PurposeKey::main_cadence("project", "rust-tests", "linux")
                .to_string(),
            executor_id: "remote-check".into(),
            machine: "remote-check".into(),
            granted_at_ms: 10,
            state: state.into(),
            stopped_at_ms: (state == "awaiting_adoption").then_some(20),
            evidence: None,
            observation_id: None,
            updated_ms: 10,
        }
    }

    #[tokio::test]
    async fn restart_adoptions_load_without_pruning_terminal_claims() {
        let db = std::sync::Arc::new(
            cairn_core_base::storage::migrated_test_db("fleet-preload-no-prune").await,
        );
        let live = claim("main_cadence", "running");
        let mut old = claim("main_cadence", "cancelled");
        old.attempt_id = "old-terminal-attempt".into();
        store::insert_grant(&db, &live, &[]).await.unwrap();
        store::insert_grant(&db, &old, &[]).await.unwrap();

        let fleet = crate::runtime::FleetRuntime::<()>::default();
        let writes = db.write_transaction_count();
        fleet.start_check_adoption_journal(db.clone(), |_, _, _| Box::pin(async { Ok(()) }));
        fleet.await_restart_adoptions_loaded().await;

        assert!(fleet.is_check_adoption_reloaded(&(live.request_id, live.attempt_id)));
        assert_eq!(db.write_transaction_count(), writes);
        assert!(store::lookup(&db, &old.request_id, &old.attempt_id)
            .await
            .unwrap()
            .is_some());
    }

    #[test]
    fn remote_check_adoption_requires_complete_bounded_plans() {
        let mut claim = claim("main_cadence", "running");
        assert!(can_adopt_claim(&claim));
        claim.recording_plans.clear();
        assert!(!can_adopt_claim(&claim));
        claim.recording_plans = vec![serde_json::Value::Null];
        assert!(!can_adopt_claim(&claim));
        claim.recording_plans = vec![serde_json::Value::String("x".repeat(256 * 1024))];
        assert!(!can_adopt_claim(&claim));
    }
}
