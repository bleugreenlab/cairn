use cairn_common::identity::{AppearanceSnapshot, AppearanceTransport};
use serde::Serialize;

use crate::storage::{DbError, DbResult, LocalDb, TrackedConnection};

#[derive(Debug, Clone, Serialize)]
pub struct RemoteActor {
    pub appearance: AppearanceSnapshot,
    pub actor_label: String,
}

impl RemoteActor {
    pub async fn record_conn(
        &self,
        conn: &TrackedConnection,
        job_id: &str,
        action: &str,
    ) -> DbResult<()> {
        let actor = serde_json::to_string(self).map_err(|error| DbError::Row(error.to_string()))?;
        conn.execute(
            "INSERT INTO remote_lifecycle_actions (id, job_id, action, actor) VALUES (?1, ?2, ?3, ?4)",
            (uuid::Uuid::new_v4().to_string(), job_id, action, actor),
        )
        .await?;
        Ok(())
    }

    pub fn record(&self, db: &LocalDb, job_id: &str, action: &'static str) -> Result<(), String> {
        let actor = self.clone();
        let job_id = job_id.to_owned();
        crate::storage::run_db_blocking(move || async move {
            db.write(|conn| {
                let actor = actor.clone();
                let job_id = job_id.clone();
                Box::pin(async move { actor.record_conn(conn, &job_id, action).await })
            })
            .await
            .map_err(|error| error.to_string())
        })
    }
}

pub fn same_request_payload(stored: &str, incoming: &str) -> bool {
    if stored == incoming {
        return true;
    }
    fn without_observation(payload: &str) -> Option<(serde_json::Value, AppearanceSnapshot)> {
        let mut payload: serde_json::Value = serde_json::from_str(payload).ok()?;
        let fields = payload.as_object_mut()?;
        let appearance: AppearanceSnapshot =
            serde_json::from_value(fields.remove("appearance")?).ok()?;
        if appearance.evidence().transport != AppearanceTransport::RemoteClient {
            return None;
        }
        fields.remove("actor_label");
        fields.remove("actorLabel");
        Some((payload, appearance))
    }
    let Some((stored_payload, stored)) = without_observation(stored) else {
        return false;
    };
    let Some((incoming_payload, incoming)) = without_observation(incoming) else {
        return false;
    };

    stored_payload == incoming_payload
        && stored.principal() == incoming.principal()
        && stored.evidence().address == incoming.evidence().address
        && stored.evidence().verification.session() == incoming.evidence().verification.session()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::identity::{
        Address, AppearanceEvidence, CredentialRef, KeyBacking, KeyBackingEvidence, PrincipalRef,
        VerificationRecord,
    };

    fn payload(device: &str, generation: &str, now: i64, label: &str) -> String {
        let verification = VerificationRecord::enrolled_device_credential(
            device.into(),
            generation.into(),
            CredentialRef::new(format!("remote-client:{device}")).unwrap(),
            KeyBackingEvidence::new(KeyBacking::OsBacked, KeyBacking::OsBacked),
            now,
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::RemoteClient,
            Address::Device {
                enrollment_id: device.into(),
            },
            verification,
            now,
            None,
        )
        .unwrap();
        let appearance = AppearanceSnapshot::new(
            PrincipalRef::Machine {
                device_id: "installation".into(),
            },
            evidence,
            Vec::new(),
            None,
        )
        .unwrap();
        serde_json::json!({
            "appearance": appearance, "actor_label": label, "source":"corrected"
        })
        .to_string()
    }

    #[test]
    fn enrolled_retry_compares_authority_not_observation_time_or_display_label() {
        let stored = payload("tablet", "7", 10, "Tablet");
        let retry = payload("tablet", "7", 20, "New name");
        assert_ne!(stored, retry);
        assert!(same_request_payload(&stored, &retry));
        assert!(!same_request_payload(
            &stored,
            &payload("other-tablet", "7", 20, "Tablet")
        ));
        assert!(!same_request_payload(
            &stored,
            &payload("tablet", "8", 20, "Tablet")
        ));
        assert!(!same_request_payload(
            &stored,
            &retry.replace("corrected", "different")
        ));
    }
}
