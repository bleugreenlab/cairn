use std::sync::{Arc, Mutex};

use cairn_core_base::storage::{LocalDb, RowExt};

pub fn operator_approval() -> cairn_core::internal::authorization::permission::OperatorApproval {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
        PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus,
        VerificationStrength,
    };
    use cairn_core::internal::authorization::permission::OperatorApproval;

    let actor = PrincipalRef::Machine {
        device_id: "test-device".to_string(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::Verified,
        None,
        None,
        None,
        Some(CredentialRef::new("desktop_operator_credential").unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        1,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: "test-device".to_string(),
        },
        verification,
        1,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(actor.clone(), evidence, vec![], None).unwrap();
    OperatorApproval::authenticated(actor, appearance).unwrap()
}

pub async fn stranded_running_turns(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
) -> Vec<String> {
    let candidates = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT t.id, t.run_id FROM turns t WHERE t.state = 'running'
                         AND NOT EXISTS (SELECT 1 FROM events e WHERE e.turn_id = t.id)",
                        (),
                    )
                    .await?;
                let mut turns = Vec::new();
                while let Some(row) = rows.next().await? {
                    turns.push((row.text(0)?, row.opt_text(1)?));
                }
                Ok(turns)
            })
        })
        .await
        .unwrap();
    candidates
        .into_iter()
        .filter(|(turn_id, run_id)| {
            run_id.as_deref().is_none_or(|run_id| {
                orch.process_state.get_current_turn_id(run_id).as_deref() != Some(turn_id.as_str())
            })
        })
        .map(|(turn_id, _)| turn_id)
        .collect()
}

pub fn delivered_text(delivered: &Arc<Mutex<Vec<u8>>>) -> String {
    String::from_utf8_lossy(&delivered.lock().unwrap()).into_owned()
}
