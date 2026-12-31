use cairn_db::turso::params;
use cairn_models::types::supply::CapacityRefusal;

use crate::execution::jobs::lifecycle::{explicit_continue_gate, HeldContinuation};
use crate::orchestrator::Orchestrator;
use cairn_attention::wakes::provider_limits::{
    arm_job_hold_conn, give_up_resume_hold, sign_in_wait, HoldKind, ProviderLimitHold,
    SupplyRefusal, POOLED_RECOVERY_SUBJECT_PREFIX,
};
use cairn_core_base::storage::{DbResult, LocalDb, TrackedConnection};

const RECOVERING: &str = "Its shared Codex server was lost. This session resumes by itself.";

pub(crate) fn delivers_queued(hold: &ProviderLimitHold) -> bool {
    hold.kind == HoldKind::Resume
        && hold
            .resume_json
            .as_deref()
            .and_then(|json| serde_json::from_str::<HeldContinuation>(json).ok())
            .is_some_and(|held| held.delivers_queued)
}

pub(crate) async fn arm_pooled_recovery_conn(
    conn: &TrackedConnection,
    job_id: &str,
    run_id: &str,
    turn_id: &str,
    resume_json: &str,
    now: i64,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM jobs j JOIN turns t ON t.id = j.current_turn_id
               JOIN runs r ON r.id = ?3
              WHERE j.id = ?1 AND t.id = ?2 AND j.status <> 'cancelled'
                AND t.state NOT IN ('pending', 'running') AND r.exit_reason IS NULL",
            params![job_id, turn_id, run_id],
        )
        .await?;
    let rests_on_head = rows.next().await?.is_some();
    drop(rows);
    if !rests_on_head {
        return Ok(None);
    }
    let refused = SupplyRefusal {
        job_id: job_id.to_string(),
        kind: HoldKind::Resume,
        backend: "codex".to_string(),
        run_id: Some(run_id.to_string()),
        turn_id: Some(turn_id.to_string()),
        refusal: CapacityRefusal {
            subject: format!("{POOLED_RECOVERY_SUBJECT_PREFIX}codex/its model"),
            reason: RECOVERING.to_string(),
            retry_at: None,
            retry_account: None,
        },
        now,
    };
    arm_job_hold_conn(conn, &refused, None, Some(resume_json), None)
        .await
        .map(|hold| Some(hold.id))
}

pub(crate) async fn rest_recovery_on_sign_ins(db: &LocalDb, hold_id: &str) -> Result<bool, String> {
    let wait = sign_in_wait("codex", None);
    db.execute(
        "UPDATE provider_limit_holds SET subject = ?2, observed_text = ?3, updated_at = ?4
          WHERE id = ?1 AND state = 'active' AND subject LIKE ?5",
        params![
            hold_id,
            wait.subject.as_str(),
            wait.reason.as_str(),
            chrono::Utc::now().timestamp(),
            format!("{POOLED_RECOVERY_SUBJECT_PREFIX}%")
        ],
    )
    .await
    .map(|changed| changed > 0)
    .map_err(|error| error.to_string())
}

pub(super) async fn recovery_keeps_hold(
    orch: &Orchestrator,
    db: &LocalDb,
    hold: &ProviderLimitHold,
) -> Result<bool, String> {
    let recovers = hold.recovers_pooled_session();
    if !recovers && !hold.waits_for_sign_ins() {
        return Ok(false);
    }
    // WHY: until its recovery ends the run still names the lost server, and a launch now would
    // race the reattach for the same thread. After a restart no run does.
    let reattaching = hold
        .run_id
        .as_deref()
        .and_then(|run_id| orch.process_state.pooled_attachment(run_id))
        .is_some_and(|attachment| attachment.server().is_lost());
    if reattaching {
        return Ok(true);
    }
    if recovers
        && !delivers_queued(hold)
        && explicit_continue_gate(db, &hold.job_id).await?.is_some()
    {
        crate::orchestrator::lifecycle::pooled_loss::tell_unresumed(orch, hold);
        give_up_resume_hold(db, &hold.id).await?;
        return Ok(true);
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::jobs::lifecycle::ContinuationIntent;
    use crate::execution::jobs::{ResumeContext, WakeCause};

    #[test]
    fn only_a_whole_continuation_delivers_queued_input() {
        let queued = ResumeContext {
            delivers_queued: true,
            ..Default::default()
        };
        let whole = serde_json::to_string(&HeldContinuation::capture(
            None,
            Some(&queued),
            &ContinuationIntent::Normal,
            WakeCause::System,
        ))
        .unwrap();
        for (payload, delivers) in [
            (whole.as_str(), true),
            (r#"{"delivers_queued":true}"#, false),
            (r#"{"delivers_queued":true"#, false),
        ] {
            let hold: ProviderLimitHold = serde_json::from_value(serde_json::json!({
                "id": "hold", "jobId": "job", "kind": "resume", "backend": "codex",
                "boundarySource": "recheck", "observedCount": 1, "launchAttempts": 0,
                "launchFailuresJson": "[]", "state": "active", "createdAt": 1, "updatedAt": 1,
                "resumeJson": payload
            }))
            .unwrap();
            assert_eq!(delivers_queued(&hold), delivers, "{payload}");
        }
    }
}
