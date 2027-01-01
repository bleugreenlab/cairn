use crate::runs::branch;
use cairn_common::protocol::CallbackRequest;
use cairn_core_base::run_context::{lookup_run_routed, required_run_id};

fn unresolvable_identity_refusal(error: &str) -> String {
    format!(
        "Refusing to commit: this batch carries a run identity Cairn cannot resolve, so the \
         posture that decides whether a commit may be taken — whether the job owns a branch of \
         its own or is thread-owned and running directly on the project's base branch — is \
         unknown. A commit is not taken on an unknown posture. Re-send the batch without \
         commit_msg; reading, running commands, and scratch files are unaffected. ({error})"
    )
}

pub async fn commit_posture_refusal(
    dbs: &cairn_core_base::db::DbState,
    request: &CallbackRequest,
) -> Option<String> {
    if required_run_id(request).is_err() {
        return None;
    }
    let (context, db) = match lookup_run_routed(dbs, request).await {
        Ok(routed) => routed,
        Err(error) => return Some(unresolvable_identity_refusal(&error)),
    };
    if let Some(refusal) = crate::threads::commit_refusal_for_job(&db, &context.job_id).await {
        return Some(refusal);
    }
    match crate::execution::jobs::branch_posture(&db, &context.job_id).await {
        Ok(Some(posture)) => {
            let node = crate::messages::delivery::node_uri_for_job(&db, &context.job_id)
                .await
                .unwrap_or_else(|| format!("job {}", context.job_id));
            if let Some(refusal) = posture.commit_refusal(&node) {
                return Some(refusal);
            }
        }
        Ok(None) => {}
        Err(error) => {
            return Some(format!(
                "Refusing to commit: {error}. Whether this job has a branch of its own decides \
                 whether the commit would land on the project's default branch, and a commit is \
                 not taken on an unknown posture. Re-send the batch without commit_msg; reading, \
                 running commands, and scratch files are unaffected."
            ))
        }
    }
    // WHY: Reject a retired branch before coordinate cleanup can disguise retirement as a missing branch; the under-lock seal check remains authoritative.
    match branch::publication_authority_in(&db, &context.job_id, Some(&context.run_id), None).await
    {
        branch::PublicationAuthority::Retired(retired) => Some(retired.to_string()),
        branch::PublicationAuthority::Unsettled(unsettled) => Some(unsettled.to_string()),
        _ => None,
    }
}
