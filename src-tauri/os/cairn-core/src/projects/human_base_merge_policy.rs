use cairn_common::identity::{AppearanceSnapshot, PrincipalPosition, PrincipalRef};
use cairn_db::models::{HumanBaseMergePolicy, HumanBaseMergePolicyReadState};
use cairn_db::turso::params;
use serde::Serialize;

use crate::approvals_client::{ApprovalsClient, EnrollmentState};
use cairn_core_base::storage::LocalDb;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyRequest {
    Disable,
    Enable { approval_enrollment_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PolicyView {
    pub state: &'static str,
    pub approval_enrollment_id: Option<String>,
    pub enrollment_state: Option<&'static str>,
}

#[doc(hidden)]
pub async fn stored_policy(db: &LocalDb, project_id: &str) -> Result<String, String> {
    db.query_opt_text(
        "SELECT human_base_merge_policy FROM projects WHERE id = ?1",
        (project_id.to_string(),),
    )
    .await
    .map_err(|error| format!("the project's policy is unreadable: {error}"))?
    .ok_or_else(|| format!("Unknown project: {project_id}"))
}

async fn enrollment_state(client: Option<&ApprovalsClient<'_>>, id: &str) -> &'static str {
    let Some(client) = client else {
        return "unknown";
    };
    match client.enrollment(id).await {
        Ok(Some(standing)) => match standing.state {
            EnrollmentState::Live => "live",
            EnrollmentState::Revoked => "revoked",
            EnrollmentState::Reset => "reset",
        },
        Ok(None) => "missing",
        Err(_) => "unknown",
    }
}

pub async fn read_policy(
    db: &LocalDb,
    client: Option<&ApprovalsClient<'_>>,
    project_id: &str,
) -> Result<PolicyView, String> {
    let stored = stored_policy(db, project_id).await?;
    Ok(match HumanBaseMergePolicyReadState::from_stored(&stored) {
        HumanBaseMergePolicyReadState::Available { policy } => {
            let enrollment = match policy.approval_enrollment_id.as_deref() {
                Some(id) => Some(enrollment_state(client, id).await),
                None => None,
            };
            PolicyView {
                state: if policy.is_enabled() {
                    "enabled"
                } else {
                    "disabled"
                },
                approval_enrollment_id: policy.approval_enrollment_id,
                enrollment_state: enrollment,
            }
        }
        HumanBaseMergePolicyReadState::Unavailable { .. } => PolicyView {
            state: "unavailable",
            approval_enrollment_id: None,
            enrollment_state: None,
        },
    })
}

pub async fn set_policy(
    db: &LocalDb,
    client: Option<&ApprovalsClient<'_>>,
    project_id: &str,
    repository: Option<&str>,
    request: PolicyRequest,
    actor: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<PolicyView, String> {
    actor
        .validate_at(PrincipalPosition::DecisionActor)
        .map_err(|error| format!("the operator cannot be attributed: {error}"))?;
    appearance
        .validate()
        .map_err(|error| format!("the operator's appearance is invalid: {error}"))?;
    if appearance.principal() != actor {
        return Err("the operator's appearance names someone else".to_string());
    }
    stored_policy(db, project_id).await?;
    // WHY: Verify live enrollment before opening the policy transaction; never wait on the service inside it.
    let (policy, installation_id) = match request {
        PolicyRequest::Disable => (HumanBaseMergePolicy::DISABLED_V1, None),
        PolicyRequest::Enable {
            approval_enrollment_id,
        } => {
            if repository.is_none() {
                return Err(
                    "Phone approval of base merges needs the project to be a GitHub repository, \
                     because the phone is shown which repository it is merging into."
                        .to_string(),
                );
            }
            let client = client.ok_or_else(|| {
                "Phone approval needs this runner to be registered with Cairn's cloud; it has \
                 no approvals credential."
                    .to_string()
            })?;
            let standing = client
                .enrollment(&approval_enrollment_id)
                .await
                .map_err(|error| format!("the approval phone could not be checked: {error}"))?;
            let standing = match standing {
                Some(standing) if standing.state == EnrollmentState::Live => standing,
                Some(_) => {
                    return Err(
                        "That phone's approval key was revoked or reset; choose a phone \
                                that is enrolled now."
                            .to_string(),
                    )
                }
                None => return Err("That phone is not enrolled in this organization.".to_string()),
            };
            (
                HumanBaseMergePolicy::enabled_v1(approval_enrollment_id),
                Some(standing.installation_id),
            )
        }
    };
    let encoded = policy.encode();
    let actor_json = serde_json::to_string(actor).map_err(|error| error.to_string())?;
    let appearance_json = serde_json::to_string(appearance).map_err(|error| error.to_string())?;
    let project = project_id.to_string();
    let now = chrono::Utc::now().timestamp();
    db.write(move |conn| {
        let (project, encoded, installation_id, actor_json, appearance_json) = (
            project.clone(),
            encoded.clone(),
            installation_id.clone(),
            actor_json.clone(),
            appearance_json.clone(),
        );
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT human_base_merge_policy FROM projects WHERE id = ?1",
                    (project.as_str(),),
                )
                .await?;
            let prior = cairn_core_base::storage::next_text(&mut rows, 0)
                .await?
                .unwrap_or_default();
            drop(rows);
            conn.execute(
                "UPDATE projects SET human_base_merge_policy = ?1 WHERE id = ?2",
                params![encoded.as_str(), project.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO human_base_merge_policy_events (
                    event_id, project_id, prior_policy_json, policy_json, installation_id,
                    actor_principal_json, appearance_snapshot_json, created_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    uuid::Uuid::new_v4().to_string(),
                    project.as_str(),
                    prior.as_str(),
                    encoded.as_str(),
                    installation_id.as_deref(),
                    actor_json.as_str(),
                    appearance_json.as_str(),
                    now,
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("the policy was not changed: {error}"))?;
    read_policy(db, client, project_id).await
}
