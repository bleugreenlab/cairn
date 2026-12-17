//! Operator-authorized removal of durable attachments.

use cairn_core_base::attachments::{
    removal_preflight, remove_attachment, AttachmentError, RemovalOutcome, RemovalRequest,
};
use cairn_core_base::storage::LocalDb;
use cairn_uri::{build_project_attachment_uri, AttachmentRef, AttachmentScopeRef};

/// The operator's own removal, through a credential-proven door: journaled as
/// the operator's act in the private database's authorization journal, then
/// performed with the tombstone citing that journal row. An agent never comes
/// here; it removes through the write path's operator approval.
#[allow(clippy::too_many_arguments)]
pub async fn remove_as_operator(
    db: &LocalDb,
    private: &LocalDb,
    project_id: &str,
    project_key: &str,
    scope: &AttachmentScopeRef,
    ordinal: i32,
    reason: &str,
    include_shared: bool,
    operator: cairn_common::identity::AppearanceSnapshot,
    operator_label: &str,
) -> Result<RemovalOutcome, AttachmentError> {
    let reason = reason.trim();
    if reason.is_empty() {
        return Err(AttachmentError::ReasonRequired);
    }
    let preflight = removal_preflight(
        db,
        private,
        project_id,
        project_key,
        scope,
        ordinal,
        include_shared,
    )
    .await?;
    let decision_id = if preflight.row.removal.is_some() {
        None
    } else {
        let attachment_uri = build_project_attachment_uri(
            project_key,
            &AttachmentRef::Scoped {
                scope: scope.clone(),
                ordinal,
            },
        );
        let mut authority = crate::authorization::normalize::stored_content_removal(
            &attachment_uri,
            reason,
            include_shared,
        );
        authority
            .summary
            .push_str(&format!(" (content hash: {})", preflight.row.content_hash));
        Some(
            crate::authorization::journal_operator_act(private, &authority, operator)
                .await
                .map_err(|error| AttachmentError::Reference {
                    operation: "journal removal",
                    message: error.to_string(),
                })?,
        )
    };
    remove_attachment(
        db,
        private,
        project_id,
        project_key,
        scope,
        ordinal,
        &RemovalRequest {
            removed_by: operator_label.to_string(),
            reason: reason.to_string(),
            decision_id,
            include_shared,
        },
    )
    .await
}
