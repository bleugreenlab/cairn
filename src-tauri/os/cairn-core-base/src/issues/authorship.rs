use crate::storage::{DbError, DbResult};
use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalPosition,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};

fn db_internal(message: impl Into<String>) -> DbError {
    DbError::internal(message.into())
}

/// Capture authorship for a decision made autonomously by this Cairn installation.
///
/// The stable installation device is the actor. `LocalInvoke` records that the
/// decision arose inside the local process, while an unverified record avoids
/// fabricating a human, agent, credential, or external authentication event.
pub fn installation_machine_authorship(
    device_id: impl Into<String>,
    decided_at: i64,
) -> DbResult<IssueAuthorship> {
    let author = PrincipalRef::Machine {
        device_id: device_id.into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::None,
        None,
        None,
        None,
        None,
        VerificationStrength::new("local_process")
            .map_err(|e| db_internal(format!("invalid installation verification: {e}")))?,
        decided_at,
        Vec::new(),
    )
    .map_err(|e| db_internal(format!("invalid installation verification: {e}")))?;
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::LocalInvoke,
        Address::None,
        verification,
        decided_at,
        None,
    )
    .map_err(|e| db_internal(format!("invalid installation appearance evidence: {e}")))?;
    let appearance = AppearanceSnapshot::new(author.clone(), evidence, vec![], None)
        .map_err(|e| db_internal(format!("invalid installation appearance snapshot: {e}")))?;
    IssueAuthorship::new(author, appearance)
}

/// Validated, immutable provenance captured when an issue is created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssueAuthorship {
    pub author: PrincipalRef,
    pub appearance: AppearanceSnapshot,
}

impl IssueAuthorship {
    pub fn new(author: PrincipalRef, appearance: AppearanceSnapshot) -> DbResult<Self> {
        author
            .validate_at(PrincipalPosition::DecisionActor)
            .map_err(|e| db_internal(format!("invalid issue author: {e}")))?;
        appearance
            .validate()
            .map_err(|e| db_internal(format!("invalid issue appearance snapshot: {e}")))?;
        if appearance.principal() != &author {
            return Err(db_internal(
                "issue author does not match appearance snapshot principal",
            ));
        }
        Ok(Self { author, appearance })
    }
}

pub fn encode_issue_authorship(authorship: &IssueAuthorship) -> DbResult<(String, String)> {
    let validated = IssueAuthorship::new(authorship.author.clone(), authorship.appearance.clone())?;
    let author_json = serde_json::to_string(&validated.author)
        .map_err(|e| db_internal(format!("issue author is not serializable: {e}")))?;
    let appearance_json = serde_json::to_string(&validated.appearance).map_err(|e| {
        db_internal(format!(
            "issue appearance snapshot is not serializable: {e}"
        ))
    })?;
    Ok((author_json, appearance_json))
}

pub fn decode_issue_authorship(
    author_json: Option<String>,
    appearance_json: Option<String>,
) -> DbResult<Option<IssueAuthorship>> {
    match (author_json, appearance_json) {
        (None, None) => Ok(None),
        (Some(author_json), Some(appearance_json)) => {
            let author = serde_json::from_str::<PrincipalRef>(&author_json)
                .map_err(|e| db_internal(format!("unreadable issue author: {e}")))?;
            let appearance = serde_json::from_str::<AppearanceSnapshot>(&appearance_json)
                .map_err(|e| db_internal(format!("unreadable issue appearance snapshot: {e}")))?;
            IssueAuthorship::new(author, appearance).map(Some)
        }
        _ => Err(db_internal(
            "issue authorship must contain both author and appearance snapshot or neither",
        )),
    }
}
