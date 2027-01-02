use crate::storage::{DbError, DbResult};
use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalPosition,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};

pub fn is_verified_operator_appearance(appearance: &AppearanceSnapshot) -> bool {
    if cairn_common::requests::operator_filer(appearance.principal(), appearance).is_ok() {
        return true;
    }
    if !appearance.delegation().is_empty() || appearance.terminal_represented().is_some() {
        return false;
    }
    let evidence = appearance.evidence();
    let verification = &evidence.verification;
    if verification.status() != VerificationStatus::Verified {
        return false;
    }
    match (
        appearance.principal(),
        evidence.transport,
        &evidence.address,
        verification.method(),
    ) {
        (
            PrincipalRef::Human { .. } | PrincipalRef::Machine { .. },
            AppearanceTransport::RemoteClient,
            Address::Device { enrollment_id },
            VerificationMethod::EnrolledDeviceCredential,
        ) => verification.subject() == Some(enrollment_id.as_str()),
        _ => false,
    }
}

fn db_internal(message: impl Into<String>) -> DbError {
    DbError::internal(message.into())
}

pub fn installation_machine_authorship(
    device_id: impl Into<String>,
    decided_at: i64,
) -> DbResult<IssueAuthorship> {
    let appearance = installation_machine_appearance(device_id, decided_at)?;
    IssueAuthorship::new(appearance.principal().clone(), appearance)
}

pub fn installation_machine_appearance(
    device_id: impl Into<String>,
    at: i64,
) -> DbResult<AppearanceSnapshot> {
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
        at,
        Vec::new(),
    )
    .map_err(|e| db_internal(format!("invalid installation verification: {e}")))?;
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::LocalInvoke,
        Address::None,
        verification,
        at,
        None,
    )
    .map_err(|e| db_internal(format!("invalid installation appearance evidence: {e}")))?;
    AppearanceSnapshot::new(author, evidence, vec![], None)
        .map_err(|e| db_internal(format!("invalid installation appearance snapshot: {e}")))
}

pub fn desktop_credential(credential: &str, at: i64) -> DbResult<VerificationRecord> {
    let invalid = |e| db_internal(format!("invalid desktop verification: {e}"));
    VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::Verified,
        None,
        None,
        None,
        Some(cairn_common::identity::CredentialRef::new(credential).map_err(invalid)?),
        VerificationStrength::new("local_shared_secret").map_err(invalid)?,
        at,
        Vec::new(),
    )
    .map_err(invalid)
}

pub fn desktop_appearance(
    device_id: &str,
    verification: VerificationRecord,
    at: i64,
) -> DbResult<AppearanceSnapshot> {
    let invalid = |e| db_internal(format!("invalid desktop appearance: {e}"));
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: device_id.to_string(),
        },
        verification,
        at,
        None,
    )
    .map_err(invalid)?;
    let machine = PrincipalRef::Machine {
        device_id: device_id.to_string(),
    };
    AppearanceSnapshot::new(machine, evidence, vec![], None).map_err(invalid)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssueAuthorship {
    pub author: PrincipalRef,
    pub appearance: AppearanceSnapshot,
}

impl IssueAuthorship {
    pub fn is_verified_operator(&self) -> bool {
        self.appearance.principal() == &self.author
            && is_verified_operator_appearance(&self.appearance)
    }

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
