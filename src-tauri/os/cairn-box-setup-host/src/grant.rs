use std::time::Duration;

use cairn_common::identity::PrincipalRef;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

pub const TICKET_LIFETIME: Duration = Duration::from_secs(3600);

// WHY: a repeated removal is checked against its receipt, so the whole order is stored and sent again unchanged after a restart.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemovalOrder {
    pub operation_id: String,
    pub principal: PrincipalRef,
    pub provenance: String,
    pub operator: bool,
    pub acknowledged: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Replacement {
    pub executor_id: String,
    pub removal: RemovalOrder,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantRequest {
    pub setup_id: String,
    pub executor_id: String,
    pub expected_device_id: Option<String>,
    pub display_name: String,
    pub approval_ceremony_id: String,
    pub lifetime: Duration,
    pub replaces: Option<Replacement>,
}

// WHY: no Debug or Display, so the grant cannot reach a log through its holder.
pub struct Ticket(Zeroizing<String>);

impl Ticket {
    pub fn new(grant: String) -> Self {
        Self(Zeroizing::new(grant))
    }

    pub fn grant(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum GrantRefused {
    #[error("This setup's grant was already used; joining again needs a new setup")]
    AlreadyUsed,
    #[error("The machine being replaced was not removed: {0}")]
    RemovalRefused(String),
    #[error("The grant could not be made: {0}")]
    Unavailable(String),
}

// WHY: an implementation finishes any replacement's removal before it makes a grant, replaces this setup's unspent grant and refuses once one was consumed.
#[async_trait::async_trait]
pub trait GrantIssuer: Send + Sync {
    async fn issue(&self, request: GrantRequest) -> Result<Ticket, GrantRefused>;
}
