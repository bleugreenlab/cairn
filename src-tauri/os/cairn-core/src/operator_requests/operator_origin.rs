//! The operator as a filer of a request that names no run.
//!
//! Every other filer is a live run, resolved from its own credentials
//! (`super::origin`). The operator reaches core only through the transport's
//! authenticated invoke, so its filer is minted from a capability the
//! orchestrator hands out once, to the one transport state that serves it
//! ([`crate::orchestrator::Orchestrator::take_invoke_authority`]). Nothing
//! else can construct an [`OperatorOrigin`], and an origin files exactly two
//! acts: the `adopt` of a stewardship round started from the composer, and a
//! storage-backend `secret_slot` from Settings → Storage.

use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};

/// The capability to name the operator behind an authenticated invoke. It has
/// no public constructor and cannot be cloned; the orchestrator holds the one
/// instance until the transport takes it.
pub struct InvokeAuthority {
    _sealed: (),
}

impl InvokeAuthority {
    pub(crate) fn new() -> Self {
        Self { _sealed: () }
    }

    /// The operator behind an invoke whose credentials the transport has
    /// already found to carry operator authority, attributed to the principal
    /// and appearance it resolved. The pair is checked again here
    /// ([`cairn_common::requests::operator_filer`]): a runner session token or
    /// an unverified, delegated or represented appearance never becomes one.
    pub fn operator_origin(
        &self,
        principal: PrincipalRef,
        appearance: AppearanceSnapshot,
    ) -> Result<OperatorOrigin, String> {
        cairn_common::requests::operator_filer(&principal, &appearance).map_err(str::to_string)?;
        Ok(OperatorOrigin {
            principal,
            appearance,
        })
    }
}

/// The operator behind an authenticated invoke: who it is attributed to, and
/// the appearance it was proven under. It names no run.
pub struct OperatorOrigin {
    principal: PrincipalRef,
    appearance: AppearanceSnapshot,
}

impl OperatorOrigin {
    pub(crate) fn principal(&self) -> &PrincipalRef {
        &self.principal
    }

    pub(crate) fn appearance(&self) -> &AppearanceSnapshot {
        &self.appearance
    }
}
