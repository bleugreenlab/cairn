use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};

pub struct InvokeAuthority {
    _sealed: (),
}

impl InvokeAuthority {
    pub(crate) fn new() -> Self {
        Self { _sealed: () }
    }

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
