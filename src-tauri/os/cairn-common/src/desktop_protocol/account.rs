use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountConnection {
    pub user_id: String,
    pub email: String,
    pub name: String,
    pub device_id: String,
    pub plan: String,
    pub org_memberships: Vec<OrgMembership>,
    pub connected_at: i64,
    #[serde(default)]
    pub sign_in_required_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrgMembership {
    // WHY: The API's snake_case orgs travel unchanged through the auth callback; storage and the frontend round-trip camelCase.
    #[serde(alias = "org_id")]
    pub org_id: String,
    #[serde(alias = "org_name")]
    pub org_name: String,
    pub role: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn org_membership_deserializes_api_snake_case_wire_shape() {
        let wire = r#"[{"org_id":"org-1","org_name":"Acme Team","role":"owner"},{"org_id":"org-2","org_name":"Beta","role":"member"}]"#;

        let memberships: Vec<OrgMembership> =
            serde_json::from_str(wire).expect("api snake_case orgs must deserialize");

        assert_eq!(
            memberships.len(),
            2,
            "snake_case wire shape must populate memberships"
        );
        assert_eq!(memberships[0].org_id, "org-1");
        assert_eq!(memberships[0].org_name, "Acme Team");
        assert_eq!(memberships[0].role, "owner");
    }

    #[test]
    fn org_membership_serializes_camel_case_for_frontend_and_db_roundtrip() {
        let membership = OrgMembership {
            org_id: "org-1".to_string(),
            org_name: "Acme Team".to_string(),
            role: "owner".to_string(),
        };
        let json = serde_json::to_value(&membership).unwrap();
        assert_eq!(json["orgId"], "org-1");
        assert_eq!(json["orgName"], "Acme Team");
        assert_eq!(json["role"], "owner");
    }
}
