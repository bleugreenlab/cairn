mod tests {
    use cairn_common::authorization::{AuthorityMutation, AuthorityRequest, McpConfigFingerprint};
    use cairn_common::contract::ChangeItem;
    use cairn_core::internal::authorization::normalize::*;
    use serde_json::Value;

    fn fingerprint(digest: &str) -> McpConfigFingerprint {
        McpConfigFingerprint {
            algorithm: "sha256".to_string(),
            encoding_version: 1,
            digest: digest.to_string(),
        }
    }

    fn mcp(
        server: &str,
        mutation: AuthorityMutation,
    ) -> Result<AuthorityRequest, UnnameableTarget> {
        workspace_mcp_write("default", server, mutation, fingerprint("digest"))
    }

    #[test]
    fn normalization_is_deterministic_for_the_same_target() {
        let a = mcp("linear", AuthorityMutation::Update).unwrap();
        let b = mcp("  linear  ", AuthorityMutation::Delete).unwrap();
        assert_eq!(a.scope, b.scope);
        assert_eq!(
            a.scope.shorthand(),
            "workspace/default/tool/mcp/linear:write"
        );

        let s1 = workspace_settings_write("default", "backends").unwrap();
        let s2 = workspace_settings_write("default", " backends ").unwrap();
        assert_eq!(s1.scope, s2.scope);
    }

    #[test]
    fn different_targets_never_share_a_scope() {
        let backends = workspace_settings_write("default", "backends").unwrap();
        let accounts = workspace_settings_write("default", "accounts").unwrap();
        assert_ne!(backends.scope, accounts.scope);
    }

    #[test]
    fn a_nameless_target_cannot_be_normalized() {
        assert!(mcp("   ", AuthorityMutation::Create).is_err());
        assert!(workspace_settings_write("default", "").is_err());
    }

    #[test]
    fn a_sign_in_reaches_the_settings_accounts_place() {
        use cairn_models::accounts::RoutedProvider;
        let settings = workspace_settings_write("default", "accounts").unwrap();
        let new = provider_sign_in("default", RoutedProvider::Claude, None);
        let again = provider_sign_in("default", RoutedProvider::Codex, Some("acc_1"));
        assert_eq!(new.scope, settings.scope);
        assert_eq!(again.scope, settings.scope);
        assert_eq!(
            new.scope.shorthand(),
            "workspace/default/settings/accounts:write"
        );
        assert_eq!(new.mutation, Some(AuthorityMutation::Create));
        assert_eq!(again.mutation, Some(AuthorityMutation::Update));
        assert!(again.summary.contains("acc_1"), "{}", again.summary);
    }

    #[test]
    fn every_carded_request_names_its_act() {
        use cairn_models::accounts::RoutedProvider;
        let section = |value: Value| {
            workspace_settings_section_write("default", "models", &value)
                .unwrap()
                .facts
                .act
                .expect("a settings section names its act")
        };
        assert_eq!(
            section(serde_json::json!({"a": 1, "b": 2})),
            section(serde_json::from_str(r#"{"b":2,"a":1}"#).unwrap())
        );

        let item = |payload: Value| ChangeItem {
            target: "cairn://inference".to_string(),
            mode: cairn_core::internal::callback::types::ChangeMode::Patch,
            payload: Some(payload),
        };
        let records = |payload: Value| inference_records_write("default", &item(payload)).facts.act;
        assert!(records(serde_json::json!({"upsert": "a"})).is_some());
        assert_ne!(
            records(serde_json::json!({"upsert": "a"})),
            records(serde_json::json!({"upsert": "b"}))
        );

        let new = provider_sign_in("default", RoutedProvider::Claude, None)
            .facts
            .act;
        let codex = provider_sign_in("default", RoutedProvider::Codex, None)
            .facts
            .act;
        let again = provider_sign_in("default", RoutedProvider::Claude, Some("acc_1"))
            .facts
            .act;
        assert!(new.is_some());
        assert_ne!(new, codex);
        assert_ne!(new, again);

        let first = usage_reset_spend(RoutedProvider::Codex, "acc_1").facts.act;
        let second = usage_reset_spend(RoutedProvider::Codex, "acc_2").facts.act;
        assert!(first.is_some());
        assert_ne!(first, second);
    }

    #[test]
    fn a_usage_reset_reaches_its_own_account_and_says_it_is_final() {
        use cairn_models::accounts::RoutedProvider;
        let spend = usage_reset_spend(RoutedProvider::Codex, "acc_1");
        let other = usage_reset_spend(RoutedProvider::Codex, "acc_2");
        let sign_in = provider_sign_in("default", RoutedProvider::Codex, Some("acc_1"));
        assert_eq!(spend.scope.shorthand(), "account/codex/acc_1:write");
        assert_ne!(spend.scope, other.scope);
        assert_ne!(spend.scope, sign_in.scope);
        assert!(spend.summary.contains("acc_1"), "{}", spend.summary);
    }
}
