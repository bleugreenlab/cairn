use cairn_common::requests::SettingsChangeFacts;
use cairn_core::operator_requests::settings_change::testing::*;
use cairn_core::operator_requests::settings_change::*;
use cairn_uri::SettingsSection;
use serde_json::json;

#[test]
fn account_drafts_inherit_each_settings_act_floor() {
    use cairn_common::identity::VerificationLevel::OperatorCredential;
    use cairn_common::operator_floor::floor_for;

    for (command, draft, settings_args) in [
        (
            "add_account",
            json!({"add":[{"apiProvider":"openrouter","label":"Work","auth":"api_key"}]}),
            json!({"apiProvider":"openrouter","label":"Work","authType":"api_key"}),
        ),
        (
            "connect_provider_oauth",
            json!({"add":[{"apiProvider":"openai","label":"Work","auth":"sign_in"}]}),
            json!({"apiProvider":"openai"}),
        ),
        (
            "update_account",
            json!({"update":[{"id":"account","label":"New"}]}),
            json!({"id":"account","label":"New"}),
        ),
        (
            "remove_account",
            json!({"remove":["account"]}),
            json!({"id":"account"}),
        ),
        (
            "reorder_accounts",
            json!({"order":{"provider":"openrouter","ids":["account"]}}),
            json!({"apiProvider":"openrouter","orderedIds":["account"]}),
        ),
    ] {
        let settings_floor = floor_for(command, &settings_args).unwrap_or(OperatorCredential);
        assert_eq!(AccountsDraft::parse(draft).unwrap().floor(), settings_floor);
        assert_eq!(
            settings_floor, OperatorCredential,
            "{command} needs a metadata-only Accounts proof ceremony at its new floor",
        );
    }
}

#[test]
fn account_draft_baseline_includes_only_touched_providers() {
    use cairn_core::credentials::ApiProvider;

    let proposal = AccountsDraft::parse(json!({
        "add": [{"apiProvider": "openrouter", "label": "Routing", "auth": "api_key"}],
    }))
    .unwrap();
    let empty = proposal.changes(&[]).unwrap().0;
    let mut row = AccountDraftRow {
        id: "existing".into(),
        label: "Personal".into(),
        api_provider: ApiProvider::Anthropic,
        auth_type: "api_key".into(),
    };
    assert_eq!(proposal.changes(&[row.clone()]).unwrap().0, empty);
    row.api_provider = ApiProvider::OpenRouter;
    let occupied = proposal.changes(&[row.clone()]).unwrap().0;
    assert_ne!(occupied, empty);
    row.label = "Work".into();
    assert_ne!(proposal.changes(&[row]).unwrap().0, occupied);

    let error = AccountsDraft::parse(json!({
        "add": [{
            "apiProvider": "openrouter",
            "label": "Routing",
            "auth": "api_key",
            "authValue": "synthetic-sentinel",
        }]
    }))
    .err()
    .expect("agent-supplied credentials must be refused");
    assert!(error.contains("omit authValue"));
    assert!(!error.contains("synthetic-sentinel"));
}

#[test]
fn confirmation_keys_match_only_api_key_additions() {
    let value = json!({
        "add": [
            {"apiProvider": "anthropic", "label": "Work", "auth": "sign_in"},
            {"apiProvider": "openrouter", "label": "Routing", "auth": "api_key"}
        ]
    });
    let facts = SettingsChangeFacts {
        section: SettingsSection::Accounts,
        project: None,
        config_digest: None,
        value,
        summary: "Add accounts".into(),
        diff: vec![],
        consequences: vec![],
        secret_slots: vec![],
        from_digest: "baseline".into(),
        rationale: None,
        proposer: cairn_common::identity::PrincipalRef::Human {
            issuer: "test".into(),
            subject: "operator".into(),
            organization: None,
        },
        floor: cairn_common::identity::VerificationLevel::OperatorCredential,
        revision: 1,
        edited_by_operator: false,
    };
    let input = |body: &str| serde_json::from_str(body).unwrap();
    let valid = bind_account_slots(&facts, input(r#"{"accountKey:1":"synthetic"}"#)).unwrap();
    assert_eq!(valid.get(&1).map(|key| key.as_str()), Some("synthetic"));
    for invalid in [
        r#"{}"#,
        r#"{"accountKey:0":"synthetic"}"#,
        r#"{"accountKey:1":" "}"#,
        r#"{"accountKey:1":"synthetic","accountKey:2":"synthetic"}"#,
    ] {
        let error = bind_account_slots(&facts, input(invalid)).unwrap_err();
        assert!(!error.contains("synthetic"));
    }
    let duplicate = serde_json::from_str::<cairn_common::secret_slot::ConfirmationSecrets>(
        r#"{"accountKey:1":"synthetic","accountKey:1":"synthetic"}"#,
    )
    .unwrap_err();
    assert!(!duplicate.to_string().contains("synthetic"));
}
