use cairn_core::internal::backends::*;
use cairn_core::models::Fence;
use cairn_models::types::catalog::backend_for_model;

#[test]
fn codex_capability_distinguishes_dedicated_and_pooled_launches() {
    let backend = codex::CodexBackend;
    let dedicated = backend
        .runtime_launch_capability(&RuntimeLaunch::default())
        .unwrap();
    assert_eq!(dedicated.class, RuntimeClass::DedicatedProcess);
    assert!(dedicated.claim.server_instance_key.is_none());

    let pooled = backend
        .runtime_launch_capability(&RuntimeLaunch {
            is_ephemeral_call: true,
            server_instance_key: Some("codex-oauth:account-a".to_string()),
        })
        .unwrap();
    assert_eq!(pooled.class, RuntimeClass::MultiplexedServer);
    assert_eq!(
        pooled.claim.server_instance_key.as_deref(),
        Some("codex-oauth:account-a")
    );

    let keyless = backend
        .runtime_launch_capability(&RuntimeLaunch {
            is_ephemeral_call: true,
            server_instance_key: None,
        })
        .expect("a keyless ephemeral call classifies rather than failing");
    assert_eq!(keyless.class, RuntimeClass::MultiplexedServer);
    assert!(keyless.claim.server_instance_key.is_none());
}

#[test]
fn to_legacy_str_allow_is_accept_edits() {
    let perms = AgentPermissions::new(Fence::Allow);
    assert_eq!(perms.to_legacy_str(), "acceptEdits");
}

#[test]
fn to_legacy_str_ask_is_default() {
    let perms = AgentPermissions::new(Fence::Ask);
    assert_eq!(perms.to_legacy_str(), "default");
}

#[test]
fn claude_call_units_are_the_cap_when_measured_and_the_floor_when_not() {
    assert_eq!(claude::CLAUDE_CALL_CONCURRENCY.units(true), 64);
    assert_eq!(claude::CLAUDE_CALL_CONCURRENCY.units(false), 4);
    let inverted = CallConcurrency {
        cap: 2,
        unmeasured_host: 4,
    };
    assert_eq!(inverted.units(false), 2, "the cap bounds every host");
}

#[test]
fn backend_factory_defaults_to_claude() {
    let backend = backend_for_name(None);
    assert_eq!(backend.name(), "Claude");
}

#[test]
fn backend_factory_resolves_a_custom_key_to_its_own_provider() {
    let first = backend_for_name(Some("custom:acc_1"));
    let second = backend_for_name(Some("custom:acc_2"));
    assert_eq!(first.name(), "custom:acc_1");
    assert_eq!(second.name(), "custom:acc_2");
}

#[test]
fn backend_factory_does_not_mistake_a_malformed_custom_key_for_a_provider() {
    assert_eq!(backend_for_name(Some("custom:")).name(), "Claude");
}

#[test]
fn backend_for_model_claude_models() {
    assert_eq!(backend_for_model("sonnet"), None);
    assert_eq!(backend_for_model("opus"), None);
    assert_eq!(backend_for_model("haiku"), None);
    assert_eq!(backend_for_model("fable"), None);
}

#[test]
fn backend_for_model_codex_models() {
    assert_eq!(backend_for_model("gpt-6.2-sol"), Some("codex"));
    assert_eq!(backend_for_model("openai/gpt-6.2-sol"), Some("openrouter"));
    assert_eq!(backend_for_model("GPT-6-ASTRA"), Some("codex"));
}
