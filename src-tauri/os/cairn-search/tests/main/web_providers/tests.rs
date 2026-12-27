use cairn_core::config::secrets::mock_keychain;
use cairn_core::web_providers::{store_credential, testing::*};
use tempfile::TempDir;

#[tokio::test]
async fn a_search_from_no_run_does_not_initialize_the_provider() {
    mock_keychain::install();
    let temp = TempDir::new().unwrap();
    let (resources, config) = (temp.path().join("res"), temp.path().join("home"));
    std::fs::create_dir_all(&config).unwrap();
    fixture_pack(&resources, "wp-required", "WP_REQUIRED_KEY");
    let provider = resources.join("packs/wp-required/providers/web-search.yaml");
    let text = std::fs::read_to_string(&provider).unwrap().replace(
        "options:\n",
        "options:\n  - { key: account, label: Account, text: { placeholder: id }, default: \"\", required: true }\n",
    );
    write(&provider, &text);
    install(&resources, &config, "wp-required");
    settings(&config, "activeWebSearch: wp-required\n");
    store_credential(&config, "wp-required", "api-key", "rq-Lm62Kp").unwrap();
    let orch = orchestrator(&config).await;

    let result = cairn_search::run(
        &orch,
        &read_request(),
        cairn_search::SearchPlace::Web,
        &[cairn_common::query::QueryParam {
            key: "q".into(),
            value: "rust".into(),
        }],
    )
    .await;
    let Err(error) = result else {
        panic!("an unauthenticated web search must be refused");
    };
    assert!(error.contains("authenticated agent run"), "{error}");
}
