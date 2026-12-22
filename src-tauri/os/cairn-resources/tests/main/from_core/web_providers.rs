use cairn_core::config::secrets::mock_keychain;
use cairn_core::web_providers::testing::*;
use cairn_core::web_providers::*;
use tempfile::TempDir;

#[tokio::test]
async fn a_web_search_that_cannot_run_is_a_failed_read_even_under_grep() {
    mock_keychain::install();
    let temp = TempDir::new().unwrap();
    let config = temp.path().join("home");
    std::fs::create_dir_all(&config).unwrap();
    let orch = orchestrator(&config).await;
    let request = read_request();
    let read =
        |uri: &'static str| cairn_resources::testing::produce_cairn_resource(&orch, &request, uri);

    let unconfigured = read("cairn://search/web?q=rust").await;
    assert!(unconfigured.failed, "{}", unconfigured.content);
    assert!(unconfigured
        .content
        .contains("No web-search provider is configured"));

    let resources = temp.path().join("res");
    fixture_pack(&resources, "wp-read", "WP_READ_KEY");
    install(&resources, &config, "wp-read");
    settings(&config, "activeWebSearch: wp-read\n");
    store_credential(&config, "wp-read", "api-key", "wr-Qz51Ve").unwrap();
    for uri in [
        "cairn://search/web?q=rust",
        "cairn://search/web?q=rust&grep=anything",
    ] {
        let failed = read(uri).await;
        assert!(failed.failed, "{uri}: {}", failed.content);
        assert!(failed.content.contains("authenticated agent run"));
    }
}
