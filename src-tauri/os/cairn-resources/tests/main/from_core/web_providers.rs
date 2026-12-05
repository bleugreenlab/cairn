//! Moved from cairn-core `web_providers/tests.rs`.

use cairn_core::config::secrets::mock_keychain;
use cairn_core::web_providers::testing::*;
use cairn_core::web_providers::*;
use tempfile::TempDir;

/// `cairn://websearch` is windowed like any read, and a provider failure is a
/// failed read whether or not a grep rides on it, never a zero-match result.
/// The fixture's `.test` host cannot resolve, so its send fails at once.
#[tokio::test]
async fn a_web_search_read_windows_its_body_and_a_failure_stays_failed_under_grep() {
    mock_keychain::install();
    let temp = TempDir::new().unwrap();
    let config = temp.path().join("home");
    std::fs::create_dir_all(&config).unwrap();
    let orch = orchestrator(&config).await;
    let request = read_request();
    let read =
        |uri: &'static str| cairn_resources::testing::produce_cairn_resource(&orch, &request, uri);

    let windowed = read("cairn://websearch?q=rust&offset=10&limit=5").await;
    assert!(!windowed.failed, "{}", windowed.content);
    assert_eq!((windowed.offset, windowed.limit), (Some(10), Some(5)));

    let resources = temp.path().join("res");
    fixture_pack(&resources, "wp-read", "WP_READ_KEY");
    install(&resources, &config, "wp-read");
    settings(&config, "activeWebSearch: wp-read\n");
    store_credential(&config, "wp-read", "api-key", "wr-Qz51Ve").unwrap();
    for uri in [
        "cairn://websearch?q=rust",
        "cairn://websearch?q=rust&grep=anything",
    ] {
        let failed = read(uri).await;
        assert!(failed.failed, "{uri}: {}", failed.content);
    }
}
