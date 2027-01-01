use cairn_core::internal::orchestrator::settings::testing::*;
use cairn_core::models::ChannelsConfig;

mod provider_enablement;

#[test]
fn settings_update_without_channels_does_not_request_telegram_token() {
    validate_telegram_channel_update(None, || {
        panic!("Telegram token lookup must be lazy when channels are absent")
    })
    .unwrap();
}

#[test]
fn settings_update_with_channels_preserves_token_lookup_failure() {
    let error = "Secret store unavailable: its data key cannot be read".to_string();
    let result =
        validate_telegram_channel_update(Some(&ChannelsConfig::default()), || Err(error.clone()));
    assert_eq!(result, Err(error));
}

#[test]
fn settings_update_with_channels_requests_telegram_token() {
    let mut requested = false;

    validate_telegram_channel_update(Some(&ChannelsConfig::default()), || {
        requested = true;
        Ok(None)
    })
    .unwrap();

    assert!(requested);
}

#[test]
fn only_a_home_agy_has_run_in_counts() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("agy-home");
    assert!(!agy_home_in_use(&home));
    std::fs::create_dir_all(&home).unwrap();
    assert!(!agy_home_in_use(&home));
    std::fs::create_dir_all(home.join(".gemini")).unwrap();
    assert!(agy_home_in_use(&home));
}
