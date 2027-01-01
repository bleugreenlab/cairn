use cairn_config::served_api::{ServedApiSettings, DEFAULT_LAN_PORT};
use cairn_core::internal::orchestrator::served_api::listener::testing::for_clients;
use cairn_core::internal::orchestrator::served_api::listener::*;

mod candidate;

#[test]
fn the_flag_wins_then_the_setting_then_nothing() {
    assert_eq!(
        decide_bind(Some("127.0.0.1:8080"), Some("0.0.0.0:80")).as_deref(),
        Some("127.0.0.1:8080")
    );
    assert_eq!(
        decide_bind(Some(" "), Some("0.0.0.0:80")).as_deref(),
        Some("0.0.0.0:80")
    );
    assert_eq!(decide_bind(None, None), None);
}

#[test]
fn a_served_address_names_a_reachable_host_and_only_while_serving() {
    let host = || Some("192.168.1.20".to_string());
    assert_eq!(
        for_clients("http://0.0.0.0:80", host),
        "http://192.168.1.20:80"
    );
    assert_eq!(
        for_clients("https://[::]:8443", host),
        "https://192.168.1.20:8443"
    );
    assert_eq!(
        for_clients("http://10.0.0.5:80", host),
        "http://10.0.0.5:80"
    );
    publish(ListenerState::Serving {
        url: "http://127.0.0.1:8080".into(),
    });
    assert_eq!(
        served_api_address().as_deref(),
        Some("http://127.0.0.1:8080/v1")
    );
    publish(ListenerState::Off);
    assert_eq!(served_api_address(), None);
}

#[test]
fn lan_access_writes_the_wildcard_bind_and_keeps_the_rest_of_the_section() {
    let dir = tempfile::tempdir().unwrap();
    let changes = settings_changes();
    write_settings(
        dir.path(),
        &ServedApiSettings {
            load_wait_secs: Some(600),
            ..Default::default()
        },
    )
    .unwrap();
    let on = set_lan_access(dir.path(), true, 8091).unwrap();
    assert_eq!(on.bind.as_deref(), Some("0.0.0.0:8091"));
    assert_eq!(on.load_wait_secs, Some(600));
    assert!(changes.has_changed().unwrap(), "the supervisor is told");
    let view = view(dir.path());
    assert!(view.enabled);
    assert_eq!(view.port, 8091);
    let off = set_lan_access(dir.path(), false, 8091).unwrap();
    assert_eq!(off.bind, None);
    assert_eq!(off.load_wait_secs, Some(600));
    assert_eq!(
        cairn_core::internal::orchestrator::served_api::listener::view(dir.path()).port,
        DEFAULT_LAN_PORT
    );
    assert!(set_lan_access(dir.path(), true, 0).is_err());
}
