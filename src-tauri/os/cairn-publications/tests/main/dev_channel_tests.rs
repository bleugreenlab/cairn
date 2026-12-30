use cairn_core::internal::publication_port::{dev_version, StartRequest};
use cairn_publications::{validate_desktop_release, DESKTOP_RELEASE};

#[test]
fn the_dev_version_is_the_next_patch_numbered_by_first_parent_count() {
    assert_eq!(dev_version("0.14.0", 4123).unwrap(), "0.14.1-dev.4123");
    assert_eq!(dev_version("1.9.9", 0).unwrap(), "1.9.10-dev.0");
    assert!(dev_version("0.14.0-dev.3", 1).is_err());
    assert!(dev_version("0.14", 1).is_err());
    let parse = |v: &str| semver_like(v);
    assert!(parse(&dev_version("0.14.0", 5).unwrap()) < parse(&dev_version("0.14.0", 12).unwrap()));
    assert!(parse("0.14.0") < parse(&dev_version("0.14.0", 5).unwrap()));
    assert!(parse(&dev_version("0.14.0", 12).unwrap()) < parse("0.14.1"));
}

fn semver_like(version: &str) -> (u64, u64, u64, u8, u64) {
    let (core, dev) = match version.split_once("-dev.") {
        Some((core, n)) => (core, Some(n.parse::<u64>().unwrap())),
        None => (version, None),
    };
    let parts: Vec<u64> = core.split('.').map(|p| p.parse().unwrap()).collect();
    (
        parts[0],
        parts[1],
        parts[2],
        u8::from(dev.is_none()),
        dev.unwrap_or(0),
    )
}

#[test]
fn each_channel_takes_only_its_own_versions() {
    let request = |channel: Option<&str>, version: &str| StartRequest {
        kind: Some(DESKTOP_RELEASE.into()),
        commit: Some("a".repeat(40)),
        trigger: "accepted".into(),
        version: Some(version.into()),
        act_id: Some("act".into()),
        channel: channel.map(str::to_string),
        ..Default::default()
    };
    assert!(validate_desktop_release(&request(None, "0.14.1")).is_ok());
    assert!(validate_desktop_release(&request(Some("dev"), "0.14.1-dev.4")).is_ok());
    assert!(validate_desktop_release(&request(None, "0.14.1-dev.4")).is_err());
    assert!(validate_desktop_release(&request(Some("stable"), "0.14.1-dev.4")).is_err());
    assert!(validate_desktop_release(&request(Some("dev"), "0.14.1")).is_err());
    assert!(validate_desktop_release(&request(Some("dev"), "0.14.1-dev.04")).is_err());
    assert!(validate_desktop_release(&request(Some("nightly"), "0.14.1")).is_err());
}
