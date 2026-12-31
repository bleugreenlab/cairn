use cairn_common::requests::SectionAdapter;
use cairn_core::operator_requests::settings_change::*;
use cairn_uri::SettingsSection;
use serde_json::{json, Value};

#[test]
fn readiness_command_is_diffed_as_an_argument_vector() {
    let path = vec!["buildServices".into(), "cache".into(), "ready".into()];
    let added = json!({"command": ["probe", "cache, warm", ""]});
    let mut changes = Vec::new();
    document_diff(path, Some(&Value::Null), Some(&added), &mut changes);
    assert_eq!(changes.len(), 1);
    assert_eq!(
        changes[0].path,
        ["buildServices", "cache", "ready", "command"]
    );
    assert_eq!(changes[0].to, added["command"]);
}

#[test]
fn every_section_has_the_same_draft_disposition_in_runner_and_resources() {
    for section in SettingsSection::ALL {
        let adapter = SectionAdapter::from(section);
        assert_eq!(
            adapter == SectionAdapter::Document,
            cairn_common::requests::document_settings_draft(section),
            "{section}"
        );
        assert_eq!(
            matches!(
                adapter,
                SectionAdapter::EnabledProviders
                    | SectionAdapter::Channels
                    | SectionAdapter::ServedApi
                    | SectionAdapter::GitIdentities
                    | SectionAdapter::BuildServices
                    | SectionAdapter::Inference
                    | SectionAdapter::UnfencedExecutors
            ),
            cairn_common::requests::owned_settings_draft(section),
            "{section}"
        );
    }
}
