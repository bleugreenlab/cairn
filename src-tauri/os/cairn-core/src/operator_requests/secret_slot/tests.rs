use super::*;
use cairn_common::secret_slot::SlotScope;

fn presence() -> SecretSlotPresence {
    SecretSlotPresence {
        slot_ref: format!("secret-store/sl_{}", "0a".repeat(16)),
        name: "s3.cairn".into(),
        scope: SlotScope::Workspace,
        label: "bglab S3 (cairn bucket)".into(),
        fields: vec!["accessKeyId".into(), "secretAccessKey".into()],
        generation: 1,
        set_at: 1_765_000_000,
        consumer: SlotConsumerSpec::StorageBackend,
        audience: Some("http://s3.bglab.lan:9000".into()),
    }
}

#[test]
fn the_resume_text_names_presence_and_never_a_value_or_digest() {
    let text = render_presence(&presence());
    assert!(
        text.starts_with("Secret slot s3.cairn (workspace) is configured: fields accessKeyId, secretAccessKey; generation 1; set "),
        "{text}"
    );
    assert!(
        text.ends_with("by the operator (desktop, Touch ID); consumer storage_backend; audience http://s3.bglab.lan:9000. Reference it as credentials: { slot: \"s3.cairn\" }."),
        "{text}"
    );
    for absent in [
        "sha256",
        "fingerprint",
        "secret-store/",
        ".env",
        "typed",
        "file",
    ] {
        assert!(!text.contains(absent), "{absent} in {text}");
    }
}

#[test]
fn a_project_slot_is_referenced_with_its_project() {
    let mut project = presence();
    project.scope = SlotScope::Project {
        project_id: "p1".into(),
    };
    project.audience = None;
    let text = render_presence(&project);
    assert!(text.contains("(project p1)"), "{text}");
    assert!(text.contains("no audience"), "{text}");
    assert!(
        text.contains("credentials: { slot: \"s3.cairn\", project: \"p1\" }"),
        "{text}"
    );
}
