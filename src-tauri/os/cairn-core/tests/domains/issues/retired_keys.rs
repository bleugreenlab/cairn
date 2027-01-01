use cairn_core::issues::{retired_depends_on, DEPENDS_ON_RETIRED};

#[test]
fn a_payload_naming_the_retired_key_is_refused_in_either_spelling() {
    for payload in [
        serde_json::json!({"depends_on": []}),
        serde_json::json!({"dependsOn": ["cairn://p/cairn/1"]}),
    ] {
        assert_eq!(retired_depends_on(Some(&payload)), Some(DEPENDS_ON_RETIRED));
    }
    assert_eq!(
        retired_depends_on(Some(&serde_json::json!({"title": "t"}))),
        None
    );
    assert_eq!(retired_depends_on(None), None);
}
