use super::*;
use cairn_common::query::QueryParam;

fn param(key: &str, value: &str) -> QueryParam {
    QueryParam {
        key: key.into(),
        value: value.into(),
    }
}

#[test]
fn artifact_format_defaults_and_rejects_invalid_combinations() {
    assert_eq!(
        parse_artifact_format(&[param("format", "json")], false).unwrap(),
        (ArtifactFormat::Json, false)
    );
    assert!(parse_artifact_format(&[param("format", "yaml")], true)
        .unwrap_err()
        .contains("expected json"));
    assert!(parse_artifact_format(&[param("other", "x")], false)
        .unwrap_err()
        .contains("other"));
    assert!(
        parse_artifact_format(&[param("format", "json"), param("diff", "full")], true)
            .unwrap_err()
            .contains("Markdown-only")
    );
    assert!(parse_artifact_format(&[param("diff", "full")], false)
        .unwrap_err()
        .contains("diff"));
}
