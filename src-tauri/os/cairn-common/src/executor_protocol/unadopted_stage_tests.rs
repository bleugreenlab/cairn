use super::*;

#[test]
fn an_unrecognized_stage_decodes_as_unknown() {
    let report: UnadoptedCellReport = serde_json::from_str(
        r#"{"stage":"somethingLater","path":"/cairn/build-slots","error":"e","recordedAtUnixMs":1}"#,
    )
    .unwrap();
    assert_eq!(report.stage, UnadoptedStage::Unknown);
    assert_eq!(report.path, "/cairn/build-slots");
    let known: UnadoptedCellReport = serde_json::from_str(
        r#"{"stage":"inventory","path":"/p","error":"e","recordedAtUnixMs":1}"#,
    )
    .unwrap();
    assert_eq!(known.stage, UnadoptedStage::Inventory);
}
