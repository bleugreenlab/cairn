use cairn_fleet::project_services::declaration::thread_package as package;
use serde_json::{json, Value};

const URI: &str = "cairn://p/cairn/t/spanish/services/tutor";

#[test]
fn a_payload_builds_the_package_a_repository_directory_would() {
    let package = package(
        "tutor",
        URI,
        &json!({
            "title": "Spanish tutor",
            "description": "Drills and corrections.",
            "files": {"main.ts": "serve({})", "lib/words.ts": "export const w = 1;"},
            "manifest": {"limits": {"callTimeoutSeconds": 60}, "env": {"LEVEL": "a2"}},
        }),
    )
    .unwrap();
    let declaration = &package.declaration;
    assert_eq!(declaration.name, "Spanish tutor");
    assert_eq!(declaration.limits.call_timeout_seconds, 60);
    assert_eq!(declaration.env.get("LEVEL").map(String::as_str), Some("a2"));
    let paths: Vec<&str> = package
        .files
        .iter()
        .map(|(path, _)| path.as_str())
        .collect();
    assert_eq!(paths, ["lib/words.ts", "main.ts", "service.yaml"]);
}

#[test]
fn the_title_defaults_to_the_name_and_the_hash_moves_with_the_manifest() {
    let bare = package("tutor", URI, &json!({"files": {"main.ts": "serve({})"}})).unwrap();
    let launched = package(
        "tutor",
        URI,
        &json!({"files": {"main.ts": "serve({})"}, "manifest": {"start": "launch"}}),
    )
    .unwrap();
    assert_ne!(bare.source_hash, launched.source_hash);
}

#[test]
fn the_runner_owned_and_misplaced_keys_are_refused_naming_the_service() {
    let refused = |data: Value| package("tutor", URI, &data).unwrap_err();
    let files = json!({"main.ts": "serve({})"});
    assert!(
        refused(json!({"files": files, "manifest": {"env": {"CAIRN_RUN_ID": "x"}}}))
            .contains("CAIRN_*")
    );
    assert!(refused(json!({"files": files, "manifest": {"name": "x"}})).contains("`title`"));
    assert!(refused(json!({"files": files, "promoted": true})).contains("not a service field"));
    assert!(
        refused(json!({"files": {"service.yaml": "name: x", "main.ts": ""}}))
            .contains("built from them")
    );
    refused(json!({"files": {"index.ts": ""}}));
    assert!(refused(json!({"files": {"../x.ts": ""}})).contains("not valid"));
    assert!(refused(json!({"files": {}})).contains("carries files"));
}
