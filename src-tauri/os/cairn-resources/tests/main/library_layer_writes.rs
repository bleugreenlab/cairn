use std::path::Path;

use cairn_config::library::{test_support, LibraryKind, LibraryRoots};
use cairn_core::internal::orchestrator::Orchestrator;
use serde_json::{json, Value};

use crate::callback_fixtures::{change_resource, change_resource_as_run};
use crate::common::{
    config_dir, project_resource_fixture, seed_authenticated_thread_run, trust_project_library,
};

const RUN: &str = "run-layer";
const KINDS: [LibraryKind; 5] = [
    LibraryKind::Agent,
    LibraryKind::Recipe,
    LibraryKind::Skill,
    LibraryKind::Response,
    LibraryKind::Route,
];

fn route_definition() -> Value {
    json!({
        "name": "shared",
        "description": "Shared route",
        "enabled": true,
        "nodes": [
            {"id": "t1", "type": "trigger", "when": {"fact": "attention"}},
            {"id": "s1", "type": "sink", "sink": {"kind": "channel", "destination": "subscriptions"}}
        ],
        "edges": [{"from": "t1", "to": "s1"}]
    })
}

fn body(kind: LibraryKind, marker: &str) -> String {
    match kind {
        LibraryKind::Recipe => {
            include_str!("../../../cairn-domain/tests/fixtures/legacy-recipes/report.yaml")
                .replacen("\nname: Report\n", &format!("\nname: {marker}\n"), 1)
        }
        LibraryKind::Route => format!("# {marker}\n{}", route_definition()),
        _ => format!("---\nname: shared\ndescription: Shared item\n---\n\n{marker} prompt\n"),
    }
}

fn patch(kind: LibraryKind, marker: &str) -> Value {
    match kind {
        LibraryKind::Agent => json!({"icon": "star"}),
        LibraryKind::Recipe => json!({
            "old_string": format!("name: {marker}"),
            "new_string": format!("name: {marker} edited")
        }),
        LibraryKind::Route => json!({"definition": route_definition()}),
        _ => json!({"description": "Edited"}),
    }
}

fn with_layer(mut payload: Value, layer: Value) -> Value {
    payload["layer"] = layer;
    payload
}

fn address(kind: LibraryKind) -> String {
    format!("cairn://{}/shared", kind.dir())
}

async fn write(orch: &Orchestrator, target: &str, mode: &str, payload: Value) -> Value {
    let out = change_resource_as_run(
        orch,
        json!([{"target": target, "mode": mode, "payload": payload}]),
        Some(RUN),
    )
    .await;
    serde_json::from_str(&out).unwrap_or_else(|_| panic!("{out}"))
}

fn applied(report: &Value) -> String {
    assert_eq!(
        report["applied"].as_array().map(Vec::len),
        Some(1),
        "{report}"
    );
    report["applied"][0]["summary"]
        .as_str()
        .unwrap()
        .to_string()
}

fn refusal(report: &Value) -> String {
    report["failures"][0]["error"]
        .as_str()
        .unwrap_or_else(|| panic!("expected a refusal: {report}"))
        .to_string()
}

fn text(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

#[tokio::test]
async fn workspace_writes_never_touch_or_copy_a_shadowing_project_definition() {
    let (temp, db, orch, repo) = project_resource_fixture("proj").await;
    let cfg = config_dir(&temp);
    let project = test_support::project_root(&repo);
    let files = KINDS.map(|kind| {
        (
            kind,
            test_support::write_item(&project, kind, "shared", &body(kind, "project-text")),
            test_support::write_item(&cfg, kind, "shared", &body(kind, "workspace-text")),
        )
    });
    trust_project_library(&orch, "project-proj").await;
    seed_authenticated_thread_run(&db, "project-proj", "layers", RUN).await;

    for (kind, project_file, workspace_file) in files {
        let before = text(&project_file);
        let payload = with_layer(patch(kind, "workspace-text"), json!("workspace"));
        let summary = applied(&write(&orch, &address(kind), "patch", payload).await);
        assert!(
            summary.contains("stays in force there"),
            "{kind}: {summary}"
        );
        let patched = text(&workspace_file);
        assert_ne!(patched, body(kind, "workspace-text"), "{kind}");
        assert!(!patched.contains("project-text"), "{kind}: {patched}");
        if kind != LibraryKind::Route {
            assert!(patched.contains("workspace-text"), "{kind}: {patched}");
        }
        assert_eq!(text(&project_file), before, "{kind}");

        let delete = json!({"layer": "workspace"});
        applied(&write(&orch, &address(kind), "delete", delete.clone()).await);
        assert!(!workspace_file.exists(), "{kind}");
        let missing = refusal(&write(&orch, &address(kind), "delete", delete).await);
        assert!(missing.contains("not found"), "{kind}: {missing}");
        assert_eq!(text(&project_file), before, "{kind}");
    }
}

#[tokio::test]
async fn a_workspace_override_leaves_the_pack_item_whole() {
    let (temp, db, orch, _repo) = project_resource_fixture("proj").await;
    let cfg = config_dir(&temp);
    let pack = test_support::pack_root(&cfg, "shipped");
    let files = KINDS.map(|kind| {
        (
            kind,
            test_support::write_item(&pack, kind, "shared", &body(kind, "pack-text")),
        )
    });
    test_support::install_pack_lock(&cfg, "shipped", &[]);
    seed_authenticated_thread_run(&db, "project-proj", "layers", RUN).await;

    for (kind, pack_file) in files {
        let missing = refusal(
            &write(
                &orch,
                &address(kind),
                "delete",
                json!({"layer": "workspace"}),
            )
            .await,
        );
        assert!(missing.contains("not found"), "{kind}: {missing}");
        let roots = LibraryRoots::workspace(&cfg);
        assert!(roots.pack("shipped").unwrap().removed.is_empty(), "{kind}");

        let payload = with_layer(patch(kind, "pack-text"), json!("workspace"));
        applied(&write(&orch, &address(kind), "patch", payload).await);
        let written = text(
            &roots
                .layer_dir(kind, &cairn_config::library::Origin::Workspace)
                .unwrap()
                .join(pack_file.strip_prefix(pack.join(kind.dir())).unwrap()),
        );
        if kind != LibraryKind::Route {
            assert!(written.contains("pack-text"), "{kind}: {written}");
        }
        assert_eq!(text(&pack_file), body(kind, "pack-text"), "{kind}");
    }
}

#[tokio::test]
async fn an_unusable_layer_is_refused_by_name() {
    let (_temp, db, orch, _repo) = project_resource_fixture("proj").await;
    seed_authenticated_thread_run(&db, "project-proj", "layers", RUN).await;
    for kind in KINDS {
        for mode in ["patch", "delete"] {
            let base = if mode == "patch" {
                patch(kind, "any")
            } else {
                json!({})
            };
            let unknown = with_layer(base.clone(), json!("global"));
            let refused = refusal(&write(&orch, &address(kind), mode, unknown).await);
            assert!(
                refused.contains("payload.layer must be"),
                "{kind}: {refused}"
            );

            let project = format!("cairn://p/proj/{}/shared", kind.dir());
            let contradiction = with_layer(base, json!("workspace"));
            let refused = refusal(&write(&orch, &project, mode, contradiction).await);
            assert!(
                refused.contains("contradicts this address"),
                "{kind}: {refused}"
            );
        }
        let out = change_resource(
            &orch,
            json!([{"target": address(kind), "mode": "delete", "payload": {"layer": "project"}}]),
        )
        .await;
        assert!(out.contains("needs a project"), "{kind}: {out}");
    }
}
