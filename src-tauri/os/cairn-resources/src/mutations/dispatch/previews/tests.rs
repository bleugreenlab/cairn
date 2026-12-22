use super::super::gate_resource_change;
use super::*;
use cairn_core::internal::resource_support::home::resolve_change_target_against_home;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
use cairn_core_base::storage::{LocalDb, SearchIndex};
use serde_json::{json, Value};
use std::sync::Arc;

const PNG_B64: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";
const NODE: &str = "cairn://p/prj/1/1/builder/preview";

fn parse(mode: ChangeMode, payload: Value) -> Result<PreviewWrite, String> {
    parse_write(mode, Some(&payload), "prj", 1)
}

fn refusal(entry: Value) -> String {
    parse(ChangeMode::Replace, json!({"screenshots": [entry]})).unwrap_err()
}

fn change(target: &str, mode: ChangeMode, payload: Option<Value>) -> ChangeItem {
    ChangeItem {
        target: target.into(),
        mode,
        payload,
    }
}

#[test]
fn images_are_png_or_webp_with_or_without_a_data_prefix() {
    let engine = &base64::engine::general_purpose::STANDARD;
    let (raw, extension) = decode_image(PNG_B64, "s").unwrap();
    assert_eq!(extension, "png");
    let (prefixed, _) = decode_image(&format!("data:image/png;base64,{PNG_B64}"), "s").unwrap();
    assert_eq!(raw, prefixed);
    let webp = engine.encode(b"RIFF\x04\0\0\0WEBPVP8 ");
    assert_eq!(
        decode_image(&format!("data:image/webp;base64,{webp}"), "s")
            .unwrap()
            .1,
        "webp"
    );
    let gif = engine.encode(b"GIF89a and the rest");
    assert!(decode_image(&gif, "s")
        .unwrap_err()
        .contains("not a PNG or WebP"));
    assert!(decode_image("not base64!", "s")
        .unwrap_err()
        .contains("not raw base64"));
}

#[test]
fn an_image_is_capped_at_its_decoded_size() {
    let engine = &base64::engine::general_purpose::STANDARD;
    let mut bytes = b"\x89PNG\r\n\x1a\n".to_vec();
    bytes.resize(MAX_IMAGE_BYTES, 0);
    assert!(decode_image(&engine.encode(&bytes), "s").is_ok());
    bytes.push(0);
    assert!(decode_image(&engine.encode(&bytes), "s")
        .unwrap_err()
        .contains("15 MiB"));
}

#[test]
fn an_entry_is_refused_naming_what_is_wrong_with_it() {
    for (entry, expected) in [
        (json!({"pngBase64": PNG_B64}), "label is required"),
        (json!({"label": "a"}), "needs its image"),
        (
            json!({"label": "a", "pngBase64": PNG_B64, "imageUri": "cairn://p/prj/1/images/1"}),
            "exactly one",
        ),
        (
            json!({"label": "a", "pngBase64": PNG_B64, "commitId": "abc"}),
            "Cairn stamps",
        ),
        (
            json!({"label": "a", "pngBase64": PNG_B64, "theme": "sepia"}),
            "light or dark",
        ),
        (
            json!({"label": "a", "pngBase64": PNG_B64, "viewport": {"width": 0, "height": 5}}),
            "viewport is",
        ),
        (
            json!({"label": "a", "imageUri": "cairn://p/prj/2/images/1"}),
            "not an image of this issue",
        ),
        (
            json!({"label": "a", "imageUri": "cairn://p/other/1/images/1"}),
            "not an image of this issue",
        ),
        (
            json!({"label": "a", "imageUri": "https://example.com/a.png"}),
            "not an image of this issue",
        ),
    ] {
        let error = refusal(entry.clone());
        assert!(error.contains(expected), "{entry}: {error}");
    }
}

#[test]
fn empty_lists_are_refused_rather_than_clearing_the_gallery() {
    for mode in [ChangeMode::Replace, ChangeMode::Append] {
        let error = parse(mode, json!({"screenshots": []})).unwrap_err();
        assert!(error.contains("mode delete"), "{error}");
    }
    let error = parse(ChangeMode::Delete, json!({"ids": []})).unwrap_err();
    assert!(error.contains("omit ids"), "{error}");
    assert_eq!(
        parse(ChangeMode::Delete, json!({})),
        Ok(PreviewWrite::Delete { ids: None })
    );
}

#[test]
fn live_preview_writes_are_refused_with_the_screenshot_shape() {
    for target in [NODE, "cairn://p/prj/1/preview"] {
        let resource = cairn_uri::parse_uri(target).unwrap();
        for (mode, payload) in [
            (ChangeMode::Create, None),
            (ChangeMode::Create, Some(json!({"routes": [{"path": "/"}]}))),
            (ChangeMode::Replace, Some(json!({"wait": 60}))),
            (ChangeMode::Patch, Some(json!({"action": "restart"}))),
        ] {
            let error = gate_resource_change(0, &change(target, mode, payload), &resource)
                .unwrap_err()
                .error;
            assert!(error.contains("screenshots:[{label"), "{error}");
            assert!(error.contains("--publish"), "{error}");
        }
    }
}

struct World {
    orch: Orchestrator,
    emitter: Arc<CapturingEmitter>,
    jj: cairn_core_base::jj::JjEnv,
    store: std::path::PathBuf,
    commits: [String; 2],
    _dirs: [tempfile::TempDir; 2],
}

impl World {
    async fn apply(
        &self,
        target: &str,
        mode: ChangeMode,
        payload: Option<Value>,
    ) -> Result<String, String> {
        let resource = cairn_uri::parse_uri(target).unwrap();
        let item = change(target, mode, payload);
        gate_resource_change(0, &item, &resource).map_err(|failure| failure.error)?;
        dispatch(
            &self.orch,
            &McpCallbackRequest::default(),
            0,
            &item,
            false,
            &resource,
        )
        .await
        .map(Option::unwrap)
        .map_err(|failure| failure.error)
    }

    async fn card(&self) -> Value {
        let params = cairn_common::query::parse_query_params("format=json").unwrap();
        let resource = cairn_uri::parse_uri(NODE).unwrap();
        serde_json::from_str(
            &crate::previews::read_preview(&self.orch, &resource, &params)
                .await
                .unwrap(),
        )
        .unwrap()
    }

    async fn labels(&self) -> Vec<String> {
        self.card().await["screenshots"]
            .as_array()
            .unwrap()
            .iter()
            .map(|shot| shot["label"].as_str().unwrap().to_string())
            .collect()
    }
}

async fn world(bin: &str) -> World {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let out = cairn_core::internal::env::git()
            .args(args)
            .current_dir(repo.path())
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["config", "user.email", "tests@cairn.local"]);
    git(&["config", "user.name", "Cairn tests"]);
    git(&["commit", "--allow-empty", "-q", "-m", "one"]);
    let first = git(&["rev-parse", "HEAD"]);
    git(&["commit", "--allow-empty", "-q", "-m", "two"]);
    let second = git(&["rev-parse", "HEAD"]);
    let jj = cairn_core_base::jj::environment(bin, home.path());
    let store = cairn_core_base::jj::project_store_dir(home.path(), repo.path());
    cairn_core_base::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
    cairn_core_base::jj::create_bookmark_at(&jj, &store, "agent/one", &first).unwrap();

    let db = LocalDb::open_migrated_for_test(home.path().join("previews.db"))
        .await
        .unwrap();
    db.execute_script(format!(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
           VALUES ('p', 'default', 'P', 'prj', '{}', 'main', 1, 1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
           VALUES ('i', 'p', 1, 'T', 'active', 1, 1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('e', 'r', 'i', 'p', 'running', 1, 1);
         INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, branch, uri_segment, created_at, updated_at)
           VALUES ('job', 'e', 'i', 'p', 'Builder', 'running', 'agent/one', 'builder', 1, 1);",
        repo.path().to_string_lossy().replace('\'', "''")
    ))
    .await
    .unwrap();
    let emitter = Arc::new(CapturingEmitter::new());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(
            Arc::new(db),
            Arc::new(SearchIndex::open_or_create(home.path().join("search")).unwrap()),
        )),
        Arc::new(
            TestServicesBuilder::new()
                .with_emitter(emitter.clone())
                .build(),
        ),
        home.path().to_path_buf(),
        crate::test_support::test_surface_ports(),
    )
    .jj_binary_path(bin)
    .build();
    World {
        orch,
        emitter,
        jj,
        store,
        commits: [first, second],
        _dirs: [home, repo],
    }
}

fn shot(label: &str) -> Value {
    json!({"screenshots": [{"label": label, "theme": "dark", "viewport": {"width": 390, "height": 844}, "pngBase64": PNG_B64}]})
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_gallery_is_published_extended_replaced_and_trimmed() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    let summary = world
        .apply(NODE, ChangeMode::Replace, Some(shot("One")))
        .await
        .unwrap();
    assert!(
        summary.contains("![One](cairn://p/prj/1/images/1)"),
        "{summary}"
    );
    let card = world.card().await;
    assert_eq!(card["branch"], "agent/one");
    assert_eq!(card["issueNumber"], 1);
    assert_eq!(card["headCommitId"], json!(world.commits[0]));
    let entry = &card["screenshots"][0];
    assert_eq!(entry["commitId"], json!(world.commits[0]));
    assert_eq!(entry["stale"], false);
    assert_eq!(entry["scene"], Value::Null);
    assert_eq!(entry["viewport"], json!({"width": 390, "height": 844}));
    assert_eq!(entry["imageUri"], "cairn://p/prj/1/images/1");
    assert!(summary.contains(entry["id"].as_str().unwrap()), "{summary}");

    cairn_core_base::jj::set_bookmark_at(&world.jj, &world.store, "agent/one", &world.commits[1])
        .unwrap();
    assert_eq!(world.card().await["screenshots"][0]["stale"], true);

    world
        .apply(
            "cairn://p/prj/1/preview",
            ChangeMode::Append,
            Some(shot("Two")),
        )
        .await
        .unwrap();
    assert_eq!(world.labels().await, ["One", "Two"]);
    let listed = crate::previews::read_project_previews(&world.orch, "prj", &[])
        .await
        .unwrap();
    assert!(
        listed.contains("| `agent/one` | cairn://p/prj/1/preview | 2 | 1 |"),
        "{listed}"
    );

    world
        .apply(
            NODE,
            ChangeMode::Replace,
            Some(json!({"screenshots": [
                {"label": "Kept", "imageUri": "cairn://p/prj/1/images/2"},
                {"label": "Three", "pngBase64": PNG_B64},
            ]})),
        )
        .await
        .unwrap();
    assert_eq!(world.labels().await, ["Kept", "Three"]);
    resolve_attachment(
        &world.orch.db.local,
        "p",
        "prj",
        &AttachmentScopeRef::Issue(1),
        1,
    )
    .await
    .expect("the replaced image stays readable");

    let missing = world
        .apply(
            NODE,
            ChangeMode::Replace,
            Some(json!({"screenshots": [
                {"label": "New", "pngBase64": PNG_B64},
                {"label": "Gone", "imageUri": "cairn://p/prj/1/images/99"},
            ]})),
        )
        .await
        .unwrap_err();
    assert!(missing.contains("screenshots[1].imageUri"), "{missing}");
    assert_eq!(world.labels().await, ["Kept", "Three"]);

    let kept = world.card().await["screenshots"][0]["id"].clone();
    let unknown = world
        .apply(
            NODE,
            ChangeMode::Delete,
            Some(json!({"ids": [kept, "nope"]})),
        )
        .await
        .unwrap_err();
    assert!(unknown.contains("nope"), "{unknown}");
    assert_eq!(world.labels().await, ["Kept", "Three"]);
    world
        .apply(NODE, ChangeMode::Delete, Some(json!({"ids": [kept]})))
        .await
        .unwrap();
    assert_eq!(world.labels().await, ["Three"]);
    world.apply(NODE, ChangeMode::Delete, None).await.unwrap();
    assert!(world.labels().await.is_empty());

    assert_eq!(
        world.emitter.events_named("preview-screenshots-changed"),
        vec![json!({"projectId": "p", "branch": "agent/one", "actionRunId": null}); 5],
        "one event per write that applied"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_stored_image_is_kept_at_its_canonical_address_and_refused_once_retired() {
    let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let world = world(&bin).await;
    world
        .apply(NODE, ChangeMode::Replace, Some(shot("One")))
        .await
        .unwrap();
    let attach = |uri: &str| Some(json!({"screenshots": [{"label": "Attached", "imageUri": uri}]}));
    let summary = world
        .apply(
            "cairn://p/PRJ/1/preview",
            ChangeMode::Replace,
            attach(" cairn://p/PRJ/1/images/1?extra=1 "),
        )
        .await
        .unwrap();
    assert!(
        summary.contains("![Attached](cairn://p/prj/1/images/1)"),
        "{summary}"
    );
    assert_eq!(
        world.card().await["screenshots"][0]["imageUri"],
        "cairn://p/prj/1/images/1"
    );

    cairn_core_base::attachments::retire_attachment(
        &world.orch.db.local,
        "p",
        "prj",
        &AttachmentScopeRef::Issue(1),
        1,
    )
    .await
    .unwrap();
    let refused = world
        .apply(NODE, ChangeMode::Append, attach("cairn://p/prj/1/images/1"))
        .await
        .unwrap_err();
    assert!(refused.contains("not a readable image"), "{refused}");
    assert_eq!(world.labels().await, ["Attached"]);
}

#[test]
fn a_tasks_preview_is_its_owning_nodes() {
    assert_eq!(
        resolve_change_target_against_home(
            "cairn://p/prj/1/1/builder/task/probe",
            "cairn:~/preview"
        )
        .as_deref(),
        Some(NODE)
    );
}
