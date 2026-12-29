use super::read::batch::testing::{orch_in, read_batch_text};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

const CREDENTIALS: [&str; 5] = [
    "operator_auth_secret",
    "mcp_auth_secret",
    "secrets.sealed",
    "clients/laptop.json",
    "clients/laptop.ts",
];
const TELLTALES: [&str; 5] = [
    "operator_auth_secret",
    "mcp_auth_secret",
    "secrets.sealed",
    "laptop",
    "planted-credential",
];

struct Planted {
    _temp: tempfile::TempDir,
    above: PathBuf,
    home: PathBuf,
    orch: Orchestrator,
}

fn write(path: &Path, text: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

async fn planted() -> Planted {
    let temp = tempfile::tempdir().unwrap();
    let above = temp.path().canonicalize().unwrap();
    let home = above.join("home");
    for name in CREDENTIALS {
        write(
            &home.join(name),
            "const needle = \"planted-credential\";\nfunction needleFn() {}\n",
        );
    }
    write(
        &home.join("notes.ts"),
        "const needle = \"ordinary\";\nfunction needleFn() {}\n",
    );
    let orch = orch_in(home.clone()).await;
    Planted {
        _temp: temp,
        above,
        home,
        orch,
    }
}

async fn search(orch: &Orchestrator, item: Value) -> String {
    let request = McpCallbackRequest {
        cwd: tempfile::tempdir().unwrap().keep().display().to_string(),
        tool: "search".into(),
        payload: json!({ "items": [item] }),
        ..Default::default()
    };
    let answer = super::search_verb::handle_search(orch, &request).await;
    serde_json::from_str::<Value>(&answer)
        .ok()
        .and_then(|envelope| envelope["text"].as_str().map(str::to_string))
        .unwrap_or(answer)
}

fn failures_of(form: &str, text: &str) -> Vec<String> {
    let mut failures: Vec<String> = TELLTALES
        .iter()
        .filter(|telltale| text.contains(**telltale))
        .map(|telltale| format!("{form} showed {telltale}"))
        .collect();
    if !text.contains("notes.ts") {
        failures.push(format!("{form} lost the ordinary neighbour"));
    }
    if !text.contains("credential files under this path were skipped") {
        failures.push(format!("{form} did not say files were skipped"));
    }
    failures
}

fn assert_refused(form: &str, text: &str) {
    assert!(
        text.contains("operator credential boundary"),
        "{form}: {text}"
    );
    for telltale in ["laptop", "planted-credential"] {
        assert!(!text.contains(telltale), "{form} showed {telltale}: {text}");
    }
}

#[tokio::test]
async fn no_search_form_reaches_a_credential_from_above_or_at_a_home() {
    let planted = planted().await;
    let mut failures = Vec::new();
    for (place, root) in [("above", &planted.above), ("at", &planted.home)] {
        for item in [
            json!({"pattern": "needle", "output_mode": "content"}),
            json!({"pattern": "needle"}),
            json!({"pattern": "needle", "output_mode": "count"}),
            json!({"glob": "**/*"}),
            json!({"glob": "**/*", "output_mode": "content"}),
            json!({"ast": "const needle = $V"}),
        ] {
            let mut asked = item.clone();
            asked["path"] = json!(root.display().to_string());
            let text = search(&planted.orch, asked).await;
            failures.extend(failures_of(&format!("search {place} {item}"), &text));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[tokio::test]
async fn no_read_projection_reaches_a_credential_from_above_or_at_a_home() {
    let planted = planted().await;
    let mut failures = Vec::new();
    for (place, root) in [("above", &planted.above), ("at", &planted.home)] {
        for query in [
            "grep=needle",
            "grep=needle&output_mode=content",
            "glob=**/*",
            "glob=**/*&output_mode=content",
            "ast=const needle = $V",
            "outline",
        ] {
            let target = format!("file:{}?{query}", root.display());
            let text = read_batch_text(&planted.orch, json!([target])).await;
            failures.extend(failures_of(&format!("read {place} {query}"), &text));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[tokio::test]
async fn the_answer_is_the_same_whether_or_not_a_credential_would_match() {
    let planted = planted().await;
    let path = planted.above.display().to_string();
    for (hit, miss) in [
        (
            json!({"pattern": "planted-c", "path": path}),
            json!({"pattern": "planted-x", "path": path}),
        ),
        (
            json!({"glob": "**/mcp_auth_secre?", "path": path}),
            json!({"glob": "**/mcp_auth_secrx?", "path": path}),
        ),
        (
            json!({"pattern": "needle", "glob": "mcp_auth_secre?", "path": path}),
            json!({"pattern": "needle", "glob": "mcp_auth_secrx?", "path": path}),
        ),
    ] {
        let plain = |text: String| -> String {
            text.lines()
                .filter(|line| !line.starts_with("===") && !line.starts_with("Every match"))
                .collect::<Vec<_>>()
                .join("\n")
                .replace("planted-c", "planted-x")
                .replace("secre?", "secrx?")
        };
        let hit_text = plain(search(&planted.orch, hit.clone()).await);
        assert!(hit_text.contains("were skipped"), "{hit}: {hit_text}");
        assert_eq!(hit_text, plain(search(&planted.orch, miss).await), "{hit}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_selector_does_not_show_whether_it_named_a_link_to_a_credential() {
    let planted = planted().await;
    let folder = planted.above.join("links");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::hard_link(
        planted.home.join("mcp_auth_secret"),
        folder.join("alias.ts"),
    )
    .unwrap();
    let path = folder.display().to_string();
    let mut answers = Vec::new();
    for selector in [
        json!({"glob": "alias.t?"}),
        json!({"glob": "other.t?"}),
        json!({"file_type": "ts"}),
        json!({"file_type": "rust"}),
    ] {
        let mut item = json!({"pattern": "needle", "path": path});
        item.as_object_mut()
            .unwrap()
            .extend(selector.as_object().unwrap().clone());
        let text = search(&planted.orch, item).await;
        assert!(text.contains("were skipped"), "{selector}: {text}");
        let plain: String = text
            .lines()
            .filter(|line| !line.starts_with("===") && !line.starts_with("Every match"))
            .collect::<Vec<_>>()
            .join("\n")
            .replace("alias.t?", "other.t?");
        answers.push(plain);
    }
    assert_eq!(answers[0], answers[1]);
    assert_eq!(answers[2], answers[3]);
}

#[tokio::test]
async fn a_search_rooted_inside_a_client_folder_is_refused() {
    let planted = planted().await;
    let clients = planted.home.join("clients").display().to_string();
    for item in [
        json!({"pattern": "needle", "path": clients}),
        json!({"glob": "**/*", "path": clients}),
        json!({"ast": "const needle = $V", "path": clients}),
    ] {
        let text = search(&planted.orch, item.clone()).await;
        assert_refused(&item.to_string(), &text);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_link_in_an_ordinary_folder_is_judged_as_the_credential_it_reaches() {
    let planted = planted().await;
    let project = planted.above.join("project");
    write(
        &project.join("notes.ts"),
        "const needle = \"ordinary\";\nfunction needleFn() {}\n",
    );
    for (index, name) in CREDENTIALS.iter().enumerate() {
        let credential = planted.home.join(name);
        std::fs::hard_link(&credential, project.join(format!("hard-{index}.ts"))).unwrap();
        std::os::unix::fs::symlink(&credential, project.join(format!("soft-{index}.ts"))).unwrap();
    }
    let mut failures = Vec::new();
    for query in [
        "grep=needle&output_mode=content",
        "glob=**/*&output_mode=content",
        "ast=const needle = $V",
        "outline",
    ] {
        let target = format!("file:{}?{query}", project.display());
        let text = read_batch_text(&planted.orch, json!([target])).await;
        failures.extend(failures_of(query, &text));
        for link in ["hard-", "soft-"] {
            if text.contains(link) {
                failures.push(format!("{query} showed a {link} link"));
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
    for link in ["hard-1.ts", "soft-1.ts"] {
        let target = format!("file:{}", project.join(link).display());
        let text = read_batch_text(&planted.orch, json!([target])).await;
        assert_refused(link, &text);
    }
}
