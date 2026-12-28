use serde_json::Value;
use std::ffi::OsStr;
use std::path::{Component, Path};

pub(crate) const REFUSAL: &str = "Request is outside benchmark MCP containment policy";

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Default,
    Closed,
    Project,
}

pub(crate) fn mode(value: Option<&OsStr>) -> Mode {
    match value {
        None => Mode::Default,
        Some(value) if value == OsStr::new("project-v1") => Mode::Project,
        Some(_) => Mode::Closed,
    }
}

pub(crate) fn configured() -> Mode {
    mode(std::env::var_os("CAIRN_BENCH_CONTAINMENT").as_deref())
}

pub(crate) fn project_root(
    cwd: &Path,
    configured_root: Option<&OsStr>,
) -> Option<std::path::PathBuf> {
    let root = Path::new(configured_root?);
    if !root.is_absolute() || !cwd.is_absolute() {
        return None;
    }
    let root = root.canonicalize().ok()?;
    (root.parent().is_some() && root.is_dir() && cwd.canonicalize().ok()? == root).then_some(root)
}

pub(crate) fn configured_root(cwd: &str) -> Option<std::path::PathBuf> {
    project_root(
        Path::new(cwd),
        std::env::var_os("CAIRN_BENCH_PROJECT_ROOT").as_deref(),
    )
}

pub(crate) fn matches_job_scratch(cwd: &str, expected: &Path) -> bool {
    expected.is_absolute()
        && expected.as_os_str() == OsStr::new(cwd)
        && expected.canonicalize().ok().as_deref() == Some(expected)
        && expected.is_dir()
}

pub(crate) fn executor_id() -> Option<String> {
    std::env::var("CAIRN_BENCH_EXECUTOR_ID")
        .ok()
        .filter(|id| !id.trim().is_empty())
}

pub(crate) fn store_allowed(config: &Path, project: &Path) -> bool {
    let objects = project.join(".git/objects");
    if objects.canonicalize().ok().as_ref() != Some(&objects) || !objects.is_dir() {
        return false;
    }
    let info = objects.join("info");
    match info.symlink_metadata() {
        Ok(metadata)
            if metadata.is_dir()
                && info.canonicalize().ok().as_ref() == Some(&info)
                && info
                    .join("alternates")
                    .symlink_metadata()
                    .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        _ => return false,
    }
    let Ok(config) = config.canonicalize() else {
        return false;
    };
    let stores = config.join("jj-stores");
    let expected = cairn_core_base::jj::project_store_dir(&config, project);
    expected.canonicalize().ok().as_ref() == Some(&expected)
        && expected.parent() == Some(stores.as_path())
        && expected.is_dir()
        && !expected.starts_with(project)
}

pub(crate) fn branch_roots_allowed(
    config: &Path,
    projected_cwd: &str,
    resolution: &cairn_core::internal::runs::branch::BranchResolution,
) -> bool {
    let Some(root) = configured_root(projected_cwd) else {
        return false;
    };
    root == resolution.object_repository_path
        && store_allowed(config, &root)
        && config.canonicalize().is_ok_and(|config| {
            resolution.repository_path.canonicalize().ok()
                == Some(cairn_core_base::jj::project_store_dir(&config, &root))
        })
}

pub(crate) fn file_allowed(root: &Path, target: &str, write: bool) -> bool {
    let Some(path) = target.strip_prefix("file:") else {
        return false;
    };
    if path.starts_with('~') || path.contains(['\\', ':', '%', '?', '\0']) {
        return false;
    }
    let mut full = root.to_path_buf();
    for component in Path::new(path).components() {
        match component {
            Component::CurDir => continue,
            Component::Normal(part)
                if !part.eq_ignore_ascii_case(".git") && !part.eq_ignore_ascii_case(".jj") =>
            {
                full.push(part)
            }
            _ => return false,
        }
        match full.symlink_metadata() {
            Ok(meta) if meta.is_file() || meta.is_dir() => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            _ => return false,
        }
    }
    !write || full != root
}

fn keys(value: &Value, allowed: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|object| object.keys().all(|key| allowed.contains(&key.as_str())))
}

fn call_keys(value: &Value, allowed: &[&str]) -> bool {
    value.as_object().is_some_and(|object| {
        object.keys().all(|key| {
            matches!(
                key.as_str(),
                cairn_common::protocol::CALLBACK_ORIGIN_KEY | "toolSummary"
            ) || allowed.contains(&key.as_str())
        })
    })
}

fn every(value: &Value, valid: impl Fn(&Value) -> bool) -> bool {
    value
        .as_array()
        .is_some_and(|items| !items.is_empty() && items.iter().all(valid))
}

pub(crate) fn operator_read_paths<'a>(tool: &str, payload: &'a Value) -> Option<&'a [Value]> {
    if tool != "read_batch" || !keys(payload, &["paths", "include_bodies"]) {
        return None;
    }
    payload["paths"]
        .as_array()
        .filter(|paths| !paths.is_empty())
        .map(Vec::as_slice)
}

pub(crate) fn operator_read_project(target: &str) -> Option<Option<String>> {
    use cairn_common::query::split_target_query;
    use cairn_uri::{parse_uri, CairnResource};

    let split = split_target_query(target).ok()?;
    match parse_uri(&split.identity)? {
        CairnResource::Db
            if split.identity == "cairn://db"
                && split
                    .params
                    .iter()
                    .all(|p| matches!(p.key.as_str(), "sql" | "format" | "offset" | "limit")) =>
        {
            Some(None)
        }
        CairnResource::ModelsSelection
            if split.identity == "cairn://models/selection"
                && matches!(split.params.as_slice(), [p] if p.key == "models" && !p.value.is_empty()) =>
        {
            Some(None)
        }
        CairnResource::NodeChat { project, .. } | CairnResource::TaskChat { project, .. }
            if split.raw_query.is_none() =>
        {
            Some(Some(project))
        }
        _ => None,
    }
}

pub(crate) fn read_allowed(root: &Path, target: &str) -> bool {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    file_allowed(root, path, false)
        && (query.is_empty()
            || query.split('&').all(|part| {
                part.split_once('=').is_some_and(|(key, value)| {
                    matches!(key, "offset" | "limit") && value.parse::<i64>().is_ok()
                })
            }))
}

fn change_allowed(root: &Path, change: &Value) -> bool {
    if !keys(change, &["target", "mode", "payload"]) {
        return false;
    }
    let Some(target) = change["target"].as_str() else {
        return false;
    };
    let payload = &change["payload"];
    match change["mode"].as_str() {
        Some("unified_patch") => {
            if !(target == "file:" || file_allowed(root, target, true))
                || !keys(payload, &["patch"])
            {
                return false;
            }
            let Some(patch) = payload["patch"].as_str() else {
                return false;
            };
            use cairn_core_base::git::diff::{parse_patch_envelope, PatchEnvelopeFileChange};
            parse_patch_envelope(patch).is_ok_and(|changes| {
                changes.into_iter().all(|change| {
                    let path = match change {
                        PatchEnvelopeFileChange::Add { path, .. }
                        | PatchEnvelopeFileChange::Update { path, .. }
                        | PatchEnvelopeFileChange::Delete { path } => path,
                    };
                    file_allowed(
                        root,
                        &format!("file:{}", path.strip_prefix("file:").unwrap_or(&path)),
                        true,
                    )
                })
            })
        }
        Some("create" | "replace" | "append" | "patch" | "delete") => {
            file_allowed(root, target, true)
                && (payload.is_null()
                    || keys(
                        payload,
                        &["content", "old_string", "new_string", "replace_all"],
                    ))
        }
        _ => false,
    }
}

fn search_allowed(root: &Path, item: &Value) -> bool {
    use cairn_common::search_call::{parse_search_item, Place, Sought};
    let Ok(item) = parse_search_item(item) else {
        return false;
    };
    match (&item.sought, &item.place) {
        (Sought::Words { .. }, _) => false,
        (_, Place::Files(tree)) => {
            tree.revision.is_none()
                && file_allowed(root, &format!("file:{}", tree.path), false)
                && tree.glob.as_deref().is_none_or(|glob| {
                    let glob = glob.to_ascii_lowercase();
                    !glob.contains(".git") && !glob.contains(".jj")
                })
        }
        _ => false,
    }
}

#[derive(Default)]
pub(crate) struct Outputs {
    pub home: String,
    pub builder: bool,
    pub reviewer: bool,
    pub parent: Option<String>,
    pub reviews: Vec<String>,
}

impl Outputs {
    fn write_allowed(&self, change: &Value) -> bool {
        let Some(target) = change["target"].as_str() else {
            return false;
        };
        let Some(name) = self.own_name(target) else {
            return false;
        };
        let payload = &change["payload"];
        let mode = change["mode"].as_str();
        let strings = |fields: &[&str]| {
            keys(payload, fields) && fields.iter().all(|key| payload[*key].is_string())
        };
        let content_patch = |fields: &[&str]| {
            const EDIT_KEYS: &[&str] = &["old_string", "new_string", "replace_all", "field"];
            payload.as_object().is_some_and(|object| {
                !object.is_empty()
                    && object.keys().all(|key| {
                        fields.contains(&key.as_str()) || EDIT_KEYS.contains(&key.as_str())
                    })
                    && payload.get("field").is_none_or(|field| {
                        field.as_str().is_some_and(|field| fields.contains(&field))
                    })
            })
        };
        keys(change, &["target", "mode", "payload"])
            && match (mode, name) {
                (Some("create"), "plan") if self.builder => {
                    strings(&["title", "content", "summary"])
                        || (keys(payload, &["title", "content"])
                            && payload["title"].is_string()
                            && payload["content"].is_string())
                }
                (Some("patch"), "plan") if self.builder => {
                    content_patch(&["title", "content", "summary"])
                }
                (Some("create"), "create-pr") if self.builder => strings(&["title", "body"]),
                (Some("patch"), "create-pr") if self.builder => content_patch(&["title", "body"]),
                (Some("patch"), "verdict") if self.reviewer => {
                    content_patch(&["verdict", "findings", "notes"])
                }
                (Some("create"), "verdict") if self.reviewer => {
                    keys(payload, &["verdict", "findings", "notes"])
                        && matches!(
                            payload["verdict"].as_str(),
                            Some("approved" | "changes_requested")
                        )
                }
                _ => false,
            }
    }

    fn own_name<'a>(&self, target: &'a str) -> Option<&'a str> {
        target
            .strip_prefix("cairn:~/")
            .or_else(|| name_under(target, &self.home))
    }

    fn read_allowed(&self, target: &str) -> bool {
        let (target, query) = target.split_once('?').unwrap_or((target, ""));
        if !matches!(query, "" | "format=json" | "diff=full")
            && !(target.ends_with("/diff")
                && cairn_common::query::split_target_query(&format!("{target}?{query}")).is_ok_and(
                    |split| {
                        split
                            .params
                            .iter()
                            .all(|param| matches!(param.key.as_str(), "view" | "file" | "glob"))
                    },
                ))
        {
            return false;
        }
        if self.builder && matches!(self.own_name(target), Some("plan" | "create-pr" | "diff"))
            || self.reviewer && matches!(self.own_name(target), Some("verdict" | "artifact"))
        {
            return true;
        }
        if self.reviewer
            && self.parent.as_deref().is_some_and(|home| {
                matches!(
                    name_under(target, home),
                    Some("plan" | "create-pr" | "diff")
                )
            })
        {
            return true;
        }
        self.builder
            && self.reviews.iter().any(|home| {
                let name = if let Some(relative) = target.strip_prefix("cairn:~/") {
                    name_under(home, &self.home).and_then(|child| name_under(relative, child))
                } else {
                    name_under(target, home)
                };
                matches!(name, Some("verdict" | "artifact"))
            })
    }
}

fn name_under<'a>(target: &'a str, home: &str) -> Option<&'a str> {
    target.strip_prefix(home)?.strip_prefix('/')
}

pub(crate) fn allows(root: &Path, tool: &str, payload: &Value) -> bool {
    allows_with_outputs(root, tool, payload, None)
}

pub(crate) fn allows_with_outputs(
    root: &Path,
    tool: &str,
    payload: &Value,
    outputs: Option<&Outputs>,
) -> bool {
    let read = |path: &str| {
        read_allowed(root, path) || outputs.is_some_and(|scope| scope.read_allowed(path))
    };
    match tool {
        "search" => {
            call_keys(payload, &["items"])
                && every(&payload["items"], |item| search_allowed(root, item))
        }
        "read" => {
            call_keys(payload, &["path", "offset", "limit"])
                && payload["path"].as_str().is_some_and(read)
        }
        "read_batch" => {
            call_keys(payload, &["paths", "include_bodies"])
                && every(&payload["paths"], |path| path.as_str().is_some_and(read))
        }
        "write" => {
            call_keys(payload, &["changes", "commit_msg", "atomic"])
                && every(&payload["changes"], |change| {
                    change_allowed(root, change)
                        || outputs.is_some_and(|scope| scope.write_allowed(change))
                })
        }
        "run" => {
            call_keys(
                payload,
                &[
                    "commands",
                    "commit_msg",
                    "sequential",
                    "stop_on_error",
                    "timeout",
                ],
            ) && every(&payload["commands"], |command| {
                keys(command, &["command", "description", "timeout"])
                    && command["command"]
                        .as_str()
                        .is_some_and(|source| !source.trim().is_empty())
            })
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn operator_reads_only_harness_addresses() {
        assert_eq!(
            operator_read_project("cairn://db?limit=10&format=json&sql=SELECT 1"),
            Some(None)
        );
        assert_eq!(
            operator_read_project("cairn://models/selection?models=claude/sonnet"),
            Some(None)
        );
        assert_eq!(
            operator_read_project("cairn://p/fixture/1/1/builder/task/review/chat"),
            Some(Some("fixture".into()))
        );
        for target in [
            "file:README.md",
            "cairn://catalog",
            "cairn://models/selection?verb=session",
            "cairn://p/fixture/1/1/builder/chat/raw",
            "cairn://p/fixture/1/1/builder/create-pr",
        ] {
            assert_eq!(operator_read_project(target), None, "{target}");
        }
        assert!(operator_read_paths("read_batch", &json!({"paths":["cairn://db"]})).is_some());
        assert!(operator_read_paths(
            "read_batch",
            &json!({"paths":["cairn://db"],"js":"return 1"})
        )
        .is_none());
        assert!(operator_read_paths("write", &json!({"paths":["cairn://db"]})).is_none());
    }

    #[test]
    fn outputs_allow_only_writes_to_self_and_reads_in_review_lineage() {
        let root = Path::new(".");
        let home = "cairn://p/fixture/1/1/builder";
        let review = format!("{home}/task/review");
        let builder = Outputs {
            home: home.into(),
            builder: true,
            reviews: vec![review.clone()],
            ..Default::default()
        };
        let reviewer = Outputs {
            home: review.clone(),
            reviewer: true,
            parent: Some(home.into()),
            ..Default::default()
        };
        let write = |target: &str, mode: &str, payload: Value, scope: &Outputs| {
            allows_with_outputs(
                root,
                "write",
                &json!({"changes":[{"target":target,"mode":mode,"payload":payload}]}),
                Some(scope),
            )
        };
        assert!(write(
            "cairn:~/plan",
            "create",
            json!({"title":"Plan","content":"Proposal"}),
            &builder
        ));
        assert!(write(
            "cairn:~/verdict",
            "create",
            json!({"verdict":"approved"}),
            &reviewer
        ));
        assert!(write(
            "cairn:~/plan",
            "patch",
            json!({"old_string":"Proposal","new_string":"Revised","field":"content"}),
            &builder
        ));
        assert!(write(
            "cairn:~/create-pr",
            "patch",
            json!({"body":"Revised submission"}),
            &builder
        ));
        assert!(write(
            "cairn:~/verdict",
            "patch",
            json!({"verdict":"changes_requested","findings":[{"summary":"Fix it","detail":"Missing test"}]}),
            &reviewer
        ));
        assert!(reviewer.read_allowed(&format!("{home}/diff?view=patch&file=src/example.rs")));
        assert!(!reviewer.read_allowed(&format!("{home}/diff?view=patch&branch=main")));
        assert!(!write(
            "cairn:~/plan",
            "patch",
            json!({"field":"confirmed","old_string":"false","new_string":"true"}),
            &builder
        ));
        assert!(!write(
            "cairn:~/plan",
            "patch",
            json!({"confirmed":true}),
            &builder
        ));
        assert!(!write(
            "cairn:~/create-pr",
            "patch",
            json!({"action":"publish","title":"PR","body":"Description"}),
            &builder
        ));
        assert!(!write(
            &format!("{review}/verdict"),
            "create",
            json!({"verdict":"approved"}),
            &builder
        ));
        assert!(!write(
            "cairn:~/verdict",
            "create",
            json!({"verdict":"approved"}),
            &builder
        ));
        assert!(allows_with_outputs(
            root,
            "read_batch",
            &json!({"paths":[format!("{home}/plan"),format!("{home}/diff"),format!("{home}/create-pr")]}),
            Some(&reviewer)
        ));
        assert!(allows_with_outputs(
            root,
            "read_batch",
            &json!({"paths":["cairn:~/task/review/artifact"]}),
            Some(&builder)
        ));
        assert!(!allows_with_outputs(
            root,
            "read_batch",
            &json!({"paths":[format!("{home}/plan"),"cairn://p/fixture/1/2/builder/plan"]}),
            Some(&reviewer)
        ));
    }

    #[test]
    fn mode_is_exact_and_unset_preserves_default() {
        assert_eq!(mode(None), Mode::Default);
        for value in ["", "1", "true", "Project-v1", "project-v1 "] {
            assert_eq!(mode(Some(OsStr::new(value))), Mode::Closed);
        }
        assert_eq!(mode(Some(OsStr::new("project-v1"))), Mode::Project);
    }

    #[test]
    fn only_complete_project_batches_are_admitted() {
        let project = tempfile::tempdir().unwrap();
        let root = project.path();
        assert!(project_root(root, None).is_none());
        assert!(project_root(root, Some(root.as_os_str())).is_some());
        assert!(allows(
            root,
            "read_batch",
            &json!({"paths":["file:", "file:src/main.rs?limit=2"]})
        ));
        assert!(allows(
            root,
            "search",
            &json!({"items":[{"pattern":"fn main","path":"src"}, {"glob":"**/*.rs"}]})
        ));
        for denied in [
            json!({"pattern":"x","path":"/tmp/fake"}),
            json!({"pattern":"x","path":"../fake"}),
            json!({"pattern":"x","path":".git"}),
            json!({"glob":".git/**"}),
            json!({"pattern":"x","revision":"other"}),
            json!({"query":"x"}),
            json!({"query":"x","scope":"web"}),
        ] {
            assert!(!allows(
                root,
                "search",
                &json!({"items":[{"glob":"*.rs"}, denied]})
            ));
        }
        assert!(allows(
            root,
            "write",
            &json!({"changes":[{"target":"file:src/main.rs","mode":"create","payload":{"content":"hello"}}]})
        ));
        assert!(allows(
            root,
            "run",
            &json!({"_cairn_origin":"model", "commands":[{"command":"cargo test"}]})
        ));
        for denied in [
            "file:/tmp/fake",
            "file:../fake",
            "file:.git/config",
            "file:x?branch=other",
            "https://example.invalid",
            "cairn:~/permissions",
            "cairn://search/web?q=x",
        ] {
            assert!(!allows(
                root,
                "read_batch",
                &json!({"paths":["file:README.md", denied]})
            ));
        }
        for denied in [
            json!({"commands":[{"command":"pwd"},{"target":"cairn://mcp/example/tool"}]}),
            json!({"from":"cairn:~/batches/1"}),
            json!({"commands":[{"command":"pwd"}],"grants":["test"]}),
            json!({"commands":[{"command":"pwd"}],"executor":{"name":"other"}}),
            json!({"js":"return 1"}),
        ] {
            assert!(!allows(root, "run", &denied));
        }
        assert!(!allows(
            root,
            "read_batch",
            &json!({"paths":["file:x"],"js":"return 1"})
        ));
        assert!(!allows(
            root,
            "write",
            &json!({"changes":[
                {"target":"file:valid","mode":"create","payload":{"content":"hello"}},
                {"target":"file:","mode":"unified_patch","payload":{"patch":"*** Begin Patch\n*** Add File: ../sentinel\n+replacement\n*** End Patch"}}
            ]})
        ));
    }

    #[cfg(unix)]
    #[test]
    fn callback_scratch_must_be_the_exact_ordinary_job_directory() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let scratch = root.join("job");
        let other = root.join("other-job");
        let link = root.join("link");
        std::fs::create_dir(&scratch).unwrap();
        std::fs::create_dir(&other).unwrap();
        std::os::unix::fs::symlink(&scratch, &link).unwrap();

        assert!(matches_job_scratch(scratch.to_str().unwrap(), &scratch));
        assert!(!matches_job_scratch(other.to_str().unwrap(), &scratch));
        assert!(!matches_job_scratch(link.to_str().unwrap(), &scratch));
        assert!(!matches_job_scratch(link.to_str().unwrap(), &link));
    }

    #[test]
    fn store_rejects_alternate_object_directories() {
        let project = tempfile::tempdir().unwrap();
        let config = tempfile::tempdir().unwrap();
        let project = project.path().canonicalize().unwrap();
        let config = config.path().canonicalize().unwrap();
        let store = cairn_core_base::jj::project_store_dir(&config, &project);
        std::fs::create_dir_all(store).unwrap();
        let info = project.join(".git/objects/info");
        std::fs::create_dir_all(&info).unwrap();
        assert!(store_allowed(&config, &project));
        std::fs::write(info.join("alternates"), "../other/objects").unwrap();
        assert!(!store_allowed(&config, &project));
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlink_reads_and_missing_children_of_symlink_parents() {
        let project = tempfile::tempdir().unwrap();
        let private = tempfile::tempdir().unwrap();
        let sentinel = private.path().join("credential");
        std::fs::write(&sentinel, "fake credential sentinel").unwrap();
        std::os::unix::fs::symlink(&sentinel, project.path().join("linked")).unwrap();
        std::os::unix::fs::symlink(private.path(), project.path().join("parent")).unwrap();
        assert!(!read_allowed(project.path(), "file:linked"));
        assert!(!file_allowed(project.path(), "file:parent/new", true));
        assert!(!file_allowed(
            project.path(),
            "file:parent/credential",
            true
        ));
        assert!(file_allowed(project.path(), "file:ordinary/new", true));
        assert!(project_root(private.path(), Some(project.path().as_os_str())).is_none());
    }
}
