#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};

use cairn_config::library::{
    self, LibraryItem, LibraryKind, LibraryRef, LibraryRoots, Listed, Origin, ResolveError,
    Resolved,
};
use cairn_db::models::OutputSchema;

use super::ConfigResult;

pub const DEFAULT_SCRIPT: &str = "main.ts";

pub const MANIFEST_FILE: &str = "workflow.yaml";

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum WorkflowBranchMode {
    #[default]
    None,
    Inherit,
}

impl WorkflowBranchMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            WorkflowBranchMode::None => "none",
            WorkflowBranchMode::Inherit => "inherit",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "none" => Some(WorkflowBranchMode::None),
            "inherit" => Some(WorkflowBranchMode::Inherit),
            _ => None,
        }
    }
}

#[derive(Debug, Serialize)]
struct WorkflowManifestOut<'a> {
    name: &'a str,
    description: &'a str,
    script: &'a str,
    branch: WorkflowBranchMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    args: Option<&'a serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<&'a OutputSchema>,
}

#[derive(Debug, Clone, Deserialize)]
struct WorkflowManifest {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    script: Option<String>,
    #[serde(default)]
    args: Option<serde_json::Value>,
    #[serde(default)]
    output: Option<OutputSchema>,
    #[serde(default)]
    branch: WorkflowBranchMode,
}

#[derive(Debug, Clone)]
pub struct FileWorkflow {
    pub id: String,
    pub name: String,
    pub description: String,
    pub script: String,
    pub args_schema: Option<serde_json::Value>,
    pub output: Option<OutputSchema>,
    pub branch: WorkflowBranchMode,
    pub origin: Origin,
    pub dir_path: PathBuf,
    pub script_path: PathBuf,
}

impl FileWorkflow {
    pub fn is_project_scoped(&self) -> bool {
        self.origin.is_project()
    }
}

impl LibraryItem for FileWorkflow {
    fn library_id(&self) -> &str {
        &self.id
    }

    fn authority(&self) -> Map<String, Value> {
        let FileWorkflow {
            id: _,
            name: _,
            description: _,
            script,
            args_schema: _,
            output: _,
            branch,
            origin: _,
            dir_path,
            script_path: _,
        } = self;
        let mut fields = Map::new();
        fields.insert("script".into(), json!(script));
        fields.insert("code".into(), json!(package_code_hash(dir_path)));
        fields.insert("branch".into(), json!(branch.as_str()));
        fields
    }
}

fn package_code_hash(dir: &Path) -> String {
    let mut entries: Vec<(String, String)> = Vec::new();
    let files = match cairn_platform::services::guarded_tree_files(dir) {
        Ok(files) => files,
        Err(error) => return format!("unreadable: {error}"),
    };
    for file in files {
        let relative = file.relative_path.to_string_lossy().replace('\\', "/");
        if relative == MANIFEST_FILE || cairn_packs::is_os_metadata_path(&file.relative_path) {
            continue;
        }
        let hash = std::fs::read(&file.resolved_path)
            .map(|bytes| cairn_packs::sha256_bytes(&bytes))
            .unwrap_or_else(|error| format!("unreadable: {error}"));
        entries.push((relative, hash));
    }
    entries.sort();
    cairn_packs::sha256_bytes(
        entries
            .iter()
            .map(|(path, hash)| format!("{path}\0{hash}\n"))
            .collect::<String>()
            .as_bytes(),
    )
}

fn workflow_definition(path: &Path) -> Option<(&str, u8)> {
    path.join(MANIFEST_FILE)
        .exists()
        .then_some((path.file_name()?.to_str()?, 0))
}

fn load_workflow_in(dir: &Path, id: &str, origin: &Origin) -> Option<ConfigResult<FileWorkflow>> {
    library::load_matching(dir, id, workflow_definition, |path| {
        load_workflow_dir(&path, origin.clone())
    })
}

fn enumerate_workflows(
    dir: &Path,
    origin: &Origin,
) -> Result<Vec<(String, ConfigResult<FileWorkflow>)>, String> {
    let entries: Vec<_> = std::fs::read_dir(dir)
        .map_err(|e| format!("Failed to read workflows directory: {}", e))?
        .filter_map(|e| e.ok())
        .collect();
    Ok(entries
        .iter()
        .map(|entry| entry.path())
        .filter(|path| path.is_dir() && path.join(MANIFEST_FILE).exists())
        .filter_map(|path| {
            let id = path.file_name()?.to_str()?.to_string();
            Some((id, load_workflow_dir(&path, origin.clone())))
        })
        .collect())
}

pub fn list_workflow_rows(roots: &LibraryRoots) -> Result<Vec<Listed<FileWorkflow>>, String> {
    roots.list(LibraryKind::Workflow, enumerate_workflows)
}

pub fn list_workflows(roots: &LibraryRoots) -> Result<Vec<ConfigResult<FileWorkflow>>, String> {
    Ok(library::active(list_workflow_rows(roots)?))
}

pub fn resolve_workflow(
    roots: &LibraryRoots,
    reference: &str,
) -> Result<Resolved<FileWorkflow>, ResolveError> {
    let parsed = LibraryRef::parse(LibraryKind::Workflow, reference).map_err(|error| {
        ResolveError::Invalid {
            path: PathBuf::new(),
            error,
            origin: None,
        }
    })?;
    roots.resolve(LibraryKind::Workflow, &parsed, load_workflow_in)
}

pub fn resolve_workflow_in(
    roots: &LibraryRoots,
    layer: &Origin,
    id: &str,
) -> Result<Resolved<FileWorkflow>, ResolveError> {
    roots.resolve_in(LibraryKind::Workflow, layer, id, load_workflow_in)
}

pub fn get_workflow(roots: &LibraryRoots, id: &str) -> Result<Option<FileWorkflow>, String> {
    match resolve_workflow(roots, id) {
        Ok(resolved) => Ok(Some(resolved.item)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

fn parse_workflow_manifest(content: &str) -> Result<WorkflowManifest, String> {
    let manifest: WorkflowManifest =
        serde_yaml::from_str(content).map_err(|e| format!("Invalid {MANIFEST_FILE}: {e}"))?;
    if let Some(schema) = &manifest.args {
        if let Err(e) = jsonschema::validator_for(schema) {
            return Err(format!(
                "Invalid args schema (not a valid JSON Schema): {e}"
            ));
        }
    }
    Ok(manifest)
}

pub struct SaveWorkflowSpec<'a> {
    pub id: &'a str,
    pub name: &'a str,
    pub description: &'a str,
    pub script: &'a str,
    pub branch: WorkflowBranchMode,
    pub args_schema: Option<&'a serde_json::Value>,
    pub output: Option<&'a OutputSchema>,
    pub script_content: &'a str,
    pub layer: &'a Origin,
}

pub(crate) fn is_plain_component(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && !value.contains('/')
        && !value.contains('\\')
        && !value.contains("..")
}

pub fn workflow_package_files(spec: &SaveWorkflowSpec) -> Result<Vec<(String, String)>, String> {
    if spec.id.trim().is_empty() {
        return Err("Workflow id must not be empty".to_string());
    }
    if !is_plain_component(spec.id) {
        return Err(format!("Workflow id must be a plain name: {}", spec.id));
    }
    let script = if spec.script.trim().is_empty() {
        DEFAULT_SCRIPT
    } else {
        spec.script.trim()
    };
    if !is_plain_component(script) {
        return Err(format!("Script entry must be a plain filename: {script}"));
    }
    if let Origin::Pack { id: pack } = spec.layer {
        return Err(library::pack_edit_refusal(
            LibraryKind::Workflow,
            spec.id,
            pack,
        ));
    }

    let manifest_out = WorkflowManifestOut {
        name: spec.name,
        description: spec.description,
        script,
        branch: spec.branch,
        args: spec.args_schema,
        output: spec.output,
    };
    let yaml = serde_yaml::to_string(&manifest_out)
        .map_err(|e| format!("Failed to serialize {MANIFEST_FILE}: {e}"))?;
    parse_workflow_manifest(&yaml)?;

    Ok(vec![
        (MANIFEST_FILE.to_string(), yaml),
        (script.to_string(), spec.script_content.to_string()),
    ])
}

pub fn save_workflow(roots: &LibraryRoots, spec: &SaveWorkflowSpec) -> Result<PathBuf, String> {
    let files = workflow_package_files(spec)?;
    let workflows_dir = roots
        .layer_dir(LibraryKind::Workflow, spec.layer)
        .ok_or("Project path required for project-scoped workflow")?;
    let dir = workflows_dir.join(spec.id);

    std::fs::create_dir_all(&dir)
        .map_err(|e| format!("Failed to create workflow directory: {e}"))?;
    for (name, content) in files {
        std::fs::write(dir.join(&name), content)
            .map_err(|e| format!("Failed to write {name}: {e}"))?;
    }
    Ok(dir)
}

pub fn read_workflow_script(workflow: &FileWorkflow) -> Result<String, String> {
    std::fs::read_to_string(&workflow.script_path).map_err(|e| {
        format!(
            "Failed to read script {}: {e}",
            workflow.script_path.display()
        )
    })
}

pub fn delete_workflow(
    roots: &LibraryRoots,
    id: &str,
    layer: Option<&Origin>,
) -> Result<Option<PathBuf>, String> {
    let (origin, dir) = match layer {
        Some(origin @ (Origin::Project { .. } | Origin::Workspace)) => {
            let dir = roots
                .layer_dir(LibraryKind::Workflow, origin)
                .ok_or_else(|| format!("No {origin} layer to delete workflow `{id}` from"))?;
            let Some(dir) = library::matching_definition(&dir, id, workflow_definition)? else {
                return Ok(None);
            };
            (origin.clone(), dir)
        }
        Some(origin) => match resolve_workflow_in(roots, origin, id) {
            Ok(resolved) => (resolved.origin, resolved.item.dir_path),
            Err(ResolveError::Invalid {
                path,
                origin: Some(origin),
                ..
            }) => (origin, path.parent().map(Path::to_path_buf).unwrap_or(path)),
            Err(error) if error.is_not_found() => return Ok(None),
            Err(error) => return Err(error.to_string()),
        },
        None => match resolve_workflow(roots, id) {
            Ok(resolved) => (resolved.origin, resolved.item.dir_path),
            Err(ResolveError::Invalid {
                path,
                origin: Some(origin),
                ..
            }) => (origin, path.parent().map(Path::to_path_buf).unwrap_or(path)),
            Err(error) if error.is_not_found() => return Ok(None),
            Err(error) => return Err(error.to_string()),
        },
    };
    library::remove_definition(roots, LibraryKind::Workflow, id, &origin, &dir).map(Some)
}

pub fn copy_workflow_package(source_dir: &Path, dest_dir: &Path) -> Result<(), String> {
    copy_dir_recursive(source_dir, dest_dir)
        .map_err(|e| format!("Failed to copy workflow package: {e}"))
}

pub fn read_package_files(dir: &Path) -> Result<Vec<(String, Vec<u8>)>, String> {
    fn walk(root: &Path, dir: &Path, out: &mut Vec<(String, Vec<u8>)>) -> Result<(), String> {
        let entries = std::fs::read_dir(dir)
            .map_err(|e| format!("Failed to read workflow package {}: {e}", dir.display()))?;
        for entry in entries {
            let entry = entry.map_err(|e| format!("Failed to read workflow package: {e}"))?;
            let path = entry.path();
            let file_type = entry
                .file_type()
                .map_err(|e| format!("Failed to stat {}: {e}", path.display()))?;
            if file_type.is_symlink() {
                return Err(format!(
                    "Workflow package contains a symlink, which cannot be copied: {}",
                    path.display()
                ));
            }
            if file_type.is_dir() {
                walk(root, &path, out)?;
                continue;
            }
            let rel = path
                .strip_prefix(root)
                .map_err(|e| format!("Workflow package path escaped its root: {e}"))?;
            let rel = rel
                .components()
                .map(|c| c.as_os_str().to_str().map(str::to_string))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| format!("Workflow package path is not UTF-8: {}", path.display()))?
                .join("/");
            let bytes = std::fs::read(&path)
                .map_err(|e| format!("Failed to read {}: {e}", path.display()))?;
            out.push((rel, bytes));
        }
        Ok(())
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out)?;
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        if src_path.is_dir() {
            copy_dir_recursive(&src_path, &dst_path)?;
        } else {
            std::fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

fn load_workflow_dir(dir_path: &Path, origin: Origin) -> ConfigResult<FileWorkflow> {
    let id = match dir_path.file_name().and_then(|n| n.to_str()) {
        Some(name) => name.to_string(),
        None => {
            return ConfigResult::Err {
                path: dir_path.to_path_buf(),
                error: "Could not determine workflow id from directory name".to_string(),
            }
        }
    };

    let manifest_path = dir_path.join(MANIFEST_FILE);
    let content = match std::fs::read_to_string(&manifest_path) {
        Ok(c) => c,
        Err(e) => {
            return ConfigResult::Err {
                path: manifest_path,
                error: format!("Failed to read {MANIFEST_FILE}: {e}"),
            }
        }
    };

    let manifest = match parse_workflow_manifest(&content) {
        Ok(m) => m,
        Err(error) => {
            return ConfigResult::Err {
                path: manifest_path,
                error,
            }
        }
    };

    let script = manifest
        .script
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_SCRIPT.to_string());
    if script.contains('/') || script.contains('\\') || script.contains("..") {
        return ConfigResult::Err {
            path: manifest_path,
            error: format!("Script entry must be a plain filename inside the package: {script}"),
        };
    }
    let script_path = dir_path.join(&script);
    if let (Ok(entry), Ok(package)) = (script_path.canonicalize(), dir_path.canonicalize()) {
        if entry.parent() != Some(package.as_path()) {
            return ConfigResult::Err {
                path: manifest_path,
                error: format!(
                    "Script entry {} resolves outside the package to {}",
                    script,
                    entry.display()
                ),
            };
        }
    }

    if !script_path.exists() {
        return ConfigResult::Err {
            path: manifest_path,
            error: format!("Script entry not found: {}", script_path.display()),
        };
    }

    ConfigResult::Ok(FileWorkflow {
        id,
        name: manifest.name,
        description: manifest.description,
        script,
        args_schema: manifest.args,
        output: manifest.output,
        branch: manifest.branch,
        origin,
        dir_path: dir_path.to_path_buf(),
        script_path,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[allow(unused_imports)]
    use cairn_config::library::{LibraryRoots, Origin};
    use tempfile::tempdir;

    #[test]
    fn a_script_entry_outside_the_package_is_refused() {
        let temp = tempdir().unwrap();
        let outside = temp.path().join("outside.ts");
        std::fs::write(&outside, "// elsewhere\n").unwrap();
        for script in [
            "../outside.ts".to_string(),
            outside.to_string_lossy().to_string(),
        ] {
            let dir = temp.path().join("workflows").join("w");
            let _ = std::fs::remove_dir_all(&dir);
            write_workflow(&dir, &format!("name: W\nscript: {script}\n"));
            assert!(
                matches!(
                    load_workflow_dir(&dir, Origin::Workspace),
                    ConfigResult::Err { .. }
                ),
                "{script} must be refused"
            );
        }
        #[cfg(unix)]
        {
            let dir = temp.path().join("workflows").join("linked");
            write_workflow(&dir, "name: L\nscript: entry.ts\n");
            std::os::unix::fs::symlink(&outside, dir.join("entry.ts")).unwrap();
            assert!(matches!(
                load_workflow_dir(&dir, Origin::Workspace),
                ConfigResult::Err { .. }
            ));
        }
    }

    fn write_workflow(dir: &Path, manifest: &str) {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join(MANIFEST_FILE), manifest).unwrap();
        std::fs::write(dir.join(DEFAULT_SCRIPT), "// test script\n").unwrap();
    }

    #[test]
    fn parses_args_output_preset_and_custom_script() {
        let temp = tempdir().unwrap();
        let dir = temp.path().join("workflows").join("wf");
        write_workflow(
            &dir,
            "name: WF\ndescription: d\nscript: run.ts\nargs:\n  type: object\n  properties:\n    topic:\n      type: string\n  required: [topic]\noutput: review\n",
        );
        std::fs::write(dir.join("run.ts"), "// run\n").unwrap();
        match load_workflow_dir(&dir, Origin::Workspace) {
            ConfigResult::Ok(w) => {
                assert_eq!(w.script, "run.ts");
                let schema = w.args_schema.unwrap();
                assert_eq!(schema["type"], "object");
                assert_eq!(schema["required"][0], "topic");
                assert_eq!(w.output, Some(OutputSchema::Preset("review".to_string())));
            }
            ConfigResult::Err { error, .. } => panic!("{error}"),
        }
    }

    #[test]
    fn inline_output_schema_deserializes_as_custom() {
        let temp = tempdir().unwrap();
        let dir = temp.path().join("workflows").join("wf");
        write_workflow(
            &dir,
            "name: WF\ndescription: d\noutput:\n  type: object\n  properties:\n    score:\n      type: number\n  required: [score]\n",
        );
        match load_workflow_dir(&dir, Origin::Workspace) {
            ConfigResult::Ok(w) => match w.output {
                Some(OutputSchema::Custom(v)) => assert_eq!(v["type"], "object"),
                other => panic!("expected custom output schema, got {other:?}"),
            },
            ConfigResult::Err { error, .. } => panic!("{error}"),
        }
    }

    #[test]
    fn malformed_args_schema_is_rejected() {
        let temp = tempdir().unwrap();
        let dir = temp.path().join("workflows").join("wf");
        write_workflow(
            &dir,
            "name: WF\ndescription: d\nargs:\n  type: string\n  pattern: \"(\"\n",
        );
        assert!(matches!(
            load_workflow_dir(&dir, Origin::Workspace),
            ConfigResult::Err { .. }
        ));
    }

    #[test]
    fn list_skips_dirs_without_a_manifest() {
        let temp = tempdir().unwrap();
        let wd = temp.path().join("workflows");
        write_workflow(&wd.join("valid"), "name: Valid\ndescription: d\n");
        std::fs::create_dir_all(wd.join("empty-dir")).unwrap();

        let results = list_workflows(&LibraryRoots::workspace(temp.path())).unwrap();
        assert_eq!(results.len(), 1);
        match &results[0] {
            ConfigResult::Ok(w) => assert_eq!(w.id, "valid"),
            ConfigResult::Err { error, .. } => panic!("{error}"),
        }
    }

    #[test]
    fn get_workflow_project_shadows_workspace() {
        let temp = tempdir().unwrap();
        let cfg = temp.path();
        write_workflow(
            &cfg.join("workflows/wf"),
            "name: WF\ndescription: Workspace version\n",
        );
        let proj = temp.path().join("project");
        write_workflow(
            &proj.join(".cairn/workflows/wf"),
            "name: WF\ndescription: Project version\n",
        );

        let w = get_workflow(&crate::config::trusted_roots(cfg, &proj), "wf")
            .unwrap()
            .unwrap();
        assert_eq!(w.description, "Project version");
        assert!(w.is_project_scoped());
    }

    #[test]
    fn get_workflow_missing_is_none() {
        let temp = tempdir().unwrap();
        assert!(get_workflow(&LibraryRoots::workspace(temp.path()), "nope")
            .unwrap()
            .is_none());
    }
    #[test]
    fn bundled_fan_out_workflow_loads() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../packs/core/workflows/fan-out")
            .canonicalize()
            .expect("fan-out workflow ships in the core pack");
        match load_workflow_dir(&dir, Origin::Workspace) {
            ConfigResult::Ok(w) => {
                let schema = w.args_schema.expect("fan-out declares an args schema");
                assert_eq!(schema["properties"]["agent"]["format"], "agent");
            }
            ConfigResult::Err { error, .. } => panic!("bundled fan-out failed to load: {error}"),
        }
    }

    #[test]
    fn missing_script_entry_is_rejected() {
        let temp = tempdir().unwrap();
        let dir = temp.path().join("workflows").join("no-script");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(MANIFEST_FILE), "name: No Script\ndescription: d\n").unwrap();
        match load_workflow_dir(&dir, Origin::Workspace) {
            ConfigResult::Err { .. } => {}
            ConfigResult::Ok(_) => panic!("expected missing-script rejection"),
        }
    }

    #[test]
    fn save_workflow_roundtrips_manifest_and_script() {
        let temp = tempdir().unwrap();
        let cfg = temp.path();
        let args = serde_json::json!({
            "type": "object",
            "properties": { "topic": { "type": "string" } },
            "required": ["topic"],
        });
        let spec = SaveWorkflowSpec {
            id: "greet",
            name: "Greeter",
            description: "Says hi",
            script: DEFAULT_SCRIPT,
            branch: WorkflowBranchMode::Inherit,
            args_schema: Some(&args),
            output: None,
            script_content: "export {};\n// hello\n",
            layer: &Origin::Workspace,
        };
        let dir = save_workflow(&LibraryRoots::workspace(cfg), &spec).unwrap();
        assert!(dir.join(MANIFEST_FILE).exists());
        assert!(dir.join(DEFAULT_SCRIPT).exists());

        let loaded = get_workflow(&LibraryRoots::workspace(cfg), "greet")
            .unwrap()
            .unwrap();
        assert_eq!(loaded.name, "Greeter");
        assert_eq!(loaded.description, "Says hi");
        assert_eq!(loaded.branch, WorkflowBranchMode::Inherit);
        assert_eq!(loaded.args_schema.as_ref().unwrap()["required"][0], "topic");
        assert_eq!(
            read_workflow_script(&loaded).unwrap(),
            "export {};\n// hello\n"
        );
    }

    #[test]
    fn save_workflow_rejects_invalid_args_schema_without_writing() {
        let temp = tempdir().unwrap();
        let cfg = temp.path();
        let bad = serde_json::json!({ "type": "string", "pattern": "(" });
        let spec = SaveWorkflowSpec {
            id: "bad",
            name: "Bad",
            description: "",
            script: DEFAULT_SCRIPT,
            branch: WorkflowBranchMode::None,
            args_schema: Some(&bad),
            output: None,
            script_content: "x",
            layer: &Origin::Workspace,
        };
        assert!(save_workflow(&LibraryRoots::workspace(cfg), &spec).is_err());
        assert!(!cfg.join("workflows").join("bad").exists());
    }

    #[test]
    fn save_workflow_rejects_script_with_path_separator() {
        let temp = tempdir().unwrap();
        let spec = SaveWorkflowSpec {
            id: "x",
            name: "X",
            description: "",
            script: "../evil.ts",
            branch: WorkflowBranchMode::None,
            args_schema: None,
            output: None,
            script_content: "x",
            layer: &Origin::Workspace,
        };
        assert!(save_workflow(&LibraryRoots::workspace(temp.path()), &spec).is_err());
    }

    #[test]
    fn save_then_delete_removes_package() {
        let temp = tempdir().unwrap();
        let cfg = temp.path();
        let spec = SaveWorkflowSpec {
            id: "gone",
            name: "Gone",
            description: "",
            script: DEFAULT_SCRIPT,
            branch: WorkflowBranchMode::None,
            args_schema: None,
            output: None,
            script_content: "x",
            layer: &Origin::Workspace,
        };
        save_workflow(&LibraryRoots::workspace(cfg), &spec).unwrap();
        assert!(cfg.join("workflows").join("gone").exists());
        assert_eq!(
            delete_workflow(
                &LibraryRoots::workspace(cfg),
                "Gone",
                Some(&Origin::Workspace)
            )
            .unwrap(),
            Some(cfg.join("workflows/gone"))
        );
        assert!(!cfg.join("workflows").join("gone").exists());
    }

    #[test]
    fn package_files_refuse_ids_that_leave_the_package() {
        for id in ["..", "a/b", "a\\b", "."] {
            let spec = SaveWorkflowSpec {
                id,
                name: "X",
                description: "",
                script: DEFAULT_SCRIPT,
                branch: WorkflowBranchMode::None,
                args_schema: None,
                output: None,
                script_content: "x",
                layer: &Origin::Workspace,
            };
            assert!(workflow_package_files(&spec).is_err(), "{id}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn read_package_files_refuses_symlinks() {
        let temp = tempdir().unwrap();
        let src = temp.path().join("src");
        std::fs::create_dir_all(src.join("lib")).unwrap();
        std::fs::write(src.join(MANIFEST_FILE), "name: S\n").unwrap();
        std::fs::write(src.join("lib/util.ts"), "u").unwrap();
        let files = read_package_files(&src).unwrap();
        let names: Vec<&str> = files.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, vec!["lib/util.ts", MANIFEST_FILE]);

        let secret = temp.path().join("secret");
        std::fs::write(&secret, "s").unwrap();
        std::os::unix::fs::symlink(&secret, src.join("main.ts")).unwrap();
        assert!(read_package_files(&src).is_err());
    }

    #[test]
    fn copy_workflow_package_copies_all_files() {
        let temp = tempdir().unwrap();
        let src = temp.path().join("src");
        std::fs::create_dir_all(src.join("lib")).unwrap();
        std::fs::write(src.join(MANIFEST_FILE), "name: S\n").unwrap();
        std::fs::write(src.join("main.ts"), "a").unwrap();
        std::fs::write(src.join("lib/util.ts"), "u").unwrap();
        let dst = temp.path().join("dst");
        copy_workflow_package(&src, &dst).unwrap();
        assert!(dst.join(MANIFEST_FILE).exists());
        assert!(dst.join("main.ts").exists());
        assert!(dst.join("lib/util.ts").exists());
    }
}
