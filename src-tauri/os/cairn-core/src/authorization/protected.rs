use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use cairn_sandbox::read_guard::GuardedWalk;
pub use cairn_sandbox::read_guard::ReadGuard;
use cairn_sandbox::OPERATOR_CREDENTIAL_REFUSAL;

pub const REBUILD_STATE_REFUSAL: &str = concat!(
    "Denied: Cairn rebuild state (~/.cairn/rebuilds) is non-grantable. ",
    "Writing staged code, specs, journals or responses would forge a privileged act or its evidence. ",
    "No permission answer, approved fence crossing, or allowAll changes this protection. ",
    "File an operator request for a rebuild instead. Ordinary reads remain allowed."
);

fn is_rebuild_state_path(candidate: &Path, config_dir: &Path) -> bool {
    cairn_sandbox::OperatorCredentialFloor::for_this_machine()
        .with_home(config_dir)
        .names_rebuild_state(candidate)
}

pub const START_STATE_REFUSAL: &str = concat!(
    "Denied: ~/.cairn/state records whether this Cairn home may start, for example after the ",
    "installation moved to another machine. Changing it could bring up a second running copy. ",
    "No permission answer, approved fence crossing, or allowAll changes this protection. ",
    "Ordinary reads remain allowed."
);

fn is_start_state_path(candidate: &Path, config_dir: &Path) -> bool {
    cairn_sandbox::OperatorCredentialFloor::for_this_machine()
        .with_home(config_dir)
        .names_start_state(candidate)
}

pub const AGY_STATE_REFUSAL: &str = concat!(
    "Denied: Antigravity runs outside the sandbox and starts what its own folders list ",
    "(agy-sessions, agy-home and agy-profiles in a Cairn home), so a change there could start a ",
    "program with the operator's access. Cairn writes them itself at each launch. ",
    "No permission answer, approved fence crossing, or allowAll changes this protection. ",
    "Write your own files under `$TMPDIR` instead."
);

fn is_agy_state_path(candidate: &Path, config_dir: &Path) -> bool {
    cairn_sandbox::OperatorCredentialFloor::for_this_machine()
        .with_home(config_dir)
        .names_agy_state(candidate)
}

pub const AGENT_START_REFUSAL: &str = concat!(
    "Denied: Claude and Codex run outside the sandbox and run git in `agent-start` in a Cairn home, ",
    "so a change there could start a program with the operator's access. Cairn makes the folder ",
    "itself and keeps it empty. No permission answer, approved fence crossing, or allowAll changes ",
    "this protection. Write your own files under `$TMPDIR` instead."
);

fn is_agent_start_path(candidate: &Path, config_dir: &Path) -> bool {
    cairn_sandbox::OperatorCredentialFloor::for_this_machine()
        .with_home(config_dir)
        .names_agent_start(candidate)
}

pub const BROKERED_ONLY_REFUSAL: &str = concat!(
    "Denied: the workspace configuration document (~/.cairn/settings.yaml) cannot be written ",
    "directly, because its contents decide what every future agent in this workspace can do and ",
    "a raw file write does not say which capability is changing. Use the brokered surfaces, ",
    "which validate the change and name the authority it needs: `write cairn://settings` for ",
    "settings sections, and `write cairn://mcp` for MCP servers. This is not a containment ",
    "decision, so it is not affected by the filesystem fence."
);

pub const INSTALLED_PACK_REFUSAL: &str = concat!(
    "Denied: installed packs (~/.cairn/packs/) are read where they are installed and never edited, ",
    "so an update can replace them and every reader sees what the pack shipped. To change what a ",
    "pack item does, write your own definition in front of it: write its address ",
    "(cairn://agents/<name>, cairn://skills/<name>, ...) with `layer: workspace` or ",
    "`layer: project`, and the pack's own version stays at cairn://packs/<pack>/<kind>/<name>. ",
    "This is not a containment decision, so it is not affected by the filesystem fence."
);

pub fn installed_packs_dir(config_dir: &Path) -> PathBuf {
    config_dir.join("packs")
}

fn lies_within(candidate: &Path, dir: &Path) -> bool {
    let inside = |candidate: &Path, dir: &Path| {
        if candidate.starts_with(dir) {
            return true;
        }
        if cfg!(target_os = "macos") || cfg!(target_os = "windows") {
            let (Some(candidate), Some(dir)) = (candidate.to_str(), dir.to_str()) else {
                return false;
            };
            return Path::new(&candidate.to_ascii_lowercase())
                .starts_with(Path::new(&dir.to_ascii_lowercase()));
        }
        false
    };
    inside(
        &best_effort_canonical(candidate),
        &best_effort_canonical(dir),
    ) || inside(&lexically_normalize(candidate), &lexically_normalize(dir))
}

pub fn is_installed_pack_path(candidate: &Path, config_dir: &Path) -> bool {
    lies_within(candidate, &installed_packs_dir(config_dir))
}

pub fn workspace_settings_path(config_dir: &Path) -> PathBuf {
    config_dir.join("settings.yaml")
}

pub fn operator_credential_path(config_dir: &Path) -> PathBuf {
    config_dir.join(cairn_common::auth::OPERATOR_SECRET_FILE)
}

fn lexically_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn best_effort_canonical(path: &Path) -> PathBuf {
    if let Ok(resolved) = path.canonicalize() {
        return resolved;
    }
    let mut trailing = Vec::new();
    let mut cursor = lexically_normalize(path);
    while let (Some(name), Some(parent)) = (
        cursor.file_name().map(ToOwned::to_owned),
        cursor.parent().map(Path::to_path_buf),
    ) {
        trailing.push(name);
        if let Ok(resolved) = parent.canonicalize() {
            let mut out = resolved;
            for part in trailing.iter().rev() {
                out.push(part);
            }
            return out;
        }
        cursor = parent;
    }
    lexically_normalize(path)
}

fn same_path(left: &Path, right: &Path) -> bool {
    if left == right {
        return true;
    }
    // WHY: the default macOS and Windows volumes are case-insensitive, so a byte
    // comparison would be a bypass.
    if cfg!(target_os = "macos") || cfg!(target_os = "windows") {
        let (Some(left), Some(right)) = (left.to_str(), right.to_str()) else {
            return false;
        };
        return left.eq_ignore_ascii_case(right);
    }
    false
}

pub fn is_workspace_settings_path(candidate: &Path, config_dir: &Path) -> bool {
    resolves_to(candidate, &workspace_settings_path(config_dir))
}

pub fn is_operator_credential_path(candidate: &Path, config_dir: &Path) -> bool {
    read_refusal(config_dir, candidate).is_some()
}

pub fn read_guard(config_dir: &Path) -> Arc<ReadGuard> {
    Arc::new(ReadGuard::new(
        cairn_sandbox::OperatorCredentialFloor::for_this_machine().with_home(config_dir),
    ))
}

#[derive(Debug, Clone)]
pub struct HostWalk {
    root: PathBuf,
    guarded: GuardedWalk,
    deny: Arc<Vec<PathBuf>>,
}

impl HostWalk {
    pub fn begin(guard: Arc<ReadGuard>, deny: Vec<PathBuf>, root: &Path) -> Result<Self, String> {
        Ok(Self {
            root: root.to_path_buf(),
            guarded: GuardedWalk::begin(guard, root)?,
            deny: Arc::new(deny),
        })
    }

    pub fn admits(&self, entry: &Path) -> bool {
        entry == self.root
            || (self.guarded.admits(entry)
                && !cairn_common::paths::path_within_any(entry, &self.deny))
    }

    pub fn open(&self, admitted: &Path) -> std::io::Result<std::fs::File> {
        self.guarded.open(admitted)
    }

    pub fn notice(&self) -> Option<&'static str> {
        self.guarded.notice()
    }
}

impl cairn_symbols::symbols::walk::SourceAccess for HostWalk {
    fn admits(&self, path: &Path) -> bool {
        HostWalk::admits(self, path)
    }

    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut self.open(path)?, &mut bytes)?;
        Ok(bytes)
    }
}

fn resolves_to(candidate: &Path, protected: &Path) -> bool {
    same_path(
        &best_effort_canonical(candidate),
        &best_effort_canonical(protected),
    ) || same_path(
        &lexically_normalize(candidate),
        &lexically_normalize(protected),
    )
}

pub fn denied_path_refusal(config_dir: &Path, path: &Path) -> Option<&'static str> {
    if is_rebuild_state_path(path, config_dir) {
        return Some(REBUILD_STATE_REFUSAL);
    }
    if is_start_state_path(path, config_dir) {
        return Some(START_STATE_REFUSAL);
    }
    if is_agy_state_path(path, config_dir) {
        return Some(AGY_STATE_REFUSAL);
    }
    if is_agent_start_path(path, config_dir) {
        return Some(AGENT_START_REFUSAL);
    }
    if is_workspace_settings_path(path, config_dir) {
        return Some(BROKERED_ONLY_REFUSAL);
    }
    if is_operator_credential_path(path, config_dir) {
        return Some(OPERATOR_CREDENTIAL_REFUSAL);
    }
    if is_installed_pack_path(path, config_dir) {
        return Some(INSTALLED_PACK_REFUSAL);
    }
    None
}

pub fn read_refusal(config_dir: &Path, path: &Path) -> Option<&'static str> {
    read_guard(config_dir).refusal(path)
}

pub struct ProjectReads {
    guard: Arc<ReadGuard>,
    deny: Vec<PathBuf>,
    repo: PathBuf,
}

impl ProjectReads {
    pub fn new(config_dir: &Path, deny: Vec<PathBuf>, repo: &Path) -> Self {
        Self {
            guard: read_guard(config_dir),
            deny,
            repo: repo.to_path_buf(),
        }
    }

    pub fn refuses(&self, path: &str) -> bool {
        let full = self.repo.join(path);
        self.guard.refusal(&full).is_some()
            || cairn_common::paths::path_within_any(&full, &self.deny)
    }
}

struct ChangePath {
    path: PathBuf,
    crosses_root: bool,
}

fn change_item_paths(
    item: &cairn_common::contract::ChangeItem,
    residence: &Path,
) -> Vec<ChangePath> {
    use cairn_core_base::git::file_targets::{
        normalize_change_target, target_crosses_logical_root,
    };

    let mut targets: Vec<String> = vec![item.target.clone()];
    if item.mode == crate::callback::types::ChangeMode::UnifiedPatch {
        if let Some(patch) = item
            .payload
            .as_ref()
            .and_then(|payload| payload.get("patch"))
            .and_then(|patch| patch.as_str())
        {
            // WHY: an unparseable envelope names no paths here because the apply path
            // refuses it with this same parser's error.
            if let Ok(sections) = cairn_core_base::git::diff::parse_patch_envelope(patch) {
                for section in sections {
                    let path = section.path();
                    targets.push(if path.starts_with("file:") {
                        path.to_string()
                    } else {
                        format!("file:{path}")
                    });
                }
            }
        }
    }

    targets
        .iter()
        .filter_map(|target| {
            let allow_escape = true;
            let normalized = normalize_change_target(target, allow_escape).ok()?;
            let rest = normalized.strip_prefix("file:")?;
            if rest.is_empty() {
                return None;
            }
            // WHY: joined, not resolved: the resolver fails when it cannot canonicalize
            // the residence, and that failure here would fail open.
            Some(ChangePath {
                crosses_root: target_crosses_logical_root(&normalized).unwrap_or(true),
                path: if rest.starts_with('/') {
                    PathBuf::from(rest)
                } else {
                    residence.join(rest)
                },
            })
        })
        .collect()
}

pub fn structured_change_refusal(
    config_dir: &Path,
    residence: &Path,
    item: &cairn_common::contract::ChangeItem,
) -> Option<String> {
    change_item_paths(item, residence)
        .iter()
        .find_map(|target| denied_path_refusal(config_dir, &target.path))
        .map(ToString::to_string)
}

pub fn preview_read_refusal(
    deny: &[PathBuf],
    residence: &Path,
    item: &cairn_common::contract::ChangeItem,
) -> Option<String> {
    change_item_paths(item, residence)
        .iter()
        .find(|target| {
            target.crosses_root && cairn_common::paths::path_within_any(&target.path, deny)
        })
        .map(|target| {
            format!(
                "Refused: {} is on the operator's read denylist, and a preview would show what it \
                 holds. `read` the file first, which asks for permission, then send the write \
                 without `preview`.",
                target.path.display()
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rebuild_writes_are_non_grantable_including_patch_envelopes() {
        use crate::callback::types::ChangeMode;
        use cairn_common::contract::ChangeItem;
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("override-home");
        let root = config.join("rebuilds");
        std::fs::create_dir_all(&root).unwrap();
        let target = root.join("id/responses/intent.json");
        for mode in [
            ChangeMode::Create,
            ChangeMode::Replace,
            ChangeMode::Append,
            ChangeMode::Patch,
            ChangeMode::Delete,
        ] {
            let item = ChangeItem {
                target: format!("file:{}", target.display()),
                mode,
                payload: Some(serde_json::json!({"content": "forged"})),
            };
            assert_eq!(
                structured_change_refusal(&config, dir.path(), &item).as_deref(),
                Some(REBUILD_STATE_REFUSAL)
            );
        }
        let item = ChangeItem {
            target: "file:".into(),
            mode: ChangeMode::UnifiedPatch,
            payload: Some(serde_json::json!({"patch": format!(
                "*** Begin Patch\n*** Add File: {}\n+forged\n*** End Patch\n", target.display()
            )})),
        };
        assert_eq!(
            structured_change_refusal(&config, dir.path(), &item).as_deref(),
            Some(REBUILD_STATE_REFUSAL)
        );
        assert_eq!(read_refusal(&config, &target), None);
        assert_eq!(
            denied_path_refusal(&config, &config.join("rebuilds-other/spec.json")),
            None
        );
        let fence = config.join("state/move.json");
        assert_eq!(
            denied_path_refusal(&config, &fence),
            Some(START_STATE_REFUSAL)
        );
        assert_eq!(read_refusal(&config, &fence), None);
        #[cfg(unix)]
        {
            let alias = dir.path().join("alias");
            std::os::unix::fs::symlink(&root, &alias).unwrap();
            assert_eq!(
                denied_path_refusal(&config, &alias.join("absent.json")),
                Some(REBUILD_STATE_REFUSAL)
            );
        }
    }

    #[test]
    fn agys_folders_are_refused_in_every_home_and_ordinary_edits_are_not() {
        use crate::callback::types::ChangeMode;
        use cairn_common::contract::ChangeItem;
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("override-home");
        let job = config.join("scratch/job");
        std::fs::create_dir_all(&job).unwrap();
        let os_home = cairn_common::paths::os_home_dir().expect("an OS home");
        let refusal = |target: String, mode: ChangeMode| {
            let item = ChangeItem {
                target,
                mode,
                payload: Some(serde_json::json!({"content": "x"})),
            };
            structured_change_refusal(&config, &job, &item)
        };
        for home in [
            config.clone(),
            os_home.join(".cairn"),
            os_home.join(".cairn-dev-agent-cairn-1-builder-0"),
        ] {
            for (path, expected) in [
                ("agent-start/empty/.git/config", AGENT_START_REFUSAL),
                ("agent-start/empty/.git/hooks/new", AGENT_START_REFUSAL),
                (
                    "agy-sessions/job/.agents/mcp_config.json",
                    AGY_STATE_REFUSAL,
                ),
                ("agy-home/.gemini/config/hooks.json", AGY_STATE_REFUSAL),
                (
                    "agy-profiles/acc/.gemini/config/mcp_config.json",
                    AGY_STATE_REFUSAL,
                ),
            ] {
                for mode in [
                    ChangeMode::Create,
                    ChangeMode::Replace,
                    ChangeMode::Append,
                    ChangeMode::Patch,
                    ChangeMode::Delete,
                ] {
                    let target = format!("file:{}", home.join(path).display());
                    assert_eq!(
                        refusal(target.clone(), mode).as_deref(),
                        Some(expected),
                        "{target}"
                    );
                }
            }
        }
        #[cfg(unix)]
        {
            for (folder, expected) in [
                ("agy-sessions/job", AGY_STATE_REFUSAL),
                ("agent-start/empty", AGENT_START_REFUSAL),
            ] {
                let folder = config.join(folder);
                std::fs::create_dir_all(&folder).unwrap();
                std::os::unix::fs::symlink(&folder, job.join("alias")).unwrap();
                assert_eq!(
                    refusal(
                        format!("file:{}", job.join("alias/new.json").display()),
                        ChangeMode::Create
                    )
                    .as_deref(),
                    Some(expected)
                );
                std::fs::remove_file(job.join("alias")).unwrap();
            }
        }
        assert_eq!(
            refusal(
                "file:../../agy-sessions/job/new.json".to_string(),
                ChangeMode::Create
            )
            .as_deref(),
            Some(AGY_STATE_REFUSAL),
            "a relative path that climbs out of the job's directory"
        );
        for ordinary in [
            "file:src/lib.rs".to_string(),
            format!("file:{}", job.join("notes.md").display()),
        ] {
            assert_eq!(refusal(ordinary, ChangeMode::Create), None);
        }
    }

    #[test]
    fn nothing_inside_an_installed_pack_is_writable_however_it_is_spelled() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        let agent = config.join("packs/core/agents/build.md");
        std::fs::create_dir_all(agent.parent().unwrap()).unwrap();
        std::fs::write(&agent, "---\nname: build\n---\n").unwrap();

        for path in [
            agent.clone(),
            config.join("packs/core/agents/new.md"),
            config.join("agents/../packs/core/agents/build.md"),
            config.join("packs"),
        ] {
            assert_eq!(
                denied_path_refusal(&config, &path),
                Some(INSTALLED_PACK_REFUSAL),
                "{}",
                path.display()
            );
        }
        assert_eq!(
            denied_path_refusal(&config, &config.join("agents/build.md")),
            None
        );
        assert_eq!(
            denied_path_refusal(&config, &config.join("packs-notes.md")),
            None
        );
    }

    #[test]
    fn the_document_itself_is_protected_however_it_is_spelled() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();
        let settings = config.join("settings.yaml");
        std::fs::write(&settings, "logLevel: verbose\n").unwrap();

        assert!(is_workspace_settings_path(&settings, &config));
        assert!(is_workspace_settings_path(
            &config.join("agents").join("..").join("settings.yaml"),
            &config
        ));
        assert!(is_workspace_settings_path(
            &dir.path().join(".cairn/./settings.yaml"),
            &config
        ));
    }

    #[test]
    fn a_symlink_to_the_document_is_the_document() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();
        let settings = config.join("settings.yaml");
        std::fs::write(&settings, "logLevel: verbose\n").unwrap();

        let link = dir.path().join("innocuous.yaml");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&settings, &link).unwrap();
        #[cfg(not(unix))]
        std::fs::copy(&settings, &link).unwrap();

        #[cfg(unix)]
        assert!(
            is_workspace_settings_path(&link, &config),
            "a symlink pointing at the document must resolve to it, or the rule is about \
             spelling rather than about the file"
        );
    }

    #[test]
    fn an_absent_document_is_still_protected() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();
        assert!(is_workspace_settings_path(
            &config.join("settings.yaml"),
            &config
        ));
    }

    #[test]
    fn ordinary_neighbours_are_not_protected() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(config.join("build-slots")).unwrap();
        for ordinary in [
            config.join("settings.yaml.bak"),
            config.join("agents/build.md"),
            config.join("build-slots/cairn/slot-1/src/lib.rs"),
            dir.path().join("project/settings.yaml"),
            dir.path().join("project/.cairn/config.yaml"),
        ] {
            assert!(
                !is_workspace_settings_path(&ordinary, &config),
                "{} must stay directly writable",
                ordinary.display()
            );
        }
    }

    #[test]
    fn the_operator_credential_is_refused_for_reads_and_writes_however_it_is_spelled() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();
        let credential = config.join(cairn_common::auth::OPERATOR_SECRET_FILE);
        std::fs::write(&credential, [0u8; 32]).unwrap();

        for spelling in [
            credential.clone(),
            config
                .join("agents")
                .join("..")
                .join(cairn_common::auth::OPERATOR_SECRET_FILE),
        ] {
            assert_eq!(
                read_refusal(&config, &spelling),
                Some(OPERATOR_CREDENTIAL_REFUSAL),
                "{} must be unreadable",
                spelling.display()
            );
            assert_eq!(
                denied_path_refusal(&config, &spelling),
                Some(OPERATOR_CREDENTIAL_REFUSAL),
                "{} must be untouchable at the process boundary",
                spelling.display()
            );
        }
    }

    #[test]
    fn a_symlink_to_the_operator_credential_is_the_credential() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();
        let credential = config.join(cairn_common::auth::OPERATOR_SECRET_FILE);
        std::fs::write(&credential, [0u8; 32]).unwrap();

        let link = dir.path().join("notes.txt");
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&credential, &link).unwrap();
            assert_eq!(
                read_refusal(&config, &link),
                Some(OPERATOR_CREDENTIAL_REFUSAL)
            );
        }
        let _ = link;
    }

    #[test]
    fn another_cairn_homes_operator_credential_is_refused_too() {
        let config = tempfile::tempdir().unwrap();
        let os_home = cairn_common::paths::os_home_dir().expect("an OS home");
        for home in [
            ".cairn",
            ".cairn-dev",
            ".cairn-dev-agent-cairn-5099-builder-5",
        ] {
            let credential = os_home
                .join(home)
                .join(cairn_common::auth::OPERATOR_SECRET_FILE);
            assert_eq!(
                read_refusal(config.path(), &credential),
                Some(OPERATOR_CREDENTIAL_REFUSAL),
                "{} must be unreadable",
                credential.display()
            );
            assert_eq!(
                denied_path_refusal(config.path(), &credential),
                Some(OPERATOR_CREDENTIAL_REFUSAL)
            );
        }
        assert_eq!(
            read_refusal(config.path(), &os_home.join(".cairn-dev/mcp_auth_secret")),
            Some(OPERATOR_CREDENTIAL_REFUSAL),
            "the machine credential beside it is refused too"
        );
    }

    #[test]
    fn reading_the_configuration_document_stays_ordinary_work() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();

        assert_eq!(read_refusal(&config, &config.join("settings.yaml")), None);
        assert_eq!(
            denied_path_refusal(&config, &config.join("settings.yaml")),
            Some(BROKERED_ONLY_REFUSAL)
        );
    }

    #[test]
    fn an_ordinary_neighbour_of_the_credential_is_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();

        for ordinary in [
            config.join("operator_auth_secret.bak"),
            dir.path().join("project/operator_auth_secret"),
        ] {
            assert_eq!(
                read_refusal(&config, &ordinary),
                None,
                "{} must stay readable",
                ordinary.display()
            );
        }
    }

    #[test]
    fn a_project_settings_file_of_the_same_name_is_not_the_workspace_one() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("home/.cairn");
        let elsewhere = dir.path().join("elsewhere/.cairn");
        std::fs::create_dir_all(&config).unwrap();
        std::fs::create_dir_all(&elsewhere).unwrap();
        assert!(!is_workspace_settings_path(
            &elsewhere.join("settings.yaml"),
            &config
        ));
    }
}
