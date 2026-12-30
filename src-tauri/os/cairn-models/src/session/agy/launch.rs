use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::interface::session::{AgyHome, PlacedFile, SessionError, SessionStart};
use crate::session::mcp::McpServers;

pub const AGENT_NAME: &str = "cairn-session";
pub const MCP_CONFIG_DIR: &str = ".agents";
pub const MCP_CONFIG_FILE: &str = "mcp_config.json";
pub const AGENTS_DIR: &str = "agents";
pub const TOOLS_LISTED_DIR: &str = ".tools-listed";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgyStart {
    New,
    Resume { conversation_id: String },
    Fork { source_conversation_id: String },
}

impl AgyStart {
    pub fn from_session(start: &SessionStart) -> Result<Self, SessionError> {
        match start {
            SessionStart::New { .. } => Ok(Self::New),
            SessionStart::Resume { backend_id, .. } if !backend_id.trim().is_empty() => {
                Ok(Self::Resume {
                    conversation_id: backend_id.clone(),
                })
            }
            SessionStart::Resume { .. } => Err(SessionError::Setup(
                "An Antigravity session can resume only by its recorded conversation id, and none was recorded"
                    .to_string(),
            )),
            SessionStart::Fork {
                source_backend_id, ..
            } if !source_backend_id.trim().is_empty() => Ok(Self::Fork {
                source_conversation_id: source_backend_id.clone(),
            }),
            SessionStart::Fork { .. } => Err(SessionError::Setup(
                "An Antigravity session can fork only from a recorded conversation id, and none was recorded"
                    .to_string(),
            )),
            SessionStart::Snapshot {
                through: Some(_), ..
            } => Err(SessionError::Setup(
                "Antigravity cannot fork a conversation at a chosen turn".to_string(),
            )),
            SessionStart::Snapshot {
                source_backend_id, ..
            } if !source_backend_id.trim().is_empty() => Ok(Self::Fork {
                source_conversation_id: source_backend_id.clone(),
            }),
            SessionStart::Snapshot { .. } => Err(SessionError::Setup(
                "An Antigravity session can fork only from a recorded conversation id, and none was recorded"
                    .to_string(),
            )),
            SessionStart::Rewind { .. } => Err(SessionError::Setup(
                "Antigravity has no verified native rewind; replace the message with a new seeded conversation"
                    .to_string(),
            )),
        }
    }
}

pub fn resolve_acp_model(
    model: Option<&str>,
    effort: Option<&str>,
) -> Result<(String, Option<String>), SessionError> {
    let model = model.map(str::trim).unwrap_or_default();
    if model.is_empty() {
        return Err(SessionError::Setup(
            "No Antigravity model was selected for this session".to_string(),
        ));
    }
    if model.starts_with('-') || model.chars().any(char::is_whitespace) {
        return Err(SessionError::Setup(format!(
            "{model:?} is not an Antigravity model slug"
        )));
    }
    let effort = effort.map(str::trim).filter(|level| !level.is_empty());
    if let Some((spec, embedded)) = cairn_models_types::catalog::split_agy_slug(model) {
        let level = match effort {
            Some(requested) => {
                let normalized = requested.to_ascii_lowercase();
                let Some(&matched) = spec.efforts.iter().find(|&&known| known == normalized) else {
                    return Err(SessionError::Setup(format!(
                        "{} does not support reasoning effort {:?} (supported: {})",
                        spec.id,
                        requested,
                        spec.efforts.join(", ")
                    )));
                };
                matched
            }
            None => embedded.unwrap_or(spec.default_effort),
        };
        return Ok((spec.id.to_string(), Some(level.to_string())));
    }
    if let Some(requested) = effort {
        let normalized = requested.to_ascii_lowercase();
        if normalized.starts_with('-') || normalized.chars().any(char::is_whitespace) {
            return Err(SessionError::Setup(format!(
                "{requested:?} is not a valid Antigravity effort level"
            )));
        }
        return Ok((model.to_string(), Some(normalized)));
    }
    Ok((model.to_string(), None))
}

pub const LOGIN_STATUS_ARGS: &[&str] = &["login", "--status"];

pub fn status_email(success: bool, stdout: &str) -> Result<String, String> {
    let (email, method) = signed_in_identity(success, stdout)?;
    if method != "Google OAuth" {
        return Err(unverified_identity());
    }
    Ok(email)
}

// WHY: the link goes to the operator's browser, so only Google's own address counts, and
// only once agy has asked for the code.
pub fn sign_in_link(output: &str) -> Option<String> {
    let (before, _) = output.split_once("press Enter")?;
    before
        .lines()
        .map(str::trim)
        .find(|line| line.starts_with("https://accounts.google.com/"))
        .map(str::to_string)
}

pub fn login_identity(success: bool, stdout: &str) -> Result<(String, Option<&str>), String> {
    use cairn_models_types::subscription::{resolve, PlanResolution, SubscriptionProvider};

    let (email, plan) = signed_in_identity(success, stdout)?;
    let recognized = matches!(
        resolve(SubscriptionProvider::Agy, Some(plan), None),
        PlanResolution::Known(_) | PlanResolution::Ambiguous { .. }
    );
    Ok((email, recognized.then_some(plan)))
}

fn unverified_identity() -> String {
    "Antigravity did not confirm a signed-in email".to_string()
}

fn signed_in_identity(success: bool, stdout: &str) -> Result<(String, &str), String> {
    let unverified = unverified_identity;
    if !success {
        return Err(unverified());
    }
    let mut identities = stdout
        .lines()
        .filter_map(|line| line.trim().strip_prefix("Signed in as "));
    let identity = identities.next().ok_or_else(unverified)?;
    if identities.next().is_some() {
        return Err(unverified());
    }
    let (email, method) = identity
        .strip_suffix(").")
        .and_then(|identity| identity.rsplit_once(" ("))
        .ok_or_else(unverified)?;
    let email = email.trim();
    let (local, domain) = email.split_once('@').ok_or_else(unverified)?;
    if local.is_empty()
        || domain.is_empty()
        || domain.contains('@')
        || email.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(unverified());
    }
    Ok((email.to_lowercase(), method))
}

pub fn build_acp_args() -> Vec<String> {
    vec![
        "acp".to_string(),
        "--agent".to_string(),
        AGENT_NAME.to_string(),
        "--include-default-customizations=false".to_string(),
    ]
}

pub fn agent_file_name() -> String {
    format!("{AGENT_NAME}.md")
}

// WHY: the agy contract tests detect a quoted restart notice by "have been stopped due to",
// so this text must never contain those words.
pub const RESTART_NOTICE_GUIDANCE: &str = "\
## Antigravity restart notices

Cairn stops this session's agy process when the session is idle and starts a new one when work arrives. After that, agy may put a system notice beginning \"[Notice] All your\" ahead of the next message. It says your subagents or background tasks were stopped by a server restart, and asks you to check on them, resume your work, or restart them.

That notice is about agy's own subagents and background tasks. This session has none, because you have no agy tools that start them. Everything you started through Cairn (tasks, child issues, run batches, terminals, REPLs, waits) belongs to Cairn, keeps running across this restart, and reports to you as usual. When you see the notice, do not check on, restart or resend any Cairn work because of it, and do not mention it unless asked. Continue with the message that follows.";

pub fn agent_definition(instructions: &str) -> String {
    format!(
        "---\nname: {AGENT_NAME}\ndescription: A Cairn agent session. Every action goes through Cairn's MCP tools.\ntools: []\nmainAgent: true\nsubagent: false\n---\n{instructions}\n\n{RESTART_NOTICE_GUIDANCE}"
    )
}

pub fn tools_listed_files(
    residence: &str,
    launch_id: &str,
    servers: &McpServers,
) -> BTreeMap<String, PathBuf> {
    let dir = Path::new(residence).join(TOOLS_LISTED_DIR);
    servers
        .iter()
        .map(|server| {
            (
                server.name.clone(),
                dir.join(format!("{launch_id}-{}", server.name)),
            )
        })
        .collect()
}

pub fn residence_files(
    residence: &str,
    instructions: &str,
    servers: &McpServers,
    launch_env: &BTreeMap<String, String>,
    home: &AgyHome,
    working_dir: &str,
    tools_listed: &BTreeMap<String, PathBuf>,
) -> Result<Vec<PlacedFile>, SessionError> {
    if instructions.trim().is_empty() {
        return Err(SessionError::Setup(
            "An Antigravity session needs its instructions, and they were empty".to_string(),
        ));
    }
    let restored = BTreeMap::from([
        ("HOME".to_string(), home.runner_home.clone()),
        ("CAIRN_HOME".to_string(), home.cairn_home.clone()),
        (
            cairn_common::mcp_readiness::SESSION_CWD_ENV.to_string(),
            working_dir.to_string(),
        ),
    ]);
    let tools_listed = tools_listed
        .iter()
        .map(|(server, file)| (server.clone(), file.to_string_lossy().into_owned()))
        .collect();
    let mcp_config = servers
        .agy_mcp_config(launch_env, &restored, &tools_listed)
        .map_err(SessionError::Setup)?;
    let mcp_dir = Path::new(residence).join(MCP_CONFIG_DIR);
    Ok(vec![
        PlacedFile {
            dir: mcp_dir.join(AGENTS_DIR).to_string_lossy().into_owned(),
            name: agent_file_name(),
            contents: agent_definition(instructions),
        },
        PlacedFile {
            dir: mcp_dir.to_string_lossy().into_owned(),
            name: MCP_CONFIG_FILE.to_string(),
            contents: mcp_config,
        },
    ])
}

#[cfg(unix)]
pub fn create_isolated_home(account_id: uuid::Uuid) -> Result<PathBuf, String> {
    use std::os::unix::fs::DirBuilderExt;

    let home = cairn_common::paths::agy_profile_home(account_id);
    let root = home.parent().ok_or("Antigravity profile root is missing")?;
    let mut private_dir = std::fs::DirBuilder::new();
    private_dir.mode(0o700);
    match private_dir.create(root) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(format!("Could not create profile root: {error}")),
    }
    validate_private_dir(root)?;
    match private_dir.create(&home) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(format!(
                "Could not create Antigravity profile home: {error}"
            ))
        }
    }
    validate_private_dir(&home)?;
    Ok(home)
}

#[cfg(unix)]
pub use cairn_common::paths::resolve_agy_profile_home as resolve_isolated_home;
#[cfg(unix)]
use cairn_common::paths::validate_agy_profile_dir as validate_private_dir;

pub fn prepare_legacy_home(home: &Path, _login_home: Option<&Path>) -> Result<(), String> {
    std::fs::create_dir_all(home)
        .map_err(|error| format!("Could not create Antigravity's home {home:?}: {error}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700))
            .map_err(|error| format!("Could not secure Antigravity's home {home:?}: {error}"))?;
    }
    #[cfg(target_os = "macos")]
    {
        let os_home = _login_home.ok_or_else(|| {
            "Cairn could not determine this machine's home directory, whose login keychain Antigravity saves its sign-in to".to_string()
        })?;
        link_login_keychains(home, &os_home.join("Library").join("Keychains"))?;
    }
    Ok(())
}

// WHY: a private HOME without Library/Keychains leaves agy's token refresh nowhere to write,
// and macOS then shows a modal keychain dialog whose Reset To Defaults resets the login
// keychain.
#[cfg(target_os = "macos")]
pub fn link_login_keychains(home: &Path, keychains: &Path) -> Result<(), String> {
    let library = home.join("Library");
    std::fs::create_dir_all(&library)
        .map_err(|error| format!("Could not create {library:?}: {error}"))?;
    let library_lock = std::fs::File::open(&library)
        .map_err(|error| format!("Could not open {library:?}: {error}"))?;
    // WHY: macOS readlink can fail during a concurrent rename, even with atomic replacement.
    library_lock
        .lock()
        .map_err(|error| format!("Could not lock {library:?}: {error}"))?;
    let link = library.join("Keychains");
    match std::fs::symlink_metadata(&link) {
        Ok(meta) if meta.file_type().is_symlink() => {
            let current = std::fs::read_link(&link)
                .map_err(|error| format!("Could not read the link {link:?}: {error}"))?;
            if current == keychains {
                return Ok(());
            }
            let staged = tempfile::tempdir_in(&library)
                .map_err(|error| format!("Could not stage a replacement for {link:?}: {error}"))?;
            let replacement = staged.path().join("Keychains");
            std::os::unix::fs::symlink(keychains, &replacement)
                .and_then(|()| std::fs::rename(&replacement, &link))
                .map_err(|error| format!("Could not replace the link {link:?}: {error}"))?;
            return Ok(());
        }
        Ok(_) => {
            return Err(format!(
                "{link:?} exists and is not a link to the login keychains at {keychains:?}. Cairn will not delete it; move it aside so Antigravity can save its sign-in to the login keychain."
            ))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("Could not inspect {link:?}: {error}")),
    }
    match std::os::unix::fs::symlink(keychains, &link) {
        Ok(()) => Ok(()),
        Err(error)
            if error.kind() == std::io::ErrorKind::AlreadyExists
                && std::fs::read_link(&link).is_ok_and(|current| current == keychains) =>
        {
            Ok(())
        }
        Err(error) => Err(format!(
            "Could not link {link:?} to the login keychains at {keychains:?}: {error}"
        )),
    }
}

pub fn prepare_legacy_dirs(
    home: &Path,
    residence: &Path,
    login_home: Option<&Path>,
) -> Result<(), String> {
    prepare_legacy_home(home, login_home)?;
    prepare_residence(residence)
}

// WHY: agy reads rules, hooks, plugins, skills and servers under several names, so the folder is
// replaced whole rather than cleared of the ones Cairn knows. Its .git makes it a repository root,
// where agy stops looking in parent folders.
pub fn prepare_residence(residence: &Path) -> Result<(), String> {
    let root = residence
        .parent()
        .ok_or_else(|| format!("{residence:?} has no parent folder"))?;
    create_private_dir(root)?;
    remove_entry(residence)?;
    create_private_dir(residence)?;
    prepare_tools_listed_dir(residence)?;
    let git = residence.join(".git");
    for dir in [git.join("objects"), git.join("refs").join("heads")] {
        std::fs::create_dir_all(&dir)
            .map_err(|error| format!("Could not create {dir:?}: {error}"))?;
    }
    std::fs::write(git.join("HEAD"), "ref: refs/heads/main\n")
        .map_err(|error| format!("Could not write {git:?}/HEAD: {error}"))
}

fn remove_entry(path: &Path) -> Result<(), String> {
    let removed = match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(error) => Err(error),
    };
    match removed {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("Could not replace {path:?}: {error}"))
        }
        _ => Ok(()),
    }
}

fn create_private_dir(path: &Path) -> Result<(), String> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => {
            return Err(format!(
                "{path:?} must be a folder and not a link, because Antigravity starts there"
            ))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => std::fs::create_dir_all(path)
            .map_err(|error| format!("Could not create {path:?}: {error}"))?,
        Err(error) => return Err(format!("Could not inspect {path:?}: {error}")),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .map_err(|error| format!("Could not secure {path:?}: {error}"))?;
    }
    Ok(())
}

pub fn prepare_tools_listed_dir(residence: &Path) -> Result<(), String> {
    let dir = residence.join(TOOLS_LISTED_DIR);
    match std::fs::remove_dir_all(&dir) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("Could not empty {dir:?}: {error}")),
    }
    std::fs::create_dir_all(&dir).map_err(|error| format!("Could not create {dir:?}: {error}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))
            .map_err(|error| format!("Could not secure {dir:?}: {error}"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::mcp::McpServer;

    fn cairn() -> McpServers {
        McpServers::new(vec![McpServer::cairn_stdio(
            "/bin/cairn-cmd",
            BTreeMap::from([(
                "CAIRN_HOME_URI".to_string(),
                "cairn://p/x/1/1/b".to_string(),
            )]),
        )])
        .unwrap()
    }

    fn launch_env() -> BTreeMap<String, String> {
        BTreeMap::from([("CAIRN_RUN_ID".to_string(), "run-1".to_string())])
    }

    fn home() -> AgyHome {
        AgyHome {
            private: "/Users/o/.cairn/agy-home".to_string(),
            runner_home: "/Users/o".to_string(),
            cairn_home: "/Users/o/.cairn".to_string(),
        }
    }

    #[test]
    fn acp_args_launch_cairns_agent_without_default_customizations() {
        let args = build_acp_args();
        assert_eq!(
            args,
            vec![
                "acp",
                "--agent",
                AGENT_NAME,
                "--include-default-customizations=false",
            ]
        );
    }

    #[test]
    fn session_starts_map_new_resume_and_fork_and_refuse_blank_ids() {
        assert_eq!(
            AgyStart::from_session(&SessionStart::New {
                session_id: "s".to_string(),
            })
            .unwrap(),
            AgyStart::New
        );
        assert_eq!(
            AgyStart::from_session(&SessionStart::Resume {
                session_id: "s".to_string(),
                backend_id: "43b217be-91bb-4a48-93f0-2f0ba1ae04f5".to_string(),
            })
            .unwrap(),
            AgyStart::Resume {
                conversation_id: "43b217be-91bb-4a48-93f0-2f0ba1ae04f5".to_string(),
            }
        );
        assert_eq!(
            AgyStart::from_session(&SessionStart::Fork {
                session_id: "s".to_string(),
                source_backend_id: "src-conv".to_string(),
            })
            .unwrap(),
            AgyStart::Fork {
                source_conversation_id: "src-conv".to_string(),
            }
        );
        assert!(AgyStart::from_session(&SessionStart::Resume {
            session_id: "s".to_string(),
            backend_id: " ".to_string(),
        })
        .is_err());
        assert!(AgyStart::from_session(&SessionStart::Fork {
            session_id: "s".to_string(),
            source_backend_id: "".to_string(),
        })
        .is_err());
    }

    #[test]
    fn resolve_acp_model_splits_families_and_legacy_slugs() {
        assert!(resolve_acp_model(None, None).is_err());
        assert!(resolve_acp_model(Some("  "), None).is_err());
        assert!(resolve_acp_model(Some("--agent"), None).is_err());
        assert!(resolve_acp_model(Some("gemini 4"), None).is_err());

        assert_eq!(
            resolve_acp_model(Some("gemini-4-neon"), Some("high")).unwrap(),
            ("gemini-4-neon".to_string(), Some("high".to_string()))
        );
        assert_eq!(
            resolve_acp_model(Some("gemini-4-neon"), None).unwrap(),
            ("gemini-4-neon".to_string(), Some("high".to_string()))
        );
        assert_eq!(
            resolve_acp_model(Some(" gemini-4-neon-xhigh "), None).unwrap(),
            ("gemini-4-neon".to_string(), Some("xhigh".to_string()))
        );
        assert_eq!(
            resolve_acp_model(Some("gemini-4-neon-xhigh"), Some("low")).unwrap(),
            ("gemini-4-neon".to_string(), Some("low".to_string()))
        );
        assert!(resolve_acp_model(Some("gemini-4-carbon"), Some("xhigh")).is_err());
        for (slug, effort) in [
            ("gemini-helium", "high"),
            ("gemini-helium-low", "low"),
            ("gemini-helium-medium", "medium"),
            ("gemini-helium-high", "high"),
            ("gemini-helium-xhigh", "xhigh"),
        ] {
            assert_eq!(
                resolve_acp_model(Some(slug), None).unwrap(),
                ("gemini-helium".to_string(), Some(effort.to_string())),
                "{slug}"
            );
        }
        assert_eq!(
            resolve_acp_model(Some("custom-gemini"), Some("high")).unwrap(),
            ("custom-gemini".to_string(), Some("high".to_string()))
        );
    }

    #[cfg(unix)]
    #[test]
    fn residence_holds_cairns_agent_and_the_cairn_server() {
        let instructions =
            "# Cairn\n\nYou are an agent. \u{3053}\u{3093}\n---\n## Project\n\nBuild carefully. END\u{2713}";
        let tools_listed = tools_listed_files("/scratch/run", "L", &cairn());
        let files = residence_files(
            "/scratch/run",
            instructions,
            &cairn(),
            &launch_env(),
            &home(),
            "/scratch/job",
            &tools_listed,
        )
        .unwrap();
        assert_eq!(files.len(), 2);
        assert!(files.iter().all(|file| file.name != "AGENTS.md"));

        assert_eq!(files[0].dir, "/scratch/run/.agents/agents");
        assert_eq!(files[0].name, "cairn-session.md");
        let (front, body) = files[0]
            .contents
            .strip_prefix("---\n")
            .and_then(|rest| rest.split_once("\n---\n"))
            .expect("front matter, then the body");
        assert_eq!(
            body.as_bytes(),
            format!("{instructions}\n\n{RESTART_NOTICE_GUIDANCE}").as_bytes()
        );
        assert!(!RESTART_NOTICE_GUIDANCE.contains("stopped due to"));
        let front: Vec<&str> = front.lines().collect();
        assert_eq!(front[0], "name: cairn-session");
        assert!(front[1].starts_with("description: "));
        assert!(!front[1]["description: ".len()..].contains(':'));
        assert_eq!(
            &front[2..],
            ["tools: []", "mainAgent: true", "subagent: false"]
        );

        assert_eq!(files[1].dir, "/scratch/run/.agents");
        assert_eq!(files[1].name, "mcp_config.json");
        let config: serde_json::Value = serde_json::from_str(&files[1].contents).unwrap();
        let cairn = &config["mcpServers"]["cairn"];
        assert_eq!(cairn["env"]["CAIRN_RUN_ID"], "run-1");
        assert_eq!(cairn["env"]["HOME"], "/Users/o");
        assert_eq!(cairn["env"]["CAIRN_HOME"], "/Users/o/.cairn");
        assert_eq!(
            cairn["env"][cairn_common::mcp_readiness::SESSION_CWD_ENV],
            "/scratch/job"
        );
        assert_eq!(
            cairn["env"][cairn_common::mcp_readiness::TOOLS_LISTED_FILE_ENV],
            "/scratch/run/.tools-listed/L-cairn"
        );
        assert_eq!(
            cairn["timeoutSeconds"],
            cairn_common::callback_contract::AGENT_MCP_TOOL_TIMEOUT.as_secs()
        );
        let eager: Vec<&str> = cairn["tools"]
            .as_object()
            .unwrap()
            .iter()
            .filter(|(_, tool)| tool["eager"] == true)
            .map(|(name, _)| name.as_str())
            .collect();
        assert_eq!(eager, crate::session::mcp::CAIRN_TOOLS);
    }

    #[test]
    fn empty_instructions_are_refused() {
        assert!(residence_files(
            "/scratch/run",
            " \n",
            &cairn(),
            &launch_env(),
            &home(),
            "/scratch/job",
            &BTreeMap::new()
        )
        .is_err());
    }

    #[cfg(unix)]
    #[test]
    fn login_status_verifies_one_normalized_email_without_alias_rewriting() {
        let valid = "Signed in as Person.Name+Tag@Example.test (Google OAuth).";
        assert_eq!(
            status_email(true, valid).unwrap(),
            "person.name+tag@example.test"
        );
        assert_eq!(login_identity(true, valid).unwrap().1, None);
        let paid = "Signed in as Person@Example.test (Google AI Ultra).";
        assert_eq!(
            login_identity(true, paid).unwrap(),
            ("person@example.test".to_string(), Some("Google AI Ultra"))
        );
        assert!(status_email(false, valid).is_err());
        assert!(status_email(true, "Signed in as someone (Google OAuth).").is_err());
        assert!(status_email(true, &format!("{valid}\n{valid}")).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn isolated_home_validation_rejects_symlinks_and_public_directories() {
        use std::os::unix::fs::{symlink, PermissionsExt};

        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("profile");
        std::fs::create_dir(&home).unwrap();
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(validate_private_dir(&home).is_err());
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(validate_private_dir(&home).is_ok());
        let link = root.path().join("link");
        symlink(&home, &link).unwrap();
        assert!(validate_private_dir(&link).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn prepared_dirs_are_private_bounded_and_replaced_whole() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("cairn home").join("agy-home");
        let sessions = root.path().join("sessions");
        let residence = sessions.join("job");
        let tools_listed = residence.join(TOOLS_LISTED_DIR);

        for _ in 0..2 {
            for leftover in [
                "AGENTS.md",
                ".agents/mcp_config.json",
                ".agents/hooks.json",
                "_agents/rules/old.md",
                ".gemini/config.json",
                ".tools-listed/earlier-cairn",
            ] {
                let path = residence.join(leftover);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, "left over").unwrap();
            }

            prepare_legacy_dirs(&home, &residence, Some(root.path())).unwrap();
            for dir in [&home, &sessions, &residence, &tools_listed] {
                let mode = std::fs::metadata(dir).unwrap().permissions().mode();
                assert_eq!(mode & 0o777, 0o700, "{}", dir.display());
            }
            assert_eq!(std::fs::read_dir(&tools_listed).unwrap().count(), 0);
            let mut held: Vec<_> = std::fs::read_dir(&residence)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            held.sort();
            assert_eq!(held, [".git", TOOLS_LISTED_DIR]);
            assert_eq!(
                std::fs::read_to_string(residence.join(".git/HEAD")).unwrap(),
                "ref: refs/heads/main\n"
            );
            assert!(residence.join(".git/objects").is_dir());
            assert!(residence.join(".git/refs/heads").is_dir());
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_link_never_stands_in_for_the_launch_folder() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let elsewhere = root.path().join("elsewhere");
        std::fs::create_dir_all(elsewhere.join("job")).unwrap();
        std::fs::write(elsewhere.join("job/kept"), "kept").unwrap();

        let sessions = root.path().join("sessions");
        std::fs::create_dir(&sessions).unwrap();
        symlink(elsewhere.join("job"), sessions.join("job")).unwrap();
        prepare_residence(&sessions.join("job")).unwrap();
        assert!(std::fs::symlink_metadata(sessions.join("job"))
            .unwrap()
            .is_dir());
        assert!(
            elsewhere.join("job/kept").exists(),
            "the target is untouched"
        );

        let linked_root = root.path().join("linked");
        symlink(&elsewhere, &linked_root).unwrap();
        let refused = prepare_residence(&linked_root.join("job")).unwrap_err();
        assert!(refused.contains("not a link"), "{refused}");
        assert!(elsewhere.join("job/kept").exists());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn the_private_home_links_the_login_keychains() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("agy-home");
        let real = root.path().join("user").join("Library").join("Keychains");
        std::fs::create_dir_all(&real).unwrap();
        let link = home.join("Library").join("Keychains");

        link_login_keychains(&home, &real).unwrap();
        assert_eq!(std::fs::read_link(&link).unwrap(), real);
        let created = std::fs::symlink_metadata(&link)
            .unwrap()
            .modified()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        link_login_keychains(&home, &real).unwrap();
        assert_eq!(std::fs::read_link(&link).unwrap(), real);
        assert_eq!(
            std::fs::symlink_metadata(&link)
                .unwrap()
                .modified()
                .unwrap(),
            created,
            "a correct link is left alone"
        );

        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(root.path().join("elsewhere"), &link).unwrap();
        link_login_keychains(&home, &real).unwrap();
        assert_eq!(std::fs::read_link(&link).unwrap(), real);

        std::fs::remove_file(&link).unwrap();
        std::fs::create_dir(&link).unwrap();
        std::fs::write(link.join("login.keychain-db"), "keep").unwrap();
        let refused = link_login_keychains(&home, &real).unwrap_err();
        assert!(refused.contains("will not delete"), "{refused}");
        assert_eq!(
            std::fs::read_to_string(link.join("login.keychain-db")).unwrap(),
            "keep"
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn prepared_home_links_the_explicit_login_home() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("agy-home");
        let login_home = root.path().join("login");
        assert_ne!(
            cairn_common::paths::os_home_dir().as_deref(),
            Some(login_home.as_path())
        );
        prepare_legacy_home(&home, Some(&login_home)).unwrap();
        assert_eq!(
            std::fs::read_link(home.join("Library/Keychains")).unwrap(),
            login_home.join("Library/Keychains")
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn concurrent_legacy_home_repairs_keep_the_link_present() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("agy-home");
        let library = home.join("Library");
        let link = library.join("Keychains");
        let target = root.path().join("login/Library/Keychains");
        std::fs::create_dir_all(&library).unwrap();
        std::os::unix::fs::symlink(root.path().join("wrong"), &link).unwrap();
        let barrier = std::sync::Barrier::new(17);
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..16)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        link_login_keychains(&home, &target).unwrap();
                    })
                })
                .collect();
            barrier.wait();
            while workers.iter().any(|worker| !worker.is_finished()) {
                assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
            }
            for worker in workers {
                worker.join().unwrap();
            }
        });
        assert_eq!(std::fs::read_link(link).unwrap(), target);
        assert_eq!(std::fs::read_dir(library).unwrap().count(), 1);
    }
}
