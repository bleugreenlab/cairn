//! What one `agy` process is started with, and the files it reads.
//!
//! ```text
//! HOME=<private agy home> agy --input-format stream-json --output-format stream-json \
//!     --agent cairn-session --model <selected slug> --settings <permissions> \
//!     [--conversation <id>]
//! ```
//!
//! agy still runs its own agent loop: it plans, calls the model, executes
//! tools and iterates (tenet 1472). Cairn chooses which agent definition that
//! loop runs and what is in it.
//!
//! What a launch never carries, each for a measured reason:
//!
//! - `--print-timeout`: when it fires the CLI reports `SUCCESS` with a
//!   partial response while a tool still runs. Cairn's own watchdog bounds a
//!   turn instead.
//! - `--dangerously-skip-permissions`: it switches the process to
//!   `always-proceed`, approving every native tool. Permission is the deny
//!   and allow rules below, under the default `request-review` mode, which
//!   `init` reports and the session checks.
//! - `--continue` or a most-recent resume: a conversation resumes only by the
//!   exact id Cairn recorded.
//! - A default model: the selected slug passes through unchanged, and no
//!   selection is an error rather than a quiet choice.
//!
//! # The custom agent
//!
//! Every launch runs [`AGENT_NAME`], an agent definition Cairn writes into the
//! residence ([`agent_definition`]): `tools: []` and Cairn's whole assembled
//! instructions as its Markdown body. Measured on agy 1.5.21, that body
//! replaces agy's own identity and instruction prompt, arrives untruncated
//! (55,837 bytes checked, with no ceiling found), survives a cross-process
//! resume, and removes every native tool declaration. agy still injects four
//! helpers of its own beside the eager MCP tools (`call_mcp_tool`,
//! `list_resources`, `read_resource`, `manage_task`); whether they can be
//! removed is unknown. `tools` takes only native registry names, so it stays
//! empty rather than naming a guess (`call_mcp_tool` there fails to start).
//! The always-on rules file (`AGENTS.md`) is not used: agy cuts each rules
//! file at 24,000 bytes, which Cairn's instructions exceed. `init.tools`
//! keeps listing the default inventory under a custom agent and is no
//! evidence of what the model is shown.
//!
//! Billing for a custom-agent launch is unmeasured; the operator accepted
//! that in adopting this route.
//!
//! # Permissions
//!
//! Every launch, new or resumed, carries the same per-invocation settings:
//! seven deny rules covering native shell, file, and URL access, and one
//! allow rule per attached MCP server (Cairn attaches only `cairn`, so
//! `mcp(cairn/*)`). With `tools: []` the native tools they cover are not
//! declared at all; the denies stay as defence in depth. Deny beats allow,
//! however specific the allow (measured), so no narrow native read is
//! carved out for agy's own spill files.
//!
//! # Files and directories
//!
//! [`residence_files`] are written whole on every launch, new or resumed, so
//! nothing is ever appended twice: the agent definition under
//! `.agents/agents/`, and the MCP config `.agents/mcp_config.json`. They
//! belong in the session's own residence directory, never in a checkout.
//! [`prepare_dirs`] runs first on the host: it secures the private agy home,
//! gives the residence its own Git root so agy stops its walk up the parent
//! directories for rules there, and removes the rules file earlier launches
//! wrote.

use std::collections::BTreeMap;
use std::path::Path;

use crate::interface::session::{AgyHome, PlacedFile, SessionError, SessionStart};
use crate::session::mcp::McpServers;

/// Native actions every launch denies.
pub const DENY_RULES: [&str; 7] = [
    "command(*)",
    "unsandboxed(*)",
    "write_file(*)",
    "read_file(*)",
    "read_url(*)",
    "execute_url(*)",
    "download_url(*)",
];

/// The custom agent every launch runs (`--agent`).
pub const AGENT_NAME: &str = "cairn-session";
/// The directory, under the working directory, holding [`MCP_CONFIG_FILE`]
/// and [`AGENTS_DIR`].
pub const MCP_CONFIG_DIR: &str = ".agents";
pub const MCP_CONFIG_FILE: &str = "mcp_config.json";
/// The directory, under [`MCP_CONFIG_DIR`], agy reads agent definitions from.
pub const AGENTS_DIR: &str = "agents";
/// The always-on rules file earlier launches wrote Cairn's instructions to.
/// A residence is reused across launches, so [`prepare_dirs`] removes it:
/// left in place, it would hand the model a truncated second copy.
pub const RETIRED_RULES_FILE: &str = "AGENTS.md";

/// How the process opens its conversation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgyStart {
    /// A new conversation. agy mints its id and reports it in `init`; there
    /// is no flag to choose it.
    New,
    /// The conversation with exactly this id.
    Resume { conversation_id: String },
}

impl AgyStart {
    /// The start a [`SessionStart`] asks for. agy cannot fork a conversation,
    /// so a fork is refused rather than run as something else.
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
            SessionStart::Fork { .. } => Err(SessionError::Setup(
                "Antigravity cannot fork a conversation".to_string(),
            )),
        }
    }
}

/// Resolve a session's `(model, effort)` into the exact `--model` slug (and
/// optional `--effort` flag for non-family custom slugs) that headless `agy`
/// accepts.
///
/// For declared Gemini 4 families (`gemini-4-neon`, `gemini-4-carbon`,
/// `gemini-4-hydrogen`), effort is validated against that family's scale and
/// composed into `<family>-<effort>` (defaulting to the family's default effort
/// when omitted). Legacy suffixed slugs such as `gemini-4-neon-high` continue
/// to work: an explicit `effort` overrides the suffix, and `None` keeps it.
/// A missing or malformed selection is an error, never a reason to pick one.
pub fn resolve_launch_model(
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
        return Ok((format!("{}-{level}", spec.id), None));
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

/// The model a launch runs when no separate effort is given. A missing or
/// malformed selection is an error, never a reason to pick one.
pub fn selected_model(model: Option<&str>) -> Result<String, SessionError> {
    resolve_launch_model(model, None).map(|(slug, _)| slug)
}

/// The `--settings` value: the deny rules and an allow rule for each attached
/// server.
pub fn permission_settings(servers: &McpServers) -> String {
    let allow: Vec<String> = servers
        .iter()
        .map(|server| format!("mcp({}/*)", server.name))
        .collect();
    serde_json::json!({"permissions": {"deny": DENY_RULES, "allow": allow}}).to_string()
}

/// The arguments for one process.
pub fn build_agy_args(model: &str, start: &AgyStart, settings: &str) -> Vec<String> {
    build_agy_args_with_effort(model, None, start, settings)
}

/// The arguments for one process, including `--effort` when the effort was not
/// already encoded into `model`.
pub fn build_agy_args_with_effort(
    model: &str,
    effort: Option<&str>,
    start: &AgyStart,
    settings: &str,
) -> Vec<String> {
    let mut args = vec![
        "--input-format".to_string(),
        "stream-json".to_string(),
        "--output-format".to_string(),
        "stream-json".to_string(),
        "--agent".to_string(),
        AGENT_NAME.to_string(),
        "--model".to_string(),
        model.to_string(),
        "--settings".to_string(),
        settings.to_string(),
    ];
    if let Some(level) = effort {
        args.push("--effort".to_string());
        args.push(level.to_string());
    }
    if let AgyStart::Resume { conversation_id } = start {
        args.push("--conversation".to_string());
        args.push(conversation_id.clone());
    }
    args
}

/// The agent definition file [`AGENT_NAME`] is read from.
pub fn agent_file_name() -> String {
    format!("{AGENT_NAME}.md")
}

/// The definition of [`AGENT_NAME`]: front matter declaring it agy's main
/// agent with no native tools, then `instructions`, unchanged, as its body.
/// The body starts right after the closing `---` line and runs to the end of
/// the file, so it is the instructions byte for byte.
pub fn agent_definition(instructions: &str) -> String {
    format!(
        "---\nname: {AGENT_NAME}\ndescription: A Cairn agent session. Every action goes through Cairn's MCP tools.\ntools: []\nmainAgent: true\nsubagent: false\n---\n{instructions}"
    )
}

/// The files placed in `residence` before the process starts: the agent
/// definition carrying the assembled instructions, and the MCP config, whose
/// stdio servers get back the runner's `HOME` and Cairn home from `home`.
/// Empty instructions are refused: a session without Cairn's instructions
/// must not start.
pub fn residence_files(
    residence: &str,
    instructions: &str,
    servers: &McpServers,
    launch_env: &BTreeMap<String, String>,
    home: &AgyHome,
) -> Result<Vec<PlacedFile>, SessionError> {
    if instructions.trim().is_empty() {
        return Err(SessionError::Setup(
            "An Antigravity session needs its instructions, and they were empty".to_string(),
        ));
    }
    let restored = BTreeMap::from([
        ("HOME".to_string(), home.runner_home.clone()),
        ("CAIRN_HOME".to_string(), home.cairn_home.clone()),
    ]);
    let mcp_config = servers
        .agy_mcp_config(launch_env, &restored)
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

/// Make the private agy `home` exist, readable only by its owner. It holds
/// agy's configuration and conversations, so it is created once and never
/// moved, rebuilt or cleaned up by Cairn. On macOS it also gets
/// [`link_login_keychains`].
pub fn prepare_private_home(home: &Path) -> Result<(), String> {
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
        let os_home = cairn_common::paths::os_home_dir().ok_or_else(|| {
            "Cairn could not determine this machine's home directory, whose login keychain Antigravity saves its sign-in to".to_string()
        })?;
        link_login_keychains(home, &os_home.join("Library").join("Keychains"))?;
    }
    Ok(())
}

/// Make `<home>/Library/Keychains` a link to the user's real `keychains`
/// directory. macOS resolves the default keychain under
/// `$HOME/Library/Keychains`; under a private `HOME` with none there, reads
/// still find the login keychain through the search list, but agy's token
/// refresh has nowhere to write and macOS raises its modal "A keychain cannot
/// be found to store" dialog, whose Reset To Defaults would reset the login
/// keychain. A correct link is left alone and a wrong one replaced; anything
/// that is not a link is refused, never deleted.
#[cfg(target_os = "macos")]
pub fn link_login_keychains(home: &Path, keychains: &Path) -> Result<(), String> {
    let library = home.join("Library");
    std::fs::create_dir_all(&library)
        .map_err(|error| format!("Could not create {library:?}: {error}"))?;
    let link = library.join("Keychains");
    match std::fs::symlink_metadata(&link) {
        Ok(meta) if meta.file_type().is_symlink() => {
            let current = std::fs::read_link(&link)
                .map_err(|error| format!("Could not read the link {link:?}: {error}"))?;
            if current == keychains {
                return Ok(());
            }
            std::fs::remove_file(&link)
                .map_err(|error| format!("Could not replace the link {link:?}: {error}"))?;
        }
        Ok(_) => {
            return Err(format!(
                "{link:?} exists and is not a link to the login keychains at {keychains:?}. Cairn will not delete it; move it aside so Antigravity can save its sign-in to the login keychain."
            ))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("Could not inspect {link:?}: {error}")),
    }
    std::os::unix::fs::symlink(keychains, &link).map_err(|error| {
        format!("Could not link {link:?} to the login keychains at {keychains:?}: {error}")
    })
}

/// Prepare the directories a process needs before its files are placed:
///
/// - the private `home` ([`prepare_private_home`]);
/// - a Git root of the `residence`'s own. agy reads every `AGENTS.md` from
///   its working directory up to the enclosing repository's root, and a
///   residence sits inside Cairn's home, itself a repository whose
///   `AGENTS.md` would load a second time (measured). An existing `.git` is
///   left as it is. This is the residence's own directory, never a checkout;
///   nothing is ever committed to it;
/// - the removal of [`RETIRED_RULES_FILE`], which only earlier launches put
///   in this Cairn-owned directory.
pub fn prepare_dirs(home: &Path, residence: &Path) -> Result<(), String> {
    prepare_private_home(home)?;
    let git = residence.join(".git");
    if !git.exists() {
        for dir in [git.join("objects"), git.join("refs").join("heads")] {
            std::fs::create_dir_all(&dir)
                .map_err(|error| format!("Could not create {dir:?}: {error}"))?;
        }
        std::fs::write(git.join("HEAD"), "ref: refs/heads/main\n")
            .map_err(|error| format!("Could not write {git:?}/HEAD: {error}"))?;
    }
    let retired = residence.join(RETIRED_RULES_FILE);
    match std::fs::remove_file(&retired) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("Could not remove {retired:?}: {error}")),
    }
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

    fn flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
        let index = args.iter().position(|arg| arg == flag)?;
        args.get(index + 1).map(String::as_str)
    }

    const NEON: [&str; 4] = [
        "gemini-4-neon-low",
        "gemini-4-neon-medium",
        "gemini-4-neon-high",
        "gemini-4-neon-xhigh",
    ];

    #[test]
    fn every_neon_level_reaches_agy_unchanged_on_new_and_resume() {
        let settings = permission_settings(&cairn());
        let starts = [
            AgyStart::New,
            AgyStart::Resume {
                conversation_id: "43b217be-91bb-4a48-93f0-2f0ba1ae04f5".to_string(),
            },
        ];
        for slug in NEON {
            for start in &starts {
                let model = selected_model(Some(slug)).unwrap();
                let args = build_agy_args(&model, start, &settings);
                assert_eq!(flag_value(&args, "--model"), Some(slug));
                assert_eq!(args.iter().filter(|arg| *arg == "--model").count(), 1);
            }
        }
    }

    #[test]
    fn every_launch_runs_cairns_agent_and_no_timeout_blanket_approval_or_recency_resume() {
        let settings = permission_settings(&cairn());
        for start in [
            AgyStart::New,
            AgyStart::Resume {
                conversation_id: "c".to_string(),
            },
        ] {
            let args = build_agy_args("gemini-4-neon-high", &start, &settings);
            for forbidden in [
                "--print-timeout",
                "--dangerously-skip-permissions",
                "--continue",
                "-p",
                "--print",
            ] {
                assert!(
                    !args.iter().any(|arg| arg == forbidden),
                    "{forbidden} in {args:?}"
                );
            }
            assert_eq!(flag_value(&args, "--input-format"), Some("stream-json"));
            assert_eq!(flag_value(&args, "--output-format"), Some("stream-json"));
            assert_eq!(flag_value(&args, "--agent"), Some(AGENT_NAME));
            assert_eq!(args.iter().filter(|arg| *arg == "--agent").count(), 1);
        }
    }

    #[test]
    fn resume_names_exactly_the_recorded_conversation() {
        let start = AgyStart::from_session(&SessionStart::Resume {
            session_id: "cairn-session".to_string(),
            backend_id: "43b217be-91bb-4a48-93f0-2f0ba1ae04f5".to_string(),
        })
        .unwrap();
        let args = build_agy_args("gemini-4-neon-low", &start, "{}");
        assert_eq!(
            flag_value(&args, "--conversation"),
            Some("43b217be-91bb-4a48-93f0-2f0ba1ae04f5")
        );
        let new = AgyStart::from_session(&SessionStart::New {
            session_id: "cairn-session".to_string(),
        })
        .unwrap();
        assert!(!build_agy_args("m", &new, "{}").contains(&"--conversation".to_string()));
    }

    #[test]
    fn fork_and_an_unrecorded_resume_are_refused() {
        assert!(AgyStart::from_session(&SessionStart::Fork {
            session_id: "s".to_string(),
            source_backend_id: "c".to_string(),
        })
        .is_err());
        assert!(AgyStart::from_session(&SessionStart::Resume {
            session_id: "s".to_string(),
            backend_id: " ".to_string(),
        })
        .is_err());
    }

    #[test]
    fn no_selection_is_an_error_not_a_default() {
        assert!(selected_model(None).is_err());
        assert!(selected_model(Some("  ")).is_err());
        assert!(selected_model(Some("--agent")).is_err());
        assert!(selected_model(Some("gemini 4")).is_err());
        assert_eq!(
            selected_model(Some(" gemini-4-neon-xhigh ")).unwrap(),
            "gemini-4-neon-xhigh"
        );
    }

    #[test]
    fn settings_deny_the_seven_native_actions_and_allow_only_cairn() {
        let settings: serde_json::Value =
            serde_json::from_str(&permission_settings(&cairn())).unwrap();
        assert_eq!(
            settings,
            serde_json::json!({"permissions": {
                "deny": ["command(*)", "unsandboxed(*)", "write_file(*)", "read_file(*)",
                         "read_url(*)", "execute_url(*)", "download_url(*)"],
                "allow": ["mcp(cairn/*)"],
            }})
        );
    }

    #[cfg(unix)]
    #[test]
    fn residence_holds_cairns_agent_and_the_cairn_server() {
        // Unicode, a `---` line inside the text, and a final byte with no
        // newline: the body is still the instructions exactly.
        let instructions =
            "# Cairn\n\nYou are an agent. \u{3053}\u{3093}\n---\n## Project\n\nBuild carefully. END\u{2713}";
        let files = residence_files(
            "/scratch/run",
            instructions,
            &cairn(),
            &launch_env(),
            &home(),
        )
        .unwrap();
        assert_eq!(files.len(), 2);
        assert!(files.iter().all(|file| file.name != RETIRED_RULES_FILE));

        assert_eq!(files[0].dir, "/scratch/run/.agents/agents");
        assert_eq!(files[0].name, "cairn-session.md");
        let (front, body) = files[0]
            .contents
            .strip_prefix("---\n")
            .and_then(|rest| rest.split_once("\n---\n"))
            .expect("front matter, then the body");
        assert_eq!(body.as_bytes(), instructions.as_bytes());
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
        assert!(residence_files("/scratch/run", " \n", &cairn(), &launch_env(), &home()).is_err());
    }

    /// A residence reused across launches: the private home is owner-only,
    /// the residence is its own Git root, the retired rules file is gone, and
    /// a second preparation changes nothing.
    #[cfg(unix)]
    #[test]
    fn prepared_dirs_are_private_bounded_and_idempotent() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("cairn home").join("agy-home");
        let residence = root.path().join("run").join("agy");
        std::fs::create_dir_all(&residence).unwrap();
        std::fs::write(residence.join(RETIRED_RULES_FILE), "old prompt").unwrap();
        std::fs::write(residence.join("notes.md"), "kept").unwrap();

        for _ in 0..2 {
            prepare_dirs(&home, &residence).unwrap();
            let mode = std::fs::metadata(&home).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700);
            assert!(!residence.join(RETIRED_RULES_FILE).exists());
            assert_eq!(
                std::fs::read_to_string(residence.join(".git/HEAD")).unwrap(),
                "ref: refs/heads/main\n"
            );
            assert!(residence.join(".git/objects").is_dir());
            assert!(residence.join(".git/refs/heads").is_dir());
            assert_eq!(
                std::fs::read_to_string(residence.join("notes.md")).unwrap(),
                "kept"
            );
        }
    }

    /// The private home's `Library/Keychains` points at the real one: created,
    /// left alone when right, replaced when wrong, and never deleted when it is
    /// a real directory.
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

    /// Every preparation of the private home links it to the user's real
    /// login keychains.
    #[cfg(target_os = "macos")]
    #[test]
    fn prepared_home_links_the_os_homes_keychains() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("agy-home");
        prepare_private_home(&home).unwrap();
        let expected = cairn_common::paths::os_home_dir()
            .unwrap()
            .join("Library/Keychains");
        assert_eq!(
            std::fs::read_link(home.join("Library/Keychains")).unwrap(),
            expected
        );
    }
}
