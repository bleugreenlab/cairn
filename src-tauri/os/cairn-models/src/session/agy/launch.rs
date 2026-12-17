//! What one `agy acp` process is started with, and the files it reads.
//!
//! ```text
//! HOME=<private agy home> agy acp --agent cairn-session --include-default-customizations=false
//! ```
//!
//! agy still runs its own agent loop: it plans, calls the model, executes
//! tools and iterates (tenet 1472). Cairn chooses which agent definition that
//! loop runs and what is in it. Session lifecycle (`session/new`,
//! `session/resume`, `session/fork`), model and `thought_level` selection
//! (`session/set_config_option`), and turns (`session/prompt`,
//! `session/cancel`) all travel over ACP JSON-RPC 2.0 on stdio.
//!
//! # Single-layer containment under ACP
//!
//! Measured on agy 1.5.23, `agy acp` has no `--settings` flag and ignores
//! `permissions.deny` from settings files. Isolation therefore rests on:
//!
//! 1. The custom agent [`AGENT_NAME`] written into the residence
//!    ([`agent_definition`]) with `tools: []` and a Markdown body of Cairn's
//!    whole assembled instructions followed by [`RESTART_NOTICE_GUIDANCE`],
//!    removing native file/shell/URL tools at the declaration layer.
//! 2. `mode: default` with Cairn's ACP permission handler approving only
//!    `mcp_cairn_*` (or attached servers in tests) and denying everything else.
//! 3. The ACP isolation check in `bun run agy:contract`, run before every pin
//!    bump.
//!
//! # Files and directories
//!
//! [`residence_files`] are written whole on every launch, new, resumed, or
//! forked, so nothing is ever appended twice: the agent definition under
//! `.agents/agents/`, and the MCP config `.agents/mcp_config.json`. They
//! belong in the session's own residence directory, never in a checkout.
//! [`prepare_dirs`] runs first on the host: it secures the private agy home,
//! gives the residence its own Git root so agy stops its walk up the parent
//! directories for rules there, removes the rules file earlier launches
//! wrote, and empties [`TOOLS_LISTED_DIR`].
//!
//! # Tools-listed readiness
//!
//! Each attached server's entry names a file, fresh per launch, in
//! `cairn_common::mcp_readiness::TOOLS_LISTED_FILE_ENV`
//! ([`tools_listed_files`]). `cairn-cmd mcp` writes it once it has answered
//! `tools/list`, and the cold-start warm-up waits for every one of them
//! before Turn 1. The launch id in each name keeps a file an earlier process
//! in the same residence writes, even late, from counting for this one.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::interface::session::{AgyHome, PlacedFile, SessionError, SessionStart};
use crate::session::mcp::McpServers;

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
/// The directory, under the residence, holding each launch's tools-listed
/// readiness files.
pub const TOOLS_LISTED_DIR: &str = ".tools-listed";

/// How the ACP session opens its conversation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgyStart {
    /// `session/new`: agy mints a new session id.
    New,
    /// `session/resume`: reconnect to an existing conversation id (including
    /// conversations created under legacy headless stream-json) without
    /// replaying history.
    Resume { conversation_id: String },
    /// `session/fork`: cold-fork a new conversation from an existing source id.
    Fork { source_conversation_id: String },
}

impl AgyStart {
    /// Map a [`SessionStart`] to its ACP start mode, refusing blank ids.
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
            // No supported ACP operation is known to cut a conversation back;
            // a replaced message starts a new conversation seeded cold.
            SessionStart::Rewind { .. } => Err(SessionError::Setup(
                "Antigravity has no verified native rewind; replace the message with a new seeded conversation"
                    .to_string(),
            )),
        }
    }
}

/// Resolve a session's `(model, effort)` into ACP's separate `(base_model,
/// thought_level)` config values for `session/set_config_option`.
///
/// For declared Gemini 4 families (`gemini-4-neon`, `gemini-4-carbon`,
/// `gemini-4-hydrogen`), `effort` is validated against that family's scale and
/// defaults to `spec.default_effort` when omitted. Legacy suffixed slugs such
/// as `gemini-4-neon-high` are split via `split_agy_slug`: an explicit `effort`
/// overrides the embedded suffix, and `None` keeps it. Non-catalog custom model
/// slugs pass through after whitespace and leading-dash validation.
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

/// The CLI arguments for one `agy acp` process.
pub fn build_acp_args() -> Vec<String> {
    vec![
        "acp".to_string(),
        "--agent".to_string(),
        AGENT_NAME.to_string(),
        "--include-default-customizations=false".to_string(),
    ]
}

/// The agent definition file [`AGENT_NAME`] is read from.
pub fn agent_file_name() -> String {
    format!("{AGENT_NAME}.md")
}

/// The agy-only section that ends [`AGENT_NAME`]'s body, after Cairn's
/// instructions.
///
/// When a cold process resumes a conversation (`session/resume` after the
/// earlier process was killed; measured on agy 1.5.31, where `session/new`
/// and cold `session/fork` do not), agy itself puts a `system` message into
/// the model's context ahead of the next prompt. 1.5.31 sends `[Notice] All
/// your subagents and background tasks have been stopped due to server
/// restart. ... please check on status and restart as needed.` and also
/// carries a second template, `[Notice] All your background tasks have been
/// stopped due to server restart. Interrupted subagents are being resumed
/// automatically ...`. ACP never sends the notice to the client, so it never
/// reaches Cairn's transcript, and agy has no setting or flag that turns it
/// off, so the model is told
/// here what it means for a Cairn session: nothing, since `tools: []` leaves
/// it no agy subagents or background tasks, and Cairn's own work belongs to
/// Cairn. It lives in the agent file, not the shared prompt assembly, because
/// only agy sends the notice and the agent file is rewritten on every new,
/// resumed and forked launch. Which opens carry the notice is pinned by the
/// contract case `cold_open_restart_notice_is_agys_own`.
///
/// It never says the notice's own words `have been stopped due to`: the
/// contract cases detect a quoted notice by them.
pub const RESTART_NOTICE_GUIDANCE: &str = "\
## Antigravity restart notices

Cairn stops this session's agy process when the session is idle and starts a new one when work arrives. After that, agy may put a system notice beginning \"[Notice] All your\" ahead of the next message. It says your subagents or background tasks were stopped by a server restart, and asks you to check on them, resume your work, or restart them.

That notice is about agy's own subagents and background tasks. This session has none, because you have no agy tools that start them. Everything you started through Cairn (tasks, child issues, run batches, terminals, REPLs, waits) belongs to Cairn, keeps running across this restart, and reports to you as usual. When you see the notice, do not check on, restart or resend any Cairn work because of it, and do not mention it unless asked. Continue with the message that follows.";

/// The definition of [`AGENT_NAME`]: front matter declaring it agy's main
/// agent with no native tools, then its body, which starts right after the
/// closing `---` line and runs to the end of the file: `instructions` byte
/// for byte, a blank line, and [`RESTART_NOTICE_GUIDANCE`].
pub fn agent_definition(instructions: &str) -> String {
    format!(
        "---\nname: {AGENT_NAME}\ndescription: A Cairn agent session. Every action goes through Cairn's MCP tools.\ntools: []\nmainAgent: true\nsubagent: false\n---\n{instructions}\n\n{RESTART_NOTICE_GUIDANCE}"
    )
}

/// The files placed in `residence` before the process starts: the agent
/// definition carrying the assembled instructions, and the MCP config, whose
/// stdio servers get back the runner's `HOME` and Cairn home from `home`.
/// Empty instructions are refused: a session without Cairn's instructions
/// must not start.
/// The readiness file each of `servers` writes once it has answered
/// `tools/list` for the launch `launch_id`, by server name.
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
///   in this Cairn-owned directory;
/// - an empty [`TOOLS_LISTED_DIR`] ([`prepare_tools_listed_dir`]).
pub fn prepare_dirs(home: &Path, residence: &Path) -> Result<(), String> {
    prepare_private_home(home)?;
    prepare_tools_listed_dir(residence)?;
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

/// Empty the residence's [`TOOLS_LISTED_DIR`], creating it owner-only, so
/// the files earlier launches' servers wrote do not pile up. A launch never
/// relies on this for freshness: its files carry its own launch id.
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

        // Base family with explicit effort.
        assert_eq!(
            resolve_acp_model(Some("gemini-4-neon"), Some("high")).unwrap(),
            ("gemini-4-neon".to_string(), Some("high".to_string()))
        );
        // Base family with omitted effort defaults to spec.default_effort.
        assert_eq!(
            resolve_acp_model(Some("gemini-4-neon"), None).unwrap(),
            ("gemini-4-neon".to_string(), Some("high".to_string()))
        );
        // Legacy suffixed slug keeps embedded effort when explicit effort is None.
        assert_eq!(
            resolve_acp_model(Some(" gemini-4-neon-xhigh "), None).unwrap(),
            ("gemini-4-neon".to_string(), Some("xhigh".to_string()))
        );
        // Explicit effort overrides legacy suffix.
        assert_eq!(
            resolve_acp_model(Some("gemini-4-neon-xhigh"), Some("low")).unwrap(),
            ("gemini-4-neon".to_string(), Some("low".to_string()))
        );
        // Invalid effort for carbon is refused.
        assert!(resolve_acp_model(Some("gemini-4-carbon"), Some("xhigh")).is_err());
        // Non-catalog custom model passes through.
        assert_eq!(
            resolve_acp_model(Some("custom-gemini"), Some("high")).unwrap(),
            ("custom-gemini".to_string(), Some("high".to_string()))
        );
    }

    #[cfg(unix)]
    #[test]
    fn residence_holds_cairns_agent_and_the_cairn_server() {
        // Unicode, a `---` line inside the text, and a final byte with no
        // newline: the body is still the instructions exactly, then the
        // restart-notice section.
        let instructions =
            "# Cairn\n\nYou are an agent. \u{3053}\u{3093}\n---\n## Project\n\nBuild carefully. END\u{2713}";
        let tools_listed = tools_listed_files("/scratch/run", "L", &cairn());
        let files = residence_files(
            "/scratch/run",
            instructions,
            &cairn(),
            &launch_env(),
            &home(),
            &tools_listed,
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
            &BTreeMap::new()
        )
        .is_err());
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
        let tools_listed = residence.join(TOOLS_LISTED_DIR);
        std::fs::create_dir_all(&tools_listed).unwrap();
        std::fs::write(tools_listed.join("earlier-cairn"), "").unwrap();

        for _ in 0..2 {
            prepare_dirs(&home, &residence).unwrap();
            let mode = std::fs::metadata(&home).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700);
            let mode = std::fs::metadata(&tools_listed)
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o700);
            assert_eq!(std::fs::read_dir(&tools_listed).unwrap().count(), 0);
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
