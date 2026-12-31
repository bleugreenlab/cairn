use super::*;
use std::os::unix::fs::PermissionsExt;

pub(super) const TAINT: &[&str] = &[
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_GENAI_USE_VERTEXAI",
    "GOOGLE_CLOUD_PROJECT",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "XDG_CACHE_HOME",
    "CLOUDSDK_CONFIG",
];

const CLI: &str = r#"#!/bin/sh
printf '%s\n' "$HOME" > spawned
[ "$*" = 'acp --agent cairn-session --include-default-customizations=false' ] || exit 11
[ "$AGY_CLI_DISABLE_AUTO_UPDATE" = true ] || exit 12
[ -z "${GEMINI_API_KEY+x}${GOOGLE_API_KEY+x}${GOOGLE_APPLICATION_CREDENTIALS+x}${GOOGLE_GENAI_USE_VERTEXAI+x}${GOOGLE_CLOUD_PROJECT+x}${XDG_CONFIG_HOME+x}${XDG_DATA_HOME+x}${XDG_STATE_HOME+x}${XDG_CACHE_HOME+x}${CLOUDSDK_CONFIG+x}" ] || exit 13
IFS= read -r conversation < "$HOME/conversation" || exit 14
[ "${AGY_CLI_FORCE_FILE_TOKEN_STORAGE:-keyring}" = "$(cat "$HOME/storage")" ] || exit 16
while IFS= read -r frame; do
    id=${frame#*'"id":'}
    id=${id%%[!0-9]*}
    case "$frame" in
        *'"method":"initialize"'*|*'"method":"session/set_config_option"'*)
            result='{}' ;;
        *'"method":"session/new"'*)
            result=$(printf '{"sessionId":"%s"}' "$conversation") ;;
        *) exit 15 ;;
    esac
    printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$result"
done
"#;

#[test]
fn isolated_home_contract() {
    let root = tempfile::tempdir().unwrap();
    let binary = root.path().join("fake-agy");
    std::fs::write(&binary, CLI).unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let runner_home = root.path().join("runner");
    let cairn_home = root.path().join("cairn");

    for (number, refuse) in [(1, false), (2, false), (3, true)] {
        let account_id = format!("acc_00000000-0000-4000-8000-{number:012}");
        let private = cairn_home.join(&account_id);
        let conversation = format!("fake-conversation-{number}");
        std::fs::create_dir_all(&private).unwrap();
        std::fs::write(private.join("conversation"), format!("{conversation}\n")).unwrap();
        let storage = if cfg!(target_os = "linux") {
            "true"
        } else {
            "keyring"
        };
        std::fs::write(private.join("storage"), storage).unwrap();
        let cwd = root.path().join(format!("residence-{number}"));
        let home = AgyHome {
            private: private.to_str().unwrap().into(),
            runner_home: runner_home.to_str().unwrap().into(),
            cairn_home: cairn_home.to_str().unwrap().into(),
        };
        let host = ContractHost {
            binary: binary.clone(),
            signed_out: false,
            login_home: PathBuf::new(),
            launch_rule: None,
            transcript: root.path().join(format!("frames-{number}.jsonl")),
            input: Arc::new(Mutex::new(None)),
            inherited_home: None,
            tool_timeouts: BTreeMap::new(),
            isolated: Some(FakeIsolation {
                account_id: account_id.clone(),
                home: home.private.clone(),
                refuse,
            }),
        };
        let spec = SessionSpec {
            start: SessionStart::New {
                session_id: format!("fixture-{number}"),
            },
            model: Some("gemini-4-neon".into()),
            effort: None,
            approval: ApprovalMode::Ask,
            output_schema: None,
            cwd: cwd.to_str().unwrap().into(),
            env: BTreeMap::from([
                ("CAIRN_RUN_ID".into(), "fixture-run".into()),
                ("CAIRN_MCP_SECRET".into(), "synthetic-placeholder".into()),
            ]),
            mcp: Some(
                McpServers::new(vec![McpServer::cairn_stdio("/fake/cairn", BTreeMap::new())])
                    .unwrap(),
            ),
            secrets: SecretEnv::new(),
            account_id: Some(account_id.clone()),
            provider: ProviderSpec::Agy(AgySpec {
                instructions: "Fixture instructions".into(),
                home,
                working_dir: "/fixture/job".into(),
                credential_access: cairn_models::accounts::CredentialAccess::PromptAllowed,
            }),
        };
        let result = AgyCli.open(&host, spec);
        if refuse {
            assert!(
                matches!(result, Err(SessionError::Setup(message)) if message == "fixture unlock refused")
            );
            assert!(!cwd.join("spawned").exists());
            assert!(!cwd.join(".agents").exists());
        } else {
            let launched = result.unwrap();
            assert_eq!(
                launched.facts.account_id.as_deref(),
                Some(account_id.as_str())
            );
            let session = AcpSession::from_launched(launched).unwrap();
            assert_eq!(session.conversation_id, conversation);
            assert_eq!(
                std::fs::read_to_string(cwd.join("spawned"))
                    .unwrap()
                    .trim_end(),
                private.to_str().unwrap()
            );
            let config: Value = serde_json::from_slice(
                &std::fs::read(cwd.join(".agents/mcp_config.json")).unwrap(),
            )
            .unwrap();
            let env = &config["mcpServers"]["cairn"]["env"];
            assert_eq!(env["HOME"], runner_home.to_str().unwrap());
            assert_eq!(env["CAIRN_HOME"], cairn_home.to_str().unwrap());
            assert_eq!(
                env[cairn_common::mcp_readiness::SESSION_CWD_ENV],
                "/fixture/job"
            );
        }
    }
}
