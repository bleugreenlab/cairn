use serde_json::Value;
use std::env;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;

pub(crate) fn preflight(agent: &str) -> Result<(), String> {
    let registration = Registration::new(agent)?;
    path_str(&registration.executable)?;
    registration.owned_entry()?;
    registration.run("check MCP support", &["mcp", "add", "--help"], None)
}

pub(crate) fn install(agent: &str, key_file: &Path) -> Result<(), String> {
    Registration::new(agent)?.install(key_file)
}

pub(crate) fn uninstall(agent: &str) -> Result<(), String> {
    Registration::new(agent)?.uninstall()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Provider {
    Claude,
    Codex,
    Agy,
}

impl Provider {
    fn parse(agent: &str) -> Result<Self, String> {
        match agent {
            "claude" => Ok(Self::Claude),
            "codex" => Ok(Self::Codex),
            "agy" => Ok(Self::Agy),
            _ => Err(format!("Unsupported MCP registration provider: {agent}")),
        }
    }

    fn binary(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Agy => "agy",
        }
    }

    fn config_path(self, home: &Path) -> PathBuf {
        match self {
            Self::Claude => env::var_os("CLAUDE_CONFIG_DIR")
                .filter(|dir| !dir.is_empty())
                .map_or_else(|| home.to_path_buf(), PathBuf::from)
                .join(".claude.json"),
            Self::Codex => env::var_os("CODEX_HOME")
                .filter(|dir| !dir.is_empty())
                .map_or_else(|| home.join(".codex"), PathBuf::from)
                .join("config.toml"),
            Self::Agy => home.join(".gemini/config/mcp_config.json"),
        }
    }

    fn read_entry(self, path: &Path) -> Result<Option<Value>, String> {
        let malformed = || {
            format!(
                "Invalid {} MCP configuration: {}",
                self.binary(),
                path.display()
            )
        };
        let content = match fs::read_to_string(path) {
            Ok(content) => content,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(format!("Cannot read {}: {err}", path.display())),
        };
        let (root, table) = if self == Self::Codex {
            let config: toml::Table = toml::from_str(&content).map_err(|_| malformed())?;
            (
                serde_json::to_value(config).map_err(|_| malformed())?,
                "mcp_servers",
            )
        } else {
            (
                serde_json::from_str(&content).map_err(|_| malformed())?,
                "mcpServers",
            )
        };
        let root = root.as_object().ok_or_else(malformed)?;
        match root.get(table) {
            None => Ok(None),
            Some(servers) => Ok(servers
                .as_object()
                .ok_or_else(malformed)?
                .get("cairn")
                .cloned()),
        }
    }
}

struct Registration {
    provider: Provider,
    program: OsString,
    #[cfg(test)]
    environment: Vec<(&'static str, OsString)>,
    config: PathBuf,
    executable: PathBuf,
    key_dir: PathBuf,
}

impl Registration {
    fn new(agent: &str) -> Result<Self, String> {
        let provider = Provider::parse(agent)?;
        let home = env::home_dir()
            .filter(|path| path.is_absolute())
            .ok_or_else(|| "Cannot resolve the provider user home".to_string())?;
        let executable = env::current_exe()
            .map_err(|err| format!("Cannot resolve the Cairn executable: {err}"))?;
        Ok(Self {
            provider,
            program: provider.binary().into(),
            #[cfg(test)]
            environment: Vec::new(),
            config: provider.config_path(&home),
            key_dir: cairn_common::paths::cairn_home().join("clients"),
            executable,
        })
    }

    fn run(&self, action: &str, args: &[&str], input: Option<&[u8]>) -> Result<(), String> {
        let binary = self.provider.binary();
        let mut command = cairn_common::spawn::command(&self.program);
        #[cfg(test)]
        command.envs(self.environment.iter().map(|(key, value)| (*key, value)));
        let mut child = command
            .args(args)
            .env_remove("CAIRN_MCP_SECRET")
            .env_remove("CAIRN_CLIENT_KEY_FILE")
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|err| format!("Cannot run {binary} to {action}: {err}"))?;
        let write_result = input.map(|bytes| child.stdin.take().unwrap().write_all(bytes));
        let status = child
            .wait()
            .map_err(|err| format!("Cannot wait for {binary} to {action}: {err}"))?;
        if !status.success() {
            return Err(format!("{binary} could not {action} ({status})"));
        }
        if let Some(Err(err)) = write_result {
            return Err(format!(
                "Could not send the previous Cairn registration to {binary}: {err}"
            ));
        }
        Ok(())
    }

    fn entry(&self) -> Result<Option<Value>, String> {
        self.provider.read_entry(&self.config)
    }

    fn is_owned(&self, entry: &Value) -> bool {
        is_owned(entry, &self.executable, &self.key_dir)
    }

    fn owned_entry(&self) -> Result<Option<Value>, String> {
        let entry = self.entry()?;
        if entry.as_ref().is_some_and(|entry| !self.is_owned(entry)) {
            return Err(format!(
                "{} already has an unrelated user MCP server named 'cairn' in {}; it was left untouched",
                self.provider.binary(), self.config.display(),
            ));
        }
        Ok(entry)
    }

    fn remove(&self) -> Result<(), String> {
        let mut args = vec!["mcp", "remove", "cairn"];
        if self.provider == Provider::Claude {
            args.extend(["--scope", "user"]);
        }
        self.run("remove the Cairn user MCP entry", &args, None)
    }

    fn uninstall(&self) -> Result<(), String> {
        let Some(previous) = self.owned_entry()? else {
            return Ok(());
        };
        let removed = self.remove();
        match self.entry() {
            Ok(None) => Ok(()),
            state => Err(self.operation_error(
                removed
                    .err()
                    .unwrap_or_else(|| "Provider did not remove the Cairn user MCP entry".into()),
                Some(&previous),
                state,
            )),
        }
    }

    fn install(&self, key_file: &Path) -> Result<(), String> {
        let command = path_str(&self.executable)?;
        if !is_enrollment_key(key_file, &self.key_dir) {
            return Err("The provided key path is not in this Cairn installation's enrollment key directory".into());
        }
        let key_file = path_str(key_file)?;
        let server_args = ["mcp", "--client-key-file", key_file];
        let previous = self.owned_entry()?;
        if previous
            .as_ref()
            .is_some_and(|entry| matches_command(entry, command, &server_args))
        {
            return Ok(());
        }
        if self.provider == Provider::Claude && previous.is_some() {
            if let Err(err) = self.remove() {
                return Err(self.recover(err, previous.as_ref()));
            }
            if !matches!(self.entry(), Ok(None)) {
                return Err(self.recover(
                    "Claude did not clear the old Cairn entry".into(),
                    previous.as_ref(),
                ));
            }
        }
        let mut args = match self.provider {
            Provider::Claude => vec![
                "mcp",
                "add",
                "--transport",
                "stdio",
                "--scope",
                "user",
                "cairn",
                "--",
            ],
            Provider::Codex | Provider::Agy => vec!["mcp", "add", "cairn", "--"],
        };
        args.push(command);
        args.extend(server_args);
        if let Err(err) = self.run("add the keyed Cairn user MCP entry", &args, None) {
            return Err(self.recover(err, previous.as_ref()));
        }
        if self.entry().is_ok_and(|entry| {
            entry.is_some_and(|entry| {
                self.is_owned(&entry) && matches_command(&entry, command, &server_args)
            })
        }) {
            return Ok(());
        }
        Err(self.recover(
            "Provider did not save the expected keyed Cairn entry".into(),
            previous.as_ref(),
        ))
    }

    fn recover(&self, error: String, previous: Option<&Value>) -> String {
        if self.provider == Provider::Claude {
            if let (Some(previous), Ok(None)) = (previous, self.entry()) {
                let restored = self.run(
                    "restore the previous Cairn user MCP entry",
                    &["mcp", "add-json", "--scope", "user", "cairn", "-"],
                    Some(previous.to_string().as_bytes()),
                );
                let state = self.entry();
                if state
                    .as_ref()
                    .is_ok_and(|entry| entry.as_ref() == Some(previous))
                {
                    return format!("{error}; the previous Cairn entry was restored");
                }
                return self.operation_error(
                    match restored {
                        Ok(()) => {
                            format!("{error}; Claude did not restore the exact previous entry")
                        }
                        Err(restore) => format!("{error}; {restore}"),
                    },
                    Some(previous),
                    state,
                );
            }
        }
        self.operation_error(error, previous, self.entry())
    }

    fn operation_error(
        &self,
        error: String,
        previous: Option<&Value>,
        state: Result<Option<Value>, String>,
    ) -> String {
        let state = match state {
            Ok(Some(entry)) if Some(&entry) == previous => "the previous entry is unchanged".into(),
            Ok(None) => "there is no user entry named 'cairn'".into(),
            Ok(Some(entry)) if self.is_owned(&entry) => "a different Cairn entry is present".into(),
            Ok(Some(_)) => "an unrelated entry named 'cairn' is present and was not touched".into(),
            Err(err) => format!("the resulting config state could not be verified ({err})"),
        };
        format!("{error}; {}: {state}", self.config.display())
    }
}

fn path_str(path: &Path) -> Result<&str, String> {
    path.to_str()
        .filter(|_| path.is_absolute())
        .ok_or_else(|| "MCP registration requires absolute UTF-8 paths".into())
}

fn is_enrollment_key(path: &Path, key_dir: &Path) -> bool {
    path.is_absolute()
        && path.parent() == Some(key_dir)
        && path.extension() == Some(OsStr::new("key"))
        && path
            .file_stem()
            .and_then(OsStr::to_str)
            .and_then(|stem| stem.strip_prefix("cli_"))
            .is_some_and(|id| id.len() == 16 && id.bytes().all(|ch| ch.is_ascii_hexdigit()))
}

fn is_owned(entry: &Value, executable: &Path, key_dir: &Path) -> bool {
    let Some(command) = entry.get("command").and_then(Value::as_str) else {
        return false;
    };
    let path = Path::new(command);
    let legacy = (path.is_absolute() || path.components().count() == 1)
        && ["cairn-cmd", "cairn-cmd.exe"]
            .iter()
            .any(|name| path.file_name() == Some(OsStr::new(name)));
    if !entry.get("type").is_none_or(|kind| kind == "stdio")
        || ["url", "serverUrl", "httpUrl", "cwd"]
            .iter()
            .any(|field| entry.get(field).is_some_and(|value| !value.is_null()))
        || !entry
            .get("env")
            .is_none_or(|env| env.is_null() || env.as_object().is_some_and(|env| env.is_empty()))
        || !entry
            .get("env_vars")
            .is_none_or(|env| env.is_null() || env.as_array().is_some_and(|env| env.is_empty()))
    {
        return false;
    }
    let Some(args) = entry.get("args").and_then(Value::as_array) else {
        return false;
    };
    match args.as_slice() {
        [mcp] => mcp == "mcp" && (path == executable || legacy),
        [mcp, flag, key] => {
            (path == executable
                || legacy
                || ((path.is_absolute() || path.components().count() == 1)
                    && ["cairn", "cairn.exe"]
                        .iter()
                        .any(|name| path.file_name() == Some(OsStr::new(name)))))
                && mcp == "mcp"
                && flag == "--client-key-file"
                && key
                    .as_str()
                    .is_some_and(|key| is_enrollment_key(Path::new(key), key_dir))
        }
        _ => false,
    }
}

fn matches_command(entry: &Value, command: &str, args: &[&str]) -> bool {
    entry.get("command").and_then(Value::as_str) == Some(command)
        && entry
            .get("args")
            .and_then(Value::as_array)
            .is_some_and(|actual| {
                actual.len() == args.len()
                    && actual
                        .iter()
                        .zip(args)
                        .all(|(actual, expected)| actual.as_str() == Some(*expected))
            })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use serde_json::json;
    use std::os::unix::fs::PermissionsExt;

    fn fixture(provider: Provider, home: &Path) -> Registration {
        let config = match provider {
            Provider::Claude => "claude/.claude.json",
            Provider::Codex => "codex/config.toml",
            Provider::Agy => ".gemini/config/mcp_config.json",
        };
        let config = home.join(config);
        fs::create_dir_all(config.parent().unwrap()).unwrap();
        let mut environment = vec![
            ("HOME", home.as_os_str().to_owned()),
            ("CLAUDE_CONFIG_DIR", home.join("claude").into_os_string()),
            ("CODEX_HOME", home.join("codex").into_os_string()),
            ("XDG_CONFIG_HOME", home.join("xdg").into_os_string()),
        ];
        environment.push(("CAIRN_TEST_CONFIG", config.as_os_str().to_owned()));
        Registration {
            provider,
            program: provider.binary().into(),
            environment,
            config,
            executable: home.join("Cairn App/cairn-cmd"),
            key_dir: home.join("Cairn Home/clients"),
        }
    }

    #[test]
    fn ownership_requires_the_legacy_or_keyed_cairn_command() {
        let executable = Path::new("/Current/Cairn.app/cairn-cmd");
        let key_dir = Path::new("/Cairn Home/clients");
        for entry in [
            json!({"command": "/Older/Cairn App/cairn-cmd", "args": ["mcp"]}),
            json!({"command": "cairn-cmd", "args": ["mcp"]}),
            json!({"command": executable, "args": ["mcp", "--client-key-file", "/Cairn Home/clients/cli_0123456789abcdef.key"]}),
        ] {
            assert!(is_owned(&entry, executable, key_dir));
        }
        for entry in [
            json!({"command": "/Other/custom-cairn-cmd", "args": ["mcp"]}),
            json!({"command": "wrapper", "args": ["cairn-cmd", "mcp"]}),
            json!({"command": executable, "args": ["mcp", "--client-key-file", "relative"]}),
            json!({"command": executable, "args": ["mcp", "--client-key-file", "/other/clients/cli_0123456789abcdef.key"]}),
            json!({"command": executable, "args": ["mcp", "--client-key-file", "/Cairn Home/clients/manual.key"]}),
            json!({"command": executable, "args": ["mcp"], "env": {"CAIRN_MCP_SECRET": "dummy"}}),
            json!({"command": executable, "args": ["mcp"], "serverUrl": "http://example.invalid"}),
        ] {
            assert!(!is_owned(&entry, executable, key_dir));
        }
    }

    #[test]
    fn refuses_to_delete_or_replace_unrelated_entries() {
        let home = tempfile::tempdir().unwrap();
        for provider in [Provider::Claude, Provider::Codex, Provider::Agy] {
            let registration = fixture(provider, home.path());
            let content = if provider == Provider::Codex {
                "[mcp_servers.cairn]\ncommand = '/unrelated'\nargs = ['mcp']\n"
            } else {
                r#"{"mcpServers":{"cairn":{"command":"/unrelated","args":["mcp"]}}}"#
            };
            fs::write(&registration.config, content).unwrap();
            assert!(registration
                .install(&registration.key_dir.join("cli_0123456789abcdef.key"))
                .unwrap_err()
                .contains("unrelated"));
            assert!(registration.uninstall().unwrap_err().contains("unrelated"));
            assert_eq!(fs::read_to_string(&registration.config).unwrap(), content);
        }
    }

    #[test]
    fn restores_exact_claude_entry_after_add_failure() {
        let home = tempfile::tempdir().unwrap();
        let mut registration = fixture(Provider::Claude, home.path());
        let previous =
            json!({"type":"stdio","command":"/old App/cairn-cmd","args":["mcp"],"env":{}});
        let saved = json!({"mcpServers":{"cairn":previous}});
        fs::write(&registration.config, saved.to_string()).unwrap();
        let program = home.path().join("claude-test");
        fs::write(
            &program,
            r#"#!/bin/sh
set -eu
case "$*" in
    'mcp remove cairn --scope user') printf '{}' > "$CAIRN_TEST_CONFIG" ;;
    'mcp add-json --scope user cairn -')
        printf '{"mcpServers":{"cairn":' > "$CAIRN_TEST_CONFIG"
        /bin/cat >> "$CAIRN_TEST_CONFIG"
        printf '}}' >> "$CAIRN_TEST_CONFIG" ;;
    *) exit 1 ;;
esac
"#,
        )
        .unwrap();
        fs::set_permissions(&program, fs::Permissions::from_mode(0o700)).unwrap();
        registration.program = program.into_os_string();
        let error = registration
            .install(&registration.key_dir.join("cli_0123456789abcdef.key"))
            .unwrap_err();
        assert!(
            error.contains("the previous Cairn entry was restored"),
            "{error}"
        );
        assert_eq!(registration.entry().unwrap(), Some(previous));
    }

    #[test]
    #[ignore = "requires claude, codex, and agy binaries on PATH; uses separate temporary homes"]
    fn real_provider_cli_round_trip() {
        for provider in [Provider::Claude, Provider::Codex, Provider::Agy] {
            let home = tempfile::tempdir().unwrap();
            let mut registration = fixture(provider, home.path());
            let provider_command = registration.program.clone();
            registration.program = home.path().join("checked-provider").into_os_string();
            registration
                .environment
                .push(("CAIRN_TEST_PROVIDER", provider_command));
            let script = r#"#!/bin/sh
set -eu
[ -z "${CAIRN_MCP_SECRET+x}" ] || exit 18
[ -z "${CAIRN_CLIENT_KEY_FILE+x}" ] || exit 19
for arg do
    case "$arg" in *test-key-contents*) exit 20 ;; esac
done
exec "$CAIRN_TEST_PROVIDER" "$@"
"#;
            fs::write(&registration.program, script).unwrap();
            fs::set_permissions(&registration.program, fs::Permissions::from_mode(0o700)).unwrap();
            registration
                .environment
                .push(("CAIRN_MCP_SECRET", "test-key-contents".into()));
            registration
                .environment
                .push(("CAIRN_CLIENT_KEY_FILE", "/some/other/path".into()));

            registration
                .run("check MCP support", &["mcp", "add", "--help"], None)
                .unwrap();
            let old = "/Older/Cairn App/cairn-cmd";
            let mut add = match provider {
                Provider::Claude => vec!["mcp", "add", "--transport", "stdio", "--scope", "user"],
                _ => vec!["mcp", "add"],
            };
            add.extend(["unrelated", "--", "/unrelated", "mcp"]);
            registration
                .run("seed an unrelated entry", &add, None)
                .unwrap();
            add[if provider == Provider::Claude { 6 } else { 2 }] = "cairn";
            add[if provider == Provider::Claude { 8 } else { 4 }] = old;
            registration.run("seed a legacy entry", &add, None).unwrap();
            assert_eq!(registration.owned_entry().unwrap().unwrap()["command"], old);

            let key = registration.key_dir.join("cli_0123456789abcdef.key");
            fs::create_dir_all(&registration.key_dir).unwrap();
            fs::write(&key, "test-key-contents").unwrap();
            let desktop = registration.executable.clone();
            registration.executable = home.path().join("bin/cairn");
            registration.install(&key).unwrap();
            registration.executable = desktop;
            registration.install(&key).unwrap();
            assert_eq!(
                registration.entry().unwrap().unwrap()["args"],
                json!(["mcp", "--client-key-file", key])
            );
            let config = fs::read(&registration.config).unwrap();
            registration.install(&key).unwrap();
            assert_eq!(fs::read(&registration.config).unwrap(), config);

            registration.uninstall().unwrap();
            registration.uninstall().unwrap();
            assert!(registration.entry().unwrap().is_none());
            let config = fs::read_to_string(&registration.config).unwrap();
            assert!(config.contains("/unrelated"));
            assert!(!config.contains("test-key-contents"));
        }
    }
}
