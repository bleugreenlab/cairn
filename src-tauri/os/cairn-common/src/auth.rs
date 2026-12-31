use std::fmt;

pub const SECRET_LEN: usize = 32;

pub const MCP_SECRET_FILE: &str = "mcp_auth_secret";

pub const OPERATOR_SECRET_FILE: &str = "operator_auth_secret";

pub const SECRET_STORE_FILE: &str = "secrets.sealed";

pub const BOX_SETUP_CUSTODY_FILE: &str = "box-setup.sealed";

pub const LEGACY_PROVIDER_CREDENTIALS_FILE: &str = "credentials.yaml";
pub const LEGACY_IDENTITY_FILE: &str = "identity.yaml";
pub const PROVIDER_METADATA_FILE: &str = "provider-accounts.yaml";
pub const PROVIDER_MIGRATION_FILE: &str = "provider-migration.yaml";

pub const CREDENTIAL_FILES: [&str; 8] = [
    OPERATOR_SECRET_FILE,
    MCP_SECRET_FILE,
    SECRET_STORE_FILE,
    BOX_SETUP_CUSTODY_FILE,
    LEGACY_PROVIDER_CREDENTIALS_FILE,
    LEGACY_IDENTITY_FILE,
    PROVIDER_METADATA_FILE,
    PROVIDER_MIGRATION_FILE,
];

pub const ENROLLED_CLIENT_DIR: &str = "clients";

pub const HOME_FAMILY_PREFIX: &str = ".cairn";

// WHY: a macOS keychain item admits only the binary that created it, and every
// dev build is a new binary, so a keychain-held dev key prompted on every launch.
pub fn secret_store_key_in_file(os: &str, env: &str) -> bool {
    match os {
        "macos" => env == "dev",
        "windows" => false,
        _ => true,
    }
}

fn key_dir() -> Option<std::path::PathBuf> {
    std::env::var_os("XDG_CONFIG_HOME")
        .filter(|value| !value.is_empty())
        .map(std::path::PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| dirs::home_dir().map(|home| home.join(".config")))
        .map(|config| config.join("cairn"))
}

pub fn secret_store_key_path(env: &str) -> Option<std::path::PathBuf> {
    Some(key_dir()?.join(format!("secret-store-{env}.key")))
}

pub fn move_recipient_key_path(env: &str) -> Option<std::path::PathBuf> {
    Some(key_dir()?.join(format!("move-recipient-{env}.key")))
}

pub fn secret_store_lock_dir() -> Option<std::path::PathBuf> {
    dirs::data_local_dir().map(|dir| dir.join("cairn"))
}

pub fn secret_store_key_paths() -> Vec<std::path::PathBuf> {
    ["dev", "prod"]
        .into_iter()
        .filter(|env| secret_store_key_in_file(std::env::consts::OS, env))
        .filter_map(secret_store_key_path)
        .chain(
            ["dev", "prod"]
                .into_iter()
                .filter_map(move_recipient_key_path),
        )
        .collect()
}

pub const OPERATOR_TOKEN_HEADER: &str = "x-cairn-operator-token";
pub const CALLBACK_SOCKET_ENV: &str = "CAIRN_CALLBACK_SOCKET";

// WHY: deliberately not `Serialize`, so state that derives it cannot carry a
// secret out.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SharedSecret([u8; SECRET_LEN]);

impl SharedSecret {
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != SECRET_LEN {
            return None;
        }
        let mut secret = [0u8; SECRET_LEN];
        secret.copy_from_slice(bytes);
        Some(Self(secret))
    }

    pub fn from_base64(encoded: &str) -> Option<Self> {
        use base64::Engine;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .ok()?;
        Self::from_bytes(&bytes)
    }

    pub fn expose(&self) -> &[u8; SECRET_LEN] {
        &self.0
    }

    pub fn expose_base64(&self) -> String {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(self.0)
    }

    pub fn matches_token(&self, token: &str) -> bool {
        let Some(candidate) = Self::from_base64(token) else {
            return false;
        };
        let mut difference = 0u8;
        for (left, right) in self.0.iter().zip(candidate.0.iter()) {
            difference |= left ^ right;
        }
        difference == 0
    }
}

impl fmt::Debug for SharedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SharedSecret(<redacted>)")
    }
}

impl fmt::Display for SharedSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

pub fn decode_secret(encoded: &str) -> Option<[u8; SECRET_LEN]> {
    SharedSecret::from_base64(encoded).map(|secret| *secret.expose())
}

fn load_token_from(home: &std::path::Path, file_name: &str) -> Option<String> {
    let secret = std::fs::read(home.join(file_name)).ok()?;
    SharedSecret::from_bytes(&secret).map(|secret| secret.expose_base64())
}

pub fn load_mcp_token_from(home: &std::path::Path) -> Option<String> {
    load_token_from(home, MCP_SECRET_FILE)
}

pub fn load_local_mcp_token() -> Option<String> {
    load_mcp_token_from(&crate::paths::cairn_home())
}

pub fn callback_token(
    explicit: Option<String>,
    run_id: Option<&str>,
    load_local: impl FnOnce() -> Option<String>,
) -> Option<String> {
    if explicit.is_some() {
        return explicit;
    }
    match run_id.filter(|run_id| !run_id.is_empty()) {
        Some(run_id) => {
            eprintln!(
                "cairn: this process belongs to run {run_id} but has no CAIRN_MCP_SECRET, and a \
                 run does not read the machine credential from disk"
            );
            None
        }
        None => load_local(),
    }
}

pub const CLIENT_KEY_FILE_ENV: &str = "CAIRN_CLIENT_KEY_FILE";

pub const CLIENT_KEY_PREFIX: &str = "cak-";

pub fn client_callback_token(
    client_key_file: Option<&std::path::Path>,
    explicit: Option<String>,
    run_id: Option<&str>,
    load_local: impl FnOnce() -> Option<String>,
) -> Result<Option<String>, String> {
    let Some(path) = client_key_file else {
        return Ok(callback_token(explicit, run_id, load_local));
    };
    if let Some(run_id) = run_id.filter(|run_id| !run_id.is_empty()) {
        return Err(format!(
            "this process belongs to run {run_id}, and a client key is never used inside a run: \
             unset {CLIENT_KEY_FILE_ENV} and --client-key-file"
        ));
    }
    read_client_key(path).map(Some)
}

pub fn read_client_key(path: &std::path::Path) -> Result<String, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| format!("cannot read client key file {}: {error}", path.display()))?;
    let key = text.trim();
    if !key.starts_with(CLIENT_KEY_PREFIX) || key.contains(char::is_whitespace) {
        return Err(format!(
            "{} does not hold a Cairn client key ({CLIENT_KEY_PREFIX}…)",
            path.display()
        ));
    }
    Ok(key.to_string())
}

pub const CALLBACK_CREDENTIAL_ENV: &str = "CAIRN_MCP_SECRET";

pub const EXECUTOR_LAUNCH_CREDENTIAL_ENV: [&str; 3] = [
    crate::wire_vocabulary::EXECUTOR_AUTH_TOKEN_ENV,
    crate::wire_vocabulary::EXECUTOR_ENROLLMENT_TOKEN_ENV,
    crate::wire_vocabulary::EXECUTOR_SUPERVISION_NONCE_ENV,
];

// WHY: Windows has no lineage callback socket, so processes there still carry
// their run-bound callback credential (the residual docs/identity.md names).
#[cfg(unix)]
pub const FORBIDDEN_LAUNCH_ENV: [&str; 4] = [
    CALLBACK_CREDENTIAL_ENV,
    EXECUTOR_LAUNCH_CREDENTIAL_ENV[0],
    EXECUTOR_LAUNCH_CREDENTIAL_ENV[1],
    EXECUTOR_LAUNCH_CREDENTIAL_ENV[2],
];
#[cfg(not(unix))]
pub const FORBIDDEN_LAUNCH_ENV: [&str; 3] = EXECUTOR_LAUNCH_CREDENTIAL_ENV;

#[cfg(any(test, feature = "test-utils"))]
pub mod launch_canary {
    use super::{CALLBACK_CREDENTIAL_ENV, EXECUTOR_LAUNCH_CREDENTIAL_ENV, FORBIDDEN_LAUNCH_ENV};

    pub const CANARIES: [(&str, &str); 4] = [
        (CALLBACK_CREDENTIAL_ENV, "canary-callback-credential-6454"),
        (
            EXECUTOR_LAUNCH_CREDENTIAL_ENV[0],
            "canary-runner-token-6454",
        ),
        (
            EXECUTOR_LAUNCH_CREDENTIAL_ENV[1],
            "canary-enrollment-token-6454",
        ),
        (
            EXECUTOR_LAUNCH_CREDENTIAL_ENV[2],
            "canary-supervision-nonce-6454",
        ),
    ];

    const CHILD_ENV: &str = "CAIRN_LAUNCH_CANARY_CHILD";

    pub fn in_planted_child(module: &str, test: &str) -> bool {
        if std::env::var_os(CHILD_ENV).is_some() {
            return true;
        }
        let name = match module.split_once("::") {
            Some((_, path)) => format!("{path}::{test}"),
            None => test.to_owned(),
        };
        let output =
            std::process::Command::new(std::env::current_exe().expect("the running test binary"))
                .args(["--exact", &name, "--nocapture", "--test-threads=1"])
                .env(CHILD_ENV, "1")
                .envs(CANARIES)
                .output()
                .expect("run the test binary again");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "{}",
            child_failure(
                &format!(
                    "{name} failed with every canary planted ({})",
                    output.status
                ),
                &name,
                &stdout,
                &stderr
            )
        );
        assert!(
            stdout.contains(" 1 passed"),
            "{}",
            child_failure(
                &format!("the planted child did not run {name}"),
                &name,
                &stdout,
                &stderr
            )
        );
        false
    }

    pub const CANARY_FOUND: &str = "CANARY FOUND";

    pub(crate) fn child_failure(headline: &str, name: &str, stdout: &str, stderr: &str) -> String {
        let found: Vec<&str> = stdout
            .lines()
            .chain(stderr.lines())
            .filter_map(|line| line.find(CANARY_FOUND).map(|at| &line[at..]))
            .collect();
        let verdict = if found.is_empty() {
            format!("canary check: did not fire (no `{CANARY_FOUND}` in the child's output)")
        } else {
            found.join("\n")
        };
        crate::child_test::report(&format!("{headline}\n{verdict}"), name, stdout, stderr)
    }

    pub fn leaks(observed: &str, composed: &[&str]) -> Vec<String> {
        let mut found = Vec::new();
        for name in FORBIDDEN_LAUNCH_ENV {
            let assignment = format!("{name}=");
            if observed.lines().any(|line| line.starts_with(&assignment))
                || observed.contains(&format!("\"{name}\""))
            {
                found.push(format!("`{name}` is set"));
            }
        }
        for value in CANARIES
            .iter()
            .map(|(_, value)| *value)
            .chain(composed.iter().copied())
            .filter(|value| !value.is_empty())
        {
            if observed.contains(value) {
                found.push(format!("the credential `{value}` appears"));
            }
        }
        let mut registered = crate::security::sanitize::Sanitizer::exact();
        let _ = registered.text(observed);
        for detection in registered.detections().entries() {
            if detection.rule.is_exact() {
                found.push(format!(
                    "the registered credential {:?} ({:?}) appears",
                    detection.secret_id, detection.category
                ));
            }
        }
        found
    }

    pub fn assert_no_credential(class: &str, observed: &str, composed: &[&str]) {
        assert_none_found(class, observed, &leaks(observed, composed));
    }

    pub fn assert_none_found(class: &str, observed: &str, found: &[String]) {
        assert!(
            found.is_empty(),
            "{CANARY_FOUND}: {class}'s launch environment carries a credential: {found:?}\n{observed}"
        );
    }

    #[cfg(unix)]
    pub fn assert_names_socket(class: &str, observed: &str, socket: &str) {
        let name = super::CALLBACK_SOCKET_ENV;
        let named = observed
            .lines()
            .any(|line| line == format!("{name}={socket}"))
            || observed.lines().any(|line| {
                line.find(name)
                    .is_some_and(|at| line[at..].contains(&format!("\"{socket}\"")))
            });
        assert!(
            named,
            "{class} is not named its callback socket `{socket}`:\n{observed}"
        );
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn the_callback_credential_is_a_named_residual_on_windows_alone() {
            for name in EXECUTOR_LAUNCH_CREDENTIAL_ENV {
                assert!(FORBIDDEN_LAUNCH_ENV.contains(&name), "{name}");
            }
            assert_eq!(
                FORBIDDEN_LAUNCH_ENV.contains(&CALLBACK_CREDENTIAL_ENV),
                cfg!(unix)
            );
        }

        #[test]
        fn a_credential_is_found_by_its_name_or_by_its_value() {
            assert!(leaks("PATH=/bin\nHOME=/h\n", &["minted"]).is_empty());
            for (name, value) in CANARIES {
                if FORBIDDEN_LAUNCH_ENV.contains(&name) {
                    assert!(leaks(&format!("{name}_HINT=x"), &[]).is_empty());
                    assert_eq!(
                        leaks(&format!("{name}=x"), &[]),
                        [format!("`{name}` is set")]
                    );
                    assert_eq!(leaks(&format!("{{\"{name}\":\"x\"}}"), &[]).len(), 1);
                }
                assert_eq!(
                    leaks(&format!("RENAMED={value}"), &[]),
                    [format!("the credential `{value}` appears")]
                );
            }
            assert_eq!(leaks("--flag minted", &["minted"]).len(), 1);
        }

        #[test]
        fn a_planted_childs_failure_leads_with_the_canary_verdict() {
            let name = "m::t";
            let stdout = "\nrunning 1 test\ntest m::t ... FAILED\n\nfailures:\n    m::t\n";
            let stderr = "\nthread 'm::t' panicked at a.rs:1:2:\nthe item ended\n";
            let report = child_failure("m::t failed (exit status: 101)", name, stdout, stderr);
            assert_eq!(
                report.lines().take(3).collect::<Vec<_>>(),
                [
                    "m::t failed (exit status: 101)",
                    "canary check: did not fire (no `CANARY FOUND` in the child's output)",
                    "  thread 'm::t' panicked at a.rs:1:2:",
                ]
            );

            let leaked = "thread 'm::t' panicked at b.rs:3:4:\nCANARY FOUND: x's launch environment carries a credential: [\"`CAIRN_MCP_SECRET` is set\"]\n";
            let report = child_failure("m::t failed", name, stdout, leaked);
            assert_eq!(
                report.lines().nth(1),
                Some("CANARY FOUND: x's launch environment carries a credential: [\"`CAIRN_MCP_SECRET` is set\"]")
            );
        }

        #[test]
        fn a_registered_credential_is_found_under_any_name() {
            use crate::security::{registry, SecretCategory, SecretId, SecretMaterial};
            const MINTED: &str = "canary-registered-capability-6454-Qz8";
            assert!(leaks(&format!("RENAMED={MINTED}"), &[]).is_empty());
            let _held = registry()
                .register(
                    SecretId::new("launch-canary:registered"),
                    SecretCategory::CallbackCredential,
                    "unit test",
                    SecretMaterial::from_bytes(MINTED.as_bytes()),
                )
                .expect("registerable");
            let found = leaks(&format!("RENAMED={MINTED}"), &[]);
            assert_eq!(found.len(), 1, "{found:?}");
            assert!(found[0].contains("launch-canary:registered"), "{found:?}");
            assert!(
                !found[0].contains(MINTED),
                "a finding never repeats the value"
            );
        }
    }
}

pub fn load_operator_token_from(home: &std::path::Path) -> Option<String> {
    load_token_from(home, OPERATOR_SECRET_FILE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_secret_store_key_is_in_a_file_on_linux_and_in_macos_dev_mode_only() {
        for (os, env, in_file) in [
            ("linux", "dev", true),
            ("linux", "prod", true),
            ("macos", "dev", true),
            ("macos", "prod", false),
            ("windows", "dev", false),
            ("windows", "prod", false),
        ] {
            assert_eq!(secret_store_key_in_file(os, env), in_file, "{os} {env}");
        }
    }

    #[test]
    fn a_secret_redacts_itself_in_every_formatting_path() {
        let secret = SharedSecret::from_bytes(&[0x42; SECRET_LEN]).unwrap();
        let encoded = secret.expose_base64();

        for rendered in [format!("{secret:?}"), format!("{secret}")] {
            assert!(
                !rendered.contains(&encoded),
                "a formatting path emitted the secret: {rendered}"
            );
        }
    }

    #[test]
    fn token_matching_accepts_only_the_exact_secret() {
        let secret = SharedSecret::from_bytes(&[0x42; SECRET_LEN]).unwrap();

        assert!(secret.matches_token(&secret.expose_base64()));
        assert!(!secret.matches_token(""));
        assert!(!secret.matches_token("not base64 at all!!"));
        assert!(!secret.matches_token(
            &SharedSecret::from_bytes(&[0x43; SECRET_LEN])
                .unwrap()
                .expose_base64()
        ));

        let mut truncated = [0x42u8; SECRET_LEN];
        truncated[SECRET_LEN - 1] = 0;
        assert!(!secret.matches_token(
            &SharedSecret::from_bytes(&truncated)
                .unwrap()
                .expose_base64()
        ));
    }

    #[test]
    fn a_wrong_length_secret_file_yields_no_token() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join(OPERATOR_SECRET_FILE), [0u8; 8]).unwrap();

        assert!(load_operator_token_from(home.path()).is_none());
    }

    #[test]
    fn only_a_process_outside_any_run_falls_back_to_the_machine_credential() {
        let unreached = || panic!("this call must not read the machine credential");
        assert_eq!(
            callback_token(Some("given".into()), Some("run-a"), unreached),
            Some("given".into())
        );
        assert_eq!(callback_token(None, Some("run-a"), unreached), None);

        let local = || Some("machine".to_string());
        assert_eq!(callback_token(None, None, local), Some("machine".into()));
        assert_eq!(
            callback_token(None, Some(""), local),
            Some("machine".into())
        );
    }

    #[test]
    fn each_loader_reads_only_its_own_file() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join(MCP_SECRET_FILE), [0x11u8; SECRET_LEN]).unwrap();

        assert!(load_mcp_token_from(home.path()).is_some());
        assert!(
            load_operator_token_from(home.path()).is_none(),
            "the operator loader must not fall back to the MCP secret"
        );
    }
}
