use crate::security::SecretCategory;
use cairn_common::auth::{SharedSecret, MCP_SECRET_FILE, OPERATOR_SECRET_FILE, SECRET_LEN};
use rand::Rng;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Debug)]
pub struct SecretStore {
    secret: Mutex<Option<SharedSecret>>,
    config_dir: PathBuf,
    file_name: &'static str,
    category: SecretCategory,
    registry_prefix: &'static str,
}

impl SecretStore {
    pub fn new(
        config_dir: PathBuf,
        file_name: &'static str,
        category: SecretCategory,
        registry_prefix: &'static str,
    ) -> Self {
        Self {
            secret: Mutex::new(None),
            config_dir,
            file_name,
            category,
            registry_prefix,
        }
    }

    pub fn path(&self) -> PathBuf {
        self.config_dir.join(self.file_name)
    }

    fn get(&self) -> Result<SharedSecret, String> {
        let mut guard = self.secret.lock().map_err(|e| e.to_string())?;
        if let Some(secret) = *guard {
            return Ok(secret);
        }
        let secret = get_or_create_secret(&self.config_dir, self.file_name)?;
        self.register_for_scrubbing(&secret);
        *guard = Some(secret);
        Ok(secret)
    }

    // WHY: Register before exposing a credential so an observation cannot race its first scrub registration.
    fn register_for_scrubbing(&self, secret: &SharedSecret) {
        use crate::security::{registry, SecretId, SecretMaterial};

        let id = SecretId::new(format!(
            "{}:{}",
            self.registry_prefix,
            self.config_dir.display()
        ));
        // WHY: Register raw bytes so derived encodings cover both the file contents and the bearer token.
        match registry().register(
            id,
            self.category,
            self.file_name,
            SecretMaterial::from_bytes(secret.expose()),
        ) {
            Ok(guard) => guard.retain_for_process(),
            Err(error) => log::warn!("{} not registered for scrubbing: {error}", self.file_name),
        }
    }

    pub fn ensure(&self) -> Result<(), String> {
        self.get().map(|_| ())
    }

    pub fn token(&self) -> Result<String, String> {
        Ok(self.get()?.expose_base64())
    }

    pub fn validate_token(&self, token: &str) -> Result<(), String> {
        if self.get()?.matches_token(token) {
            Ok(())
        } else {
            Err("Invalid token".to_string())
        }
    }
}

#[derive(Debug)]
pub struct McpAuthState(SecretStore);

impl McpAuthState {
    pub fn new(config_dir: PathBuf) -> Self {
        Self(SecretStore::new(
            config_dir,
            MCP_SECRET_FILE,
            SecretCategory::CallbackCredential,
            "mcp-callback",
        ))
    }

    pub fn get_secret_for_mcp(&self) -> Result<String, String> {
        self.0.token()
    }

    pub fn ensure_secret(&self) -> Result<(), String> {
        self.0.ensure()
    }

    pub fn validate_token(&self, token: &str) -> Result<(), String> {
        self.0.validate_token(token)
    }
}

#[derive(Debug)]
pub struct OperatorAuthState(SecretStore);

impl OperatorAuthState {
    pub fn new(config_dir: PathBuf) -> Self {
        Self(SecretStore::new(
            config_dir,
            OPERATOR_SECRET_FILE,
            SecretCategory::OperatorCredential,
            "operator-credential",
        ))
    }

    pub fn path(&self) -> PathBuf {
        self.0.path()
    }

    pub fn ensure_secret(&self) -> Result<(), String> {
        self.0.ensure()
    }

    pub fn validate_token(&self, token: &str) -> Result<(), String> {
        self.0.validate_token(token)
    }
}

pub(crate) fn visit_stored_operator_secret(
    home: &Path,
    mut visit: impl FnMut(&[u8]) -> Result<(), cairn_common::workspace_teardown::ExportError>,
) -> Result<(), cairn_common::workspace_teardown::ExportError> {
    use cairn_common::workspace_teardown::ExportError;
    use std::io::Read;

    let file = match std::fs::File::open(home.join(OPERATOR_SECRET_FILE)) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(ExportError::scrub()),
    };
    let mut bytes = zeroize::Zeroizing::new(Vec::with_capacity(SECRET_LEN + 1));
    file.take((SECRET_LEN + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| ExportError::scrub())?;
    let secret = SharedSecret::from_bytes(&bytes).ok_or(ExportError::scrub())?;
    visit(secret.expose())?;
    visit(zeroize::Zeroizing::new(secret.expose_base64()).as_bytes())
}

fn write_owner_only(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(contents)?;
    file.sync_all()
}

fn get_or_create_secret(config_dir: &Path, file_name: &str) -> Result<SharedSecret, String> {
    let path = config_dir.join(file_name);

    if path.exists() {
        let contents =
            std::fs::read(&path).map_err(|e| format!("Failed to read secret file: {}", e))?;

        if let Some(secret) = SharedSecret::from_bytes(&contents) {
            log::info!("Loaded auth secret from {:?}", path);
            return Ok(secret);
        }

        log::warn!(
            "Invalid auth secret file at {:?} (len={}), regenerating",
            path,
            contents.len()
        );
    }

    let bytes: [u8; SECRET_LEN] = rand::thread_rng().gen();
    let secret = SharedSecret::from_bytes(&bytes).expect("a SECRET_LEN array is a valid secret");

    std::fs::create_dir_all(config_dir)
        .map_err(|e| format!("Failed to create config directory: {}", e))?;

    if path.exists() {
        std::fs::remove_file(&path)
            .map_err(|e| format!("Failed to remove invalid secret file: {}", e))?;
    }
    write_owner_only(&path, secret.expose())
        .map_err(|e| format!("Failed to write secret file: {}", e))?;

    log::info!("Generated new auth secret at {:?}", path);
    Ok(secret)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::auth::decode_secret;

    fn store_with(secret: [u8; SECRET_LEN], file_name: &'static str) -> SecretStore {
        SecretStore {
            secret: Mutex::new(Some(SharedSecret::from_bytes(&secret).unwrap())),
            config_dir: PathBuf::from("/tmp"),
            file_name,
            category: SecretCategory::CallbackCredential,
            registry_prefix: "mcp-callback",
        }
    }

    #[test]
    fn test_get_secret_for_mcp() {
        let secret: [u8; 32] = [0x42; 32];
        let auth_state = McpAuthState(store_with(secret, MCP_SECRET_FILE));

        let encoded = auth_state.get_secret_for_mcp().unwrap();
        let decoded = decode_secret(&encoded).unwrap();

        assert_eq!(secret, decoded);
    }

    #[test]
    fn materializing_the_callback_credential_registers_it_before_returning_it() {
        use crate::security::Sanitizer;

        let dir = tempfile::tempdir().unwrap();
        let auth = McpAuthState::new(dir.path().to_path_buf());
        let encoded = auth.get_secret_for_mcp().expect("secret materializes");

        let mut sanitizer = Sanitizer::exact();
        assert_eq!(
            sanitizer.text(&format!("CAIRN_MCP_SECRET={encoded}")),
            "CAIRN_MCP_SECRET=[REDACTED]",
            "the value handed to every child must already be scrubbable"
        );
    }

    #[test]
    fn materializing_the_operator_credential_registers_it_before_returning_it() {
        use crate::security::Sanitizer;

        let dir = tempfile::tempdir().unwrap();
        let auth = OperatorAuthState::new(dir.path().to_path_buf());
        auth.ensure_secret().expect("secret materializes");
        let encoded = cairn_common::auth::load_operator_token_from(dir.path()).expect("token");
        let raw = std::fs::read(auth.path()).expect("credential file");

        let mut sanitizer = Sanitizer::exact();
        assert_eq!(
            sanitizer.text(&format!("header {encoded}")),
            "header [REDACTED]",
            "the form the credential travels in must be scrubbed"
        );

        let mut stream = crate::security::StreamingScrubber::new();
        let mut scrubbed = stream.push(b"file ");
        scrubbed.extend(stream.push(&raw));
        scrubbed.extend(stream.flush());
        assert_eq!(
            String::from_utf8_lossy(&scrubbed),
            "file [REDACTED]",
            "the form the credential sits in on disk must be scrubbed too — a `cat` of \
             the file is the read this is defending against"
        );
    }

    #[test]
    fn a_generated_secret_reloads_as_the_same_value() {
        let dir = tempfile::tempdir().unwrap();
        let first = OperatorAuthState::new(dir.path().to_path_buf());
        first.ensure_secret().unwrap();

        let token = cairn_common::auth::load_operator_token_from(dir.path())
            .expect("the credential is readable from disk");
        let second = OperatorAuthState::new(dir.path().to_path_buf());
        assert!(second.validate_token(&token).is_ok());
    }

    #[test]
    fn an_incorrect_operator_token_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let store = OperatorAuthState::new(dir.path().to_path_buf());
        store.ensure_secret().unwrap();

        assert!(store.validate_token("").is_err());
        assert!(store.validate_token("not-base64!!").is_err());
        assert!(store
            .validate_token(
                &SharedSecret::from_bytes(&[0x7f; SECRET_LEN])
                    .unwrap()
                    .expose_base64()
            )
            .is_err());
    }

    #[test]
    fn the_two_credentials_are_independent_values() {
        let dir = tempfile::tempdir().unwrap();
        let mcp = McpAuthState::new(dir.path().to_path_buf());
        let operator = OperatorAuthState::new(dir.path().to_path_buf());
        mcp.ensure_secret().unwrap();
        operator.ensure_secret().unwrap();

        let mcp_token = mcp.get_secret_for_mcp().unwrap();
        assert!(
            operator.validate_token(&mcp_token).is_err(),
            "the MCP token — which every agent holds — must not authenticate an operator"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_generated_secret_file_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let store = OperatorAuthState::new(dir.path().to_path_buf());
        store.ensure_secret().unwrap();

        let mode = std::fs::metadata(store.path())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "got mode {:o}", mode & 0o777);
    }

    #[test]
    fn a_corrupt_secret_file_is_regenerated_rather_than_adopted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(OPERATOR_SECRET_FILE);
        std::fs::write(&path, [0u8; 8]).unwrap();

        let store = OperatorAuthState::new(dir.path().to_path_buf());
        store.ensure_secret().unwrap();

        assert_eq!(std::fs::read(&path).unwrap().len(), SECRET_LEN);
    }

    #[test]
    fn the_operator_credential_has_no_unexpected_exposure_sites() {
        const EXPECTED: &[&str] = &[
            "src-tauri/os/cairn-common/src/auth.rs",
            "src-tauri/os/cairn-core/src/callback/auth.rs",
            "src-tauri/os/cairn-core/src/authorization/protected.rs",
            "src-tauri/os/cairn-core/src/teardown/export/live_secrets.rs",
            "src-tauri/os/cairn-sandbox/src/operator_credential.rs",
            "src-tauri/os/cairn-sandbox/src/containment.rs",
            "src-tauri/os/cairn-sandbox/src/page_call.rs",
            "src-tauri/cairn-orch/src/main.rs",
            "src-tauri/cairn-server/src/main.rs",
            "src-tauri/cairn-transport/src/auth.rs",
            "src-tauri/cairn-transport/src/runtime.rs",
            "src-tauri/cairn-transport/src/state.rs",
            "src-tauri/src/runner_client.rs",
            "src-tauri/src/commands/permission.rs",
            "src-tauri/src/commands/library_trust.rs",
            "src-tauri/src/commands/attachments.rs",
            "src-tauri/src/commands/voice.rs",
            "src-tauri/src/commands/fleet.rs",
            "src-tauri/src/commands/executions.rs",
            "src-tauri/src/commands/inference.rs",
            "src-tauri/src/commands/event_endpoints.rs",
            "src-tauri/src/commands/channels.rs",
            "src-tauri/src/commands/tenets.rs",
            "src-tauri/src/commands/update_install.rs",
            "src-tauri/src/commands/headlines.rs",
            "src-tauri/src/commands/issues.rs",
            "src-tauri/src/commands/operator_messages.rs",
            "src-tauri/src/commands/operator_save.rs",
            "src-tauri/src/commands/base_merge_policy.rs",
            "src-tauri/src/commands/pages.rs",
            "src-tauri/src/commands/packs.rs",
            "src-tauri/src/commands/db_browser.rs",
            "src-tauri/src/commands/grants.rs",
            "src-tauri/src/commands/requests.rs",
            "src-tauri/src/commands/local_auth.rs",
            "src-tauri/src/commands/security_keys/api.rs",
            "src-tauri/src/commands/security_keys/approval.rs",
            "src-tauri/src/commands/security_keys/enrollment.rs",
            "src-tauri/src/commands/mac_key/api.rs",
            "src-tauri/src/commands/mac_key/approval.rs",
            "src-tauri/src/commands/secret_store.rs",
            "src-tauri/src/commands/storage_backend.rs",
            "src-tauri/src/commands/storage_backup.rs",
            "src-tauri/src/commands/storage_settings.rs",
            "src-tauri/os/cairn-cmd/src/invoke_client.rs",
            "src-tauri/os/cairn-cmd/tests/client_key_file.rs",
            "src-tauri/cairn-transport/src/routes/invoke/sync_commands/served_api_clients.rs",
            "src-tauri/src/commands/served_api.rs",
            "src-tauri/src/commands/remote_clients.rs",
            "src-tauri/src/commands/workspace_export.rs",
            "src-tauri/src/commands/workspace_teardown.rs",
            "src-tauri/cairn-transport/src/routes/dev_instances.rs",
            "src-tauri/cairn-orch/tests/transport.rs",
            "src-tauri/cairn-orch/tests/object_mirror.rs",
            "src-tauri/cairn-exec-bin/tests/enrolled_without_colocated.rs",
            "src-tauri/cairn-transport/src/routes/invoke/tests.rs",
            "src-tauri/cairn-transport/src/parity.rs",
        ];

        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(3)
            .expect("repo root is three levels above cairn-core")
            .to_path_buf();

        let mut found: Vec<String> = Vec::new();
        let mut stack = vec![root.join("src-tauri")];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
                if path.is_dir() {
                    if !matches!(name, "target" | "node_modules" | "gen" | "dev-binaries") {
                        stack.push(path);
                    }
                    continue;
                }
                if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                    continue;
                }
                let Ok(text) = std::fs::read_to_string(&path) else {
                    continue;
                };
                let names_it = text.contains("OPERATOR_SECRET_FILE")
                    || text.contains("load_operator_token_from")
                    || text.contains("visit_stored_operator_secret")
                    || text.contains("OperatorAuthState")
                    || text.contains("OPERATOR_TOKEN_HEADER")
                    || text.contains("invoke_as_operator");
                if names_it {
                    if let Ok(relative) = path.strip_prefix(&root) {
                        found.push(relative.to_string_lossy().replace('\\', "/"));
                    }
                }
            }
        }
        found.sort();
        let mut expected: Vec<String> = EXPECTED.iter().map(|p| (*p).to_string()).collect();
        expected.sort();

        assert_eq!(
            found, expected,
            "the set of files that can reach the desktop operator credential changed. Every \
             entry here is a place the credential could escape from, so adding or removing one \
             is a security decision: confirm the new site does not run inside an agent's \
             process tree and does not put the credential into a response body, a log line, a \
             config file, or a spawn environment — then update EXPECTED."
        );
    }
}
