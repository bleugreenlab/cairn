//! Shared-secret bearer authentication for the two credentials a Cairn install
//! holds, and the reason they are two.
//!
//! [`McpAuthState`] guards `~/.cairn/mcp_auth_secret`, the runner's machine
//! credential. It speaks for no run, so at the MCP callback it reads and watches
//! and no more (`callback::run_bearer::hold_to_machine_credential`). It is what a
//! local process outside any run presents, what the desktop's invoke transport
//! presents as attribution, and what the colocated executor authenticates with.
//! An agent process never holds it: each carries a credential bound to its own
//! run instead.
//!
//! [`OperatorAuthState`] guards `~/.cairn/operator_auth_secret`, which
//! authenticates a **desktop operator** answering an authority prompt. Holding
//! it is what separates "the person at this machine approved this" from
//! "something on this machine opened a loopback socket". It is therefore never
//! placed in an agent environment, never returned by an invoke command, and
//! never handed to the executor — and this module deliberately gives it no
//! token accessor at all, so the runner can check the credential without ever
//! being able to disclose it.
//!
//! Each credential is a file, and a file is only out of reach if something keeps
//! it out of reach. `cairn_core::authorization::protected` refuses agent reads
//! and writes of these paths, and the executor sandbox denies them to every agent
//! spawn where the platform can. See `docs/authorization.md` for what that does
//! and does not establish.

use crate::security::SecretCategory;
use cairn_common::auth::{SharedSecret, MCP_SECRET_FILE, OPERATOR_SECRET_FILE, SECRET_LEN};
use rand::Rng;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// A random secret persisted under a config directory, generated on first use
/// and cached in memory afterwards.
///
/// One implementation for both credentials, because the mechanics that matter
/// — fixed length, `0600` on Unix, regenerate rather than trust a corrupt file,
/// resolve once and cache, register for scrubbing before the value can be held
/// — are exactly the properties that must not differ between them.
#[derive(Debug)]
pub struct SecretStore {
    /// Cached secret (loaded once on first use).
    secret: Mutex<Option<SharedSecret>>,
    /// Config directory for secret file storage.
    config_dir: PathBuf,
    /// File name under `config_dir`.
    file_name: &'static str,
    /// What this credential is, for the scrubbing registry.
    category: SecretCategory,
    /// Non-secret id prefix naming the producer, scoped by config directory so
    /// two runners sharing one process (only tests do this) cannot displace
    /// each other's registration.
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

    /// Where this credential lives.
    pub fn path(&self) -> PathBuf {
        self.config_dir.join(self.file_name)
    }

    /// Get or create the secret. First call reads the file or generates a new
    /// one; later calls return the cached value.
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

    /// Register this credential with the secret registry, so it is scrubbed out
    /// of anything an agent observes (CAIRN-3822).
    ///
    /// Called on first materialization, which is strictly before the first use:
    /// every consumer reaches the value through [`Self::get`]. The ordering is
    /// the point — a registration moved after the return would leave a window
    /// during which the value exists but is not scrubbed for.
    ///
    /// The registration is held for the life of the process. A credential can
    /// appear in observed output at any later moment, so no narrower lifetime is
    /// honest: releasing early would unregister while output carrying the value
    /// is still in flight.
    fn register_for_scrubbing(&self, secret: &SharedSecret) {
        use crate::security::{registry, SecretId, SecretMaterial};

        let id = SecretId::new(format!(
            "{}:{}",
            self.registry_prefix,
            self.config_dir.display()
        ));
        // Registered as RAW BYTES, not as the base64 token. `derived_forms`
        // computes encodings of what it is given, so raw material covers both
        // the 32 bytes as they sit in the file (what `cat` or `xxd` of it would
        // emit) and the base64 token both credentials travel as. Registering the
        // token instead would cover the token and base64-of-token, and leave the
        // file's own contents uncovered.
        match registry().register(
            id,
            self.category,
            self.file_name,
            SecretMaterial::from_bytes(secret.expose()),
        ) {
            Ok(guard) => guard.retain_for_process(),
            // Loud, and non-secret: a refusal means observed output is NOT
            // protected against this credential, which an operator needs to know.
            Err(error) => log::warn!("{} not registered for scrubbing: {error}", self.file_name),
        }
    }

    /// Materialize the secret on disk if it is not there yet. Idempotent.
    pub fn ensure(&self) -> Result<(), String> {
        self.get().map(|_| ())
    }

    /// The bearer token for this secret. A deliberate exposure — see
    /// [`SharedSecret`].
    pub fn token(&self) -> Result<String, String> {
        Ok(self.get()?.expose_base64())
    }

    /// Whether `token` is this credential.
    pub fn validate_token(&self, token: &str) -> Result<(), String> {
        if self.get()?.matches_token(token) {
            Ok(())
        } else {
            Err("Invalid token".to_string())
        }
    }
}

/// Shared state for MCP callback authentication.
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

    /// Get the secret as base64 for passing to the MCP binary via env var.
    pub fn get_secret_for_mcp(&self) -> Result<String, String> {
        self.0.token()
    }

    /// Materialize the shared secret on disk if it is not present yet.
    ///
    /// The secret is otherwise created lazily on the first agent spawn or
    /// inbound callback. Calling this when the callback server starts makes the
    /// invariant "a running server has a readable `mcp_auth_secret`" hold, so
    /// tooling that authenticates to a running instance by reading its secret
    /// file (e.g. `cairn://dev/db`/`cairn://dev/pid` querying a `dev:instance`) works even before
    /// the instance has done any MCP work. Idempotent.
    pub fn ensure_secret(&self) -> Result<(), String> {
        self.0.ensure()
    }

    /// Validate a bearer token from an MCP callback request.
    pub fn validate_token(&self, token: &str) -> Result<(), String> {
        self.0.validate_token(token)
    }
}

/// Shared state for desktop **operator** authentication.
///
/// Deliberately narrower than [`McpAuthState`]: it can materialize the
/// credential and check one, and that is all. There is no accessor that returns
/// the token, so no runner code path — an invoke handler, a log line, a health
/// payload, a spawn environment — can hand it out even by mistake. The one
/// process that legitimately needs the bytes is the native desktop shell, which
/// reads the file itself through `cairn_common::auth::load_operator_token_from`.
///
/// It is persisted rather than held in the desktop's memory because the runner
/// and the desktop have independent lifetimes: a value the desktop invented at
/// launch would give a runner that started before it nothing to check against.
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

    /// Where the credential lives, for the protected-path and sandbox rules
    /// that keep an agent away from it.
    pub fn path(&self) -> PathBuf {
        self.0.path()
    }

    /// Materialize the credential on disk if it is not present yet, so a
    /// desktop that starts after the runner finds something to read.
    pub fn ensure_secret(&self) -> Result<(), String> {
        self.0.ensure()
    }

    /// Whether a presented `X-Cairn-Operator-Token` is this install's operator
    /// credential.
    pub fn validate_token(&self, token: &str) -> Result<(), String> {
        self.0.validate_token(token)
    }
}

/// Create a file containing `contents`, owner-readable only from the moment it
/// exists.
///
/// `std::fs::write` creates at the process umask (`0644` on a stock macOS
/// install) and a follow-up `set_permissions` closes that only afterwards — a
/// window in which the file is world-readable, and in which a reader that got
/// an fd keeps its access across the later chmod. Small, but a credential whose
/// entire value is read-secrecy should not have one, so the mode is part of the
/// `open(2)` rather than a second step.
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

/// Get or create a secret file in the config directory.
fn get_or_create_secret(config_dir: &Path, file_name: &str) -> Result<SharedSecret, String> {
    let path = config_dir.join(file_name);

    if path.exists() {
        let contents =
            std::fs::read(&path).map_err(|e| format!("Failed to read secret file: {}", e))?;

        if let Some(secret) = SharedSecret::from_bytes(&contents) {
            log::info!("Loaded auth secret from {:?}", path);
            return Ok(secret);
        }

        // Invalid file, will regenerate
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

    // A stale or corrupt file is removed first so the create below is always a
    // fresh create, which is what lets the mode be set AT creation.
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

    /// The registration must be in place by the time anyone can hold the value.
    ///
    /// Ordering is the whole point: this asserts against the *first* value the
    /// state ever produces, so a registration moved after the return would fail
    /// here rather than leaving a silent window during which the credential is
    /// injected but not scrubbed for.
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

    /// The operator credential is registered too, in **both** the form it sits
    /// in on disk and the form it travels in.
    ///
    /// Nothing injects this credential into an agent, so unlike the callback
    /// secret it is not protecting an intentional exposure. It matters because
    /// the sandbox is switched off entirely at `fence: allow`, leaving a shell
    /// read of the file as the one route an agent has to it.
    ///
    /// Which form is registered is the whole point, and getting it backwards is
    /// silent: `derived_forms` computes encodings OF WHAT IT IS GIVEN, so
    /// registering the base64 token would cover the token and base64-of-token
    /// and leave `cat` of the file — the actual read — uncovered. This asserts
    /// the raw bytes are scrubbed, which is the assertion that fails if someone
    /// later switches the registration back to the encoded form.
    #[test]
    fn materializing_the_operator_credential_registers_it_before_returning_it() {
        use crate::security::Sanitizer;

        let dir = tempfile::tempdir().unwrap();
        let auth = OperatorAuthState::new(dir.path().to_path_buf());
        auth.ensure_secret().expect("secret materializes");
        let encoded = cairn_common::auth::load_operator_token_from(dir.path()).expect("token");
        let raw = std::fs::read(auth.path()).expect("credential file");

        // The token, through the text sanitizer: this is the form the header
        // and any log line would carry.
        let mut sanitizer = Sanitizer::exact();
        assert_eq!(
            sanitizer.text(&format!("header {encoded}")),
            "header [REDACTED]",
            "the form the credential travels in must be scrubbed"
        );

        // The file's own bytes, through the BYTE-oriented scrubber, which is
        // what command output actually passes through. It has to be this
        // surface: 32 random bytes are not valid UTF-8, so they cannot even be
        // expressed to the text sanitizer without being mangled first.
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

        // A second process reading the same home must reach the same credential,
        // or a desktop that outlives a runner restart stops being able to answer.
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
        // Same directory, same mechanics, and they must never coincide: the MCP
        // secret is in every agent's environment, so an operator credential
        // equal to it would authenticate the agent as the operator.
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
        // A short file must not become a short credential that still validates.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(OPERATOR_SECRET_FILE);
        std::fs::write(&path, [0u8; 8]).unwrap();

        let store = OperatorAuthState::new(dir.path().to_path_buf());
        store.ensure_secret().unwrap();

        assert_eq!(std::fs::read(&path).unwrap().len(), SECRET_LEN);
    }

    /// The wrapper type narrows where the operator credential can escape to
    /// deliberate call sites; this pins what that set actually is.
    ///
    /// The compiler cannot answer "is this the complete set of places the
    /// credential is reachable", but a test enumerating the files that name it
    /// can, and it fails naming the new file on the change that adds one. Same
    /// shape as the exhaustive destructure in `fingerprint_mcp_config`: the
    /// obligation breaks on its own rather than waiting for a reviewer to
    /// notice.
    ///
    /// Adding a file here is not forbidden — it is a decision that has to be
    /// made out loud. Before adding one, check that the new site does not run
    /// inside an agent's process tree and does not put the credential into a
    /// response body, a log line, a config file, or a spawn environment.
    #[test]
    fn the_operator_credential_has_no_unexpected_exposure_sites() {
        const EXPECTED: &[&str] = &[
            // The names, the header, and the loader.
            "src-tauri/os/cairn-common/src/auth.rs",
            // The store: materialize, register for scrubbing, validate. No
            // token accessor, so the runner cannot disclose it.
            "src-tauri/os/cairn-core/src/callback/auth.rs",
            // Names the path so agent reads and writes of it are refused.
            "src-tauri/os/cairn-core/src/authorization/protected.rs",
            // The kernel boundary: names the file only to refuse it to every
            // agent spawn, and its probe plants a throwaway credential of its
            // own to measure that refusal. Neither reads a real credential.
            "src-tauri/os/cairn-sandbox/src/operator_credential.rs",
            "src-tauri/os/cairn-sandbox/src/containment.rs",
            // The page-call root rule: names the file only to refuse an
            // interpreter root whose tree holds it, comparing directory-entry
            // names in the executor before any page-call spawn. It never opens
            // the file, and a refusal carries the path, never the value.
            "src-tauri/os/cairn-sandbox/src/page_call.rs",
            // Hosts: the runner materializes it, the hosted server carries an
            // (never-matching) validator so both reach the same authorization.
            "src-tauri/cairn-orch/src/main.rs",
            "src-tauri/cairn-server/src/main.rs",
            // A branch preview's runner hands the shared runtime a store it
            // never materializes, so nobody is the operator in a preview. It
            // runs as its own process under the preview confinement, never in
            // an agent's tree.
            "src-tauri/cairn-orch/src/preview.rs",
            // Transport: validates a presented header into a request extension.
            "src-tauri/cairn-transport/src/auth.rs",
            "src-tauri/cairn-transport/src/runtime.rs",
            "src-tauri/cairn-transport/src/state.rs",
            // The native desktop shell. `runner_client` is the only reader of
            // the bytes; the command modules name the privileged forwarder and
            // nothing else, so a webview reaches it without the credential ever
            // crossing into JavaScript.
            "src-tauri/src/runner_client.rs",
            "src-tauri/src/commands/permission.rs",
            // Project library trust, confirmation and revocation: the same
            // shape as `permission.rs`. Main-webview only, local runner only,
            // each forwards a fixed `{projectId[, items]}` and returns only
            // the runner's payload.
            "src-tauri/src/commands/library_trust.rs",
            // Main-webview-only Tauri attachment proxies run in the desktop
            // process and return only runner payloads. `runner_client` keeps the
            // credential solely in the loopback request header, never a
            // response, log, config file, or spawned process environment.
            "src-tauri/src/commands/attachments.rs",
            "src-tauri/src/commands/voice.rs",
            // The purpose-overlap proxy: main-webview only, local runner only,
            // forwards its arguments and returns the runner's payload, like
            // `permission.rs`.
            "src-tauri/src/commands/fleet.rs",
            // The operator's starts and releases of held work
            // (`start_recipe_execution`, `move_queue_item`,
            // `park_queue_item`, `unpark_queue_item`,
            // `override_operator_hold`): routed through
            // `operator_target`
            // like tenet verdicts, so only the main webview reaches the local
            // runner or a configured peer. The module names only
            // `invoke_as_operator`, forwards the runner's arguments unchanged,
            // and returns only the runner's payload.
            "src-tauri/src/commands/executions.rs",
            // The Inference page's actions and the endpoint secret copy:
            // main-webview only, local runner only, each forwarding its
            // arguments unchanged and returning only the runner's payload.
            // The copied secret goes to the clipboard runner-side and never
            // into a response.
            "src-tauri/src/commands/inference.rs",
            "src-tauri/src/commands/event_endpoints.rs",
            // The channel agent-text grant: main-webview only, local runner
            // only — channel bindings belong to this desktop's own runner, so
            // it never routes to a peer. Forwards one runner command with its
            // typed address, target, and enabled arguments and returns only the
            // runner's payload.
            "src-tauri/src/commands/channels.rs",
            // Tenet verdicts: they route through
            // `operator_target`, which refuses every webview but main before
            // choosing the local runner or a configured peer. `runner_client`
            // loads the token belonging to that exact target and carries it
            // only in the request header; the module forwards its arguments and
            // returns only the runner's payload.
            "src-tauri/src/commands/tenets.rs",
            // The consented update handover: the desktop stages the payload it
            // verified and sends `install_desktop_update` through
            // `runner_client::invoke_as_operator`, so the credential rides only
            // in the loopback request header; the module returns only the
            // runner's payload. Its test names the header only to assert it is sent.
            "src-tauri/src/commands/update_install.rs",
            // The headline read cursor: a main-webview-only proxy shaped like
            // the tenet one. It forwards `mark_headlines_seen` arguments
            // unchanged through `runner_client::invoke_as_operator`, so the
            // credential rides only in the loopback request header and the
            // module returns only the runner's payload. Its test names the
            // header only to assert it is sent.
            "src-tauri/src/commands/headlines.rs",
            // Issue resolutions: a `done` that confirms a pending report is the
            // operator's confirmation, so `update_issue_status` is a
            // main-webview-only proxy shaped like the tenet one, forwarding its
            // arguments unchanged through `runner_client::invoke_as_operator`.
            // Its test names the header only to assert it is sent.
            "src-tauri/src/commands/issues.rs",
            // Operator messages (chat sends, task and thread openings, and
            // editing the latest delivered message): each command refuses
            // every webview but main before anything else, then forwards its
            // arguments unchanged through `invoke_as_operator_with_timeout`,
            // which reaches only the local runner, never a peer. The module
            // never reads the credential: `runner_client` keeps it in the
            // loopback request header, the runner-call events carry only the
            // command name, and the module returns only the runner's payload
            // with no logging. Desktop process only. Its test names the header
            // only to assert it is sent.
            "src-tauri/src/commands/operator_messages.rs",
            // The operator's Settings saves into a project checkout: forwards
            // the webview's command and arguments unchanged with the header,
            // main webview only, no logging. Desktop process only. Its test
            // names the header only to assert it is sent.
            "src-tauri/src/commands/operator_save.rs",
            // Phone-approval enrollment and the human base-merge policy: both
            // commands route through `operator_target` before anything else,
            // so only the main webview reaches the local runner or a
            // configured peer; agent-opened browser labels are refused even
            // when they name a peer. The module never reads the credential —
            // it names only `invoke_as_operator`, forwards its arguments, and
            // returns only the runner's payload, while `runner_client` keeps
            // the token in the loopback request header.
            "src-tauri/src/commands/base_merge_policy.rs",
            // Page writes: routed through `operator_target` like tenet
            // verdicts, forwarding the page's input unchanged and returning
            // only the runner's payload; the runner gates the input against
            // the page's manifest.
            "src-tauri/src/commands/pages.rs",
            // Library pack updates that change what runs on this machine:
            // routed through `operator_target` like page writes, forwarding
            // only the pack id and returning only the runner's payload.
            "src-tauri/src/commands/packs.rs",
            // Database browser row writes: routed through `operator_target`
            // like page writes, so only the main webview reaches the local
            // runner or a configured peer; inline browser webviews and page
            // windows are refused by label even when they name a peer. The
            // command names only `invoke_as_operator`, forwards
            // `{projectId, input}` unchanged, and returns only the runner's
            // payload; the runner's `write_db_rows` confines the write to one
            // thread's rows. Its test names the file constant and header only
            // to plant a throwaway credential in a tempdir and assert the
            // header is sent.
            "src-tauri/src/commands/db_browser.rs",
            // Grant revocation (Settings -> Grants): routed through
            // `operator_target` with no peer, so only the main webview reaches
            // the local runner; agent-opened browser labels and page windows
            // are refused. The module never reads the credential: it names
            // only `invoke_as_operator`, forwards the grant id unchanged, and
            // returns only the runner's payload, while `runner_client` keeps
            // the token in the loopback request header. Its test names the
            // header only to assert it is sent.
            "src-tauri/src/commands/grants.rs",
            // Request acceptance and decline: main-webview-only native proxies
            // forward decision arguments unchanged through the privileged
            // runner client. The credential stays in the request header, never
            // in JavaScript arguments or the returned runner payload. Tests use
            // throwaway credentials to verify that header and exact payload.
            "src-tauri/src/commands/requests.rs",
            // The one verification chooser for acts that need the operator
            // present (request acceptance, secret slot supply, the secret
            // store's acts): Touch ID or the Mac password, then
            // `invoke_as_operator`, or a hand-off to the security key
            // workflow. The runner command and its prepare step are
            // `&'static str` literals each caller names after
            // `require_operator_webview`, so no webview string chooses what is
            // forwarded, and the credential stays in the request header.
            // `secret_slot.rs` forwards only through here.
            "src-tauri/src/commands/local_auth.rs",
            // The security key workflows, run natively in the desktop process:
            // `api.rs` reads the scope's redacted key summaries (label, state,
            // claimed model, timestamps; no credential id or key material) and
            // forwards a removal after Touch ID; `approval.rs` prepares, taps
            // and submits one act under the physical lease, then cancels or
            // reads its own ceremony; `enrollment.rs` drives prepare, stage
            // and finish of an enrollment. Each names only `invoke_as_operator`
            // with literal command names; registration and assertion bodies
            // never cross IPC, and only the runner's redacted answer returns
            // to the webview.
            "src-tauri/src/commands/security_keys/api.rs",
            "src-tauri/src/commands/security_keys/approval.rs",
            "src-tauri/src/commands/security_keys/enrollment.rs",
            // This Mac's key workflows, run natively in the desktop process behind
            // `require_operator_webview`: `api.rs` reads the runner's redacted key
            // summary, forwards enrollment's prepare and a forced-removal request after
            // Touch ID, and drives enrollment's finish; `approval.rs` prepares, signs in
            // the Secure Enclave under the physical lease, and submits one act. Each
            // names only `invoke_as_operator` with literal command names, so the
            // credential stays in the request header; Enclave blobs and signatures
            // never cross IPC, and only the runner's payload returns to the webview.
            "src-tauri/src/commands/mac_key/api.rs",
            "src-tauri/src/commands/mac_key/approval.rs",
            // The secret store's escrow and restore acts (Settings -> Secret
            // store): the same shape as `secret_slot.rs`. Each forwards through
            // `invoke_as_operator` after Touch ID, so the credential is only in
            // the operator header, never in the webview's arguments, the
            // returned payload (a recovery code, a status, a restore report),
            // a log line or a spawn environment. Desktop process only.
            "src-tauri/src/commands/secret_store.rs",
            // The storage backend's check: main-webview only, it forwards
            // `storage_backend_check` with empty arguments through
            // `invoke_as_operator` and returns only the runner's payload,
            // which carries no key, header or object name. Desktop process
            // only; the credential stays in the loopback request header.
            "src-tauri/src/commands/storage_backend.rs",
            // Backups and restores (cairn/8450): main-webview-only proxies
            // shaped like the storage backend's check, each forwarding its
            // arguments through `invoke_as_operator` and returning only the
            // runner's payload. Desktop process only.
            "src-tauri/src/commands/storage_backup.rs",
            // Storage settings (cairn/9675): main-webview-only proxies that
            // forward through `invoke_as_operator`, or `invoke_with_floor`
            // for the saves, and return only the runner's payload. Desktop
            // process only.
            "src-tauri/src/commands/storage_settings.rs",
            // `cairn storage` presents the credential from the operator's own
            // shell so its backup and restore calls carry operator authority.
            // The CLI can run inside an agent's tree; there the credential
            // floor refuses the file read, so the call goes without it and is
            // refused. It sends the value only in the loopback request header
            // and never prints or logs it. On a host without the floor (a
            // Linux runner) this is the residual recorded for dev-instance
            // launch in docs/authorization.md.
            "src-tauri/os/cairn-cmd/src/invoke_client.rs",
            // Served-API client revocation (Settings -> Served API): the same
            // shape as `grants.rs`. Routed through `operator_target` with no
            // peer, it names only `invoke_as_operator`, forwards the client id
            // unchanged, and returns only the runner's payload. Its test names
            // the header only to assert it is sent.
            "src-tauri/src/commands/served_api.rs",
            // The dev-instance launch route: checks the header the operator's own
            // shell sends. Runs in the runner, and answers with no credential.
            "src-tauri/cairn-transport/src/routes/dev_instances.rs",
            // Test fixtures, which mint their own throwaway credentials.
            "src-tauri/cairn-orch/tests/transport.rs",
            "src-tauri/cairn-orch/tests/object_mirror.rs",
            "src-tauri/cairn-transport/src/routes/invoke/tests.rs",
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
                // Deliberately terms that reach the VALUE — the file name
                // constant, the loader, the store type, the header, the
                // privileged forwarder. Prose mentioning the credential is not
                // reach, and counting it would bury the sites that matter.
                let names_it = text.contains("OPERATOR_SECRET_FILE")
                    || text.contains("load_operator_token_from")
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
