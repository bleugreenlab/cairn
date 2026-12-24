use cairn_packs::server_config::CredentialGeneration;
use keyring::{Entry, Error};
use serde::{Deserialize, Serialize};
use std::path::Path;

use super::credential_witness::{self, CredentialMutationGuard};

fn service() -> String {
    format!("computer.cairn.mcp.{}", cairn_common::paths::env_str())
}

fn account(server: &str, var: &str) -> String {
    format!("{server}/{var}")
}

fn config_account(server: &str, var: &str) -> String {
    format!("config:{server}/{var}")
}

pub fn credential_key(server: &str, project_path: Option<&Path>) -> String {
    match project_path {
        Some(path) => format!("project/{}/{server}", path.to_string_lossy()),
        None => server.to_string(),
    }
}

pub(crate) fn server_of_credential_key(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

pub fn pack_credential_key(pack: &str, credential: &str) -> String {
    format!("pack:{pack}/{credential}")
}

fn entry(server: &str, var: &str) -> Result<Entry, String> {
    Entry::new(&service(), &account(server, var))
        .map_err(|e| format!("Failed to open keychain entry: {e}"))
}

fn config_entry(server: &str, var: &str) -> Result<Entry, String> {
    Entry::new(&service(), &config_account(server, var))
        .map_err(|e| format!("Failed to open keychain entry: {e}"))
}

pub fn set_config_value(server: &str, var: &str, value: &str) -> Result<(), String> {
    mutate_values(server, || {
        config_entry(server, var)?
            .set_password(value)
            .map_err(|e| format!("Failed to store value in keychain: {e}"))
    })
}

pub fn get_config_value(server: &str, var: &str) -> Result<Option<String>, String> {
    super::keychain_read::read(&service(), &config_account(server, var))
}

pub fn delete_config_value(server: &str, var: &str) -> Result<(), String> {
    mutate_values(server, || {
        match config_entry(server, var)?.delete_credential() {
            Ok(()) | Err(Error::NoEntry) => Ok(()),
            Err(e) => Err(format!("Failed to delete value from keychain: {e}")),
        }
    })
}

pub fn set_secret(server: &str, var: &str, value: &str) -> Result<(), String> {
    set_secret_locked(&credential_witness::acquire()?, server, var, value)
}

pub(crate) fn set_secret_locked(
    guard: &CredentialMutationGuard,
    server: &str,
    var: &str,
    value: &str,
) -> Result<(), String> {
    mutate_values_locked(guard, server, || {
        entry(server, var)?
            .set_password(value)
            .map_err(|e| format!("Failed to store secret in keychain: {e}"))
    })
}

pub fn get_secret(server: &str, var: &str) -> Result<Option<String>, String> {
    super::keychain_read::read(&service(), &account(server, var))
}

pub fn has_secret(server: &str, var: &str) -> Result<bool, String> {
    Ok(get_secret(server, var)?.is_some())
}

pub fn delete_secret(server: &str, var: &str) -> Result<(), String> {
    delete_secret_locked(&credential_witness::acquire()?, server, var)
}

pub(crate) fn delete_secret_locked(
    guard: &CredentialMutationGuard,
    server: &str,
    var: &str,
) -> Result<(), String> {
    mutate_values_locked(guard, server, || {
        match entry(server, var)?.delete_credential() {
            Ok(()) | Err(Error::NoEntry) => Ok(()),
            Err(e) => Err(format!("Failed to delete secret from keychain: {e}")),
        }
    })
}

pub fn has_witnessed_value(server: &str, var: &str) -> Result<bool, String> {
    Ok(get_secret(server, var)?.is_some() || get_config_value(server, var)?.is_some())
}

fn witness_service() -> String {
    format!(
        "computer.cairn.mcp-witness.{}",
        cairn_common::paths::env_str()
    )
}

fn witness_entry(server: &str) -> Result<Entry, String> {
    Entry::new(&witness_service(), server)
        .map_err(|e| format!("Failed to open keychain witness entry: {e}"))
}

const WITNESS_RECORD_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum WitnessState {
    Stable,
    Updating,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WitnessRecord {
    v: u32,
    incarnation: String,
    counter: u64,
    state: WitnessState,
}

impl WitnessRecord {
    fn generation(&self) -> CredentialGeneration {
        CredentialGeneration {
            incarnation: self.incarnation.clone(),
            counter: self.counter,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StaticWitness {
    Absent,
    Stable(CredentialGeneration),
    Updating(CredentialGeneration),
    Corrupt(String),
    Unavailable(String),
}

enum RawWitness {
    Absent,
    Record(WitnessRecord),
    Corrupt,
    Unavailable(String),
}

fn read_witness(server: &str) -> RawWitness {
    let raw = match super::keychain_read::read(&witness_service(), server) {
        Ok(Some(raw)) => raw,
        Ok(None) => return RawWitness::Absent,
        Err(e) => return RawWitness::Unavailable(e),
    };
    match serde_json::from_str::<WitnessRecord>(&raw) {
        Ok(record) if record.v == WITNESS_RECORD_VERSION && !record.incarnation.is_empty() => {
            RawWitness::Record(record)
        }
        _ => RawWitness::Corrupt,
    }
}

fn write_witness(
    _guard: &CredentialMutationGuard,
    server: &str,
    record: &WitnessRecord,
) -> Result<(), String> {
    let blob = serde_json::to_string(record)
        .map_err(|e| format!("Failed to serialize MCP credential witness: {e}"))?;
    super::keychain_read::invalidate(&witness_service(), server);
    let result = witness_entry(server)?
        .set_password(&blob)
        .map_err(|e| format!("Failed to store MCP credential witness: {e}"));
    super::keychain_read::invalidate(&witness_service(), server);
    result
}

pub fn static_witness(server: &str) -> StaticWitness {
    match read_witness(server) {
        RawWitness::Absent => StaticWitness::Absent,
        RawWitness::Record(record) => match record.state {
            WitnessState::Stable => StaticWitness::Stable(record.generation()),
            WitnessState::Updating => StaticWitness::Updating(record.generation()),
        },
        RawWitness::Corrupt => StaticWitness::Corrupt(
            "MCP credential witness is unreadable; reconcile it in Settings".to_string(),
        ),
        RawWitness::Unavailable(e) => StaticWitness::Unavailable(e),
    }
}

pub fn establish_static_witness(server: &str) -> StaticWitness {
    match static_witness(server) {
        StaticWitness::Absent => {}
        witness => return witness,
    }
    let guard = match credential_witness::acquire() {
        Ok(guard) => guard,
        Err(e) => return StaticWitness::Unavailable(e),
    };
    if let RawWitness::Absent = read_witness(server) {
        let record = WitnessRecord {
            v: WITNESS_RECORD_VERSION,
            incarnation: credential_witness::new_incarnation(),
            counter: 0,
            state: WitnessState::Stable,
        };
        if let Err(e) = write_witness(&guard, server, &record) {
            return StaticWitness::Unavailable(e);
        }
    }
    drop(guard);
    static_witness(server)
}

fn exhausted(server: &str) -> String {
    format!("MCP credential generation for `{server}` is exhausted")
}

struct SecretReadMutation<'a> {
    server: &'a str,
    _cache: crate::security::broker::McpValueMutation<'a>,
}

fn invalidate_value_reads(server: &str) {
    super::keychain_read::invalidate_prefix(&service(), &format!("{server}/"));
    super::keychain_read::invalidate_prefix(&service(), &format!("config:{server}/"));
}

impl<'a> SecretReadMutation<'a> {
    fn new(server: &'a str) -> Self {
        let cache = crate::security::broker::invalidate_mcp_values(server);
        invalidate_value_reads(server);
        Self {
            server,
            _cache: cache,
        }
    }
}

impl Drop for SecretReadMutation<'_> {
    fn drop(&mut self) {
        invalidate_value_reads(self.server);
    }
}

fn mutate_values(server: &str, change: impl FnOnce() -> Result<(), String>) -> Result<(), String> {
    mutate_values_locked(&credential_witness::acquire()?, server, change)
}

fn mutate_values_locked(
    guard: &CredentialMutationGuard,
    server: &str,
    change: impl FnOnce() -> Result<(), String>,
) -> Result<(), String> {
    let _cache_change = SecretReadMutation::new(server);
    let base = match read_witness(server) {
        RawWitness::Absent => WitnessRecord {
            v: WITNESS_RECORD_VERSION,
            incarnation: credential_witness::new_incarnation(),
            counter: 0,
            state: WitnessState::Stable,
        },
        RawWitness::Record(record) if record.state == WitnessState::Stable => record,
        RawWitness::Record(_) => {
            return Err(format!(
                "MCP credentials for `{server}` were left mid-update by an interrupted change. \
                 Reconcile them in Settings before changing them again."
            ))
        }
        RawWitness::Corrupt => {
            return Err(format!(
                "MCP credential witness for `{server}` is unreadable. Reconcile it in Settings."
            ))
        }
        RawWitness::Unavailable(e) => return Err(e),
    };
    let updating = base
        .counter
        .checked_add(1)
        .ok_or_else(|| exhausted(server))?;
    let stable = updating.checked_add(1).ok_or_else(|| exhausted(server))?;
    write_witness(
        guard,
        server,
        &WitnessRecord {
            counter: updating,
            state: WitnessState::Updating,
            ..base.clone()
        },
    )?;
    change()?;
    write_witness(
        guard,
        server,
        &WitnessRecord {
            counter: stable,
            state: WitnessState::Stable,
            ..base
        },
    )
}

#[cfg(any(test, feature = "test-utils"))]
pub fn interrupt_mutation_for_test(server: &str) {
    assert!(mutate_values(server, || Err("interrupted".into())).is_err());
}

pub fn reconcile_static_witness(server: &str) -> Result<CredentialGeneration, String> {
    let guard = credential_witness::acquire()?;
    let _cache_change = SecretReadMutation::new(server);
    let next = match read_witness(server) {
        RawWitness::Record(record) => WitnessRecord {
            counter: record
                .counter
                .checked_add(1)
                .ok_or_else(|| exhausted(server))?,
            state: WitnessState::Stable,
            ..record
        },
        RawWitness::Absent | RawWitness::Corrupt => WitnessRecord {
            v: WITNESS_RECORD_VERSION,
            incarnation: credential_witness::new_incarnation(),
            counter: 0,
            state: WitnessState::Stable,
        },
        RawWitness::Unavailable(e) => return Err(e),
    };
    write_witness(&guard, server, &next)?;
    Ok(next.generation())
}

// WHY: keyring's default mock does not share values between Entry handles; its builder is process-wide.
#[cfg(any(test, feature = "test-utils"))]
pub mod mock_keychain {
    use keyring::credential::{Credential, CredentialApi, CredentialBuilder, CredentialBuilderApi};
    use std::any::Any;
    use std::collections::HashMap;
    use std::sync::{Arc, Condvar, Mutex, OnceLock};
    use std::time::Duration;

    #[derive(Debug, Default)]
    pub struct ReadControls {
        pub gates: HashMap<String, Arc<Gate>>,
        pub counts: HashMap<String, usize>,
    }

    #[derive(Debug, Default)]
    pub struct Gate {
        pub state: Mutex<(bool, usize)>,
        pub changed: Condvar,
    }

    pub fn controls() -> &'static Mutex<ReadControls> {
        static CONTROLS: OnceLock<Mutex<ReadControls>> = OnceLock::new();
        CONTROLS.get_or_init(|| Mutex::new(ReadControls::default()))
    }

    pub struct ReadGate {
        pub key: String,
        pub gate: Arc<Gate>,
    }

    impl ReadGate {
        pub fn wait_for_reads(&self, count: usize, timeout: Duration) -> bool {
            let state = self.gate.state.lock().unwrap();
            let (state, _) = self
                .gate
                .changed
                .wait_timeout_while(state, timeout, |state| state.1 < count)
                .unwrap();
            state.1 >= count
        }

        pub fn release(&self) {
            self.gate.state.lock().unwrap().0 = true;
            self.gate.changed.notify_all();
        }
    }

    impl Drop for ReadGate {
        fn drop(&mut self) {
            self.release();
            let mut controls = controls().lock().unwrap();
            if controls
                .gates
                .get(&self.key)
                .is_some_and(|gate| Arc::ptr_eq(gate, &self.gate))
            {
                controls.gates.remove(&self.key);
            }
        }
    }

    pub fn block_reads(service: &str, account: &str) -> ReadGate {
        install();
        let key = format!("{service}\u{0}{account}");
        let gate = Arc::new(Gate::default());
        let mut controls = controls().lock().unwrap();
        assert!(
            !controls.gates.contains_key(&key),
            "read gate already installed"
        );
        controls.gates.insert(key.clone(), gate.clone());
        ReadGate { key, gate }
    }

    pub fn read_count(service: &str, account: &str) -> usize {
        controls()
            .lock()
            .unwrap()
            .counts
            .get(&format!("{service}\u{0}{account}"))
            .copied()
            .unwrap_or(0)
    }

    pub fn before_read(key: &str) {
        let gate = {
            let mut controls = controls().lock().unwrap();
            *controls.counts.entry(key.to_owned()).or_default() += 1;
            controls.gates.get(key).cloned()
        };
        if let Some(gate) = gate {
            let mut state = gate.state.lock().unwrap();
            state.1 += 1;
            gate.changed.notify_all();
            while !state.0 {
                state = gate.changed.wait(state).unwrap();
            }
        }
    }

    pub type Store = Arc<Mutex<HashMap<String, Vec<u8>>>>;

    #[derive(Debug)]
    pub struct MemCredential {
        pub key: String,
        pub store: Store,
    }

    impl CredentialApi for MemCredential {
        fn set_secret(&self, secret: &[u8]) -> keyring::Result<()> {
            self.store
                .lock()
                .unwrap()
                .insert(self.key.clone(), secret.to_vec());
            Ok(())
        }
        fn get_secret(&self) -> keyring::Result<Vec<u8>> {
            before_read(&self.key);
            self.store
                .lock()
                .unwrap()
                .get(&self.key)
                .cloned()
                .ok_or(keyring::Error::NoEntry)
        }
        fn delete_credential(&self) -> keyring::Result<()> {
            if self.store.lock().unwrap().remove(&self.key).is_some() {
                Ok(())
            } else {
                Err(keyring::Error::NoEntry)
            }
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    #[derive(Debug)]
    pub struct MemBuilder {
        pub store: Store,
    }

    impl CredentialBuilderApi for MemBuilder {
        fn build(
            &self,
            _target: Option<&str>,
            service: &str,
            user: &str,
        ) -> keyring::Result<Box<Credential>> {
            Ok(Box::new(MemCredential {
                key: format!("{service}\u{0}{user}"),
                store: self.store.clone(),
            }))
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    pub fn install() {
        static INSTALLED: OnceLock<()> = OnceLock::new();
        INSTALLED.get_or_init(|| {
            let store: Store = Arc::new(Mutex::new(HashMap::new()));
            let builder: Box<CredentialBuilder> = Box::new(MemBuilder { store });
            keyring::set_default_credential_builder(builder);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use super::mock_keychain::install as use_mock_keychain;

    #[test]
    fn secrets_are_scoped_per_server() {
        use_mock_keychain();
        set_secret("server-a", "KEY", "a-value").unwrap();
        set_secret("server-b", "KEY", "b-value").unwrap();
        assert_eq!(
            get_secret("server-a", "KEY").unwrap().as_deref(),
            Some("a-value")
        );
        assert_eq!(
            get_secret("server-b", "KEY").unwrap().as_deref(),
            Some("b-value")
        );
    }

    fn stable(server: &str) -> CredentialGeneration {
        match static_witness(server) {
            StaticWitness::Stable(generation) => generation,
            other => panic!("expected a stable witness, got {other:?}"),
        }
    }

    #[test]
    fn every_mutation_advances_a_stable_witness_and_deletion_keeps_history() {
        use_mock_keychain();
        let server = "witness-history";
        assert_eq!(static_witness(server), StaticWitness::Absent);
        set_secret(server, "TOKEN", "account-a").unwrap();
        let first = stable(server);
        delete_secret(server, "TOKEN").unwrap();
        let deleted = stable(server);
        set_secret(server, "TOKEN", "account-a").unwrap();
        let recreated = stable(server);
        set_config_value(server, "BIN", "/opt/tool").unwrap();
        let configured = stable(server);
        for generation in [&deleted, &recreated, &configured] {
            assert_eq!(generation.incarnation, first.incarnation);
        }
        assert!(first.counter < deleted.counter);
        assert!(deleted.counter < recreated.counter);
        assert!(recreated.counter < configured.counter);
    }

    #[test]
    fn concurrent_writers_never_publish_the_same_generation() {
        use_mock_keychain();
        let server = "witness-concurrent";
        let writers: Vec<_> = (0..8)
            .map(|writer| {
                std::thread::spawn(move || {
                    for round in 0..10 {
                        set_secret(server, "TOKEN", &format!("{writer}-{round}")).unwrap();
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().unwrap();
        }
        assert_eq!(stable(server).counter, 160);
    }

    #[test]
    fn an_interrupted_mutation_stays_updating_until_explicitly_reconciled() {
        use_mock_keychain();
        let server = "witness-interrupted";
        set_secret(server, "TOKEN", "before").unwrap();
        let before = stable(server);
        assert!(mutate_values(server, || Err("keychain write failed".into())).is_err());
        let StaticWitness::Updating(stuck) = static_witness(server) else {
            panic!("an interrupted mutation must leave the witness updating");
        };
        assert!(set_secret(server, "TOKEN", "after").is_err());
        assert!(delete_secret(server, "TOKEN").is_err());
        assert_eq!(
            establish_static_witness(server),
            StaticWitness::Updating(stuck.clone())
        );
        let reconciled = reconcile_static_witness(server).unwrap();
        assert_eq!(stable(server), reconciled);
        assert!(reconciled.counter > stuck.counter && stuck.counter > before.counter);
        set_secret(server, "TOKEN", "after").unwrap();
        assert!(stable(server).counter > reconciled.counter);
    }

    #[test]
    fn a_witness_recreated_outside_cairn_starts_a_new_incarnation() {
        use_mock_keychain();
        let server = "witness-external-delete";
        set_secret(server, "TOKEN", "value").unwrap();
        let original = stable(server);
        witness_entry(server).unwrap().delete_credential().unwrap();
        assert_eq!(static_witness(server), StaticWitness::Absent);
        let StaticWitness::Stable(established) = establish_static_witness(server) else {
            panic!("establishing an absent witness must yield a stable one");
        };
        assert_ne!(established.incarnation, original.incarnation);
        assert_eq!(
            establish_static_witness(server),
            StaticWitness::Stable(established)
        );
    }

    #[test]
    fn a_corrupt_witness_fails_closed_until_reconciled() {
        use_mock_keychain();
        let server = "witness-corrupt";
        witness_entry(server)
            .unwrap()
            .set_password("{not json")
            .unwrap();
        assert!(matches!(static_witness(server), StaticWitness::Corrupt(_)));
        assert!(matches!(
            establish_static_witness(server),
            StaticWitness::Corrupt(_)
        ));
        assert!(set_secret(server, "TOKEN", "value").is_err());
        let reconciled = reconcile_static_witness(server).unwrap();
        assert_eq!(stable(server), reconciled);
    }

    #[test]
    fn exhausted_generations_refuse_rather_than_wrap() {
        use_mock_keychain();
        let server = "witness-exhausted";
        let guard = credential_witness::acquire().unwrap();
        write_witness(
            &guard,
            server,
            &WitnessRecord {
                v: WITNESS_RECORD_VERSION,
                incarnation: "near-end".into(),
                counter: u64::MAX - 1,
                state: WitnessState::Stable,
            },
        )
        .unwrap();
        drop(guard);
        assert!(set_secret(server, "TOKEN", "value").is_err());
        assert_eq!(stable(server).counter, u64::MAX - 1);
        assert_eq!(get_secret(server, "TOKEN").unwrap(), None);
    }

    #[test]
    fn credential_key_scopes_projects_without_changing_workspace_keys() {
        assert_eq!(credential_key("linear", None), "linear");
        assert_eq!(
            credential_key("linear", Some(Path::new("/repo/a"))),
            "project//repo/a/linear"
        );
        for path in [None, Some(Path::new("/repo/a"))] {
            assert_eq!(
                server_of_credential_key(&credential_key("linear", path)),
                "linear"
            );
        }
        assert_ne!(
            credential_key("linear", Some(Path::new("/repo/a"))),
            credential_key("linear", Some(Path::new("/repo/b")))
        );
    }
}
