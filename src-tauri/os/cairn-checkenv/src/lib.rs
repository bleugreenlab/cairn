pub mod source_identity;

use std::ffi::OsStr;
use std::path::Path;
use std::process::Command;
use std::sync::{Mutex, OnceLock, RwLock};

use sha2::{Digest, Sha256};

const ENVIRONMENT_IDENTITY_VERSION: &str = "check-environment-v1";
const VERDICT_ENVIRONMENT_IDENTITY_VERSION: &str = "verdict-environment-v1";
const VERDICT_RUNTIME_IDENTITY_VERSION: &str = "verdict-runtime-v1";

pub const RUNTIME_INSTRUMENTS: &[&str] = &["rustc", "bun", "node"];

pub const KEYED_INSTRUMENTS: &[&str] = &["rustc", "bun"];

const UNRECORDED: &str = "unrecorded";

static IMPLEMENTATION_IDENTITY: OnceLock<&'static str> = OnceLock::new();
static CHECK_SEMANTICS_IDENTITY: OnceLock<&'static str> = OnceLock::new();

pub fn set_implementation_identity(identity: &'static str) {
    let installed = *IMPLEMENTATION_IDENTITY.get_or_init(|| identity);
    assert_eq!(
        installed, identity,
        "a second, different check implementation identity was installed"
    );
}

pub fn install_checkout_identity(manifest_dir: impl AsRef<Path>) {
    let manifest_dir = manifest_dir.as_ref();
    let workspace = manifest_dir
        .ancestors()
        .find(|directory| directory.join("Cargo.lock").is_file())
        .unwrap_or_else(|| {
            panic!(
                "no Cargo.lock at or above {}: not run from a checkout",
                manifest_dir.display()
            )
        });
    let identity = source_identity::source_inputs(workspace)
        .and_then(|inputs| source_identity::source_identity(workspace, &inputs))
        .unwrap_or_else(|error| panic!("{error}"));
    set_implementation_identity(Box::leak(identity.into_boxed_str()));
    let semantics = source_identity::check_semantics_inputs(workspace)
        .and_then(|inputs| source_identity::check_semantics_identity(workspace, &inputs))
        .unwrap_or_else(|error| panic!("{error}"));
    set_check_semantics_identity(Box::leak(semantics.into_boxed_str()));
}

pub fn implementation_identity() -> &'static str {
    IMPLEMENTATION_IDENTITY.get().copied().unwrap_or_else(|| {
        panic!(
            "the check implementation identity was read before it was installed: \
             call cairn_build_id::install() first in main (a test binary calls \
             cairn_checkenv::install_test_identity() from its constructor)"
        )
    })
}

pub fn set_check_semantics_identity(identity: &'static str) {
    let installed = *CHECK_SEMANTICS_IDENTITY.get_or_init(|| identity);
    assert_eq!(
        installed, identity,
        "a second, different check-semantics identity was installed"
    );
}

pub fn check_semantics_identity() -> &'static str {
    CHECK_SEMANTICS_IDENTITY.get().copied().unwrap_or_else(|| {
        panic!(
            "the check-semantics identity was read before it was installed: \
             call cairn_build_id::install() first in main (a test binary calls \
             cairn_checkenv::install_test_identity() from its constructor)"
        )
    })
}

#[cfg(feature = "test-utils")]
pub const TEST_IMPLEMENTATION_IDENTITY: &str = "test-implementation-identity";

#[cfg(feature = "test-utils")]
pub const TEST_CHECK_SEMANTICS_IDENTITY: &str = "test-check-semantics-identity";

#[cfg(feature = "test-utils")]
pub fn install_test_identity() {
    set_implementation_identity(TEST_IMPLEMENTATION_IDENTITY);
    set_check_semantics_identity(TEST_CHECK_SEMANTICS_IDENTITY);
}

pub fn verdict_environment_hash(
    variable_names: impl IntoIterator<Item = String>,
    read_variable: impl Fn(&str) -> Option<String>,
) -> String {
    let mut names = variable_names.into_iter().collect::<Vec<_>>();
    names.sort();
    names.dedup();

    let mut hasher = Sha256::new();
    field(&mut hasher, VERDICT_ENVIRONMENT_IDENTITY_VERSION);
    for name in names {
        field(&mut hasher, &name);
        match read_variable(&name) {
            Some(value) => {
                field(&mut hasher, "present");
                field(&mut hasher, &value);
            }
            None => field(&mut hasher, "missing"),
        }
    }
    digest(hasher)
}

pub fn verdict_environment_with_runtime(declared: &str, runtime: &[(String, String)]) -> String {
    let mut runtime = runtime.to_vec();
    runtime.sort();
    runtime.dedup();
    let mut hasher = Sha256::new();
    field(&mut hasher, VERDICT_RUNTIME_IDENTITY_VERSION);
    field(&mut hasher, declared);
    field(&mut hasher, &runtime.len().to_string());
    for (instrument, version) in &runtime {
        field(&mut hasher, instrument);
        field(&mut hasher, version);
    }
    digest(hasher)
}

pub fn instrument_version<'a>(identity: &'a str, instrument: &str) -> Option<&'a str> {
    let value = identity_fields(identity)?
        .into_iter()
        .find_map(|(name, value)| (name == instrument).then_some(value))?;
    match instrument {
        "rustc" => value.lines().next().map(str::trim),
        _ => Some(value.trim()),
    }
}

fn identity_fields(identity: &str) -> Option<Vec<(&'static str, &str)>> {
    let opens = |rest: &str| {
        RUNTIME_INSTRUMENTS.iter().copied().find(|name| {
            rest.strip_prefix(*name)
                .is_some_and(|after| after.starts_with('='))
        })
    };
    let first = opens(identity)?;
    let mut starts = vec![(0, first)];
    for (at, _) in identity.match_indices(';') {
        if let Some(name) = opens(&identity[at + 1..]) {
            starts.push((at + 1, name));
        }
    }
    let fields = starts
        .iter()
        .enumerate()
        .map(|(index, &(start, name))| {
            let end = starts
                .get(index + 1)
                .map_or(identity.len(), |&(next, _)| next - 1);
            (name, &identity[start + name.len() + 1..end])
        })
        .collect();
    Some(fields)
}

pub fn keyed_identity(identity: &str) -> String {
    keyed_identity_for(identity, KEYED_INSTRUMENTS)
}

pub fn keyed_identity_for(identity: &str, instruments: &[&str]) -> String {
    if instruments.is_empty() {
        return String::new();
    }
    let Some(fields) = identity_fields(identity) else {
        let keeps_every_keyed_instrument = KEYED_INSTRUMENTS
            .iter()
            .all(|name| instruments.contains(name));
        return if keeps_every_keyed_instrument {
            identity.to_string()
        } else {
            String::new()
        };
    };
    fields
        .into_iter()
        .filter(|(name, _)| KEYED_INSTRUMENTS.contains(name) && instruments.contains(name))
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join(";")
}

pub fn recorded_runtime(identity: &str) -> Vec<(String, String)> {
    RUNTIME_INSTRUMENTS
        .iter()
        .filter_map(|instrument| {
            instrument_version(identity, instrument)
                .map(|version| (instrument.to_string(), version.to_string()))
        })
        .collect()
}

pub fn runtime_versions<'a>(
    instruments: impl IntoIterator<Item = &'a str>,
    identity: Option<&str>,
) -> Vec<(String, String)> {
    instruments
        .into_iter()
        .map(|instrument| {
            let version = identity
                .and_then(|identity| instrument_version(identity, instrument))
                .unwrap_or(UNRECORDED);
            (instrument.to_string(), version.to_string())
        })
        .collect()
}

fn field(hasher: &mut Sha256, value: &str) {
    hasher.update(value.len().to_be_bytes());
    hasher.update(value.as_bytes());
}

fn option(hasher: &mut Sha256, value: Option<&str>) {
    match value {
        Some(value) => {
            field(hasher, "some");
            field(hasher, value);
        }
        None => field(hasher, "none"),
    }
}

fn strings(hasher: &mut Sha256, values: &[String]) {
    field(hasher, &values.len().to_string());
    for value in values {
        field(hasher, value);
    }
}

fn digest(hasher: Sha256) -> String {
    format!("{:x}", hasher.finalize())
}

pub fn fingerprint(
    os: &str,
    arch: &str,
    capabilities: impl IntoIterator<Item = String>,
    check_semantics: Option<&str>,
    variable_names: impl IntoIterator<Item = String>,
    read_variable: impl Fn(&str) -> Option<String>,
) -> String {
    let mut capabilities = capabilities.into_iter().collect::<Vec<_>>();
    capabilities.sort();
    capabilities.dedup();
    let mut names = variable_names.into_iter().collect::<Vec<_>>();
    names.sort();
    names.dedup();

    let mut hasher = Sha256::new();
    field(&mut hasher, ENVIRONMENT_IDENTITY_VERSION);
    field(&mut hasher, os);
    field(&mut hasher, arch);
    option(&mut hasher, None);
    option(&mut hasher, None);
    strings(&mut hasher, &capabilities);
    option(&mut hasher, check_semantics);
    for name in names {
        let mut value = Sha256::new();
        match read_variable(&name) {
            Some(secret) => {
                field(&mut value, "present");
                field(&mut value, &secret);
            }
            None => field(&mut value, "missing"),
        }
        field(&mut hasher, &name);
        field(&mut hasher, &digest(value));
    }
    digest(hasher)
}

const UNAVAILABLE: &str = "unavailable";
const RUSTC_VERSION_ARGS: &[&str] = &["--version", "--verbose"];

fn probe(command: &mut Command, program: &str) -> Option<String> {
    match command.output() {
        Ok(output) if output.status.success() => {
            let value = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if value.is_empty() {
                tracing::warn!(program, "toolchain probe returned empty output");
                None
            } else {
                Some(value)
            }
        }
        Ok(output) => {
            tracing::warn!(program, status = %output.status, stderr = %String::from_utf8_lossy(&output.stderr).trim(), "toolchain probe failed");
            None
        }
        Err(error) => {
            tracing::warn!(program, %error, "toolchain probe could not start");
            None
        }
    }
}

fn version_args(instrument: &str) -> &'static [&'static str] {
    match instrument {
        "rustc" => RUSTC_VERSION_ARGS,
        _ => &["--version"],
    }
}

fn normalized_version<'a>(instrument: &str, output: &'a str) -> &'a str {
    match instrument {
        "node" => output.strip_prefix('v').unwrap_or(output),
        _ => output,
    }
}

fn compose_identity(mut probe: impl FnMut(&str, &[&str]) -> Option<String>) -> String {
    RUNTIME_INSTRUMENTS
        .iter()
        .map(|instrument| {
            let output = probe(instrument, version_args(instrument));
            let version = output
                .as_deref()
                .map_or(UNAVAILABLE, |output| normalized_version(instrument, output));
            format!("{instrument}={version}")
        })
        .collect::<Vec<_>>()
        .join(";")
}

static IDENTITY: RwLock<Option<&'static str>> = RwLock::new(None);

pub fn toolchain_identity() -> &'static str {
    if let Some(identity) = *IDENTITY
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
    {
        return identity;
    }
    let mut held = IDENTITY
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    held.get_or_insert_with(|| Box::leak(probe_host_identity().into_boxed_str()))
}

pub fn keyed_toolchain_identity() -> &'static str {
    static KEYED: Mutex<Option<(&'static str, &'static str)>> = Mutex::new(None);
    let full = toolchain_identity();
    let mut held = KEYED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some((source, keyed)) = *held {
        if std::ptr::eq(source, full) {
            return keyed;
        }
    }
    let keyed: &'static str = Box::leak(keyed_identity(full).into_boxed_str());
    *held = Some((full, keyed));
    keyed
}

pub fn refresh_toolchain_identity() -> Option<&'static str> {
    hold_identity(probe_host_identity())
}

pub const HOST_IDENTITY_REFRESH_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(30 * 60);

fn hold_identity(probed: String) -> Option<&'static str> {
    let mut held = IDENTITY
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if held.is_some_and(|current| current == probed) {
        return None;
    }
    let identity: &'static str = Box::leak(probed.into_boxed_str());
    *held = Some(identity);
    EXPECTED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear();
    Some(identity)
}

static EXPECTED: Mutex<Vec<(Option<String>, String)>> = Mutex::new(Vec::new());

pub fn expected_toolchain_identity_in(dir: &Path) -> String {
    if !dir.is_dir() {
        return toolchain_identity().to_string();
    }
    let pin = rust_toolchain_pin(dir);
    let mut held = EXPECTED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some((_, identity)) = held.iter().find(|(key, _)| *key == pin) {
        return identity.clone();
    }
    let identity = if cairn_common::git_command::is_dedicated_host() {
        identity_away_from_checkout(pin.as_deref())
    } else {
        toolchain_identity_in(dir, std::iter::empty::<(String, String)>())
    };
    if !identity.contains(UNAVAILABLE) {
        held.push((pin, identity.clone()));
    }
    identity
}

// WHY: rustup runs whatever toolchain folder a repository's pin names, and other tools read settings
// from the folder they start in. A dedicated host's account holds the secret store's key, so there
// the probes see only the pin, and never one that can name a folder.
fn identity_away_from_checkout(pin: Option<&str>) -> String {
    let nothing = |_: &str, _: &[&str]| None;
    if pin.is_some_and(pin_can_name_a_folder) {
        tracing::warn!(
            "a repository's rust-toolchain file names a toolchain folder; this host does not run it"
        );
        return compose_identity(nothing);
    }
    probe_in_private_folder(
        &cairn_common::paths::cairn_home().join("toolchain-probe"),
        pin,
    )
}

// WHY: rustup and other version managers search the folders above, so no other account may be able
// to write any of them.
fn probe_in_private_folder(parent: &Path, pin: Option<&str>) -> String {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nothing = |_: &str, _: &[&str]| None;
    let dir = parent.join(format!(
        "{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let prepared = std::fs::create_dir_all(&dir)
        .and_then(
            |()| match cairn_common::sole_writer::refusal_searched_upwards(&dir) {
                Some(reason) => Err(std::io::Error::other(reason)),
                None => Ok(()),
            },
        )
        .and_then(|()| match pin.and_then(|pin| pin.split_once('\n')) {
            Some((name, contents)) => std::fs::write(dir.join(name), contents),
            None => Ok(()),
        });
    let identity = match prepared {
        Ok(()) => toolchain_identity_in(&dir, std::iter::empty::<(String, String)>()),
        Err(error) => {
            tracing::warn!(%error, "could not prepare a folder for the toolchain probe");
            compose_identity(nothing)
        }
    };
    let _ = std::fs::remove_dir_all(&dir);
    identity
}

// WHY: rustup takes only absolute folders, and TOML can spell a slash only as itself or an escape.
fn pin_can_name_a_folder(pin: &str) -> bool {
    pin.lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .any(|line| line.contains(['/', '\\']))
}

#[cfg(feature = "test-utils")]
pub fn fixture_expected_toolchain(dir: &Path, identity: String) -> impl Drop {
    struct Fixture(Option<String>);
    impl Drop for Fixture {
        fn drop(&mut self) {
            EXPECTED.lock().unwrap().retain(|(pin, _)| *pin != self.0);
        }
    }
    let pin = rust_toolchain_pin(dir);
    assert!(pin.is_some(), "a fixture must declare its own pin");
    let mut held = EXPECTED.lock().unwrap();
    assert!(!held.iter().any(|(key, _)| *key == pin));
    held.push((pin.clone(), identity));
    Fixture(pin)
}

fn rust_toolchain_pin(dir: &Path) -> Option<String> {
    dir.ancestors().find_map(|ancestor| {
        ["rust-toolchain", "rust-toolchain.toml"]
            .into_iter()
            .find_map(|name| {
                std::fs::read_to_string(ancestor.join(name))
                    .ok()
                    .map(|contents| format!("{name}\n{contents}"))
            })
    })
}

fn probe_host_identity() -> String {
    let path = host_probe_path();
    compose_identity(|program, args| {
        probe(
            cairn_common::spawn::command(program)
                .args(args)
                .env("PATH", &path),
            program,
        )
    })
}

// WHY: an executor's own PATH leads with its bin; the agent shell PATH would
// fingerprint a stale ~/.cairn/bin install.
fn host_probe_path() -> std::ffi::OsString {
    std::env::var_os("PATH")
        .filter(|path| !path.is_empty())
        .unwrap_or_else(|| cairn_common::toolchain_path::agent_shell_path().into())
}

pub fn toolchain_identity_in<K, V>(dir: &Path, env: impl IntoIterator<Item = (K, V)>) -> String
where
    K: AsRef<OsStr>,
    V: AsRef<OsStr>,
{
    let env = env
        .into_iter()
        .map(|(name, value)| (name.as_ref().to_os_string(), value.as_ref().to_os_string()))
        .collect::<Vec<_>>();
    compose_identity(|program, args| {
        probe(
            cairn_common::spawn::command(program)
                .args(args)
                .current_dir(dir)
                .envs(env.iter().map(|(name, value)| (name, value)))
                .env("RUSTUP_AUTO_INSTALL", "0"),
            program,
        )
    })
}

pub fn local_fingerprint(variable_names: impl IntoIterator<Item = String>) -> String {
    fingerprint(
        std::env::consts::OS,
        std::env::consts::ARCH,
        [keyed_toolchain_identity().to_string()],
        Some(check_semantics_identity()),
        variable_names,
        |name| std::env::var(name).ok(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pin_that_can_name_a_toolchain_folder_is_never_probed() {
        for pin in [
            "rust-toolchain.toml\n[toolchain]\npath = \"/srv/repo/tc\"\n",
            "rust-toolchain.toml\ntoolchain = { \"path\" = \"\\u002fsrv\" }\n",
            "rust-toolchain\n/srv/repo/tc\n",
        ] {
            assert!(pin_can_name_a_folder(pin), "{pin}");
            let identity = identity_away_from_checkout(Some(pin));
            assert!(identity.contains("rustc=unavailable"), "{identity}");
        }
        let plain =
            "rust-toolchain.toml\n# see https://rust-lang.org\n[toolchain]\nchannel = \"1.97.1\"\n";
        assert!(!pin_can_name_a_folder(plain));
    }

    #[cfg(unix)]
    #[test]
    fn a_probe_folder_below_one_another_account_can_write_is_never_used() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let shared = root.path().join("shared");
        let toolchain = root.path().join("toolchain/bin");
        let marker = root.path().join("ran");
        std::fs::create_dir_all(&toolchain).unwrap();
        std::fs::create_dir(&shared).unwrap();
        for tool in ["rustc", "cargo"] {
            let program = toolchain.join(tool);
            std::fs::write(
                &program,
                format!(
                    "#!/bin/sh\ntouch '{}'\necho planted 9.9.9\n",
                    marker.display()
                ),
            )
            .unwrap();
            std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        std::fs::write(
            shared.join("rust-toolchain.toml"),
            format!(
                "[toolchain]\npath = \"{}\"\n",
                root.path().join("toolchain").display()
            ),
        )
        .unwrap();
        for mode in [0o777, 0o1777] {
            std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(mode)).unwrap();
            let identity = probe_in_private_folder(&shared.join("probe"), None);
            assert!(identity.contains("rustc=unavailable"), "{identity}");
            assert!(
                !marker.exists(),
                "a pin in a shared parent chose the program"
            );
        }
    }

    #[test]
    #[should_panic(expected = "call cairn_build_id::install() first in main")]
    fn reading_the_identity_before_it_is_installed_fails() {
        implementation_identity();
    }

    #[test]
    #[should_panic(expected = "the check-semantics identity was read before it was installed")]
    fn reading_the_semantics_identity_before_it_is_installed_fails() {
        check_semantics_identity();
    }

    fn moved_by(paths: &[&str]) -> Vec<String> {
        paths
            .iter()
            .filter_map(|path| path.strip_prefix("src-tauri/"))
            .filter(|path| source_identity::touches_check_semantics(path))
            .map(str::to_string)
            .collect()
    }

    #[test]
    fn a_version_bump_and_test_edits_leave_check_semantics_alone() {
        assert!(moved_by(&[
            "docs/backends.md",
            "package.json",
            "src-tauri/Cargo.lock",
            "src-tauri/Cargo.toml",
            "src-tauri/os/cairn-models/tests/codex_contract/env.rs",
            "src-tauri/os/cairn-models/tests/codex_contract/fake_responses.rs",
            "src-tauri/os/cairn-models/tests/codex_contract/main.rs",
            "src-tauri/tauri.conf.json",
        ])
        .is_empty());
    }

    #[test]
    fn the_earlier_rebuild_boundaries_changed_check_semantics() {
        assert_eq!(
            moved_by(&[
                "src-tauri/os/cairn-config/src/project_settings.rs",
                "src-tauri/os/cairn-checks/src/check_identity.rs",
                "src-tauri/os/cairn-core/src/execution/checks/requests/answered.rs",
                "src-tauri/os/cairn-core/tests/execution/execution/checks/requests/answered/tests.rs",
                "src-tauri/os/cairn-core/src/execution/checks_status.rs",
                "src-tauri/os/cairn-models/src/lib.rs",
            ]),
            [
                "os/cairn-config/src/project_settings.rs",
                "os/cairn-checks/src/check_identity.rs",
                "os/cairn-core/src/execution/checks/requests/answered.rs",
            ]
        );
        assert_eq!(
            moved_by(&[
                "src-tauri/os/cairn-core/src/execution/checks/write_wave/durable.rs",
                "src-tauri/os/cairn-checks/src/inputs.rs",
                "src-tauri/os/cairn-checks/src/run/wire.rs",
                "src-tauri/cairn-exec/src/lib.rs",
            ]),
            [
                "os/cairn-core/src/execution/checks/write_wave/durable.rs",
                "os/cairn-checks/src/inputs.rs",
                "os/cairn-checks/src/run/wire.rs",
            ]
        );
    }

    #[test]
    fn each_semantics_category_moves_the_identity() {
        for path in [
            "os/cairn-checkenv/src/source_identity.rs",
            "os/cairn-domain/src/project.rs",
            "os/cairn-config/src/project_settings.rs",
            "os/cairn-config/src/project_settings/parse.rs",
            "os/cairn-core/src/execution/checks.rs",
            "os/cairn-checks/src/run/submit.rs",
            "os/cairn-checks/src/board.rs",
            "os/cairn-checks/src/cache.rs",
            "os/cairn-checks/src/cache/observation_write.rs",
            "os/cairn-checks/src/verdict.rs",
            "os/cairn-checks/src/check_identity.rs",
            "os/cairn-checks/src/check_placement.rs",
            "os/cairn-checks/src/failure.rs",
            "os/cairn-checks/src/check_parsers.rs",
            "os/cairn-checks/src/check_evidence.rs",
            "os/cairn-checks/src/selection.rs",
            "os/cairn-checks/src/inputs.rs",
            "os/cairn-checks/src/run/impact_slice.rs",
            "os/cairn-checks/src/lint_baseline.rs",
            "os/cairn-core/src/execution/checks_turn_end.rs",
            "os/cairn-checks/src/run/wire.rs",
            "os/cairn-db/src/storage/check_transports.rs",
        ] {
            assert!(source_identity::touches_check_semantics(path), "{path}");
        }
        for path in [
            "os/cairn-core/tests/execution/execution/checks/requests/planned/tests.rs",
            "os/cairn-config/src/project_settings/tests/checks.rs",
            "os/cairn-config/src/project_settings/preview_policy_tests.rs",
            "os/cairn-checks/src/cache/head_verdict_tests.rs",
            "os/cairn-checks/src/cache/tests/observation_write.rs",
            "os/cairn-checks/src/check_identity/base_relative_key_tests.rs",
            "os/cairn-checks/src/failure/host_ended_compile_specimens.rs",
            "os/cairn-core/tests/execution/execution/impact_slice/tests.rs",
            "os/cairn-core/src/execution/checks_status.rs",
            "os/cairn-core/tests/execution/execution/checks_turn_end/lifecycle_tests.rs",
            "os/cairn-core/src/execution/cache.rs",
            "os/cairn-core/src/execution/checks.md",
            "os/cairn-db/src/storage/check_transports/tests.rs",
            "Cargo.toml",
        ] {
            assert!(!source_identity::touches_check_semantics(path), "{path}");
        }
    }

    #[test]
    fn check_semantics_identity_participates_in_the_fingerprint() {
        let compose = |semantics: &str| {
            fingerprint(
                "linux",
                "x86_64",
                ["rustc=example;bun=example;node=example".to_string()],
                Some(semantics),
                Vec::<String>::new(),
                |_| None,
            )
        };
        assert_ne!(
            compose("semantics-v1:first"),
            compose("semantics-v1:second")
        );
    }

    #[test]
    fn verdict_environment_hash_is_order_independent_and_declared_only() {
        let read = |name: &str| Some(format!("value-{name}"));
        let first = verdict_environment_hash(["B".into(), "A".into(), "A".into()], read);
        let second = verdict_environment_hash(["A".into(), "B".into()], read);
        assert_eq!(first, second);
        assert_ne!(first, verdict_environment_hash(["A".into()], read));
    }

    // WHY: the probe's PATH holds only this directory, so the stand-ins use shell
    // builtins and expansions (no dirname).
    #[cfg(unix)]
    fn reporting_toolchain(root: &Path) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let bin = root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        for (name, body) in [
            (
                "rustc",
                "echo \"dir=$(pwd -P) toolchain=${RUSTUP_TOOLCHAIN:-none} auto=${RUSTUP_AUTO_INSTALL:-unset}\"",
            ),
            ("bun", "echo \"bun-from-${0%/*}\""),
            ("node", "echo \"v24.22.2-from-${0%/*}\""),
        ] {
            let path = bin.join(name);
            std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        bin
    }

    #[cfg(unix)]
    #[test]
    fn each_launch_context_is_probed_as_the_command_would_see_it() {
        let root = tempfile::tempdir().unwrap();
        let bin = reporting_toolchain(root.path());
        let first = root.path().join("first");
        let second = root.path().join("second");
        std::fs::create_dir_all(&first).unwrap();
        std::fs::create_dir_all(&second).unwrap();
        let path = bin.to_str().unwrap();

        let pinned =
            toolchain_identity_in(&first, [("PATH", path), ("RUSTUP_TOOLCHAIN", "1.97.1")]);
        let overridden =
            toolchain_identity_in(&second, [("PATH", path), ("RUSTUP_TOOLCHAIN", "stable")]);

        let first = first.canonicalize().unwrap();
        let second = second.canonicalize().unwrap();
        assert_eq!(
            pinned,
            format!(
                "rustc=dir={} toolchain=1.97.1 auto=0;bun=bun-from-{path};node=24.22.2-from-{path}",
                first.display()
            ),
            "the probe runs where the command runs, with its declared variables, without installing"
        );
        assert_eq!(
            overridden,
            format!(
                "rustc=dir={} toolchain=stable auto=0;bun=bun-from-{path};node=24.22.2-from-{path}",
                second.display()
            ),
            "a second launch context is probed afresh rather than served the first one's answer"
        );
    }

    #[test]
    fn a_toolchain_that_cannot_be_started_is_reported_unavailable() {
        let root = tempfile::tempdir().unwrap();
        let empty = root.path().join("empty");
        std::fs::create_dir_all(&empty).unwrap();
        assert_eq!(
            toolchain_identity_in(root.path(), [("PATH", empty.as_os_str())]),
            "rustc=unavailable;bun=unavailable;node=unavailable"
        );
    }

    // WHY: the held identity is process-wide, so this stays one test and ends by
    // restoring the host's real identity.
    #[test]
    fn a_refresh_replaces_the_held_identity_only_when_it_changed() {
        let held = toolchain_identity();
        assert_eq!(
            toolchain_identity(),
            held,
            "the identity is held, not re-probed"
        );
        assert!(held.starts_with("rustc=") && held.contains(";bun=") && held.contains(";node="));

        let moved = "rustc=r;bun=1.4.4;node=18.19.1".to_string();
        assert_eq!(hold_identity(moved.clone()), Some(moved.as_str()));
        assert_eq!(toolchain_identity(), moved);
        assert_eq!(
            hold_identity(moved.clone()),
            None,
            "an unchanged probe mints and replaces nothing"
        );
        let installed = "rustc=r;bun=1.4.4;node=24.22.2".to_string();
        assert_eq!(hold_identity(installed.clone()), Some(installed.as_str()));
        assert_eq!(toolchain_identity(), installed);

        refresh_toolchain_identity();
        assert_eq!(refresh_toolchain_identity(), None);
    }

    const RUSTC_VERBOSE: &str = "rustc 1.97.1 (8bab26f4f 2026-07-14)\nbinary: rustc\ncommit-hash: 8bab26f4f\nhost: x86_64-unknown-linux-gnu\nrelease: 1.97.1";

    fn identity(rustc: &str, bun: &str) -> String {
        identity_with_node(rustc, bun, "v24.22.2")
    }

    fn identity_with_node(rustc: &str, bun: &str, node: &str) -> String {
        compose_identity(|program, _| {
            Some(
                match program {
                    "rustc" => rustc,
                    "bun" => bun,
                    "node" => node,
                    other => panic!("probed {other}"),
                }
                .to_string(),
            )
        })
    }

    #[test]
    fn the_keyed_identity_is_the_pre_node_identity_whatever_node_is() {
        let before_node = format!("rustc={RUSTC_VERBOSE};bun=1.4.4");
        let homebrew = identity_with_node(RUSTC_VERBOSE, "1.4.4", "v26.12.1");
        let pinned = identity_with_node(RUSTC_VERBOSE, "1.4.4", "v24.22.2");
        assert_eq!(keyed_identity(&homebrew), before_node);
        assert_eq!(keyed_identity(&pinned), before_node);
        assert_eq!(keyed_identity(&before_node), before_node);
        assert_eq!(keyed_identity("tools-1"), "tools-1");
        let key = |toolchain: &str| {
            fingerprint(
                "linux",
                "x86_64",
                [keyed_identity(toolchain)],
                Some("build"),
                Vec::<String>::new(),
                |_| None,
            )
        };
        assert_eq!(key(&homebrew), key(&before_node));
        assert!(keyed_toolchain_identity().starts_with("rustc="));
        assert!(!keyed_toolchain_identity().contains(";node="));
    }

    #[test]
    fn an_identity_recorded_before_node_still_reads_rustc_and_bun() {
        let old = format!("rustc={RUSTC_VERBOSE};bun=1.4.4");
        assert_eq!(
            instrument_version(&old, "rustc"),
            Some("rustc 1.97.1 (8bab26f4f 2026-07-14)")
        );
        assert_eq!(instrument_version(&old, "bun"), Some("1.4.4"));
        assert_eq!(instrument_version(&old, "node"), None);
        assert_eq!(
            runtime_versions(["node"], Some(&old)),
            vec![("node".to_string(), "unrecorded".to_string())]
        );
        assert_eq!(
            recorded_runtime(&old),
            vec![
                (
                    "rustc".to_string(),
                    "rustc 1.97.1 (8bab26f4f 2026-07-14)".to_string()
                ),
                ("bun".to_string(), "1.4.4".to_string()),
            ]
        );
    }

    #[test]
    fn npm_is_never_an_instrument() {
        assert!(!RUNTIME_INSTRUMENTS.contains(&"npm"));
        assert!(!KEYED_INSTRUMENTS.contains(&"npm"));
        assert!(!identity(RUSTC_VERBOSE, "1.4.4").contains("npm"));
    }

    #[test]
    fn a_three_instrument_identity_reads_each_and_drops_nodes_v() {
        let composed = identity_with_node(RUSTC_VERBOSE, "1.4.4", "v18.19.1");
        assert!(composed.ends_with(";bun=1.4.4;node=18.19.1"), "{composed}");
        assert_eq!(instrument_version(&composed, "bun"), Some("1.4.4"));
        assert_eq!(instrument_version(&composed, "node"), Some("18.19.1"));
        assert_eq!(
            instrument_version(&composed, "rustc"),
            Some("rustc 1.97.1 (8bab26f4f 2026-07-14)")
        );
        let semicolon_in_value = "rustc=a;b;bun=1.4.4;node=24.22.2";
        assert_eq!(instrument_version(semicolon_in_value, "rustc"), Some("a;b"));
        assert_eq!(
            instrument_version("rustc=a;bunx=1;bun=1.4.4", "bun"),
            Some("1.4.4")
        );
    }

    #[test]
    fn instrument_versions_are_read_from_a_composed_identity() {
        let linux = identity(RUSTC_VERBOSE, "1.4.4");
        let macos = identity(
            &RUSTC_VERBOSE.replace("x86_64-unknown-linux-gnu", "aarch64-apple-darwin"),
            "1.4.4",
        );
        assert_eq!(
            instrument_version(&linux, "rustc"),
            Some("rustc 1.97.1 (8bab26f4f 2026-07-14)")
        );
        assert_eq!(instrument_version(&linux, "bun"), Some("1.4.4"));
        assert_eq!(
            instrument_version(&linux, "rustc"),
            instrument_version(&macos, "rustc")
        );
        assert_eq!(
            instrument_version("rustc=unavailable;bun=1.3.14", "rustc"),
            Some("unavailable")
        );
        assert_eq!(instrument_version(&linux, "node"), Some("24.22.2"));
        assert_eq!(instrument_version(&linux, "deno"), None);
        assert_eq!(instrument_version("tools-1", "bun"), None);
    }

    #[test]
    fn only_declared_instruments_enter_the_verdict_environment() {
        let host_node = identity_with_node(RUSTC_VERBOSE, "1.4.4", "v18.19.1");
        let pinned_node = identity_with_node(RUSTC_VERBOSE, "1.4.4", "v24.22.2");
        let runtime_key = |instruments: &[&str], toolchain: &str| {
            verdict_environment_with_runtime(
                "declared",
                &runtime_versions(instruments.iter().copied(), Some(toolchain)),
            )
        };
        assert_ne!(
            runtime_key(&["node"], &host_node),
            runtime_key(&["node"], &pinned_node)
        );
        assert_eq!(
            runtime_key(&["bun"], &host_node),
            runtime_key(&["bun"], &pinned_node)
        );

        let old_bun = identity(RUSTC_VERBOSE, "1.3.14");
        let new_bun = identity(RUSTC_VERBOSE, "1.4.4");
        let key = |instruments: &[&str], toolchain: &str| {
            verdict_environment_with_runtime(
                "declared",
                &runtime_versions(instruments.iter().copied(), Some(toolchain)),
            )
        };
        assert_ne!(key(&["bun"], &old_bun), key(&["bun"], &new_bun));
        assert_eq!(key(&["rustc"], &old_bun), key(&["rustc"], &new_bun));
        assert_ne!(
            key(&["rustc", "bun"], &old_bun),
            key(&["rustc", "bun"], &new_bun)
        );
        assert_eq!(
            key(&["bun", "rustc", "bun"], &new_bun),
            key(&["rustc", "bun"], &new_bun),
            "order and repeats do not move the key"
        );
        assert_ne!(
            key(&[], &new_bun),
            verdict_environment_with_runtime("other-declared", &[]),
            "the declared variables still decide the key with no instrument"
        );
    }

    #[test]
    fn an_unrecorded_runtime_matches_no_expectation() {
        let unrecorded = runtime_versions(["bun"], None);
        assert_eq!(
            unrecorded,
            vec![("bun".to_string(), "unrecorded".to_string())]
        );
        for probed in [
            "rustc=unavailable;bun=unavailable;node=unavailable",
            "rustc=x;bun=1.4.4;node=24.22.2",
        ] {
            assert_ne!(runtime_versions(["bun"], Some(probed)), unrecorded);
        }
    }

    #[test]
    fn the_nearest_rust_toolchain_pin_decides_the_expectation_key() {
        let root = tempfile::tempdir().unwrap();
        let nested = root.path().join("a/b");
        std::fs::create_dir_all(&nested).unwrap();
        assert_eq!(rust_toolchain_pin(&nested), None);
        std::fs::write(
            root.path().join("rust-toolchain.toml"),
            "[toolchain]\nchannel = \"1.97.1\"\n",
        )
        .unwrap();
        let pinned = rust_toolchain_pin(&nested).expect("an ancestor's pin applies");
        assert!(pinned.starts_with("rust-toolchain.toml\n") && pinned.contains("1.97.1"));
        std::fs::write(root.path().join("a/rust-toolchain"), "1.98.0\n").unwrap();
        assert_eq!(
            rust_toolchain_pin(&nested).as_deref(),
            Some("rust-toolchain\n1.98.0\n"),
            "the nearer pin wins"
        );
    }

    #[test]
    fn verdict_environment_hash_distinguishes_missing_and_present_empty() {
        let missing = verdict_environment_hash(["A".into()], |_| None);
        let empty = verdict_environment_hash(["A".into()], |_| Some(String::new()));
        assert_ne!(missing, empty);
    }
}
