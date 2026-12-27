mod job_recovery;
mod lease;
mod network;
mod network_events;
mod network_probe;
mod probe;
mod probe_socket;
mod profile;
mod qualification;

pub use probe_socket::{bind_exclusive_tcp_listener, probe_callback_relay};
pub use qualification::{verify_live_direct_egress, verify_live_relay, verify_network};
mod setup;
mod token;
mod workload;

pub use workload::{BatchRoots, PreparedWorkload, WorkloadCommand, WorkloadExit};

use std::ffi::OsStr;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};
use std::os::windows::ffi::OsStringExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::ptr::{null_mut, NonNull};

use windows_sys::Win32::System::Com::CoTaskMemFree;
use windows_sys::Win32::UI::Shell::{FOLDERID_ProgramFiles, SHGetKnownFolderPath};

const FILESYSTEM_PROBE: &str = "--cairn-windows-filesystem-probe";

fn identity_root() -> io::Result<PathBuf> {
    let mut raw = null_mut();
    let status = unsafe { SHGetKnownFolderPath(&FOLDERID_ProgramFiles, 0, null_mut(), &mut raw) };
    if status < 0 {
        return Err(io::Error::other(format!(
            "resolve Windows Program Files: HRESULT 0x{status:08x}"
        )));
    }
    let raw = NonNull::new(raw)
        .ok_or_else(|| io::Error::other("Windows Program Files path is absent"))?;
    let mut len = 0;
    while unsafe { *raw.as_ptr().add(len) } != 0 {
        len += 1;
    }
    let path = PathBuf::from(std::ffi::OsString::from_wide(unsafe {
        std::slice::from_raw_parts(raw.as_ptr(), len)
    }));
    unsafe { CoTaskMemFree(raw.as_ptr().cast()) };
    Ok(path.join("CairnSandboxIdentity"))
}

pub fn provision_identity(executor_sid: &str) -> io::Result<()> {
    setup::provision(&identity_root()?, executor_sid)
}

pub fn check_identity(executor_sid: &str) -> io::Result<()> {
    setup::status(&identity_root()?, executor_sid)
}

pub fn provision_profile() -> io::Result<()> {
    let root = identity_root()?;
    let executor = token::broker_sid_text()?;
    let identity = setup::inspect_identity(&root, &executor)?;
    let setup = setup::load(&root, &executor)?;
    let idle = lease::IdleLease::acquire(&setup.lease_path)?;
    let name = identity.workload_profile_name();
    let operation = match setup::verify_profile_receipt(&identity) {
        Ok(()) => profile::ProfileOperation::Verify,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            profile::ProfileOperation::Provision
        }
        Err(error) => return Err(error),
    };
    match token::run_profile_operation(&setup, &idle, &name, operation)? {
        profile::ProfileState::Created => setup::write_profile_receipt(&identity),
        profile::ProfileState::Verified | profile::ProfileState::AlreadyExists => {
            setup::verify_profile_receipt(&identity)
        }
    }
}

pub fn provision_policy(executor_sid: &str, ipv4_port: u16, ipv6_port: u16) -> io::Result<()> {
    setup::require_local_admin()?;
    let root = identity_root()?;
    let identity = setup::inspect_identity(&root, executor_sid)?;
    let idle = lease::IdleLease::acquire(&identity.lease_path)?;
    setup::verify_profile_receipt(&identity)?;
    let profile = identity.workload_profile_name();
    let config = setup::ProvisionConfig {
        profile: &profile,
        ipv4_port,
        ipv6_port,
        policy_generation: network::POLICY_GENERATION,
    };
    match setup::verify_provision(&root, executor_sid, &config) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let package = profile::PackageSid::derive(&profile)?;
    let policy = network::Policy::new(package.as_bytes(), ipv4_port, ipv6_port)?;
    let installed = policy.install(&idle)?;
    if let Err(error) = setup::record_provision(&root, executor_sid, &config) {
        if installed {
            if let Err(rollback) = policy.remove(&idle) {
                return Err(io::Error::other(format!(
                    "{error}; rollback of newly installed Windows policy failed: {rollback}"
                )));
            }
        }
        return Err(error);
    }
    Ok(())
}

pub fn qualify_policy_lifecycle(
    executor_sid: &str,
    ipv4_port: u16,
    ipv6_port: u16,
) -> io::Result<()> {
    setup::require_local_admin()?;
    let root = identity_root()?;
    let identity = setup::inspect_identity(&root, executor_sid)?;
    let _idle = lease::IdleLease::acquire(&identity.lease_path)?;
    setup::verify_profile_receipt(&identity)?;
    let package = profile::PackageSid::derive(&identity.workload_profile_name())?;
    let policy = network::Policy::new(package.as_bytes(), ipv4_port, ipv6_port)?;
    let _v4 =
        bind_exclusive_tcp_listener(SocketAddrV4::new(Ipv4Addr::LOCALHOST, ipv4_port).into())?;
    let _v6 = bind_exclusive_tcp_listener(
        SocketAddrV6::new(Ipv6Addr::LOCALHOST, ipv6_port, 0, 0).into(),
    )?;
    policy.install_qualification()?.close()
}

pub fn verified_startup_relay_addresses() -> Result<(SocketAddrV4, SocketAddrV6), String> {
    let inspect = || {
        let root = identity_root()?;
        let executor = token::broker_sid_text()?;
        inspect_startup(&root, &executor)
    };
    inspect().map_err(|error| format!("Windows fence startup verification refused: {error}"))
}

fn inspect_startup(root: &Path, executor: &str) -> io::Result<(SocketAddrV4, SocketAddrV6)> {
    let identity = setup::load(root, executor)?;
    lease::inspect_startup_state(&identity.lease_path)?;
    inspect_policy(root, executor)
}

pub fn preflight_network_evidence() -> io::Result<()> {
    network_events::preflight()
}

pub fn check_policy() -> io::Result<()> {
    inspect_policy(&identity_root()?, &token::broker_sid_text()?).map(drop)
}

fn inspect_policy(root: &Path, executor: &str) -> io::Result<(SocketAddrV4, SocketAddrV6)> {
    let configuration = setup::read_provision(root, executor)?;
    let metadata = setup::inspect_identity(root, executor)?;
    setup::verify_profile_receipt(&metadata)?;
    current_filter_policy(&configuration)?.verify()?;
    Ok((
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, configuration.ipv4_port),
        SocketAddrV6::new(Ipv6Addr::LOCALHOST, configuration.ipv6_port, 0, 0),
    ))
}

fn current_filter_policy(config: &setup::OwnedProvisionConfig) -> io::Result<network::Policy> {
    if config.policy_generation != network::POLICY_GENERATION {
        return Err(io::Error::other("Windows WFP policy generation is stale"));
    }
    let package = profile::PackageSid::derive(&config.profile)?;
    network::Policy::new(package.as_bytes(), config.ipv4_port, config.ipv6_port)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_refuses_an_unprovisioned_root_without_creating_it() -> io::Result<()> {
        let scratch = tempfile::tempdir()?;
        let root = scratch.path().join("absent-identity");
        let executor = token::broker_sid_text()?;
        assert_eq!(
            inspect_startup(&root, &executor).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert!(!root.try_exists()?);
        Ok(())
    }

    #[test]
    fn stale_generation_refuses_before_filter_lookup() {
        let mut config = setup::OwnedProvisionConfig {
            profile: "Cairn.Test.WindowsFence".into(),
            ipv4_port: 12345,
            ipv6_port: 12346,
            policy_generation: network::POLICY_GENERATION.wrapping_add(1),
        };
        let error = current_filter_policy(&config)
            .err()
            .expect("stale generation");
        assert!(error.to_string().contains("generation is stale"));
        config.policy_generation = network::POLICY_GENERATION;
        assert!(current_filter_policy(&config).is_ok());
    }
}

pub fn verify_filesystem(executor_sid: &str, staging: &Path, packaged: bool) -> io::Result<()> {
    let root = identity_root()?;
    let setup = setup::load(&root, executor_sid)?;
    let staging = staging.canonicalize()?;
    let package = if packaged {
        let identity = setup::inspect_identity(&root, executor_sid)?;
        Some(profile::PackageSid::derive(
            &identity.workload_profile_name(),
        )?)
    } else {
        None
    };
    let (fixture, packaged_roots) = if package.is_some() {
        let (fixture, roots) = probe::Fixture::packaged(&staging)?;
        (fixture, Some(roots))
    } else {
        (probe::Fixture::new(&staging)?, None)
    };
    let writable = [fixture.worktree(), fixture.scratch()];
    let readonly = [fixture.readonly()];
    let denied = [fixture.private()];
    let mut control = probe::ProcessFixture::new()?;
    let verifier = control.control()?;
    let lease = match (&package, &packaged_roots) {
        (Some(package), Some(roots)) => lease::Lease::prepare_packaged(
            &setup.lease_path,
            &setup.sid,
            package,
            roots,
            &readonly,
            &denied,
        ),
        _ => lease::Lease::prepare(&setup.lease_path, &setup.sid, &writable, &readonly, &denied),
    };
    let lease = match lease {
        Ok(lease) => lease,
        Err(error) => return Err(retain_fixture(fixture, error)),
    };
    let result = token::run_diagnostic(
        &setup,
        fixture.root(),
        verifier,
        &writable[0],
        &lease,
        package.as_ref(),
    );
    let (fixture, status) = settle_probe(fixture, lease, result)?;
    drop(packaged_roots);
    verify_filesystem_result(&fixture, &mut control, verifier, status)
}

fn verify_filesystem_result(
    fixture: &probe::Fixture,
    control: &mut probe::ProcessFixture,
    verifier: (u32, u32),
    status: u32,
) -> io::Result<()> {
    fixture.verify_postconditions()?;
    if control.control()? != verifier {
        return Err(io::Error::other("Windows process probe control changed"));
    }
    if status != 0 {
        return Err(io::Error::other(format!(
            "Windows filesystem containment verification exited with status {status}"
        )));
    }
    Ok(())
}

fn settle_probe(
    fixture: probe::Fixture,
    lease: lease::Lease,
    result: token::LaunchResult,
) -> io::Result<(probe::Fixture, u32)> {
    let outcome = match result {
        Ok(outcome) => outcome.into_io(),
        Err(error) => return Err(retain_fixture(fixture, error.into())),
    };
    match (lease.settle(), outcome) {
        (Ok(()), outcome) => outcome.map(|status| (fixture, status)),
        (Err(settlement), Ok(_)) => Err(retain_fixture(fixture, settlement)),
        (Err(settlement), Err(error)) => Err(retain_fixture(
            fixture,
            io::Error::other(format!("{error}; lease settlement failed: {settlement}")),
        )),
    }
}

fn retain_fixture(fixture: probe::Fixture, error: io::Error) -> io::Error {
    io::Error::other(format!(
        "{error}; retained probe fixture {}",
        fixture.keep().display()
    ))
}

pub fn dispatch_helper() -> Option<ExitCode> {
    if let Some(status) = token::dispatch_helper() {
        return Some(ExitCode::from(u8::try_from(status).unwrap_or(1)));
    }
    if let Some(exit) = qualification::dispatch() {
        return Some(exit);
    }
    let mut args = std::env::args_os().skip(1);
    let operation = args.next()?;
    if operation == OsStr::new(probe::PROCESS_CONTROL) {
        return Some(
            if args.next().is_none() && probe::wait_on_process_control().is_ok() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            },
        );
    }
    if operation != OsStr::new(FILESYSTEM_PROBE) {
        return None;
    }
    let exit = match (args.next(), args.next(), args.next(), args.next()) {
        (Some(root), Some(pid), Some(session), None) => {
            let result = probe::observe(Path::new(&root));
            let parse = |value: &OsStr| value.to_str().and_then(|value| value.parse::<u32>().ok());
            let process = parse(&pid)
                .zip(parse(&session))
                .map(|(pid, session)| probe::observe_process(pid, session));
            if result == probe::Observation::Refused && process == Some(probe::Observation::Refused)
            {
                ExitCode::SUCCESS
            } else {
                eprintln!(
                    "Windows containment controls: filesystem={result:?}, process={process:?}"
                );
                ExitCode::FAILURE
            }
        }
        _ => ExitCode::FAILURE,
    };
    Some(exit)
}
