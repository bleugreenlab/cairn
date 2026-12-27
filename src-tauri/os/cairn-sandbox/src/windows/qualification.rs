use super::workload::{PreparedWorkload, WorkloadCommand, WorkloadExit, WorkloadIdentity};
use super::{network_events, network_probe, probe, probe_socket, profile, token};
use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::net::SocketAddr;
use std::os::windows::fs::OpenOptionsExt;
use std::path::Path;
use std::process::{Command, ExitCode, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;

const OPERATION: &str = "--cairn-windows-relay-probe";
const CALLBACK_OPERATION: &str = "--cairn-windows-live-callback-probe";
const DESCENDANT_OPERATION: &str = "--cairn-windows-descendant-egress-probe";
const RESULT_FILES: [&str; 2] = ["initial-egress.json", "descendant-egress.json"];
const MAX_RESULT: u64 = 4096;

pub fn verify_network(staging: &Path, off_v4: SocketAddr, off_v6: SocketAddr) -> io::Result<()> {
    qualify_network(
        staging,
        off_v4,
        off_v6,
        network_probe::Fixtures::bind,
        Instant::now() + Duration::from_secs(60),
    )
}

pub fn verify_live_direct_egress(
    staging: &Path,
    off_v4: SocketAddr,
    off_v6: SocketAddr,
) -> io::Result<()> {
    qualify_network(
        staging,
        off_v4,
        off_v6,
        network_probe::Fixtures::beside_live_relay,
        Instant::now() + Duration::from_secs(60),
    )
}

fn qualify_network(
    staging: &Path,
    off_v4: SocketAddr,
    off_v6: SocketAddr,
    bind: fn(SocketAddr, SocketAddr, [u16; 2]) -> io::Result<network_probe::Fixtures>,
    deadline: Instant,
) -> io::Result<()> {
    let identity = WorkloadIdentity::load()?;
    network_events::verify_enumeration_access()?;
    qualify_with_identity(&identity, staging, off_v4, off_v6, bind, deadline)
}

fn qualify_with_identity(
    identity: &Arc<WorkloadIdentity>,
    staging: &Path,
    off_v4: SocketAddr,
    off_v6: SocketAddr,
    bind: fn(SocketAddr, SocketAddr, [u16; 2]) -> io::Result<network_probe::Fixtures>,
    deadline: Instant,
) -> io::Result<()> {
    let config = &identity.config;
    let package = identity.package();
    let policy = identity.policy();
    let fixtures = bind(off_v4, off_v6, [config.ipv4_port, config.ipv6_port])
        .map_err(|error| io::Error::other(format!("Windows fixture setup unmeasured: {error}")))?;
    let staging = staging.canonicalize()?;
    let mut failures = Vec::new();
    for fixture in fixtures.iter() {
        check_budget(deadline)?;
        let ids = policy.tcp_block_filter_ids(fixture.target())?;
        let verdicts = fixture.measure(package.as_bytes(), &ids, deadline, |target, budget| {
            let start = SystemTime::now();
            let attempts = run_probe(identity, &staging, target, budget, deadline)?;
            let end = SystemTime::now();
            let mut results = [None, None];
            for ((result, attempt), source) in results
                .iter_mut()
                .zip(attempts)
                .zip(["initial", "descendant"])
            {
                let Some(attempt) = attempt else { continue };
                check_budget(deadline)?;
                let drop = if attempt.outcome == network_probe::ConnectOutcome::ConnectFailed
                    && !ids.is_empty()
                {
                    match network_events::collect(attempt.connection, package, &ids, start..=end) {
                        Ok(drop) => Some(drop),
                        Err(error) => {
                            eprintln!(
                                "Windows WFP evidence for {source} probe to {target}: {error}"
                            );
                            None
                        }
                    }
                } else {
                    None
                };
                *result = Some(network_probe::ProbeResult { attempt, drop });
            }
            if policy.tcp_block_filter_ids(target)? != ids {
                return Err(io::Error::other(
                    "Windows WFP filter identity changed during the probe",
                ));
            }
            Ok(results)
        });
        let expected = match fixture.case() {
            network_probe::Case::Relay => network_probe::Verdict::Reachable,
            _ => network_probe::Verdict::Blocked,
        };
        for (source, verdict) in ["initial", "descendant"].into_iter().zip(verdicts) {
            if verdict != expected {
                failures.push(format!(
                    "{source} {:?} {}: {verdict:?}",
                    fixture.case(),
                    fixture.target()
                ));
            }
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "Windows relay qualification did not pass: {}",
            failures.join("; ")
        )))
    }
}

pub fn verify_live_relay(staging: &Path) -> io::Result<()> {
    verify_live_relay_until(staging, Instant::now() + Duration::from_secs(60))
}

fn check_budget(deadline: Instant) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "Windows network probe budget expired",
        ));
    }
    Ok(())
}

fn verify_live_relay_until(staging: &Path, deadline: Instant) -> io::Result<()> {
    verify_live_relay_with_identity(&WorkloadIdentity::load()?, staging, deadline)
}

fn verify_live_relay_with_identity(
    identity: &Arc<WorkloadIdentity>,
    staging: &Path,
    deadline: Instant,
) -> io::Result<()> {
    let staging = staging.canonicalize()?;
    for address in [
        SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, identity.config.ipv4_port)),
        SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, identity.config.ipv6_port)),
    ] {
        run_child_probe(
            identity,
            &staging,
            deadline,
            |image, _| {
                cairn_common::spawn::windows_command_line(
                    image.as_os_str(),
                    &[
                        OsStr::new(CALLBACK_OPERATION),
                        OsStr::new(&address.to_string()),
                        OsStr::new(&identity.config.profile),
                    ],
                )
            },
            |_| Ok(()),
        )
        .map_err(|error| io::Error::other(format!("Windows callback relay {address}: {error}")))?;
    }
    Ok(())
}

fn run_probe(
    identity: &Arc<WorkloadIdentity>,
    staging: &Path,
    target: SocketAddr,
    budget: Duration,
    deadline: Instant,
) -> io::Result<[Option<network_probe::Attempt>; 2]> {
    let target = target.to_string();
    let millis = budget.as_millis().to_string();
    run_child_probe(
        identity,
        staging,
        deadline,
        |image, cwd| {
            cairn_common::spawn::windows_command_line(
                image.as_os_str(),
                &[
                    OsStr::new(OPERATION),
                    cwd.join(RESULT_FILES[0]).as_os_str(),
                    OsStr::new(&target),
                    OsStr::new(&millis),
                    OsStr::new(&identity.config.profile),
                ],
            )
        },
        |cwd| {
            Ok(
                RESULT_FILES.map(|file| match read_attempt(&cwd.join(file)) {
                    Ok(attempt) => Some(attempt),
                    Err(error) => {
                        eprintln!("Windows fixture result {file} unmeasured: {error}");
                        None
                    }
                }),
            )
        },
    )
}

fn run_child_probe<T>(
    identity: &Arc<WorkloadIdentity>,
    staging: &Path,
    deadline: Instant,
    command_line: impl FnOnce(&Path, &Path) -> io::Result<Vec<u16>>,
    observe_result: impl FnOnce(&Path) -> io::Result<T>,
) -> io::Result<T> {
    check_budget(deadline)?;
    let image = std::env::current_exe()?;
    let _pinned_image = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .open(&image)?;
    let (fixture, roots) = probe::Fixture::packaged(staging)?;
    let cwd = roots[0].path().to_path_buf();
    let line = command_line(&image, &cwd)?;
    let ticket = match PreparedWorkload::prepare(identity, Vec::from(roots), &cwd) {
        Ok(ticket) => ticket,
        Err(error) => return Err(super::retain_fixture(fixture, error)),
    };
    let status = match ticket.run_diagnostic(
        WorkloadCommand {
            executable: &image,
            command_line: &line,
            environment: &[],
        },
        deadline,
    ) {
        Ok(WorkloadExit::Exited(status)) => status,
        Ok(
            WorkloadExit::Cancelled(error)
            | WorkloadExit::TimedOut(error)
            | WorkloadExit::Failed(error),
        ) => {
            return Err(error);
        }
        Err(error) => return Err(super::retain_fixture(fixture, error)),
    };
    if status != 0 {
        return Err(io::Error::other(format!(
            "Windows relay probe exited with status {status}"
        )));
    }
    observe_result(&cwd)
}

fn read_attempt(output: &Path) -> io::Result<network_probe::Attempt> {
    let mut bytes = Vec::new();
    File::open(output)?
        .take(MAX_RESULT + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_RESULT {
        return Err(io::Error::other("oversized Windows relay probe result"));
    }
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}

fn observe(
    output: &Path,
    target: SocketAddr,
    millis: u64,
    package: &profile::PackageSid,
    result_file: &str,
) -> io::Result<()> {
    if !output.is_absolute()
        || output.file_name() != Some(OsStr::new(result_file))
        || millis == 0
        || millis > 2_000
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid Windows relay probe arguments",
        ));
    }
    let mut source = target;
    source.set_port(0);
    let attempt = probe_socket::connect_bound_checked(
        source,
        target,
        Instant::now() + Duration::from_millis(millis),
        || token::verify_probe_network_identity(package),
    )?;
    let output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(output)?;
    serde_json::to_writer(output, &attempt).map_err(io::Error::other)
}

fn observe_pair(output: &Path, target: SocketAddr, millis: u64, profile: &str) -> io::Result<()> {
    let package = profile::PackageSid::derive(profile)?;
    observe(output, target, millis, &package, RESULT_FILES[0])?;

    // WHY: CREATE_NO_WINDOW prevents AppContainer console initialization. The broker
    // pins this descendant's image and bounds it on the same private desktop and job.
    let status = Command::new(std::env::current_exe()?)
        .args([
            OsStr::new(DESCENDANT_OPERATION),
            output.with_file_name(RESULT_FILES[1]).as_os_str(),
            OsStr::new(&target.to_string()),
            OsStr::new(&millis.to_string()),
            OsStr::new(profile),
        ])
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()?;
    if status.success() {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "Windows descendant probe unmeasured: exited with {status}"
        )))
    }
}

pub(super) fn dispatch() -> Option<ExitCode> {
    let mut args = std::env::args_os().skip(1);
    let operation = args.next()?;
    if operation == OsStr::new(CALLBACK_OPERATION) {
        let result = match (args.next(), args.next(), args.next()) {
            (Some(target), Some(profile), None) => target
                .to_str()
                .and_then(|value| value.parse().ok())
                .zip(profile.to_str())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid live relay probe arguments",
                    )
                })
                .and_then(|(target, profile)| {
                    let package = profile::PackageSid::derive(profile)?;
                    probe_socket::probe_callback_relay_checked(
                        target,
                        Instant::now() + Duration::from_secs(2),
                        || token::verify_probe_network_identity(&package),
                    )
                }),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "missing live relay probe arguments",
            )),
        };
        return Some(report_result(result));
    }
    let descendant = operation == OsStr::new(DESCENDANT_OPERATION);
    if !descendant && operation != OsStr::new(OPERATION) {
        return None;
    }
    let result = match (
        args.next(),
        args.next(),
        args.next(),
        args.next(),
        args.next(),
    ) {
        (Some(output), Some(target), Some(millis), Some(profile), None) => {
            match (
                target.to_str().and_then(|value| value.parse().ok()),
                millis.to_str().and_then(|value| value.parse().ok()),
            ) {
                (Some(target), Some(millis)) => profile
                    .to_str()
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "invalid Windows relay probe profile",
                        )
                    })
                    .and_then(|profile| {
                        if descendant {
                            let package = profile::PackageSid::derive(profile)?;
                            observe(
                                Path::new(&output),
                                target,
                                millis,
                                &package,
                                RESULT_FILES[1],
                            )
                        } else {
                            observe_pair(Path::new(&output), target, millis, profile)
                        }
                    }),
                _ => Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid Windows relay probe target or timeout",
                )),
            }
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "missing Windows relay probe arguments",
        )),
    };
    Some(report_result(result))
}

fn report_result(result: io::Result<()>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Windows relay probe: {error}");
            ExitCode::FAILURE
        }
    }
}
