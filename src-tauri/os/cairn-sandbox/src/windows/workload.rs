use super::{lease, network, profile, setup, token};
use std::ffi::OsString;
use std::io;
use std::num::NonZeroU32;
use std::os::windows::io::BorrowedHandle;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

pub(super) struct WorkloadIdentity {
    setup: setup::Setup,
    package: profile::PackageSid,
    policy: network::Policy,
    pub(super) config: setup::OwnedProvisionConfig,
}

impl WorkloadIdentity {
    pub(super) fn load() -> io::Result<Arc<Self>> {
        let root = super::identity_root()?;
        let executor = token::broker_sid_text()?;
        let setup = setup::load(&root, &executor)?;
        let metadata = setup::inspect_identity(&root, &executor)?;
        setup::verify_profile_receipt(&metadata)?;
        let config = setup::read_provision(&root, &executor)?;
        if token::sid_text(&setup.sid)? != metadata.account_sid()
            || config.profile != metadata.workload_profile_name()
            || config.policy_generation != network::POLICY_GENERATION
        {
            return Err(lease::refuse(
                "Windows workload identity or policy generation changed",
            ));
        }
        let package = profile::PackageSid::derive(&config.profile)?;
        let policy = network::Policy::new(package.as_bytes(), config.ipv4_port, config.ipv6_port)?;
        policy.verify()?;
        Ok(Arc::new(Self {
            setup,
            package,
            policy,
            config,
        }))
    }

    pub(super) fn package(&self) -> &profile::PackageSid {
        &self.package
    }

    pub(super) fn policy(&self) -> &network::Policy {
        &self.policy
    }
}

pub struct BatchRoots {
    checkout: lease::PackagedRoot,
    scratch: lease::PackagedRoot,
}

impl BatchRoots {
    pub fn create(staging: &Path) -> io::Result<Self> {
        use std::ffi::OsStr;
        Ok(Self {
            checkout: lease::PackagedRoot::create(staging, OsStr::new("worktree"))?,
            scratch: lease::PackagedRoot::create(staging, OsStr::new("scratch"))?,
        })
    }

    pub fn checkout(&self) -> &Path {
        self.checkout.path()
    }

    pub fn scratch(&self) -> &Path {
        self.scratch.path()
    }

    pub(super) fn into_parts(self) -> [lease::PackagedRoot; 2] {
        [self.checkout, self.scratch]
    }

    pub fn prepare(self, cwd: &Path, checkout_writable: bool) -> io::Result<PreparedWorkload> {
        let identity = WorkloadIdentity::load()?;
        if checkout_writable {
            PreparedWorkload::prepare(&identity, Vec::from(self.into_parts()), cwd)
        } else {
            if cwd != self.checkout() {
                return Err(lease::refuse(
                    "Windows read-only workload must start at its owned checkout root",
                ));
            }
            PreparedWorkload::prepare_readonly_checkout(&identity, self.checkout, self.scratch)
        }
    }
}

#[derive(Debug)]
pub enum WorkloadExit {
    Exited(u32),
    Cancelled(io::Error),
    TimedOut(io::Error),
    Failed(io::Error),
}

impl From<token::SettledLaunch> for WorkloadExit {
    fn from(exit: token::SettledLaunch) -> Self {
        match exit {
            token::SettledLaunch::Exited(code) => Self::Exited(code),
            token::SettledLaunch::Cancelled(error) => Self::Cancelled(error),
            token::SettledLaunch::TimedOut(error) => Self::TimedOut(error),
            token::SettledLaunch::Failed(error) => Self::Failed(error),
        }
    }
}

pub struct WorkloadCommand<'a> {
    pub executable: &'a Path,
    pub command_line: &'a [u16],
    pub environment: &'a [(OsString, OsString)],
}

#[must_use]
pub struct PreparedWorkload {
    identity: Arc<WorkloadIdentity>,
    scope: WorkloadScope,
}

struct WorkloadScope {
    pending: Option<lease::Lease>,
    roots: WorkloadRoots,
}

enum WorkloadRoots {
    Writable {
        roots: Vec<lease::PackagedRoot>,
        cwd: std::path::PathBuf,
    },
    ReadOnlyCheckout {
        checkout: lease::PackagedRoot,
        scratch: lease::PackagedRoot,
    },
    FilesystemProbe {
        roots: [lease::PackagedRoot; 2],
        readonly: std::path::PathBuf,
        denied: std::path::PathBuf,
    },
}

impl WorkloadRoots {
    fn cwd(&self) -> &Path {
        match self {
            Self::Writable { cwd, .. } => cwd,
            Self::ReadOnlyCheckout { checkout, .. } => checkout.path(),
            Self::FilesystemProbe { roots, .. } => roots[0].path(),
        }
    }
}

impl WorkloadScope {
    fn prepare(
        state: &Path,
        account: &[u8],
        package: &profile::PackageSid,
        roots: Vec<lease::PackagedRoot>,
        cwd: &Path,
    ) -> io::Result<Self> {
        let under_owned_root = roots.iter().any(|root| {
            cwd.strip_prefix(root.path()).is_ok_and(|relative| {
                relative.components().all(|component| {
                    matches!(component, std::path::Component::Normal(name) if lease::valid_component(name))
                })
            })
        });
        if !under_owned_root {
            return Err(lease::refuse(
                "Windows working directory must be inside an owned packaged root",
            ));
        }
        let scope = Self::prepare_roots(
            state,
            account,
            package,
            WorkloadRoots::Writable {
                roots,
                cwd: cwd.to_owned(),
            },
        )?;
        if let Err(error) = scope
            .pending
            .as_ref()
            .expect("unstarted Windows workload")
            .pin_working_directory(account, Some(package.as_bytes()), cwd)
        {
            return Err(scope.refuse_before_launch(error));
        }
        Ok(scope)
    }

    fn prepare_roots(
        state: &Path,
        account: &[u8],
        package: &profile::PackageSid,
        roots: WorkloadRoots,
    ) -> io::Result<Self> {
        let lease = match &roots {
            WorkloadRoots::Writable { roots, .. } => {
                lease::Lease::prepare_packaged(state, account, package, roots, &[], &[])?
            }
            WorkloadRoots::ReadOnlyCheckout { checkout, scratch } => {
                lease::Lease::prepare_readonly_checkout(state, account, package, checkout, scratch)?
            }
            WorkloadRoots::FilesystemProbe {
                roots,
                readonly,
                denied,
            } => lease::Lease::prepare_packaged(
                state,
                account,
                package,
                roots,
                std::slice::from_ref(readonly),
                std::slice::from_ref(denied),
            )?,
        };
        Ok(Self {
            pending: Some(lease),
            roots,
        })
    }

    fn refuse_before_launch(self, error: io::Error) -> io::Error {
        match self.execute(|_, _| Ok(token::SettledLaunch::Failed(error))) {
            Ok(WorkloadExit::Failed(error)) | Err(error) => error,
            _ => unreachable!(),
        }
    }

    fn verify_policy(&self, policy: &network::Policy) -> io::Result<()> {
        policy
            .verify_for_launch(self.pending.as_ref().expect("unstarted Windows workload"))
            .map(drop)
    }

    fn execute(
        mut self,
        launch: impl FnOnce(&lease::Lease, &Path) -> token::LaunchResult,
    ) -> io::Result<WorkloadExit> {
        // WHY: Once a launch is attempted, only the explicit job-drain proof can authorize ACL settlement.
        let lease = self.pending.take().expect("unstarted Windows workload");
        let outcome = launch(&lease, self.roots.cwd()).map_err(io::Error::from)?;
        if let Err(error) = lease.settle() {
            return Err(match outcome.into_io() {
                Ok(_) => error,
                Err(launch) => {
                    io::Error::other(format!("{launch}; lease settlement failed: {error}"))
                }
            });
        }
        Ok(outcome.into())
    }
}

impl Drop for WorkloadScope {
    fn drop(&mut self) {
        if let Some(lease) = self.pending.take() {
            let _ = lease.settle();
        }
    }
}

impl PreparedWorkload {
    pub(super) fn prepare(
        identity: &Arc<WorkloadIdentity>,
        roots: Vec<lease::PackagedRoot>,
        cwd: &Path,
    ) -> io::Result<Self> {
        let scope = WorkloadScope::prepare(
            &identity.setup.lease_path,
            &identity.setup.sid,
            &identity.package,
            roots,
            cwd,
        )?;
        Self::with_scope(identity, scope)
    }

    pub(super) fn prepare_readonly_checkout(
        identity: &Arc<WorkloadIdentity>,
        checkout: lease::PackagedRoot,
        scratch: lease::PackagedRoot,
    ) -> io::Result<Self> {
        let scope = WorkloadScope::prepare_roots(
            &identity.setup.lease_path,
            &identity.setup.sid,
            &identity.package,
            WorkloadRoots::ReadOnlyCheckout { checkout, scratch },
        )?;
        Self::with_scope(identity, scope)
    }

    pub(super) fn prepare_filesystem_probe(
        identity: &Arc<WorkloadIdentity>,
        fixture: &super::probe::Fixture,
        roots: [lease::PackagedRoot; 2],
    ) -> io::Result<Self> {
        let scope = WorkloadScope::prepare_roots(
            &identity.setup.lease_path,
            &identity.setup.sid,
            &identity.package,
            WorkloadRoots::FilesystemProbe {
                roots,
                readonly: fixture.readonly(),
                denied: fixture.private(),
            },
        )?;
        Self::with_scope(identity, scope)
    }

    fn with_scope(identity: &Arc<WorkloadIdentity>, scope: WorkloadScope) -> io::Result<Self> {
        if let Err(error) = scope.verify_policy(&identity.policy) {
            return Err(scope.refuse_before_launch(error));
        }
        Ok(Self {
            identity: Arc::clone(identity),
            scope,
        })
    }

    pub fn run(
        self,
        command: WorkloadCommand<'_>,
        [stdin, stdout, stderr]: [BorrowedHandle<'_>; 3],
        stop_requested: &AtomicBool,
        deadline: Option<Instant>,
        admit: impl FnOnce(NonZeroU32) -> io::Result<()>,
    ) -> io::Result<WorkloadExit> {
        self.scope.execute(|lease, cwd| {
            let stdio = match token::LaunchStdio::new(stdin, stdout, stderr) {
                Ok(stdio) => stdio,
                Err(error) => return Ok(token::SettledLaunch::Failed(error)),
            };
            self.identity.launch(
                (lease, cwd),
                command,
                stdio,
                token::LaunchControl {
                    stop_requested: &|| stop_requested.load(Ordering::Acquire),
                    deadline,
                },
                admit,
            )
        })
    }

    pub(super) fn run_diagnostic(
        self,
        command: WorkloadCommand<'_>,
        deadline: Instant,
    ) -> io::Result<WorkloadExit> {
        let control = token::LaunchControl::until(deadline);
        self.scope.execute(|lease, cwd| {
            token::with_verifier_stdio(|stdio| {
                self.identity
                    .launch((lease, cwd), command, stdio, control, |_| Ok(()))
            })
        })
    }
}

impl WorkloadIdentity {
    fn launch(
        &self,
        (lease, cwd): (&lease::Lease, &Path),
        command: WorkloadCommand<'_>,
        stdio: token::LaunchStdio<'_>,
        control: token::LaunchControl<'_>,
        admit: impl FnOnce(NonZeroU32) -> io::Result<()>,
    ) -> token::LaunchResult {
        let verified = match self.policy.verify_for_launch(lease) {
            Ok(verified) => verified,
            Err(error) => return Ok(token::SettledLaunch::Failed(error)),
        };
        token::run_workload(
            &self.setup,
            command.executable,
            command.command_line,
            cwd,
            command.environment,
            &self.package,
            &verified,
            stdio,
            control,
            admit,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsStr;
    use std::fs;

    #[test]
    fn batch_roots_are_create_only_and_remain_unleased_during_preparation() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let roots = BatchRoots::create(temp.path())?;
        assert_ne!(roots.checkout(), roots.scratch());
        fs::write(roots.checkout().join("source"), b"trusted preparation")?;
        assert!(BatchRoots::create(temp.path()).is_err());
        assert_eq!(
            fs::read(roots.checkout().join("source"))?,
            b"trusted preparation"
        );
        assert!(fs::read_dir(roots.scratch())?.next().is_none());
        Ok(())
    }

    #[test]
    fn readonly_checkout_selects_only_its_owned_root_as_cwd() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let state = temp.path().join("state");
        let staging = temp.path().join("staging");
        fs::create_dir(&state)?;
        fs::create_dir(&staging)?;
        let package = profile::PackageSid::derive("Cairn.Workload.Scope.Test")?;
        let account = [
            1, 4, 0, 0, 0, 0, 0, 5, 21, 0, 0, 0, 42, 0, 0, 0, 43, 0, 0, 0, 44, 0, 0, 0,
        ];
        let checkout = lease::PackagedRoot::create(&staging, OsStr::new("checkout"))?;
        let scratch = lease::PackagedRoot::create(&staging, OsStr::new("scratch"))?;
        let scratch_path = scratch.path().to_owned();
        let subdir = checkout.path().join("subdir");
        fs::create_dir(&subdir)?;
        fs::write(subdir.join("existing"), b"canary")?;
        let scope = WorkloadScope::prepare_roots(
            &state,
            &account,
            &package,
            WorkloadRoots::ReadOnlyCheckout { checkout, scratch },
        )?;
        let other = profile::PackageSid::derive("Cairn.Workload.Other.Test")?;
        let lease = scope.pending.as_ref().unwrap();
        let cwd = scope.roots.cwd();
        assert_eq!(
            lease
                .pin_working_directory(&account, Some(package.as_bytes()), cwd)?
                .path,
            cwd
        );
        for path in [&scratch_path, &subdir, &staging] {
            assert!(lease
                .pin_working_directory(&account, Some(package.as_bytes()), path)
                .is_err());
        }
        assert!(lease
            .pin_working_directory(&account, Some(other.as_bytes()), cwd)
            .is_err());
        assert!(lease.pin_working_directory(&account, None, cwd).is_err());
        assert!(matches!(
            scope.execute(|_, _| Ok(token::SettledLaunch::Exited(0)))?,
            WorkloadExit::Exited(0)
        ));
        drop(lease::IdleLease::acquire(&state)?);
        assert_eq!(fs::read(subdir.join("existing"))?, b"canary");
        Ok(())
    }

    #[test]
    fn workload_refuses_outside_cwd_and_wrong_policy_and_releases_owned_lease() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let state = temp.path().join("state");
        let staging = temp.path().join("staging");
        fs::create_dir(&state)?;
        fs::create_dir(&staging)?;
        let package = profile::PackageSid::derive("Cairn.Workload.Scope.Test")?;
        let account = [
            1, 4, 0, 0, 0, 0, 0, 5, 21, 0, 0, 0, 42, 0, 0, 0, 43, 0, 0, 0, 44, 0, 0, 0,
        ];
        let root = lease::PackagedRoot::create(&staging, OsStr::new("outside-test"))?;
        let refused = WorkloadScope::prepare(&state, &account, &package, vec![root], &staging);
        assert!(matches!(refused, Err(error) if error.to_string().contains("owned packaged root")));
        drop(lease::IdleLease::acquire(&state)?);

        let root = lease::PackagedRoot::create(&staging, OsStr::new("work"))?;
        let work = root.path().to_path_buf();
        let cwd = work.join("nested");
        fs::create_dir(&cwd)?;
        let incomplete = lease::PackagedRoot::create(&staging, OsStr::new("incomplete"))?;
        let missing = incomplete.path().join("missing");
        let failed = WorkloadScope::prepare(&state, &account, &package, vec![incomplete], &missing);
        assert!(matches!(failed, Err(error) if error.kind() == io::ErrorKind::NotFound));
        drop(lease::IdleLease::acquire(&state)?);
        let scope = WorkloadScope::prepare(&state, &account, &package, vec![root], &cwd)?;
        assert!(lease::IdleLease::acquire(&state).is_err());

        let other = profile::PackageSid::derive("Cairn.Workload.Other.Test")?;
        let policy = network::Policy::new(other.as_bytes(), 8010, 8011)?;
        let mismatch = match scope.verify_policy(&policy) {
            Err(error) => error,
            Ok(()) => panic!("policy for another package was accepted"),
        };
        assert!(mismatch.to_string().contains("package does not own"));
        let exit = scope.execute(|_, actual_cwd| {
            assert_eq!(actual_cwd, cwd);
            Ok(token::SettledLaunch::Failed(mismatch))
        })?;
        assert!(matches!(exit, WorkloadExit::Failed(_)));
        drop(lease::IdleLease::acquire(&state)?);
        fs::remove_dir(cwd)?;

        let root = lease::PackagedRoot::create(&staging, OsStr::new("abandoned"))?;
        let cwd = root.path().to_path_buf();
        let abandoned = WorkloadScope::prepare(&state, &account, &package, vec![root], &cwd)?;
        assert!(lease::IdleLease::acquire(&state).is_err());
        drop(abandoned);
        drop(lease::IdleLease::acquire(&state)?);
        fs::remove_dir(cwd)?;
        Ok(())
    }
}
