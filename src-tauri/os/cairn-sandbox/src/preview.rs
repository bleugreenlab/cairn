//! The confinement every branch-preview process runs under (see
//! `docs/previews.md`).
//!
//! A preview runs branch code on the operator's own machine: the branch's
//! Vite and its plugins, its `bun install` lifecycle scripts, its `cargo build`
//! build scripts and proc macros, and a `cairn-orch` built from the branch.
//! None of it may act as the operator. So the executor spawns each of those
//! processes under one policy, built here, that:
//!
//! - writes only the preview's own directories (its home, temp, database
//!   clone, checkout and Cargo target);
//! - reads everything but the operator's home, every Cairn home and the
//!   executor's build root, except the toolchain subtrees a build needs
//!   (`~/.cargo/registry`, never `~/.cargo`) and the preview's own
//!   directories. The home is withheld whole rather than by listing the
//!   credential files in it, so a credential nobody has named yet is withheld
//!   too;
//! - binds, accepts and dials loopback on its own ports and nothing else, and
//!   looks up no Mach service, which is what keeps the keychain, DNS and every
//!   other host daemon out of reach. A process that serves nothing (the
//!   dependency install, the runner build) names no port and reaches no
//!   socket at all;
//! - refuses a few paths that toolchains probe and carry on without (Cargo's
//!   package-cache locks, Xcode's user Toolchains directory) without tagging
//!   the refusal ([`preview_quiet_probes`]). A tagged denial is evidence that
//!   the policy, and so Cairn, broke the process; a probe the toolchain
//!   tolerates is not, and left tagged it would be the first denial found;
//! - is closed by the operator credential floor, like every other fence.
//!
//! The profile is the one the executor applies at spawn, never one a preview
//! applies to itself: macOS refuses a second Seatbelt profile inside a
//! sandboxed process, and nothing a preview runs is trusted to apply it.
//!
//! Linux cannot withhold a subtree inside a readable tree (Landlock only
//! allow-lists), so a preview policy refuses to spawn there rather than run
//! with its reads open.

use std::path::{Path, PathBuf};

use crate::operator_credential::OperatorCredentialFloor;
use crate::{NetworkScope, PolicyReach, ReadScope, SandboxPolicy, ViolationTag};

/// What one preview process may touch, before the machine's own roots are
/// added. The executor builds it from the preview's spawn request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PreviewScope {
    /// The preview's own directories, the only places it writes. The first is
    /// the process's working root.
    pub own: Vec<PathBuf>,
    /// Directories the preview reads and never writes, inside a withheld root:
    /// the shared main-built runner binary and the checkout's dependency tree
    /// when they live under the build root.
    pub readable: Vec<PathBuf>,
    /// Roots withheld beyond the operator's home and every Cairn home, which
    /// [`SandboxPolicy::for_preview`] always withholds: the executor's build
    /// root, which holds every other cell's checkout and scratch.
    pub withheld: Vec<PathBuf>,
    /// Toolchain subtrees inside a withheld root that builds read
    /// ([`preview_toolchain_reads`]).
    pub toolchain: Vec<PathBuf>,
    /// The loopback ports this process serves on and dials. Empty for a
    /// process that serves nothing, which then binds and dials no port.
    pub ports: Vec<u16>,
    /// Probes the policy refuses without a tagged violation
    /// ([`preview_quiet_probes`]). One that does not apply to this scope is
    /// left out of the policy, never a reason to refuse the spawn.
    pub quiet: Vec<QuietProbe>,
}

/// An access a toolchain makes and carries on without when it is refused. The
/// preview policy refuses it exactly as before but tags no violation for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuietProbe {
    /// Any write to the path or beneath it, and any read of it where the
    /// policy withholds it. Reads the policy allows stay allowed.
    Subtree(PathBuf),
    /// Setting an extended attribute on the path itself, and nothing else:
    /// any other write to it, or reads of what it holds, are untouched.
    Xattr(PathBuf),
}

impl QuietProbe {
    pub fn path(&self) -> &Path {
        match self {
            Self::Subtree(path) | Self::Xattr(path) => path,
        }
    }
}

impl SandboxPolicy {
    /// The policy a branch-preview process runs under; see the module docs.
    ///
    /// Refuses a scope whose own or readable directories would reach the
    /// operator's home itself, a Cairn home, or a withheld root whole: the
    /// preview's directories are carved out of those roots, never the roots.
    pub fn for_preview(scope: &PreviewScope) -> Result<Self, String> {
        Self::for_preview_on(scope, &OperatorCredentialFloor::for_this_machine())
    }

    pub fn for_preview_on(
        scope: &PreviewScope,
        floor: &OperatorCredentialFloor,
    ) -> Result<Self, String> {
        let Some((working, rest)) = scope.own.split_first() else {
            return Err("a preview names at least one directory of its own".into());
        };
        if let Some(port) = scope.ports.iter().find(|port| **port == 0) {
            return Err(format!(
                "a preview's port must be the one it binds, not {port}"
            ));
        }
        let mut withheld: Vec<PathBuf> = Vec::new();
        let mut push = |path: PathBuf| {
            if !withheld.iter().any(|known| known == &path) {
                withheld.push(path);
            }
        };
        if let Some(home) = floor.os_home() {
            push(home.to_path_buf());
        }
        for home in floor.every_home() {
            push(home);
        }
        for root in &scope.withheld {
            push(root.clone());
        }
        let homes = floor.every_home();
        let opened = scope
            .own
            .iter()
            .chain(&scope.readable)
            .chain(&scope.toolchain);
        for path in opened {
            if !path.is_absolute() {
                return Err(format!(
                    "a preview directory must be absolute: {}",
                    path.display()
                ));
            }
            if let Some(root) = withheld
                .iter()
                .find(|root| crate::paths_overlap(root, path) && !beneath(path, root))
            {
                return Err(format!(
                    "{} would open {}, which a preview never reads",
                    path.display(),
                    root.display()
                ));
            }
            if let Some(home) = homes.iter().find(|home| crate::paths_overlap(home, path)) {
                return Err(format!(
                    "{} reaches the Cairn home {}, which a preview never reads",
                    path.display(),
                    home.display()
                ));
            }
        }
        let mut carved: Vec<PathBuf> = scope.readable.clone();
        for path in &scope.toolchain {
            if !carved.contains(path) {
                carved.push(path.clone());
            }
        }
        Ok(Self {
            worktree: working.clone(),
            writable_extra: rest.to_vec(),
            deny_read: Vec::new(),
            readable_extra: Vec::new(),
            writable_regex: Vec::new(),
            worktree_writable: true,
            socket_resolvable: Vec::new(),
            control_sockets: Vec::new(),
            violation_tag: ViolationTag::fresh(),
            reach: PolicyReach {
                // The build root's directories can be listed on the way down
                // to the preview's own; the homes' cannot.
                reads: ReadScope::Withholding {
                    withheld,
                    carved,
                    listable: scope.withheld.clone(),
                    quiet: scope
                        .quiet
                        .iter()
                        .filter(|probe| quiet_probe_applies(probe, scope))
                        .cloned()
                        .collect(),
                },
                network: NetworkScope::Loopback {
                    ports: scope.ports.clone(),
                },
            },
            withheld_logins: crate::withheld_from_fenced_runs(),
        })
    }
}

/// Whether a quiet probe silences something this policy refuses and nothing it
/// opens. A relative probe does not apply, nor one the preview's own
/// directories reach (it writes there, so nothing is refused). A subtree probe
/// must also stay clear of every readable and toolchain directory, so its quiet
/// rules never cover a path the policy opens. Writes are refused everywhere
/// outside the preview's own directories, so a probe whose path resolves
/// outside every withheld root (a symlinked Cargo home) still applies; only
/// its reads, which are allowed there, are left alone (see `sbpl_profile`).
fn quiet_probe_applies(probe: &QuietProbe, scope: &PreviewScope) -> bool {
    let path = probe.path();
    if !path.is_absolute() {
        return false;
    }
    match probe {
        QuietProbe::Subtree(_) => !scope
            .own
            .iter()
            .chain(&scope.readable)
            .chain(&scope.toolchain)
            .any(|opened| crate::paths_overlap(opened, path)),
        QuietProbe::Xattr(_) => !scope
            .own
            .iter()
            .any(|own| path == own.as_path() || beneath(path, own)),
    }
}

/// Whether `path` lies strictly beneath `root`, compared canonically the way
/// [`crate::paths_overlap`] compares.
fn beneath(path: &Path, root: &Path) -> bool {
    let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let root = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    path != root && path.starts_with(&root)
}

/// The toolchain subtrees inside the operator's home that a preview's builds
/// read: Cargo's binaries, registry and git checkouts and its config (never
/// its home, which holds `credentials.toml`), rustup's toolchains, and the
/// directory of any toolchain program on `PATH` whose real location is under
/// the home. Read from this process's environment, so the executor answers
/// for its own machine.
pub fn preview_toolchain_reads() -> Vec<PathBuf> {
    let Some(home) = cairn_common::paths::os_home_dir() else {
        return Vec::new();
    };
    toolchain_reads_in(
        &home,
        std::env::var_os("CARGO_HOME").map(PathBuf::from),
        std::env::var_os("RUSTUP_HOME").map(PathBuf::from),
        std::env::var_os("PATH").as_deref(),
    )
}

/// The accesses a preview's toolchains make and carry on without, which the
/// policy refuses without tagging a violation. Measured from an offline `cargo
/// build` with a `cc` build script under the policy; each entry names the tool
/// that tolerates it. Read from this process's environment, so the executor
/// answers for its own machine; the policy leaves out any that do not apply.
pub fn preview_quiet_probes() -> Vec<QuietProbe> {
    let Some(home) = cairn_common::paths::os_home_dir() else {
        return Vec::new();
    };
    quiet_probes_in(&home, std::env::var_os("CARGO_HOME").map(PathBuf::from))
}

fn quiet_probes_in(home: &Path, cargo_home: Option<PathBuf>) -> Vec<QuietProbe> {
    let cargo_home = cargo_home.unwrap_or_else(|| home.join(".cargo"));
    [
        // Cargo's package-cache locks: it opens them read-write to lock, and
        // an offline build that cannot goes on without the lock.
        QuietProbe::Subtree(cargo_home.join(".package-cache")),
        QuietProbe::Subtree(cargo_home.join(".package-cache-mutate")),
        // Cargo's last-use tracking database; unopened, Cargo skips tracking.
        QuietProbe::Subtree(cargo_home.join(".global-cache")),
        // Cargo marks its registry excluded from backups with an extended
        // attribute on every build and ignores the failure.
        QuietProbe::Xattr(cargo_home.join("registry")),
        // xcodebuild and xcrun list the user's Swift toolchains and fall back
        // to Xcode's own when they cannot.
        QuietProbe::Subtree(home.join("Library/Developer/Toolchains")),
    ]
    .into()
}

/// The programs a preview's processes run by name.
const PREVIEW_PROGRAMS: [&str; 5] = ["bun", "node", "cargo", "rustc", "rustup"];

fn toolchain_reads_in(
    home: &Path,
    cargo_home: Option<PathBuf>,
    rustup_home: Option<PathBuf>,
    search_path: Option<&std::ffi::OsStr>,
) -> Vec<PathBuf> {
    let cargo_home = cargo_home.unwrap_or_else(|| home.join(".cargo"));
    let rustup_home = rustup_home.unwrap_or_else(|| home.join(".rustup"));
    let mut reads: Vec<PathBuf> = ["bin", "registry", "git", "config.toml", "config"]
        .iter()
        .map(|leaf| cargo_home.join(leaf))
        .collect();
    reads.push(rustup_home);
    for program in PREVIEW_PROGRAMS {
        let Some(found) = search_path
            .into_iter()
            .flat_map(std::env::split_paths)
            .map(|dir| dir.join(program))
            .find(|candidate| candidate.is_file())
        else {
            continue;
        };
        for path in [found.clone(), found.canonicalize().unwrap_or(found)] {
            let Some(dir) = path.parent() else { continue };
            // A program kept directly in the home, or in a Cairn home's own
            // `bin`, is reached through its resolved location instead: opening
            // its directory would open the home.
            if dir == home
                || !dir.starts_with(home)
                || dir
                    .strip_prefix(home)
                    .ok()
                    .and_then(|rest| rest.components().next())
                    .is_some_and(|first| {
                        crate::scratch_refusal::is_cairn_home_name(
                            &first.as_os_str().to_string_lossy(),
                        )
                    })
            {
                continue;
            }
            if !reads.iter().any(|known| known == dir) {
                reads.push(dir.to_path_buf());
            }
        }
    }
    reads
}

#[cfg(test)]
mod tests {
    use super::*;

    fn floor_at(home: &Path) -> OperatorCredentialFloor {
        OperatorCredentialFloor::new(Some(home.to_path_buf()), [home.join(".cairn")])
    }

    fn scope() -> PreviewScope {
        PreviewScope {
            own: vec![
                PathBuf::from("/b/previews/p1/checkout"),
                PathBuf::from("/b/previews/p1/home"),
            ],
            readable: vec![PathBuf::from("/b/previews/runner/bin")],
            withheld: vec![PathBuf::from("/b")],
            toolchain: vec![PathBuf::from("/Users/op/.cargo/registry")],
            ports: vec![5390, 3990],
            quiet: Vec::new(),
        }
    }

    #[test]
    fn a_preview_withholds_the_home_every_cairn_home_and_the_build_root() {
        let policy =
            SandboxPolicy::for_preview_on(&scope(), &floor_at(Path::new("/Users/op"))).unwrap();
        let ReadScope::Withholding {
            withheld, carved, ..
        } = &policy.reach.reads
        else {
            panic!("{:?}", policy.reach.reads);
        };
        for root in ["/Users/op", "/Users/op/.cairn", "/b"] {
            assert!(
                withheld.contains(&PathBuf::from(root)),
                "{root}: {withheld:?}"
            );
        }
        assert_eq!(
            carved,
            &[
                PathBuf::from("/b/previews/runner/bin"),
                PathBuf::from("/Users/op/.cargo/registry")
            ]
        );
        assert_eq!(
            policy.writable_paths(),
            vec![
                PathBuf::from("/b/previews/p1/checkout"),
                PathBuf::from("/b/previews/p1/home")
            ]
        );
        assert_eq!(
            policy.reach.network,
            NetworkScope::Loopback {
                ports: vec![5390, 3990]
            }
        );
    }

    #[test]
    fn a_preview_directory_never_opens_a_withheld_root_or_a_cairn_home() {
        let floor = floor_at(Path::new("/Users/op"));
        for (field, path) in [
            ("own", "/b"),
            ("own", "/"),
            ("own", "/Users/op"),
            ("readable", "/Users"),
            ("toolchain", "/Users/op/.cairn/bin"),
            ("own", "relative/dir"),
        ] {
            let mut scope = scope();
            let path = PathBuf::from(path);
            match field {
                "own" => scope.own.push(path.clone()),
                "readable" => scope.readable.push(path.clone()),
                _ => scope.toolchain.push(path.clone()),
            }
            assert!(
                SandboxPolicy::for_preview_on(&scope, &floor).is_err(),
                "{field} {} was accepted",
                path.display()
            );
        }
    }

    #[test]
    fn a_preview_names_its_directories_and_never_an_ephemeral_port() {
        let floor = floor_at(Path::new("/Users/op"));
        let mut empty = scope();
        empty.own.clear();
        assert!(SandboxPolicy::for_preview_on(&empty, &floor).is_err());
        let mut ephemeral = scope();
        ephemeral.ports.push(0);
        assert!(SandboxPolicy::for_preview_on(&ephemeral, &floor).is_err());
        let mut only_ephemeral = scope();
        only_ephemeral.ports = vec![0];
        assert!(SandboxPolicy::for_preview_on(&only_ephemeral, &floor).is_err());
    }

    /// The dependency install and the runner build serve nothing: they get a
    /// policy, and it opens no loopback port.
    #[test]
    fn a_preview_that_serves_nothing_reaches_no_port() {
        let mut portless = scope();
        portless.ports.clear();
        let policy =
            SandboxPolicy::for_preview_on(&portless, &floor_at(Path::new("/Users/op"))).unwrap();
        assert_eq!(
            policy.reach.network,
            NetworkScope::Loopback { ports: Vec::new() }
        );
    }

    #[test]
    fn quiet_probes_name_cargos_locks_and_the_toolchains_directory_only() {
        let home = Path::new("/Users/op");
        let probes = quiet_probes_in(home, None);
        assert_eq!(
            probes,
            [
                QuietProbe::Subtree(home.join(".cargo/.package-cache")),
                QuietProbe::Subtree(home.join(".cargo/.package-cache-mutate")),
                QuietProbe::Subtree(home.join(".cargo/.global-cache")),
                QuietProbe::Xattr(home.join(".cargo/registry")),
                QuietProbe::Subtree(home.join("Library/Developer/Toolchains")),
            ]
        );
        for never in [home.to_path_buf(), home.join(".cargo"), home.join(".cairn")] {
            assert!(
                probes.iter().all(|probe| probe.path() != never),
                "{never:?}"
            );
        }
        let moved = quiet_probes_in(home, Some(PathBuf::from("/opt/cargo")));
        assert!(moved.contains(&QuietProbe::Subtree("/opt/cargo/.package-cache".into())));
        assert!(moved.contains(&QuietProbe::Xattr("/opt/cargo/registry".into())));
    }

    #[test]
    fn a_quiet_probe_that_does_not_apply_is_left_out_never_refused() {
        let floor = floor_at(Path::new("/Users/op"));
        let mut declared = scope();
        declared.quiet = quiet_probes_in(Path::new("/Users/op"), None);
        let policy = SandboxPolicy::for_preview_on(&declared, &floor).unwrap();
        let ReadScope::Withholding { quiet, .. } = &policy.reach.reads else {
            panic!("{:?}", policy.reach.reads);
        };
        assert_eq!(quiet, &declared.quiet);
        for probe in [
            QuietProbe::Subtree("relative/.package-cache".into()),
            QuietProbe::Subtree("/Users/op".into()),
            QuietProbe::Subtree("/b/previews/p1/home/.cache".into()),
            QuietProbe::Subtree("/b/previews".into()),
            QuietProbe::Subtree("/b/previews/runner/bin/cairn-orch".into()),
            QuietProbe::Subtree("/Users/op/.cargo".into()),
            QuietProbe::Subtree("/Users/op/.cargo/registry/index".into()),
            QuietProbe::Xattr("/b/previews/p1/home".into()),
            QuietProbe::Xattr("/b/previews/p1/checkout/src".into()),
        ] {
            let mut scope = scope();
            scope.quiet = vec![probe.clone()];
            let policy = SandboxPolicy::for_preview_on(&scope, &floor)
                .unwrap_or_else(|why| panic!("{probe:?} refused the spawn: {why}"));
            let ReadScope::Withholding { quiet, .. } = &policy.reach.reads else {
                panic!("{:?}", policy.reach.reads);
            };
            assert!(quiet.is_empty(), "{probe:?} was kept");
        }
        // A probe outside every withheld root still applies: its writes are
        // refused there too.
        let mut outside = scope();
        outside.quiet = vec![QuietProbe::Subtree("/opt/cargo/.package-cache".into())];
        let policy = SandboxPolicy::for_preview_on(&outside, &floor).unwrap();
        let ReadScope::Withholding { quiet, .. } = &policy.reach.reads else {
            panic!("{:?}", policy.reach.reads);
        };
        assert_eq!(quiet, &outside.quiet);
    }

    /// A Cargo registry symlinked outside the home is still carved for reads,
    /// and its quiet attribute probe still applies: the preview spawns.
    #[test]
    fn a_registry_symlinked_outside_the_home_keeps_the_preview_spawnable() {
        let root = tempfile::tempdir().unwrap();
        let base = root.path().canonicalize().unwrap();
        let (home, volume) = (base.join("home"), base.join("volume/registry"));
        std::fs::create_dir_all(home.join(".cargo")).unwrap();
        std::fs::create_dir_all(&volume).unwrap();
        std::os::unix::fs::symlink(&volume, home.join(".cargo/registry")).unwrap();
        let mut linked = scope();
        linked.toolchain = vec![home.join(".cargo/registry")];
        linked.quiet = quiet_probes_in(&home, None);
        let policy = SandboxPolicy::for_preview_on(&linked, &floor_at(&home))
            .expect("a symlinked registry must not refuse the spawn");
        let ReadScope::Withholding { quiet, .. } = &policy.reach.reads else {
            panic!("{:?}", policy.reach.reads);
        };
        assert!(quiet.contains(&QuietProbe::Xattr(home.join(".cargo/registry"))));
    }

    #[test]
    fn toolchain_reads_open_cargo_subtrees_never_its_home_or_a_cairn_home() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().canonicalize().unwrap();
        let cairn_bin = home.join(".cairn/bin");
        let cargo_bin = home.join(".cargo/bin");
        let brew = root.path().join("elsewhere");
        for dir in [&cairn_bin, &cargo_bin, &brew] {
            std::fs::create_dir_all(dir).unwrap();
        }
        std::fs::write(cairn_bin.join("bun"), "").unwrap();
        std::fs::write(cargo_bin.join("cargo"), "").unwrap();
        std::fs::write(home.join("node"), "").unwrap();
        let search = std::env::join_paths([&cairn_bin, &cargo_bin, &home]).unwrap();
        let reads = toolchain_reads_in(&home, None, None, Some(&search));
        assert!(reads.contains(&cargo_bin));
        assert!(reads.contains(&home.join(".cargo/registry")));
        assert!(reads.contains(&home.join(".rustup")));
        assert!(!reads.contains(&home.join(".cargo")), "{reads:?}");
        assert!(!reads.contains(&cairn_bin), "{reads:?}");
        assert!(!reads.contains(&home), "{reads:?}");
    }
}
