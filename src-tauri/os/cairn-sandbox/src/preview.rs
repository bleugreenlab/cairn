use std::path::{Path, PathBuf};

use crate::operator_credential::OperatorCredentialFloor;
use crate::{NetworkScope, PolicyReach, ReadScope, SandboxPolicy, ViolationTag};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PreviewScope {
    pub own: Vec<PathBuf>,
    pub readable: Vec<PathBuf>,
    pub withheld: Vec<PathBuf>,
    pub toolchain: Vec<PathBuf>,
    pub ports: Vec<u16>,
    pub quiet: Vec<QuietProbe>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuietProbe {
    Subtree(PathBuf),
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
            readonly_projections: Vec::new(),
            writable_regex: Vec::new(),
            worktree_writable: true,
            socket_resolvable: Vec::new(),
            control_sockets: Vec::new(),
            violation_tag: ViolationTag::fresh(),
            reach: PolicyReach {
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

fn beneath(path: &Path, root: &Path) -> bool {
    let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let root = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    path != root && path.starts_with(&root)
}

pub fn preview_toolchain_reads() -> Vec<PathBuf> {
    let Some(home) = cairn_common::paths::os_home_dir() else {
        return Vec::new();
    };
    toolchain_reads_in(
        &home,
        std::env::var_os("CARGO_HOME").map(PathBuf::from),
        std::env::var_os("RUSTUP_HOME").map(PathBuf::from),
        std::env::var_os("PATH").as_deref(),
        crate::asset_cache_dir(),
    )
}

pub fn preview_quiet_probes() -> Vec<QuietProbe> {
    let Some(home) = cairn_common::paths::os_home_dir() else {
        return Vec::new();
    };
    quiet_probes_in(&home, std::env::var_os("CARGO_HOME").map(PathBuf::from))
}

fn quiet_probes_in(home: &Path, cargo_home: Option<PathBuf>) -> Vec<QuietProbe> {
    let cargo_home = cargo_home.unwrap_or_else(|| home.join(".cargo"));
    [
        QuietProbe::Subtree(cargo_home.join(".package-cache")),
        QuietProbe::Subtree(cargo_home.join(".package-cache-mutate")),
        QuietProbe::Subtree(cargo_home.join(".global-cache")),
        QuietProbe::Xattr(cargo_home.join("registry")),
        QuietProbe::Subtree(home.join("Library/Developer/Toolchains")),
    ]
    .into()
}

const PREVIEW_PROGRAMS: [&str; 5] = ["bun", "node", "cargo", "rustc", "rustup"];

fn toolchain_reads_in(
    home: &Path,
    cargo_home: Option<PathBuf>,
    rustup_home: Option<PathBuf>,
    search_path: Option<&std::ffi::OsStr>,
    asset_cache: Option<PathBuf>,
) -> Vec<PathBuf> {
    let cargo_home = cargo_home.unwrap_or_else(|| home.join(".cargo"));
    let rustup_home = rustup_home.unwrap_or_else(|| home.join(".rustup"));
    let mut reads: Vec<PathBuf> = ["bin", "registry", "git", "config.toml", "config"]
        .iter()
        .map(|leaf| cargo_home.join(leaf))
        .collect();
    reads.push(rustup_home);
    reads.extend(asset_cache);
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
    fn a_preview_reads_the_asset_cache_beneath_the_build_root_and_never_writes_it() {
        let assets = PathBuf::from("/b/cache-home/.cache/cairn-assets");
        let mut scope = scope();
        scope.toolchain.push(assets.clone());
        let policy =
            SandboxPolicy::for_preview_on(&scope, &floor_at(Path::new("/Users/op"))).unwrap();
        let ReadScope::Withholding { carved, .. } = &policy.reach.reads else {
            panic!("{:?}", policy.reach.reads);
        };
        assert!(carved.contains(&assets), "{carved:?}");
        assert!(!carved.contains(&PathBuf::from("/b/cache-home")));
        assert!(!policy.writable_paths().contains(&assets));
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
        let mut outside = scope();
        outside.quiet = vec![QuietProbe::Subtree("/opt/cargo/.package-cache".into())];
        let policy = SandboxPolicy::for_preview_on(&outside, &floor).unwrap();
        let ReadScope::Withholding { quiet, .. } = &policy.reach.reads else {
            panic!("{:?}", policy.reach.reads);
        };
        assert_eq!(quiet, &outside.quiet);
    }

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
        let assets = home.join("cache-home/.cache/cairn-assets");
        let reads = toolchain_reads_in(&home, None, None, Some(&search), Some(assets.clone()));
        assert!(reads.contains(&assets), "{reads:?}");
        assert!(reads.contains(&cargo_bin));
        assert!(reads.contains(&home.join(".cargo/registry")));
        assert!(reads.contains(&home.join(".rustup")));
        assert!(!reads.contains(&home.join(".cargo")), "{reads:?}");
        assert!(!reads.contains(&cairn_bin), "{reads:?}");
        assert!(!reads.contains(&home), "{reads:?}");
    }
}
