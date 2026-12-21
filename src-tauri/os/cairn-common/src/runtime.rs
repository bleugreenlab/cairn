use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};

use crate::wire_vocabulary::{
    ResidentRuntimeAsset, MAX_RESIDENT_RUNTIME_ASSETS, MAX_RESIDENT_RUNTIME_ASSETS_BYTES,
    MAX_RESIDENT_RUNTIME_ASSET_BYTES,
};

pub const NODE_MODULES: &str = "node_modules";

pub const BUILD_SLOTS_DIR: &str = "build-slots";

pub const SCOPE_DIR: &str = "@cairn";

// WHY: inside SCOPE_DIR so the stamp swaps with the tree it describes; a stamp
// beside it can be left describing another installer's tree for good.
pub const RUNTIME_MARKER: &str = ".cairn-runtime-version";

pub fn shared_runtime_parent(checkout: &Path) -> Option<PathBuf> {
    let parent = checkout.parent()?;
    let mut components = parent.components();
    let under_build_slots = components
        .any(|component| matches!(component, Component::Normal(name) if name == BUILD_SLOTS_DIR));
    (under_build_slots && components.next().is_some()).then(|| parent.to_path_buf())
}

pub fn installed_package_dir(parent: &Path, scope: &str, name: &str) -> PathBuf {
    parent.join(NODE_MODULES).join(scope).join(name)
}

pub fn validate_runtime_assets(assets: &[ResidentRuntimeAsset]) -> Result<(), String> {
    if assets.len() > MAX_RESIDENT_RUNTIME_ASSETS {
        return Err(format!(
            "runtime assets exceed the {MAX_RESIDENT_RUNTIME_ASSETS} file limit"
        ));
    }
    let mut total = 0usize;
    let mut seen = HashSet::new();
    for asset in assets {
        if asset.path.is_empty() {
            return Err("runtime asset path must be non-empty".into());
        }
        let path = Path::new(&asset.path);
        if path.is_absolute()
            || path.components().any(|c| {
                matches!(
                    c,
                    Component::ParentDir | Component::RootDir | Component::Prefix(_)
                )
            })
        {
            return Err(format!(
                "runtime asset path {} must be relative and may not escape its root",
                asset.path
            ));
        }
        if asset.data.len() > MAX_RESIDENT_RUNTIME_ASSET_BYTES {
            return Err(format!(
                "runtime asset {} exceeds the {MAX_RESIDENT_RUNTIME_ASSET_BYTES} byte file limit",
                asset.path
            ));
        }
        total = total
            .checked_add(asset.data.len())
            .ok_or_else(|| "runtime asset aggregate size overflow".to_string())?;
        if total > MAX_RESIDENT_RUNTIME_ASSETS_BYTES {
            return Err(format!(
                "runtime assets exceed the {MAX_RESIDENT_RUNTIME_ASSETS_BYTES} byte aggregate limit"
            ));
        }
        if !seen.insert(asset.path.as_str()) {
            return Err(format!("duplicate runtime asset path {}", asset.path));
        }
    }
    Ok(())
}

pub fn assets_version(assets: &[ResidentRuntimeAsset]) -> String {
    use sha2::{Digest, Sha256};
    let mut ordered: Vec<&ResidentRuntimeAsset> = assets.iter().collect();
    ordered.sort_by(|a, b| a.path.cmp(&b.path));
    let mut hasher = Sha256::new();
    for asset in ordered {
        hasher.update(asset.path.as_bytes());
        hasher.update([0]);
        hasher.update((asset.data.len() as u64).to_le_bytes());
        hasher.update(&asset.data);
    }
    format!("{:x}", hasher.finalize())
}

pub fn install_shared_runtime(
    parent: &Path,
    assets: &[ResidentRuntimeAsset],
    version: &str,
) -> Result<PathBuf, String> {
    validate_runtime_assets(assets)?;
    if let Some(stray) = assets
        .iter()
        .find(|asset| !asset.path.starts_with(&format!("{SCOPE_DIR}/")))
    {
        return Err(format!(
            "runtime package path {} must live under {SCOPE_DIR}/",
            stray.path
        ));
    }
    let root = parent.join(NODE_MODULES);
    let scope = root.join(SCOPE_DIR);
    let marker = scope.join(RUNTIME_MARKER);
    if stamped_with(&marker, version) {
        return Ok(root);
    }
    std::fs::create_dir_all(&root)
        .map_err(|error| format!("create runtime root {}: {error}", root.display()))?;

    let _lock = InstallLock::acquire(&root)?;
    if stamped_with(&marker, version) {
        return Ok(root);
    }

    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let unique = format!("{}-{stamp}", std::process::id());
    let staging = root.join(format!(".cairn-runtime-stage-{unique}"));
    let _ = std::fs::remove_dir_all(&staging);
    for asset in assets {
        let target = staging.join(&asset.path);
        if let Some(dir) = target.parent() {
            std::fs::create_dir_all(dir)
                .map_err(|error| format!("create runtime asset parent: {error}"))?;
        }
        std::fs::write(&target, &asset.data)
            .map_err(|error| format!("write runtime asset {}: {error}", asset.path))?;
    }
    let staged_scope = staging.join(SCOPE_DIR);
    std::fs::write(staged_scope.join(RUNTIME_MARKER), format!("{version}\n"))
        .map_err(|error| format!("stamp runtime version: {error}"))?;

    let retired = root.join(format!(".cairn-runtime-retired-{unique}"));
    let _ = std::fs::remove_dir_all(&retired);
    // WHY: a directory rename cannot land on a non-empty directory, so the
    // outgoing tree moves aside first.
    if scope.exists() && std::fs::rename(&scope, &retired).is_err() {
        let _ = std::fs::remove_dir_all(&scope);
    }
    std::fs::rename(&staged_scope, &scope)
        .map_err(|error| format!("install runtime packages {}: {error}", scope.display()))?;
    let _ = std::fs::remove_dir_all(&retired);
    let _ = std::fs::remove_dir_all(&staging);
    Ok(root)
}

fn stamped_with(marker: &Path, version: &str) -> bool {
    std::fs::read_to_string(marker).is_ok_and(|held| held.trim() == version)
}

struct InstallLock(#[allow(dead_code)] std::fs::File);

impl InstallLock {
    fn acquire(root: &Path) -> Result<Self, String> {
        let path = root.join(".cairn-runtime.lock");
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|error| format!("open runtime install lock {}: {error}", path.display()))?;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            match try_lock_exclusive(&file) {
                Ok(true) => break,
                Ok(false) => {}
                Err(error) => return Err(format!("lock {}: {error}", path.display())),
            }
            if std::time::Instant::now() >= deadline {
                return Err(format!(
                    "the Cairn runtime install lock at {} was held by another process for 30s",
                    path.display()
                ));
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        Ok(Self(file))
    }
}

use crate::kernel_lock::try_lock_exclusive;

#[cfg(test)]
mod tests {
    use super::*;

    fn asset(path: &str, data: &[u8]) -> ResidentRuntimeAsset {
        ResidentRuntimeAsset {
            path: path.to_string(),
            data: data.to_vec(),
        }
    }

    #[test]
    fn a_build_slot_checkout_installs_into_its_project_directory() {
        assert_eq!(
            shared_runtime_parent(Path::new("/home/dev/.cairn/build-slots/axn/slot-91")),
            Some(PathBuf::from("/home/dev/.cairn/build-slots/axn"))
        );
    }

    #[test]
    fn a_live_checkout_has_nowhere_cairn_may_write() {
        assert_eq!(
            shared_runtime_parent(Path::new("/Users/mitch/projects/axn")),
            None
        );
        assert_eq!(shared_runtime_parent(Path::new("/")), None);
    }

    #[test]
    fn the_build_slots_root_is_not_an_install_root() {
        assert_eq!(
            shared_runtime_parent(Path::new("/home/dev/.cairn/build-slots/axn")),
            None
        );
    }

    #[test]
    fn an_unscoped_package_is_refused() {
        let temp = tempfile::tempdir().unwrap();
        let assets = vec![asset("lodash/package.json", b"{}")];
        let version = assets_version(&assets);
        assert!(install_shared_runtime(temp.path(), &assets, &version).is_err());
    }

    #[test]
    fn racing_installs_leave_the_stamp_agreeing_with_the_tree() {
        let temp = tempfile::tempdir().unwrap();
        let parent = temp.path().to_path_buf();

        let racers: Vec<_> = (0..8)
            .map(|n| {
                let parent = parent.clone();
                std::thread::spawn(move || {
                    let assets = vec![asset(
                        "@cairn/sdk/package.json",
                        format!("{{\"build\":{n}}}").as_bytes(),
                    )];
                    let version = assets_version(&assets);
                    for _ in 0..4 {
                        install_shared_runtime(&parent, &assets, &version)
                            .expect("a contended install must not fail");
                    }
                })
            })
            .collect();
        for racer in racers {
            racer.join().unwrap();
        }

        let root = parent.join(NODE_MODULES);
        let stamped = std::fs::read_to_string(root.join(SCOPE_DIR).join(RUNTIME_MARKER)).unwrap();
        let installed = std::fs::read(root.join("@cairn/sdk/package.json")).unwrap();
        assert_eq!(
            stamped.trim(),
            assets_version(&[asset("@cairn/sdk/package.json", &installed)]),
            "the stamp must describe the tree that is actually installed"
        );
    }

    #[test]
    fn a_matching_version_is_a_no_op_and_a_new_one_replaces_the_tree() {
        let temp = tempfile::tempdir().unwrap();
        let assets = vec![asset("@cairn/sdk/package.json", b"{}")];
        let version = assets_version(&assets);
        let root = install_shared_runtime(temp.path(), &assets, &version).unwrap();

        let sentinel = root.join(SCOPE_DIR).join("sdk/sentinel");
        std::fs::write(&sentinel, b"kept").unwrap();
        install_shared_runtime(temp.path(), &assets, &version).unwrap();
        assert!(sentinel.exists(), "a same-version install must not rewrite");

        let next = vec![asset("@cairn/sdk/package.json", b"{\"version\":\"2\"}")];
        let next_version = assets_version(&next);
        install_shared_runtime(temp.path(), &next, &next_version).unwrap();
        assert!(!sentinel.exists(), "a new version must replace the tree");
        assert_eq!(
            std::fs::read_to_string(root.join("@cairn/sdk/package.json")).unwrap(),
            "{\"version\":\"2\"}"
        );
    }

    #[test]
    fn runner_supplied_paths_may_not_escape_their_root() {
        for path in ["../outside/package.json", "/etc/passwd", ""] {
            assert!(
                validate_runtime_assets(&[asset(path, b"{}")]).is_err(),
                "path {path:?} must be rejected"
            );
        }
        assert!(validate_runtime_assets(&[asset("@cairn/sdk/package.json", b"{}")]).is_ok());
    }

    #[test]
    fn duplicate_asset_paths_are_refused() {
        let duplicated = vec![
            asset("@cairn/sdk/package.json", b"{}"),
            asset("@cairn/sdk/package.json", b"{\"other\":true}"),
        ];
        assert!(validate_runtime_assets(&duplicated).is_err());
    }

    #[test]
    fn the_version_stamp_tracks_content_not_order() {
        let one = asset("@cairn/sdk/package.json", b"{}");
        let two = asset("@cairn/sdk/src/index.ts", b"export const x = 1;");
        assert_eq!(
            assets_version(&[one.clone(), two.clone()]),
            assets_version(&[two, one.clone()])
        );
        assert_ne!(
            assets_version(&[one]),
            assets_version(&[asset("@cairn/sdk/package.json", b"{\"v\":2}")])
        );
    }
}
