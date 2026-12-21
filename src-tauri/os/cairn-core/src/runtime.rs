use std::path::{Path, PathBuf};

use cairn_common::wire_vocabulary::ResidentRuntimeAsset;

pub const SCOPE: &str = "@cairn";

// WHY: a development build prefers its own checkout: a runtime provisioned under CAIRN_HOME is
// whatever an earlier launch staged, not the SDK this build is reviewed with.
pub fn runtime_package(name: &str) -> Result<PathBuf, String> {
    #[cfg(debug_assertions)]
    if let Some(checkout) = checkout_runtime_package(name) {
        return Ok(checkout);
    }
    if let Some(installed) = installed_runtime_package(&cairn_common::paths::cairn_home(), name) {
        return Ok(installed);
    }
    Err(format!(
        "Cairn runtime package {SCOPE}/{name} is not installed under CAIRN_HOME/runtime/node_modules"
    ))
}

#[cfg(debug_assertions)]
fn checkout_runtime_package(name: &str) -> Option<PathBuf> {
    let package = |repo: &Path| repo.join("packages").join(name);
    cairn_common::paths::development_checkout_ancestor(|repo| {
        package(repo).join("package.json").is_file()
    })
    .map(|repo| package(&repo))
}

fn installed_runtime_package(home: &Path, name: &str) -> Option<PathBuf> {
    let installed = home.join("runtime/node_modules/@cairn").join(name);
    installed
        .join("package.json")
        .is_file()
        .then_some(installed)
}

pub const PAGE_RENDER_HOST: &str = "host.js";
pub const PAGE_RENDER_KIT: &str = "page-kit.text.js";

pub fn page_render_bundle() -> Result<PathBuf, String> {
    #[cfg(debug_assertions)]
    if let Some(repo) = cairn_common::paths::development_checkout_ancestor(|repo| {
        repo.join("scripts/build-page-render.ts").is_file()
    }) {
        return checkout_page_render_bundle(&repo);
    }
    let installed = cairn_common::paths::cairn_home().join("runtime/page-render");
    if page_render_bundle_complete(&installed) {
        return Ok(installed);
    }
    Err(format!(
        "the page render bundle is not installed at {}; reinstall Cairn, or read the page with ?format=json for its source",
        installed.display()
    ))
}

fn page_render_bundle_complete(dir: &Path) -> bool {
    [PAGE_RENDER_HOST, PAGE_RENDER_KIT]
        .iter()
        .all(|file| dir.join(file).is_file())
}

#[cfg(debug_assertions)]
fn checkout_page_render_bundle(repo: &Path) -> Result<PathBuf, String> {
    static BUILD: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = BUILD
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let out = repo.join("src-tauri/runtime/page-render");
    let bun = crate::env::resolve_sidecar("bun");
    let output = cairn_common::spawn::command(&bun)
        .arg(repo.join("scripts/build-page-render.ts"))
        .arg("--if-stale")
        .arg("--out")
        .arg(&out)
        .current_dir(repo)
        .output()
        .map_err(|error| format!("could not run bun to build the page render bundle: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "building the page render bundle failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    if !page_render_bundle_complete(&out) {
        return Err(format!(
            "the page render build finished without writing {}",
            out.display()
        ));
    }
    Ok(out)
}

// WHY: `scripts/stage-workflow-runtime.ts` applies this same rule file, so a development build
// ships exactly the files a release does.
const RUNTIME_FILES: &str = include_str!("../../../../packages/runtime-files.json");

struct RuntimeFileRule {
    include: globset::GlobSet,
    exclude: globset::GlobSet,
}

impl RuntimeFileRule {
    fn selects(&self, relative: &str) -> bool {
        self.include.is_match(relative) && !self.exclude.is_match(relative)
    }
}

fn runtime_file_rule() -> Result<&'static RuntimeFileRule, String> {
    static RULE: std::sync::OnceLock<Result<RuntimeFileRule, String>> = std::sync::OnceLock::new();
    RULE.get_or_init(|| parse_runtime_file_rule(RUNTIME_FILES))
        .as_ref()
        .map_err(|error| format!("packages/runtime-files.json: {error}"))
}

fn parse_runtime_file_rule(text: &str) -> Result<RuntimeFileRule, String> {
    #[derive(serde::Deserialize)]
    struct Raw {
        include: Vec<String>,
        exclude: Vec<String>,
    }
    let raw: Raw = serde_json::from_str(text).map_err(|e| e.to_string())?;
    // WHY: `*` stays inside one path segment to match `Bun.Glob` in the staging script;
    // the cross-check test holds the two engines to one set.
    let set = |patterns: &[String]| {
        let mut builder = globset::GlobSetBuilder::new();
        for pattern in patterns {
            let glob = globset::GlobBuilder::new(pattern)
                .literal_separator(true)
                .build()
                .map_err(|e| format!("{pattern}: {e}"))?;
            builder.add(glob);
        }
        builder.build().map_err(|e| e.to_string())
    };
    Ok(RuntimeFileRule {
        include: set(&raw.include)?,
        exclude: set(&raw.exclude)?,
    })
}

pub fn collect_package_assets(
    source: &Path,
    destination: &Path,
    out: &mut Vec<ResidentRuntimeAsset>,
) -> Result<(), String> {
    collect_selected(source, destination, "", &|_| true, out)
}

pub fn collect_runtime_package(
    name: &str,
    destination: &Path,
    out: &mut Vec<ResidentRuntimeAsset>,
) -> Result<(), String> {
    let rule = runtime_file_rule()?;
    let source = runtime_package(name)?;
    collect_selected(
        &source,
        destination,
        "",
        &|relative| rule.selects(relative),
        out,
    )
}

fn collect_selected(
    source: &Path,
    destination: &Path,
    relative: &str,
    keep: &dyn Fn(&str) -> bool,
    out: &mut Vec<ResidentRuntimeAsset>,
) -> Result<(), String> {
    for entry in std::fs::read_dir(source).map_err(|e| format!("read {}: {e}", source.display()))? {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let entry_relative = if relative.is_empty() {
            name
        } else {
            format!("{relative}/{name}")
        };
        let target = destination.join(entry.file_name());
        let ty = entry.file_type().map_err(|e| e.to_string())?;
        if ty.is_dir() {
            collect_selected(&entry.path(), &target, &entry_relative, keep, out)?;
        } else if ty.is_file() && keep(&entry_relative) {
            out.push(ResidentRuntimeAsset {
                path: target.to_string_lossy().replace('\\', "/"),
                data: std::fs::read(entry.path()).map_err(|e| e.to_string())?,
            });
        }
    }
    Ok(())
}

pub fn sdk_packages() -> Result<Vec<ResidentRuntimeAsset>, String> {
    let mut assets = Vec::new();
    collect_runtime_package("sdk", Path::new(SCOPE).join("sdk").as_path(), &mut assets)?;
    cairn_common::runtime::validate_runtime_assets(&assets)?;
    Ok(assets)
}

// WHY: `Ok(None)` is a checkout with no Cairn-owned ancestor (a live checkout in the user's own
// repository): Cairn does not write packages into a repository it does not own.
pub fn install_sdk_for_checkout(checkout: &Path) -> Result<Option<PathBuf>, String> {
    let Some(parent) = cairn_common::runtime::shared_runtime_parent(checkout) else {
        return Ok(None);
    };
    let assets = sdk_packages()?;
    let version = cairn_common::runtime::assets_version(&assets);
    cairn_common::runtime::install_shared_runtime(&parent, &assets, &version).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn installed_runtime_resolves_without_a_source_checkout() {
        let temp = tempfile::tempdir().unwrap();
        let package = temp.path().join("runtime/node_modules/@cairn/harness");
        std::fs::create_dir_all(&package).unwrap();
        std::fs::write(package.join("package.json"), "{}").unwrap();

        assert_eq!(
            installed_runtime_package(temp.path(), "harness"),
            Some(package)
        );
    }

    #[cfg(debug_assertions)]
    #[test]
    fn a_development_build_ships_the_sdk_from_its_own_checkout() {
        let expected = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../packages/sdk")
            .canonicalize()
            .expect("the repository carries packages/sdk");
        let resolved = runtime_package("sdk").expect("a development build resolves the SDK");
        assert_eq!(resolved.canonicalize().unwrap(), expected);
        assert!(
            sdk_packages()
                .unwrap()
                .iter()
                .any(|asset| asset.path == "@cairn/sdk/src/client.ts"),
            "the shipped assets must be the checkout's SDK source"
        );
    }

    #[cfg(debug_assertions)]
    #[test]
    fn a_development_build_ships_the_runtime_files_release_stages() {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
        let staged = tempfile::tempdir().unwrap();
        let output = std::process::Command::new(crate::env::resolve_sidecar("bun"))
            .arg(repo.join("scripts/stage-workflow-runtime.ts"))
            .arg("--out")
            .arg(staged.path())
            .current_dir(&repo)
            .output()
            .expect("bun runs the staging script");
        assert!(
            output.status.success(),
            "staging failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        for name in ["sdk", "harness"] {
            let mut assets = Vec::new();
            collect_runtime_package(name, Path::new(name), &mut assets).unwrap();
            let mut shipped: Vec<String> = assets
                .iter()
                .map(|a| a.path.strip_prefix(&format!("{name}/")).unwrap().to_owned())
                .collect();
            shipped.sort();
            for path in &shipped {
                let file = path.rsplit('/').next().unwrap();
                assert!(
                    !file.ends_with(".test.ts")
                        && !file.eq_ignore_ascii_case("README.md")
                        && !file.starts_with("tsconfig"),
                    "@cairn/{name} ships {path}, which never runs"
                );
            }
            assert!(shipped.iter().any(|p| p == "package.json"));

            let mut released = Vec::new();
            collect_package_assets(&staged.path().join(name), Path::new(""), &mut released)
                .unwrap();
            let mut released: Vec<String> = released.into_iter().map(|a| a.path).collect();
            released.sort();
            assert_eq!(
                shipped, released,
                "@cairn/{name}: dev and release file sets differ"
            );
        }
    }

    #[test]
    fn the_runtime_file_rule_keeps_source_and_drops_tests_and_docs() {
        let rule = runtime_file_rule().unwrap();
        assert!(rule.selects("package.json"));
        assert!(rule.selects("src/client.ts"));
        assert!(!rule.selects("src/client.test.ts"));
        assert!(!rule.selects("README.md"));
        assert!(!rule.selects("tsconfig.json"));
        assert!(!rule.selects("src/nested/deep.ts"));
    }

    #[test]
    fn a_directory_without_a_manifest_is_not_a_package() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path().join("runtime/node_modules/@cairn/sdk")).unwrap();
        assert_eq!(installed_runtime_package(temp.path(), "sdk"), None);
    }

    #[test]
    fn collected_assets_are_addressed_under_the_package_scope() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("sdk");
        std::fs::create_dir_all(source.join("src")).unwrap();
        std::fs::write(source.join("package.json"), "{}").unwrap();
        std::fs::write(source.join("src/index.ts"), "export const x = 1;").unwrap();

        let mut assets = Vec::new();
        collect_package_assets(&source, std::path::Path::new("@cairn/sdk"), &mut assets).unwrap();

        let mut paths: Vec<&str> = assets.iter().map(|a| a.path.as_str()).collect();
        paths.sort();
        assert_eq!(
            paths,
            ["@cairn/sdk/package.json", "@cairn/sdk/src/index.ts"]
        );
    }
}
