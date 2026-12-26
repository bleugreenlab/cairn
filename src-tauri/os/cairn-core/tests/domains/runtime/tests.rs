use cairn_core::runtime::*;
use std::path::Path;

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
    let output = std::process::Command::new(cairn_core::internal::env::resolve_sidecar("bun"))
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
        collect_package_assets(&staged.path().join(name), Path::new(""), &mut released).unwrap();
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
