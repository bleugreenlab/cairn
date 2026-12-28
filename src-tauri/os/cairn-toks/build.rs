use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use sha2::{Digest, Sha256};

#[derive(serde::Deserialize)]
struct Registry {
    assets: Vec<Bundle>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Bundle {
    #[serde(rename = "crate")]
    krate: String,
    target: String,
    asset_name: String,
    url: String,
    sha256: String,
}

fn main() {
    println!("cargo:rustc-check-cfg=cfg(toks_native)");
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=TOKS_BUNDLE_DIR");
    println!("cargo:rerun-if-env-changed=CAIRN_ASSET_CACHE_DIR");
    println!("cargo:rerun-if-env-changed=CAIRN_CACHE_HOME");

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("cargo sets it"));
    let registry_path = manifest_dir.join("../../build-assets.json");
    println!("cargo:rerun-if-changed={}", registry_path.display());
    let registry: Registry =
        serde_json::from_slice(&fs::read(&registry_path).unwrap_or_else(|error| {
            panic!(
                "cairn-toks: could not read {}: {error}",
                registry_path.display()
            )
        }))
        .unwrap_or_else(|error| {
            panic!(
                "cairn-toks: {} is not a build-asset registry: {error}",
                registry_path.display()
            )
        });
    let target = env::var("TARGET").expect("cargo sets TARGET");
    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let Some(bundle) = registry
        .assets
        .into_iter()
        .find(|asset| asset.krate == env!("CARGO_PKG_NAME") && asset.target == target)
    else {
        return;
    };

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("cargo sets OUT_DIR"));
    let root = prepare(&bundle, &out_dir);
    println!(
        "cargo:rustc-link-search=native={}",
        root.join("lib").display()
    );
    println!("cargo:rustc-link-lib=static=toks");
    if target_os == "linux" {
        // WHY: toks_par's worker pool needs pthread; the toks core itself calls no thread function.
        println!("cargo:rustc-link-lib=pthread");
    }
    // WHY: exported as DEP_TOKS_ROOT so a dependent can ship the bundle's LICENSE and NOTICE.
    println!("cargo:root={}", root.display());
    println!("cargo:rustc-cfg=toks_native");
}

fn prepare(bundle: &Bundle, out_dir: &Path) -> PathBuf {
    let root = out_dir.join(
        bundle
            .asset_name
            .strip_suffix(".tar.gz")
            .unwrap_or(&bundle.asset_name),
    );
    let stamp = out_dir.join("bundle.verified");
    if fs::read_to_string(&stamp).ok().as_deref() == Some(bundle.sha256.as_str())
        && root.join("lib/libtoks.a").is_file()
    {
        return root;
    }

    let bytes = obtain(bundle, out_dir);
    let archive = out_dir.join(&bundle.asset_name);
    fs::write(&archive, &bytes).expect("stage the toks bundle");
    let _ = fs::remove_dir_all(&root);
    let status = Command::new("tar")
        .arg("-xzf")
        .arg(&archive)
        .arg("-C")
        .arg(out_dir)
        .status()
        .unwrap_or_else(|error| {
            panic!("cairn-toks: could not run tar to extract the toks bundle: {error}")
        });
    assert!(
        status.success(),
        "cairn-toks: tar failed extracting {}",
        archive.display()
    );

    verify_extraction(&root);
    fs::write(&stamp, &bundle.sha256).expect("stamp the verified toks bundle");
    root
}

fn verify_extraction(root: &Path) {
    let manifest = fs::read_to_string(root.join("MANIFEST"))
        .expect("cairn-toks: the toks bundle carries a MANIFEST");
    for path in ["lib/libtoks.a", "include/toks.h", "LICENSE", "NOTICE"] {
        let expected = manifest
            .lines()
            .filter_map(|line| {
                let mut fields = line.split_whitespace();
                (fields.next() == Some("sha256")).then(|| (fields.next(), fields.next()))
            })
            .find_map(|(digest, named)| (named == Some(path)).then_some(digest).flatten())
            .unwrap_or_else(|| panic!("cairn-toks: the toks MANIFEST names no {path}"));
        let actual = sha256_hex(&fs::read(root.join(path)).expect("read an extracted bundle file"));
        assert_eq!(
            actual, expected,
            "cairn-toks: extracted {path} does not match the toks bundle MANIFEST"
        );
    }
}

fn obtain(bundle: &Bundle, out_dir: &Path) -> Vec<u8> {
    let asset = &bundle.asset_name;
    if let Some(dir) = env::var_os("TOKS_BUNDLE_DIR") {
        let path = PathBuf::from(dir).join(asset);
        let bytes = fs::read(&path).unwrap_or_else(|error| {
            panic!(
                "cairn-toks: TOKS_BUNDLE_DIR is set but {} is unreadable: {error}",
                path.display()
            )
        });
        verify(bundle, &bytes, &path.display().to_string());
        return bytes;
    }

    let cache_path = cache_dir().map(|dir| dir.join(format!("{}-{asset}", bundle.sha256)));
    let mut cache_error = None;
    if let Some(path) = &cache_path {
        match fs::read(path) {
            Ok(bytes) => {
                if sha256_hex(&bytes) == bundle.sha256 {
                    return bytes;
                }
                let _ = fs::remove_file(path);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            // WHY: an unreadable entry still falls back to the download, but is named if that
            // fails too, so a sandbox that withholds the cache never reads as a network outage.
            Err(error) => cache_error = Some(format!("{}: {error}", path.display())),
        }
    }

    let partial = out_dir.join(format!("{asset}.download"));
    let downloaded = Command::new("curl")
        .args(["-fsSL", "--retry", "3", "-o"])
        .arg(&partial)
        .arg(&bundle.url)
        .status();
    let bytes = match downloaded {
        Ok(status) if status.success() => fs::read(&partial).ok(),
        _ => None,
    }
    .unwrap_or_else(|| fail_offline(bundle, cache_path.as_deref(), cache_error.as_deref()));
    let _ = fs::remove_file(&partial);
    verify(bundle, &bytes, &bundle.url);

    if let Some(path) = &cache_path {
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let staging = path.with_extension(format!("{}.partial", std::process::id()));
        if fs::write(&staging, &bytes).is_ok() {
            let _ = fs::rename(&staging, path);
        }
    }
    bytes
}

fn cache_dir() -> Option<PathBuf> {
    if let Some(dir) = env::var_os("CAIRN_ASSET_CACHE_DIR") {
        return Some(PathBuf::from(dir));
    }
    // WHY: mirrors scripts/lib/cache-home.ts (docs/executor-admission.md); an unmounted build volume must fail, never fall back to the internal disk.
    if let Some(home) = env::var_os("CAIRN_CACHE_HOME").filter(|home| !home.is_empty()) {
        let home = PathBuf::from(home);
        if !home.is_dir() {
            let marked = home
                .parent()
                .is_some_and(|root| root.join(".cairn-build-root").is_file());
            if marked {
                panic!(
                    "cache home missing under a present build root: {}",
                    home.display()
                );
            }
            panic!("build volume absent: {}", home.display());
        }
        return Some(home.join(".cache").join("cairn-assets"));
    }
    env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .map(|home| PathBuf::from(home).join(".cache").join("cairn-assets"))
}

fn verify(bundle: &Bundle, bytes: &[u8], source: &str) {
    let actual = sha256_hex(bytes);
    assert!(
        actual == bundle.sha256,
        "cairn-toks: the toks bundle {} from {source} has sha256 {actual}, but the pinned \
         digest is {}. Refusing to link it.",
        bundle.asset_name,
        bundle.sha256
    );
}

fn fail_offline(bundle: &Bundle, cache_path: Option<&Path>, cache_error: Option<&str>) -> ! {
    let cache = cache_path
        .map(|path| format!(" or place it in the asset cache as {}", path.display()))
        .unwrap_or_default();
    let unreadable = cache_error
        .map(|error| format!(" The asset cache entry exists but could not be read ({error})."))
        .unwrap_or_default();
    panic!(
        "cairn-toks: could not download the pinned toks bundle from {} \
         (offline, or curl is missing).{unreadable} Run `bun scripts/fetch-build-assets.ts` \
         where the network is reachable, or download it by hand (sha256 {}) and \
         set TOKS_BUNDLE_DIR to the directory holding {}{cache}.",
        bundle.url, bundle.sha256, bundle.asset_name,
    )
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
