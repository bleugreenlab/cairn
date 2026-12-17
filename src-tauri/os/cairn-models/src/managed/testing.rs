use std::path::Path;
use std::sync::Arc;

use super::agy::AGY;
use super::claude::CLAUDE;
use super::codex::CODEX;
use super::{
    Artifact, ManagedTool, ManagedTools, PinOrigin, RefusingSource, ToolPackage, ToolPin, ToolSpec,
    RELEASE_MARKER,
};

pub fn package_for(spec: &'static ToolSpec, version: &str, script: &str) -> Vec<u8> {
    let body = format!("#!/bin/sh\n{script}\n");
    match spec.artifact {
        Artifact::Executable { .. } => body.into_bytes(),
        Artifact::TarGzExecutable { member, .. } => {
            let mut builder = tar::Builder::new(flate2::write::GzEncoder::new(
                Vec::new(),
                flate2::Compression::fast(),
            ));
            let mut header = tar::Header::new_gnu();
            header.set_size(body.len() as u64);
            header.set_mode(0o755);
            builder
                .append_data(&mut header, member, body.as_bytes())
                .unwrap();
            builder.into_inner().unwrap().finish().unwrap()
        }
        Artifact::TarGzTree { manifest } => {
            let target = (spec.host_target)().unwrap_or(spec.supported_targets[0]);
            let entrypoint = format!("bin/{}", spec.name);
            let manifest_text = serde_json::json!({
                "version": version,
                "target": target,
                "entrypoint": entrypoint,
            })
            .to_string();
            let mut builder = tar::Builder::new(flate2::write::GzEncoder::new(
                Vec::new(),
                flate2::Compression::fast(),
            ));
            for (path, data, mode) in [
                (entrypoint.as_str(), body.as_bytes(), 0o755),
                (manifest, manifest_text.as_bytes(), 0o644),
            ] {
                let mut header = tar::Header::new_gnu();
                header.set_size(data.len() as u64);
                header.set_mode(mode);
                builder.append_data(&mut header, path, data).unwrap();
            }
            builder.into_inner().unwrap().finish().unwrap()
        }
    }
}

pub fn pin_for(spec: &'static ToolSpec, version: &str, package: &[u8]) -> ToolPin {
    use sha2::Digest;
    let sha256 = hex::encode(sha2::Sha256::digest(package));
    ToolPin {
        integration: spec.integration,
        version: version.to_string(),
        tag: (spec.check_tag)(&ToolPin {
            integration: spec.integration,
            version: version.to_string(),
            tag: None,
            reason: String::new(),
            skip: Vec::new(),
            packages: Default::default(),
        })
        .is_err()
        .then(|| format!("rust-v{version}")),
        reason: "test".to_string(),
        skip: Vec::new(),
        packages: spec
            .supported_targets
            .iter()
            .map(|target| {
                (
                    target.to_string(),
                    ToolPackage {
                        sha256: sha256.clone(),
                        size: package.len() as u64,
                    },
                )
            })
            .collect(),
    }
}

pub fn tools_with_claude(dir: &Path, script: &str) -> ManagedTools {
    ManagedTools {
        codex: Arc::new(ManagedTool::for_host(&CODEX)),
        claude: Arc::new(installed_release(&CLAUDE, dir, script)),
        agy: Arc::new(ManagedTool::for_host(&AGY)),
    }
}

pub fn tools_planted(dir: &Path, claude: &str, codex: &str) -> ManagedTools {
    ManagedTools {
        codex: Arc::new(installed_release(&CODEX, &dir.join("codex"), codex)),
        claude: Arc::new(installed_release(&CLAUDE, &dir.join("claude"), claude)),
        agy: Arc::new(ManagedTool::for_host(&AGY)),
    }
}

pub fn installed_tools() -> ManagedTools {
    static DIR: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();
    let scripts = [
        (&CLAUDE, "echo '{version} (Claude Code)'"),
        (&CODEX, "echo 'codex-cli {version}'"),
        (&AGY, "echo '{version}'"),
    ];
    let dir = DIR.get_or_init(|| {
        let dir =
            std::env::temp_dir().join(format!("cairn-test-installed-clis-{}", std::process::id()));
        for (spec, script) in scripts {
            let script = script.replace("{version}", &spec.embedded().version);
            plant_release(spec, &dir, &script);
        }
        dir
    });
    ManagedTools {
        claude: Arc::new(resolving(&CLAUDE, dir)),
        codex: Arc::new(resolving(&CODEX, dir)),
        agy: Arc::new(resolving(&AGY, dir)),
    }
}

pub fn installed_release(spec: &'static ToolSpec, dir: &Path, script: &str) -> ManagedTool {
    plant_release(spec, dir, script);
    resolving(spec, dir)
}

fn resolving(spec: &'static ToolSpec, dir: &Path) -> ManagedTool {
    let target = (spec.host_target)().unwrap_or(spec.supported_targets[0]);
    ManagedTool::new(
        spec,
        dir.join("tools").join(spec.name),
        dir.join("bin"),
        Arc::new(RefusingSource),
        Arc::new(RefusingSource),
    )
    .with_target(Some(target))
}

fn plant_release(spec: &'static ToolSpec, dir: &Path, script: &str) {
    let target = (spec.host_target)().unwrap_or(spec.supported_targets[0]);
    let version = spec.embedded().version;
    let root = dir.join("tools").join(spec.name);
    let release = root.join(format!("{version}-{target}"));
    let (manifest, entrypoint) = match spec.artifact {
        Artifact::TarGzTree { manifest } => (manifest, format!("bin/{}", spec.name)),
        Artifact::Executable { file } | Artifact::TarGzExecutable { file, .. } => {
            (RELEASE_MARKER, file(target).to_string())
        }
    };
    let path = release.join(&entrypoint);
    std::fs::create_dir_all(path.parent().expect("inside the release")).unwrap();
    std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::fs::write(
        release.join(manifest),
        serde_json::json!({
            "version": version,
            "target": target,
            "entrypoint": entrypoint,
            "sha256": "0".repeat(64),
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        root.join("current.json"),
        serde_json::json!({
            "version": version,
            "target": target,
            "integration": spec.integration,
            "pin_source": PinOrigin::Embedded,
        })
        .to_string(),
    )
    .unwrap();
}
