use super::rows::Res;
use super::ExtractedCorpus;
use std::path::{Path, PathBuf};

pub(super) fn output_path(out: &Path) -> Res<PathBuf> {
    if !out.is_absolute() {
        return Err("output must be absolute".into());
    }
    if out.exists() {
        return Err("output must be a new directory".into());
    }
    let parent = out
        .parent()
        .ok_or("output has no parent")?
        .canonicalize()
        .map_err(|e| e.to_string())?;
    let candidate = parent.join(out.file_name().ok_or("output has no name")?);
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .ok_or("repository root absent")?
        .canonicalize()
        .map_err(|e| e.to_string())?;
    let cwd = std::env::current_dir()
        .map_err(|e| e.to_string())?
        .canonicalize()
        .map_err(|e| e.to_string())?;
    let mut forbidden = vec![
        PathBuf::from("/tmp"),
        PathBuf::from("/private/tmp"),
        PathBuf::from("/var/tmp"),
        repo,
        cwd,
    ];
    for name in ["TMPDIR", "XDG_CACHE_HOME", "CAIRN_TOOL_CACHE"] {
        if let Some(path) = std::env::var_os(name) {
            forbidden.push(PathBuf::from(path));
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        forbidden.push(PathBuf::from(home).join(".cache"));
    }
    if candidate.components().any(|p| p.as_os_str() == ".cache")
        || forbidden
            .iter()
            .any(|p| candidate.starts_with(p.canonicalize().unwrap_or_else(|_| p.clone())))
    {
        return Err("unsafe corpus output location".into());
    }
    Ok(candidate)
}
pub(super) struct OutputGuard {
    pub(super) path: PathBuf,
    pub(super) committed: bool,
}
impl Drop for OutputGuard {
    fn drop(&mut self) {
        if !self.committed {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}
pub(super) fn write_extracted(out: &Path, data: &ExtractedCorpus) -> Res<()> {
    std::fs::create_dir(out).map_err(|e| e.to_string())?;
    let mut guard = OutputGuard {
        path: out.into(),
        committed: false,
    };
    for name in ["tuning", "heldout", "provenance"] {
        std::fs::create_dir(out.join(name)).map_err(|e| e.to_string())?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(out, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| e.to_string())?;
    }
    std::fs::write(out.join("tuning/tuning.jsonl"), data.tuning.to_jsonl()?)
        .map_err(|e| e.to_string())?;
    std::fs::write(out.join("heldout/heldout.jsonl"), data.heldout.to_jsonl()?)
        .map_err(|e| e.to_string())?;
    let p = out.join("provenance");
    std::fs::write(
        p.join("source.json"),
        serde_json::to_vec(&serde_json::json!({
            "summary":data.summary,"salt_hex":data.provenance.salt_hex,
            "tokens":data.provenance.tokens,"time_origins":data.provenance.time_origins,
        }))
        .map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    let mut lines = Vec::new();
    for row in &data.provenance.sources {
        serde_json::to_writer(&mut lines, row).map_err(|e| e.to_string())?;
        lines.push(b'\n');
    }
    std::fs::write(p.join("provenance.jsonl"), lines).map_err(|e| e.to_string())?;
    guard.committed = true;
    Ok(())
}
