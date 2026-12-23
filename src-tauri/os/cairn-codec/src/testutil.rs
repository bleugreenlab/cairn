use std::path::Path;
use std::process::Command;

pub fn git(dir: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "Archival Test")
        .env("GIT_AUTHOR_EMAIL", "archival@example.com")
        .env("GIT_COMMITTER_NAME", "Archival Test")
        .env("GIT_COMMITTER_EMAIL", "archival@example.com")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .args(args)
        .output()
        .expect("spawn git");
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

pub fn init_repo(dir: &Path) {
    git(dir, &["init", "-q", "-b", "main"]);
}

pub fn write_file(dir: &Path, rel: &str, content: &[u8]) {
    let path = dir.join(rel);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, content).unwrap();
}

pub fn commit_all(dir: &Path, message: &str) -> String {
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", message]);
    git(dir, &["rev-parse", "HEAD"]).trim().to_string()
}

pub fn encode_pack_index(
    sorted: &[([u8; 20], u32, u64)],
    pack_checksum: [u8; 20],
) -> Result<Vec<u8>, String> {
    let sorted: Vec<_> = sorted
        .iter()
        .map(|(oid, crc, offset)| (gix_hash::ObjectId::from_bytes_or_panic(oid), *crc, *offset))
        .collect();
    crate::pack_index::encode_index_v2(
        &sorted,
        &gix_hash::ObjectId::from_bytes_or_panic(&pack_checksum),
    )
    .map_err(|error| format!("{error:?}"))
}
