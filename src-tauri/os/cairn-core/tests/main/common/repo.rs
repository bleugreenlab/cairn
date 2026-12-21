use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use cairn_common::skip_ledger::record_skip;
use cairn_core_base::jj;
use cairn_core_base::storage::LocalDb;
use tempfile::{tempdir, TempDir};

pub async fn migrated_db() -> (TempDir, LocalDb) {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("cairn.turso.db"))
        .await
        .unwrap();
    (temp, db)
}

fn jj_candidate() -> Option<PathBuf> {
    let bin = cairn_vcs::jj::testing::resolve_jj()?;
    let path = PathBuf::from(&bin);
    if path.components().count() > 1 {
        Some(path)
    } else {
        cairn_common::toolchain_path::locate_program(&bin)
    }
}

pub fn pinned_jj_bin() -> &'static Path {
    static PINNED: OnceLock<PathBuf> = OnceLock::new();
    PINNED
        .get_or_init(|| {
            use cairn_common::test_seal;
            use std::io::{Read, Write};

            let source = jj_candidate()
                .expect("jj must be provisioned in the build slot or available on PATH");
            let version = cairn_vcs::jj::testing::jj_version(&source.to_string_lossy());

            // WHY: hash and publish one open handle's bytes; the path may be replaced meanwhile.
            let mut source_file =
                std::fs::File::open(&source).expect("open jj executable snapshot");
            let source_permissions = source_file
                .metadata()
                .expect("read jj executable metadata")
                .permissions();
            let mut bytes = Vec::new();
            source_file
                .read_to_end(&mut bytes)
                .expect("read jj executable");
            let key = test_seal::cache_key([version.as_bytes(), bytes.as_slice()]);
            let name = source.file_name().unwrap_or_default().to_owned();
            let entry = test_seal::publish_shared(
                &test_seal::shared_cache_root().join("cairn-test-pinned-jj"),
                &key,
                |staging| {
                    std::fs::create_dir(staging)?;
                    let mut pinned = std::fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(staging.join(&name))?;
                    pinned.write_all(&bytes)?;
                    pinned.set_permissions(source_permissions)?;
                    // WHY: Linux refuses to exec a file any process holds open for writing (ETXTBSY).
                    drop(pinned);
                    Ok(())
                },
            )
            .expect("publish the pinned jj executable");
            let bin = entry.join(&name);
            // WHY: a child forked while the handle was open holds it for writing until it execs.
            let probe = loop {
                match Command::new(&bin).arg("--version").output() {
                    Err(error) if error.kind() == std::io::ErrorKind::ExecutableFileBusy => {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    result => break result.expect("run pinned jj executable"),
                }
            };
            assert!(probe.status.success(), "pinned jj --version must succeed");

            // WHY: production paths resolve jj again after setup; this pins them to the snapshot.
            std::env::set_var("CAIRN_JJ_BIN", &bin);
            bin
        })
        .as_path()
}

pub fn jj_bin() -> Option<String> {
    cairn_vcs::jj::testing::skip_unless_jj(resolve_jj(), record_skip)
}

pub fn resolve_jj() -> Option<String> {
    jj_candidate().map(|bin| bin.to_string_lossy().into_owned())
}

pub fn head_sha(repo: &Path) -> String {
    let out = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(repo)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[derive(Debug, Clone)]
pub struct ProvisionedJjWorkspace {
    pub project_repository: PathBuf,
    pub git_common_dir: PathBuf,
    pub store_dir: PathBuf,
    pub workspace: PathBuf,
}

fn canonical_git_common_dir(repository: &Path) -> PathBuf {
    let output = Command::new("git")
        .args(["rev-parse", "--git-common-dir"])
        .current_dir(repository)
        .output()
        .unwrap();
    assert!(output.status.success());
    let common = PathBuf::from(String::from_utf8_lossy(&output.stdout).trim());
    std::fs::canonicalize(if common.is_absolute() {
        common
    } else {
        repository.join(common)
    })
    .unwrap()
}

pub fn provision_jj_workspace(
    config_dir: &Path,
    project_repo: &Path,
    ws: &Path,
    branch: &str,
) -> ProvisionedJjWorkspace {
    assert!(project_repo.join(".git").exists());
    assert!(!project_repo.join(".jj").exists());
    let project_branch = Command::new("git")
        .args(["symbolic-ref", "--short", "HEAD"])
        .current_dir(project_repo)
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&project_branch.stdout).trim(),
        "main",
        "provision_jj_workspace's project repo must be on `main`: `git init -b main`"
    );

    let jj = jj::environment_with_binary(pinned_jj_bin().to_string_lossy(), config_dir);
    let store = jj::project_store_dir(config_dir, project_repo);
    provision_jj_workspace_in(&jj, &store, project_repo, ws, branch);
    verify_provisioned_jj_workspace(config_dir, project_repo, ws)
}

pub fn provision_jj_workspace_in(
    jj: &jj::JjEnv,
    store: &Path,
    project_repo: &Path,
    ws: &Path,
    branch: &str,
) {
    jj::ensure_project_store(jj, store, project_repo).unwrap();
    let base = head_sha(project_repo);
    jj::add_workspace(jj, store, ws, branch, &base, None).unwrap();
    jj::write_base_marker(ws, "main", &base).unwrap();
    jj::write_project_root_marker(ws, project_repo).unwrap();
}

pub fn verify_provisioned_jj_workspace(
    config_dir: &Path,
    project_repo: &Path,
    ws: &Path,
) -> ProvisionedJjWorkspace {
    let store = jj::project_store_dir(config_dir, project_repo);
    assert!(ws.join(".jj").exists());
    assert!(!ws.join(".git").exists());
    assert_eq!(store, jj::project_store_dir(config_dir, project_repo));
    let git_common_dir = canonical_git_common_dir(project_repo);
    let git_target = std::fs::read_to_string(store.join(".jj/repo/store/git_target")).unwrap();
    assert_eq!(
        std::fs::canonicalize(git_target.trim()).unwrap(),
        git_common_dir
    );

    ProvisionedJjWorkspace {
        project_repository: std::fs::canonicalize(project_repo).unwrap(),
        git_common_dir,
        store_dir: std::fs::canonicalize(store).unwrap(),
        workspace: std::fs::canonicalize(ws).unwrap(),
    }
}
