//! Repository and migrated database fixtures shared by integration tests.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use cairn_common::skip_ledger::record_skip;
use cairn_core::internal::jj;
use cairn_core::internal::storage::LocalDb;
use tempfile::{tempdir, TempDir};

pub async fn migrated_db() -> (TempDir, LocalDb) {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("cairn.turso.db"))
        .await
        .unwrap();
    (temp, db)
}

/// The exact jj executable this host's integration suite should use, as a file
/// path the snapshot below can copy.
///
/// The resolution itself is `cairn_vcs::jj::testing::resolve_jj`, the one
/// definition every suite shares: the build-slot artifact first, then
/// `CAIRN_JJ_BIN`, then PATH, with Cairn's own jj shim unwrapped to the binary
/// it forwards to (a shim here would exec itself until timeout). That answer
/// may be a bare program name found on PATH, which is located to a path here.
fn jj_candidate() -> Option<PathBuf> {
    let bin = cairn_vcs::jj::testing::resolve_jj()?;
    let path = PathBuf::from(&bin);
    if path.components().count() > 1 {
        Some(path)
    } else {
        cairn_common::toolchain_path::locate_program(&bin)
    }
}

/// An immutable snapshot of the real jj executable, shared by every test
/// process of the run.
///
/// Whole-workspace checks can replace their shared sidecar while this integration
/// binary is running. Resolving that live path once per command creates a TOCTOU
/// race: `jj --version` succeeds, then `jj git init` fails because the path was
/// replaced between the two spawns. A snapshot makes the fixture's toolchain as
/// immutable as its repository and config.
///
/// nextest runs each test in its own process, so a per-process copy meant
/// copying (and deleting) the whole ~50 MB executable once per test. The
/// snapshot is instead published once per run into the seal's shared cache
/// (`test_seal::publish_shared`), keyed by the executable's `--version` and
/// the SHA-256 of its bytes, so two different binaries never share an entry.
/// No test deletes it: other processes may be running it, and the runner
/// removes it with the run's seal.
pub fn pinned_jj_bin() -> &'static Path {
    static PINNED: OnceLock<PathBuf> = OnceLock::new();
    PINNED
        .get_or_init(|| {
            use cairn_common::test_seal;
            use std::io::{Read, Write};

            let source = jj_candidate()
                .expect("jj must be provisioned in the build slot or available on PATH");
            let version = cairn_vcs::jj::testing::jj_version(&source.to_string_lossy());

            // Read through one open handle, so the bytes hashed are the bytes
            // published even if the directory entry is replaced meanwhile.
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
                    // Closed before it is published, let alone executed: Linux
                    // refuses to exec a file any process holds open for
                    // writing (ETXTBSY, "Text file busy").
                    drop(pinned);
                    Ok(())
                },
            )
            .expect("publish the pinned jj executable");
            let bin = entry.join(&name);
            // Closing the handle is not enough: a thread that forked while it
            // was open gave its child a copy, which holds the file open for
            // writing until that child execs. The busy error ends when it does.
            let probe = loop {
                match Command::new(&bin).arg("--version").output() {
                    Err(error) if error.kind() == std::io::ErrorKind::ExecutableFileBusy => {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    result => break result.expect("run pinned jj executable"),
                }
            };
            assert!(probe.status.success(), "pinned jj --version must succeed");

            // Production paths exercised after fixture setup resolve jj again.
            // Every test thread observes the same OnceLock value, so this pins
            // those calls to the same immutable executable without per-test env
            // mutation.
            std::env::set_var("CAIRN_JJ_BIN", &bin);
            bin
        })
        .as_path()
}

/// The jj binary for the test, or `None` once the calling test has been recorded
/// as a `jj-unavailable` skip (`cairn_vcs::jj::testing::skip_unless_jj`). The
/// guard behind every `let Some(bin) = common::jj_bin() else { return }`.
pub fn jj_bin() -> Option<String> {
    cairn_vcs::jj::testing::skip_unless_jj(resolve_jj(), record_skip)
}

/// The jj binary on this machine as a path, with no skip recorded, for a caller
/// that is not a skip guard. Resolved (and probed) by [`jj_candidate`].
pub fn resolve_jj() -> Option<String> {
    jj_candidate().map(|bin| bin.to_string_lossy().into_owned())
}

/// The git `HEAD` commit sha of `repo`, used to base a jj workspace on the
/// project repo's current tip.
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

/// Provision a NON-COLOCATED `.jj` workspace at `ws` over a shared store backed
/// by `project_repo`, mirroring production worktree provisioning. The returned
/// identity makes the one runner Git backend/shared-store pair explicit to tests.
pub fn provision_jj_workspace(
    config_dir: &Path,
    project_repo: &Path,
    ws: &Path,
    branch: &str,
) -> ProvisionedJjWorkspace {
    assert!(project_repo.join(".git").exists());
    assert!(!project_repo.join(".jj").exists());
    // The base marker below names `main`. A project repo on any other branch
    // (an unnamed `git init` on a host whose init.defaultBranch is `master`)
    // hands the workspace a base its store has no bookmark for, and whatever
    // the caller then exercises against that base quietly does nothing.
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

/// The store and workspace steps of [`provision_jj_workspace`], at an explicit
/// store path, for a fixture template to build them once and copy them.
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

/// What [`provision_jj_workspace`] guarantees about the workspace it returns,
/// checked for one provisioned any way (built or copied from a template).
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
