//! Real-store preparation tests: a jj store, a migrated database and an
//! orchestrator pointed at both, with a barrier between detached computation
//! and installation so tests can move the owner, the base or the relationship.

use super::*;
use crate::storage::DbError;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use tempfile::TempDir;

type Barrier = Box<dyn FnMut(u32) + Send>;

fn barriers() -> &'static Mutex<HashMap<PathBuf, Barrier>> {
    static BARRIERS: OnceLock<Mutex<HashMap<PathBuf, Barrier>>> = OnceLock::new();
    BARRIERS.get_or_init(Default::default)
}

/// Called after detached computation, before the install lock is taken.
pub(in crate::orchestrator::base_advance) fn before_install(store: &Path, attempt: u32) {
    let mut barrier = barriers().lock().unwrap().remove(store);
    if let Some(barrier) = barrier.as_mut() {
        barrier(attempt);
    }
    if let Some(barrier) = barrier {
        barriers()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), barrier);
    }
}

fn basis_barriers() -> &'static Mutex<HashMap<PathBuf, Barrier>> {
    static BARRIERS: OnceLock<Mutex<HashMap<PathBuf, Barrier>>> = OnceLock::new();
    BARRIERS.get_or_init(Default::default)
}

/// Called after an owner conflict's basis was assessed off-lock, before the
/// lock under which it is recorded. The argument counts calls per store.
pub(super) fn after_basis_assessment(store: &Path) {
    let mut barrier = basis_barriers().lock().unwrap().remove(store);
    if let Some(barrier) = barrier.as_mut() {
        barrier(0);
    }
    if let Some(barrier) = barrier {
        basis_barriers()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), barrier);
    }
}

pub(in crate::orchestrator::base_advance) const JOB: &str = "job-prep";
pub(in crate::orchestrator::base_advance) const RUN: &str = "run-prep";
pub(in crate::orchestrator::base_advance) const BRANCH: &str = "agent/prep";
pub(in crate::orchestrator::base_advance) const MAIN_LINE: &str = "agent/main-line";

/// A real store, migrated database and orchestrator; shared with sibling
/// real-store test modules under `base_advance`.
pub(in crate::orchestrator::base_advance) struct Harness {
    _home: TempDir,
    _repo: TempDir,
    pub(in crate::orchestrator::base_advance) workspaces: TempDir,
    pub(in crate::orchestrator::base_advance) repo: PathBuf,
    pub(in crate::orchestrator::base_advance) jj: crate::jj::JjEnv,
    pub(in crate::orchestrator::base_advance) store: PathBuf,
    pub(in crate::orchestrator::base_advance) db: Arc<LocalDb>,
    pub(in crate::orchestrator::base_advance) orch: Orchestrator,
    pub(in crate::orchestrator::base_advance) main_ws: PathBuf,
    pub(in crate::orchestrator::base_advance) branch_ws: PathBuf,
}

impl Drop for Harness {
    fn drop(&mut self) {
        barriers().lock().unwrap().remove(&self.store);
        compute_hooks().lock().unwrap().remove(&self.store);
        unbounded_computes().lock().unwrap().remove(&self.store);
        replay_observations().lock().unwrap().remove(&self.store);
    }
}

pub(in crate::orchestrator::base_advance) fn git(repo: &Path, args: &[&str]) -> String {
    let out = crate::env::git()
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

pub(in crate::orchestrator::base_advance) async fn harness(bin: &str, name: &str) -> Harness {
    use crate::db::DbState;
    use crate::services::testing::TestServicesBuilder;
    use crate::storage::SearchIndex;

    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let workspaces = tempfile::tempdir().unwrap();
    std::fs::write(repo.path().join("shared.txt"), "original\n").unwrap();
    git(repo.path(), &["init", "-q", "-b", "main"]);
    git(repo.path(), &["config", "user.email", "tests@cairn.local"]);
    git(repo.path(), &["config", "user.name", "Cairn tests"]);
    git(repo.path(), &["add", "-A"]);
    git(repo.path(), &["commit", "-q", "-m", "base"]);

    let jj = crate::jj::environment(bin, home.path());
    let store = crate::jj::project_store_dir(home.path(), repo.path());
    crate::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
    let main_ws = workspaces.path().join("main-line");
    crate::jj::add_workspace(&jj, &store, &main_ws, MAIN_LINE, "main", None).unwrap();
    let branch_ws = workspaces.path().join("branch");
    crate::jj::add_workspace(&jj, &store, &branch_ws, BRANCH, "main", None).unwrap();

    let db = Arc::new(crate::storage::migrated_test_db(name).await);
    let repo_sql = repo.path().to_string_lossy().replace('\'', "''");
    db.execute_script(format!(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
           VALUES ('proj-1', 'default', 'Project', 'proj', '{repo_sql}', 'main', 1, 1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
           VALUES ('issue-1', 'proj-1', 1, 'Issue', 'active', 1, 1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1);
         INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
           VALUES ('{JOB}', 'exec-1', 'node', 'issue-1', 'proj-1', 'running', '{BRANCH}', NULL, 1, 1);
         INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
           VALUES ('{RUN}', 'issue-1', 'proj-1', '{JOB}', 'live', 1, 1);"
    ))
    .await
    .unwrap();
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(home.path().join("search")).unwrap()),
        )),
        Arc::new(TestServicesBuilder::new().build()),
        home.path().to_path_buf(),
    )
    .jj_binary_path(bin)
    .build();
    Harness {
        repo: repo.path().to_path_buf(),
        _home: home,
        _repo: repo,
        workspaces,
        jj,
        store,
        db,
        orch,
        main_ws,
        branch_ws,
    }
}

impl Harness {
    pub(in crate::orchestrator::base_advance) fn commit(
        &self,
        workspace: &Path,
        bookmark: &str,
        file: &str,
        content: &str,
    ) -> String {
        let _ = crate::jj::update_stale(&self.jj, workspace);
        std::fs::write(workspace.join(file), content).unwrap();
        let message = format!("edit {file}");
        if let Err(error) = crate::jj::seal(&self.jj, workspace, &message, None) {
            // An installed advance moved the bookmark past this workspace and
            // seal refuses from behind its tip: commit on the tip instead.
            let error = error.to_string();
            assert!(error.contains("behind its branch tip"), "seal: {error}");
            self.jj
                .run(workspace, &["new", bookmark], "start on the bookmark tip")
                .unwrap();
            std::fs::write(workspace.join(file), content).unwrap();
            crate::jj::seal(&self.jj, workspace, &message, None).unwrap();
        }
        self.tip(bookmark)
    }

    pub(in crate::orchestrator::base_advance) fn tip(&self, bookmark: &str) -> String {
        crate::jj::bookmark_commit(&self.jj, &self.store, bookmark).unwrap()
    }

    pub(in crate::orchestrator::base_advance) fn set_bookmark(
        &self,
        bookmark: &str,
        revision: &str,
    ) {
        self.jj
            .run(
                &self.store,
                &[
                    "bookmark",
                    "set",
                    bookmark,
                    "-r",
                    revision,
                    "--allow-backwards",
                    "--ignore-working-copy",
                ],
                "move bookmark",
            )
            .unwrap();
    }

    /// Land `content` in `file` on main through the main line.
    pub(in crate::orchestrator::base_advance) fn advance_main(
        &self,
        file: &str,
        content: &str,
    ) -> String {
        let tip = self.commit(&self.main_ws, MAIN_LINE, file, content);
        self.set_bookmark("main", &tip);
        tip
    }

    pub(in crate::orchestrator::base_advance) fn is_ancestor(
        &self,
        ancestor: &str,
        descendant: &str,
    ) -> bool {
        crate::env::git()
            .args(["merge-base", "--is-ancestor", ancestor, descendant])
            .current_dir(&self.repo)
            .status()
            .unwrap()
            .success()
    }

    pub(in crate::orchestrator::base_advance) async fn prepare(
        &self,
        purpose: PreparationPurpose,
    ) -> Result<PreparedBranch, PreparationRefusal> {
        prepare_branch(
            &self.orch,
            PreparationRequest::new("proj-1", BRANCH, Some(JOB.to_string()), purpose),
        )
        .await
    }

    pub(in crate::orchestrator::base_advance) async fn messages(&self) -> Vec<(String, String)> {
        self.db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT m.content, COALESCE(
                                (SELECT wake FROM attention_pushes a WHERE a.recipient = ?1
                                  ORDER BY a.rowid DESC LIMIT 1), '')
                               FROM messages m ORDER BY m.created_at",
                            (JOB,),
                        )
                        .await?;
                    let mut all = Vec::new();
                    while let Some(row) = rows.next().await? {
                        all.push((row.text(0)?, row.text(1)?));
                    }
                    Ok::<_, DbError>(all)
                })
            })
            .await
            .unwrap()
    }

    pub(in crate::orchestrator::base_advance) async fn wakes(&self) -> Vec<String> {
        self.db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT wake FROM attention_pushes ORDER BY rowid", ())
                        .await?;
                    let mut all = Vec::new();
                    while let Some(row) = rows.next().await? {
                        all.push(row.text(0)?);
                    }
                    Ok::<_, DbError>(all)
                })
            })
            .await
            .unwrap()
    }
}

macro_rules! harness_or_skip {
    ($name:literal) => {{
        let Some(bin) = crate::jj::tests::jj_bin() else {
            return;
        };
        $crate::orchestrator::base_advance::preparation::tests::harness(&bin, $name).await
    }};
}
#[allow(unused_imports)]
pub(crate) use harness_or_skip;

#[tokio::test]
async fn the_claims_read_seeks_the_branchs_accepted_rows() {
    let db = crate::storage::migrated_test_db("prep-claims-plan.db").await;
    let plan = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        &format!("EXPLAIN QUERY PLAN {ACCEPTED_ANCHORS_SQL}"),
                        ("p", "/s", "b", 64_i64),
                    )
                    .await?;
                let mut plan = String::new();
                while let Some(row) = rows.next().await? {
                    plan.push_str(&row.text(3)?);
                    plan.push('\n');
                }
                Ok::<_, DbError>(plan)
            })
        })
        .await
        .unwrap();
    assert!(
        plan.contains("idx_branch_advance_acceptances_branch"),
        "the claims read seeks the branch's accepted rows:\n{plan}"
    );
}

static FENCE_WRITES_FAIL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub(super) fn fence_writes_fail() -> bool {
    FENCE_WRITES_FAIL.load(std::sync::atomic::Ordering::SeqCst)
}

fn failing_acceptances() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    static FAILING: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
    FAILING.get_or_init(Default::default)
}

/// Fault injection: every acceptance journal transition of `store` fails.
pub(super) fn acceptance_write_fails(store: &Path) -> bool {
    failing_acceptances().lock().unwrap().contains(store)
}

fn failing_exports() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    static FAILING: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
    FAILING.get_or_init(Default::default)
}

/// Fault injection: every Git export a preparation of `store` attempts fails
/// without touching Git.
pub(super) fn export_fails(store: &Path) -> bool {
    failing_exports().lock().unwrap().contains(store)
}

fn compute_hooks() -> &'static Mutex<HashMap<PathBuf, Barrier>> {
    static HOOKS: OnceLock<Mutex<HashMap<PathBuf, Barrier>>> = OnceLock::new();
    HOOKS.get_or_init(Default::default)
}

/// Called on the blocking worker as detached computation starts, with no
/// store lock held. A hook is taken out while it runs, so a preparation it
/// starts does not run it again.
pub(in crate::orchestrator::base_advance) fn during_compute(store: &Path) {
    let hook = compute_hooks().lock().unwrap().remove(store);
    if let Some(mut hook) = hook {
        hook(0);
        compute_hooks()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), hook);
    }
}

pub(in crate::orchestrator::base_advance) fn on_compute(store: &Path, hook: Barrier) {
    compute_hooks()
        .lock()
        .unwrap()
        .insert(store.to_path_buf(), hook);
}

fn unbounded_computes() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    static STORES: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
    STORES.get_or_init(Default::default)
}

/// Store-scoped so spawned owner preparations inherit the fixture's allowance.
/// The harness removes it on drop; other stores keep their production budgets.
pub(super) fn compute_unbounded(store: &Path) -> bool {
    unbounded_computes().lock().unwrap().contains(store)
}

pub(in crate::orchestrator::base_advance) fn unbound_compute(store: &Path) {
    unbounded_computes()
        .lock()
        .unwrap()
        .insert(store.to_path_buf());
}

fn starved_computes() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    static STARVED: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
    STARVED.get_or_init(Default::default)
}

/// Fault injection: every detached computation of `store` runs with no time
/// at all and reports its budget exhausted, while the allowance its cost
/// evidence records stays the real one.
pub(super) fn compute_starved(store: &Path) -> bool {
    starved_computes().lock().unwrap().contains(store)
}

pub(in crate::orchestrator::base_advance) fn starve_compute(store: &Path, starved: bool) {
    let mut stores = starved_computes().lock().unwrap();
    if starved {
        stores.insert(store.to_path_buf());
    } else {
        stores.remove(store);
    }
}

fn expired_installs() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    static EXPIRED: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
    EXPIRED.get_or_init(Default::default)
}

/// Fault injection: every computed candidate of `store` expires before its
/// install, as one held behind lock or reservation waits does.
pub(super) fn install_expired(store: &Path) -> bool {
    expired_installs().lock().unwrap().contains(store)
}

pub(in crate::orchestrator::base_advance) fn expire_install(store: &Path, expired: bool) {
    let mut stores = expired_installs().lock().unwrap();
    if expired {
        stores.insert(store.to_path_buf());
    } else {
        stores.remove(store);
    }
}

fn refused_heals() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    static REFUSED: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
    REFUSED.get_or_init(Default::default)
}

/// Fault injection: every detached computation of `store` that would install
/// a new head answers instead as the ancestry heal guard refusing it, with the
/// candidate as the pre-heal tip and a fixed healed tip and tree.
pub(in crate::orchestrator::base_advance) fn refuse_heal(store: &Path, refused: bool) {
    let mut stores = refused_heals().lock().unwrap();
    if refused {
        stores.insert(store.to_path_buf());
    } else {
        stores.remove(store);
    }
}

pub(in crate::orchestrator::base_advance) const REFUSED_HEALED_TIP: &str =
    "920cd1ed19ae0000000000000000000000000000";
pub(in crate::orchestrator::base_advance) const REFUSED_HEALED_TREE: &str =
    "b93db1c10000000000000000000000000000000f";

pub(super) fn substituted_heal_refusal(
    store: &Path,
    coordinate: &crate::jj::AdvanceCoordinate,
    computed: Result<crate::jj::BranchAdvanceCandidate, crate::jj::AdvanceComputeError>,
) -> Result<crate::jj::BranchAdvanceCandidate, crate::jj::AdvanceComputeError> {
    let candidate = match computed {
        Ok(candidate)
            if candidate.head() != coordinate.head
                && refused_heals().lock().unwrap().contains(store) =>
        {
            candidate
        }
        other => return other,
    };
    let refusal = crate::jj::HealRefusal {
        guard: crate::jj::HealGuard::TipTreeChanged,
        pre_heal_tip: candidate.head(),
        pre_heal_tree: candidate.tree().unwrap(),
        healed_tip: Some(REFUSED_HEALED_TIP.to_string()),
        healed_tree: Some(REFUSED_HEALED_TREE.to_string()),
        paths: vec!["shared.rs".to_string()],
    };
    // The three-way coordinates the engine's own refusal carries.
    let bin = crate::jj::tests::jj_bin().expect("a heal refusal is substituted only under jj");
    let fork = crate::jj::merge_bases(
        &crate::jj::environment(&bin, store),
        store,
        &coordinate.head,
        &coordinate.base,
    )
    .ok()
    .and_then(|bases| bases.into_iter().next());
    let mut diagnostic = crate::jj::ConflictDiagnostic::heal_refused(refusal);
    diagnostic.base = fork;
    diagnostic.ours = Some(coordinate.head.clone());
    diagnostic.theirs = Some(coordinate.base.clone());
    Err(crate::jj::AdvanceComputeError::HealRefused(Box::new(
        diagnostic,
    )))
}

/// Two suites of one `cairn check run` prepare the same branch at once. The
/// one that reaches the install while its sibling's preparation still holds
/// the branch's reservation waits for it and then installs, rather than
/// refusing as busy.
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_check_waits_for_a_sibling_preparation_holding_the_branch() {
    let h = harness_or_skip!("prep_sibling_check");
    h.commit(&h.branch_ws, BRANCH, "own.txt", "own\n");
    let base = h.advance_main("base.txt", "base\n");
    let sibling = h
        .orch
        .reserve_branches(
            &h.store,
            &[BRANCH],
            &format!("branch preparation of `{BRANCH}` for check"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    let orch = h.orch.clone();
    let mut waiting = cairn_common::task::spawn(async move {
        prepare_branch(
            &orch,
            PreparationRequest::for_check("proj-1", BRANCH, Some(JOB.to_string())),
        )
        .await
    });
    // A preparation that does not wait refuses well inside this window.
    if let Ok(early) = tokio::time::timeout(Duration::from_secs(3), &mut waiting).await {
        panic!(
            "the check must wait on its sibling's reservation, not end: {:?}",
            early
                .unwrap()
                .map(|prepared| prepared.head_after)
                .map_err(|refusal| refusal.to_string())
        );
    }
    drop(sibling);
    let prepared = tokio::time::timeout(Duration::from_secs(60), waiting)
        .await
        .expect("the check proceeds once its sibling releases the branch")
        .unwrap()
        .expect("the check prepares the branch after waiting");
    assert!(prepared.advanced, "the waiting check installed the advance");
    assert!(h.is_ancestor(&base, &prepared.head_after));
    assert_eq!(h.tip(BRANCH), prepared.head_after);
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn an_unmanaged_or_ambiguous_branch_is_refused_before_touching_the_store() {
    let h = harness_or_skip!("prep_unmanaged");
    let op = crate::jj::operation_id(&h.jj, &h.store).unwrap();
    let refusal = prepare_branch(
        &h.orch,
        PreparationRequest::for_check("proj-1", "agent/nobody", None),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refusal, PreparationRefusal::Unmanaged { .. }),
        "{refusal}"
    );
    assert_eq!(
        live_branch_owner(&h.db, "proj-1", BRANCH)
            .await
            .unwrap()
            .as_deref(),
        Some(JOB)
    );

    h.db.execute_script(format!(
        "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
           VALUES ('job-other', 'exec-1', 'node2', 'issue-1', 'proj-1', 'running', '{BRANCH}', 'agent/elsewhere', 2, 2);"
    ))
    .await
    .unwrap();
    let refusal = prepare_branch(
        &h.orch,
        PreparationRequest::for_check("proj-1", BRANCH, None),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refusal, PreparationRefusal::RelationshipAmbiguous { .. }),
        "{refusal}"
    );
    assert_eq!(crate::jj::operation_id(&h.jj, &h.store).unwrap(), op);
}

/// cairn/6114 item 6, by shape: no resolution-basis read runs inside an
/// `under_guard` closure, and an owner's conflict assesses its inherited basis
/// before it takes the store lock, through the bounded offload.
#[test]
fn the_preparer_reads_resolution_bases_only_through_the_bounded_offload() {
    const SOURCE: &str = include_str!("preparation.rs");
    let production = SOURCE.split("#[cfg(test)]\n#[path").next().unwrap();
    for closure in production.split("under_guard(").skip(1) {
        let closure = closure.split(".await").next().unwrap();
        for read in [
            "resolution_basis_at(",
            "inherited_basis(",
            "replay_baseline_at(",
            "plan_resolution_carry(",
        ] {
            assert!(
                !closure.contains(read),
                "{read} runs under the store guard: {closure}"
            );
        }
    }
}

/// Two sub-agent tasks of the harness's owner, delegated onto the owner's own
/// branch, newer than the owner, each with a live run of its own: one that
/// commits and one that never does.
const TASK: &str = "job-prep-task";
const TASK_RUN: &str = "run-prep-task";
const IDLE_TASK_RUN: &str = "run-prep-idle";

async fn add_tasks(h: &Harness) {
    h.db.execute_script(format!(
        "UPDATE jobs SET uri_segment = 'builder' WHERE id = '{JOB}';
         INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, parent_job_id, status, branch, base_branch, uri_segment, created_at, updated_at)
           VALUES ('{TASK}', 'exec-1', 'node', 'issue-1', 'proj-1', '{JOB}', 'running', '{BRANCH}', NULL, 'scout', 2, 2),
                  ('job-prep-idle', 'exec-1', 'node', 'issue-1', 'proj-1', '{JOB}', 'running', '{BRANCH}', NULL, 'idle', 3, 3);
         INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
           VALUES ('{TASK_RUN}', 'issue-1', 'proj-1', '{TASK}', 'live', 2, 2),
                  ('{IDLE_TASK_RUN}', 'issue-1', 'proj-1', 'job-prep-idle', 'live', 3, 3);"
    ))
    .await
    .unwrap();
}

/// Every queued direct message, as `(recipient run, urgency, content)`.
async fn directs(h: &Harness) -> Vec<(String, String, String)> {
    h.db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT mr.recipient_run_id, m.urgency, m.content FROM messages m
                       JOIN message_recipients mr ON mr.message_id = m.id
                      WHERE m.channel_type = 'direct' ORDER BY m.created_at, m.rowid, mr.position",
                    (),
                )
                .await?;
            let mut all = Vec::new();
            while let Some(row) = rows.next().await? {
                all.push((row.text(0)?, row.text(1)?, row.text(2)?));
            }
            Ok::<_, DbError>(all)
        })
    })
    .await
    .unwrap()
}

fn to(directs: &[(String, String, String)], run: &str) -> Vec<(String, String)> {
    directs
        .iter()
        .filter(|(recipient, ..)| recipient == run)
        .map(|(_, urgency, content)| (urgency.clone(), content.clone()))
        .collect()
}

/// A conflict is the owner's to resolve. A task sharing the branch hears
/// nothing unless its own commit tripped it, and then only that its commit
/// did not land and who resolves it: never a blocking "yours to merge".
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_conflict_steers_only_the_branch_owner_not_a_task_sharing_its_branch() {
    let h = harness_or_skip!("prep_conflict_owner_only");
    add_tasks(&h).await;
    assert_eq!(
        live_branch_owner(&h.db, "proj-1", BRANCH)
            .await
            .unwrap()
            .as_deref(),
        Some(JOB),
        "a newer task on its parent's branch does not displace the owner"
    );
    h.commit(&h.branch_ws, BRANCH, "shared.txt", "original\nX\n");
    h.advance_main("shared.txt", "original\nA\n");

    // The task's own commit is the one that meets the conflict.
    match prepare_branch(
        &h.orch,
        PreparationRequest::new(
            "proj-1",
            BRANCH,
            Some(TASK.to_string()),
            PreparationPurpose::OwnerCommit,
        ),
    )
    .await
    {
        Err(PreparationRefusal::Conflict(_)) => {}
        Ok(_) => panic!("the commit records the conflict, not an advance"),
        Err(refusal) => panic!("the commit records the conflict: {refusal}"),
    }
    let all = directs(&h).await;
    let owner = to(&all, RUN);
    assert_eq!(owner.len(), 1, "the owner is steered once: {all:?}");
    assert_eq!(owner[0].0, "steer");
    assert!(
        to(&all, IDLE_TASK_RUN).is_empty(),
        "a task that committed nothing hears nothing: {all:?}"
    );
    let task = to(&all, TASK_RUN);
    assert_eq!(task.len(), 1, "the committing task is told: {all:?}");
    let (urgency, note) = &task[0];
    assert_eq!(
        urgency, "passive",
        "its tool result already refused: {note}"
    );
}

/// A clean carry is noted to the owner; the task that shares its branch is
/// not told its branch was carried.
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_clean_carry_notes_only_the_branch_owner() {
    let h = harness_or_skip!("prep_clean_owner_only");
    add_tasks(&h).await;
    h.commit(&h.branch_ws, BRANCH, "own.txt", "mine\n");
    h.advance_main("incoming.txt", "theirs\n");

    let prepared = h
        .prepare(PreparationPurpose::OwnerCommit)
        .await
        .unwrap_or_else(|refusal| panic!("a disjoint base carries cleanly: {refusal}"));
    assert!(prepared.advanced);
    let all = directs(&h).await;
    let owner = to(&all, RUN);
    assert_eq!(owner.len(), 1, "{all:?}");
    assert_eq!(owner[0].0, "passive");
    assert!(to(&all, TASK_RUN).is_empty(), "{all:?}");
    assert!(to(&all, IDLE_TASK_RUN).is_empty(), "{all:?}");
}

fn patch_compare_budgets() -> &'static Mutex<HashMap<PathBuf, Duration>> {
    static BUDGETS: OnceLock<Mutex<HashMap<PathBuf, Duration>>> = OnceLock::new();
    BUDGETS.get_or_init(Default::default)
}

pub(super) fn patch_compare_budget(store: &Path) -> Option<Duration> {
    patch_compare_budgets().lock().unwrap().remove(store)
}

/// Fault the comparison, not the replay: a real accepted branch advance keeps
/// the in-flight wave and records the failed measurement on its durable row.
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn unreadable_replay_comparison_keeps_a_real_wave_and_records_the_row() {
    let h = harness_or_skip!("prep_unreadable_comparison");
    h.commit(&h.branch_ws, BRANCH, "own.txt", "mine\n");
    h.advance_main("incoming.txt", "theirs\n");
    let attempt =
        crate::execution::checks_turn_end::request_turn_end_attempt(&h.orch, JOB).unwrap();
    crate::execution::checks_turn_end::transition_turn_end_attempt(
        &h.orch, JOB, &attempt, "claimed", None,
    )
    .unwrap();
    let wave = h.orch.try_begin_turn_end_checks(JOB, &attempt).unwrap();
    patch_compare_budgets()
        .lock()
        .unwrap()
        .insert(h.store.clone(), Duration::ZERO);
    let prepared = h.prepare(PreparationPurpose::Check).await.unwrap();
    assert!(prepared.advanced);
    assert!(
        !wave.is_cancelled(),
        "an exhausted comparison budget proves no change"
    );
    let row = crate::execution::checks_turn_end::current_turn_end_attempt(&h.db, JOB)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.state, "claimed",
        "keeping a wave does not terminalize it"
    );

    // The next advance really compares again instead of caching unreadability.
    h.advance_main("another.txt", "next\n");
    assert!(h.prepare(PreparationPurpose::Check).await.unwrap().advanced);
    assert!(!wave.is_cancelled());
    crate::execution::checks_turn_end::current_turn_end_attempt(&h.db, JOB)
        .await
        .unwrap()
        .unwrap();
}

#[derive(Clone)]
pub(in crate::orchestrator::base_advance) enum ReplayAdmissionObservation {
    Lookup {
        key: super::super::replay_cost::TimeoutKey,
        allowance: Duration,
        candidates: Vec<(
            super::super::replay_cost::TimeoutBlocker,
            super::super::replay_cost::Eligibility,
        )>,
        unreadable_rows: usize,
    },
    Dependents,
    Compute {
        allowance: crate::jj::ComputeBudget,
    },
    Timeout {
        phase: String,
    },
}

impl std::fmt::Debug for ReplayAdmissionObservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Lookup {
                key,
                allowance,
                candidates,
                unreadable_rows,
            } => f
                .debug_struct("Lookup")
                .field("key", key)
                .field("allowance", allowance)
                .field("candidates", candidates)
                .field("unreadable_rows", unreadable_rows)
                .finish(),
            Self::Dependents => f.write_str("Dependents"),
            Self::Compute { allowance } => f
                .debug_struct("Compute")
                .field("allowance", allowance)
                .finish(),
            Self::Timeout { phase } => f.debug_struct("Timeout").field("phase", phase).finish(),
        }
    }
}

fn replay_observations() -> &'static Mutex<HashMap<PathBuf, Vec<ReplayAdmissionObservation>>> {
    static OBSERVATIONS: OnceLock<Mutex<HashMap<PathBuf, Vec<ReplayAdmissionObservation>>>> =
        OnceLock::new();
    OBSERVATIONS.get_or_init(Default::default)
}

pub(in crate::orchestrator::base_advance) fn observe_replay(
    store: &Path,
    observation: ReplayAdmissionObservation,
) {
    if let Some(observations) = replay_observations().lock().unwrap().get_mut(store) {
        observations.push(observation);
    }
}

pub(in crate::orchestrator::base_advance) fn trace_replay(store: &Path) {
    replay_observations()
        .lock()
        .unwrap()
        .insert(store.to_path_buf(), Vec::new());
}

pub(in crate::orchestrator::base_advance) fn replay_trace(
    store: &Path,
) -> Vec<ReplayAdmissionObservation> {
    replay_observations()
        .lock()
        .unwrap()
        .get(store)
        .cloned()
        .unwrap_or_default()
}

fn replay_allowances() -> &'static Mutex<HashMap<PathBuf, (Duration, Duration)>> {
    static ALLOWANCES: OnceLock<Mutex<HashMap<PathBuf, (Duration, Duration)>>> = OnceLock::new();
    ALLOWANCES.get_or_init(Default::default)
}

/// Pins the two measured allowances without sleeping or starving the host.
/// The worker's starvation hook remains independent of recorded allowance.
pub(in crate::orchestrator::base_advance) struct ReplayAllowances(PathBuf);

impl ReplayAllowances {
    pub(in crate::orchestrator::base_advance) fn new(
        store: &Path,
        guard: Duration,
        compute: Duration,
    ) -> Self {
        assert!(replay_allowances()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), (guard, compute))
            .is_none());
        Self(store.to_path_buf())
    }
}

impl Drop for ReplayAllowances {
    fn drop(&mut self) {
        replay_allowances().lock().unwrap().remove(&self.0);
    }
}

pub(super) fn replay_allowance(store: &Path, actual: Duration, compute: bool) -> Duration {
    replay_allowances()
        .lock()
        .unwrap()
        .get(store)
        .map(|&(guard, capture)| if compute { capture } else { guard })
        .unwrap_or(actual)
}

async fn episode_state(h: &Harness) -> String {
    h.db.query_opt_text(
        "SELECT delivery FROM branch_conflict_episodes WHERE closed_at IS NULL",
        (),
    )
    .await
    .unwrap()
    .unwrap()
}

async fn episode_count(h: &Harness) -> i64 {
    h.db.query_opt_i64("SELECT COUNT(*) FROM branch_conflict_episodes", ())
        .await
        .unwrap()
        .unwrap()
}

macro_rules! conflict_episode_preparation {
    ($name:ident, $purpose:expr, $explicit:expr) => {
        #[tokio::test(flavor = "multi_thread")]
        #[serial_test::serial(jj)]
        async fn $name() {
            let Some(bin) = crate::jj::tests::jj_bin() else {
                return;
            };
            let h = harness(&bin, stringify!($name)).await;
            h.commit(&h.branch_ws, BRANCH, "shared.txt", "original\nowner\n");
            h.advance_main("shared.txt", "original\nbase\n");
            let source = h.tip(BRANCH);
            let request = || {
                let mut request =
                    PreparationRequest::new("proj-1", BRANCH, Some(JOB.into()), $purpose);
                request.explicit_replay = $explicit;
                request
            };
            let first = prepare_branch(&h.orch, request())
                .await
                .expect_err("the first preparation must record the conflict");
            assert!(
                matches!(first, PreparationRefusal::Conflict(_)),
                "{first:?}"
            );
            let session = load_active_session(&h.db, BRANCH).await.unwrap();
            let repeated = prepare_branch(&h.orch, request()).await;
            if $purpose == PreparationPurpose::OwnerCommit && !$explicit {
                let prepared =
                    repeated.expect("an ordinary owner commit keeps its resolution session");
                let bound = prepared
                    .session
                    .as_ref()
                    .expect("the repeated commit must stay session-bound");
                let session = session.expect("the first conflict opened the owner's session");
                assert_eq!(bound.intent_id, session.intent_id);
                assert_eq!(bound.fingerprint, session.fingerprint());
                assert_eq!(bound.ours, source);
                assert!(!prepared.advanced);
                assert_eq!(prepared.head_before, source);
                assert_eq!(prepared.head_after, source);
            } else {
                assert!(
                    matches!(repeated, Err(PreparationRefusal::Conflict(_))),
                    "{repeated:?}"
                );
            }
            let messages = to(&directs(&h).await, RUN);
            assert_eq!(messages.len(), 1, "{messages:?}");
            assert_eq!(messages[0].0, "steer");
            assert!(messages[0].1.contains("shared.txt"));
            assert_eq!(episode_count(&h).await, 1);
            assert_eq!(h.tip(BRANCH), source);
            assert_ne!(episode_state(&h).await, "delivered");
            if !$purpose.actionable() {
                assert!(load_active_session(&h.db, BRANCH).await.unwrap().is_none());
                assert_eq!(
                    std::fs::read_to_string(h.branch_ws.join("shared.txt")).unwrap(),
                    "original\nowner\n"
                );
            } else {
                assert!(load_active_session(&h.db, BRANCH).await.unwrap().is_some());
            }
        }
    };
}
conflict_episode_preparation!(
    conflict_episode_owner_commit,
    PreparationPurpose::OwnerCommit,
    false
);
conflict_episode_preparation!(
    conflict_episode_owner_merge,
    PreparationPurpose::OwnerMerge,
    false
);
conflict_episode_preparation!(
    conflict_episode_explicit_replay,
    PreparationPurpose::OwnerCommit,
    true
);
conflict_episode_preparation!(conflict_episode_check, PreparationPurpose::Check, false);
conflict_episode_preparation!(conflict_episode_run, PreparationPurpose::Run, false);

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_failed_enqueue_retries_on_cached_session_return() {
    let h = harness_or_skip!("episode_retry_cached");
    h.commit(&h.branch_ws, BRANCH, "shared.txt", "original\nowner\n");
    h.advance_main("shared.txt", "original\nbase\n");
    h.db.execute_script(
        "CREATE TRIGGER fail_episode_enqueue BEFORE INSERT ON messages
         WHEN NEW.id LIKE 'reconcile:conflict-episode:%'
         BEGIN SELECT RAISE(ABORT, 'injected enqueue failure'); END;",
    )
    .await
    .unwrap();
    assert!(matches!(
        h.prepare(PreparationPurpose::OwnerCommit).await,
        Err(PreparationRefusal::Conflict(_))
    ));
    assert_eq!(episode_state(&h).await, "pending");
    assert!(load_active_session(&h.db, BRANCH).await.unwrap().is_some());
    assert!(to(&directs(&h).await, RUN).is_empty());
    h.db.execute_script("DROP TRIGGER fail_episode_enqueue;")
        .await
        .unwrap();
    let prepared = h
        .prepare(PreparationPurpose::OwnerCommit)
        .await
        .expect("the owner keeps its bound resolution session");
    assert!(prepared.session.is_some());
    assert_eq!(episode_state(&h).await, "queued");
    assert_eq!(to(&directs(&h).await, RUN).len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_changes_coordinates_once_and_rearms_after_proof() {
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_lifecycle");
    let paths = vec!["shared.txt".to_string()];
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source-1",
            base_head: "base-1",
            paths: &paths,
            detail: None,
        },
    )
    .await
    .unwrap();
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source-2",
            base_head: "base-2",
            paths: &paths,
            detail: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(episode_count(&h).await, 1);
    assert_eq!(to(&directs(&h).await, RUN).len(), 1);
    assert_eq!(episode_state(&h).await, "queued");
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        &h.db,
        JOB,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await
    .unwrap();
    assert_eq!(pushes.len(), 1);
    crate::messages::transcript::insert_attention_push_events(
        &h.orch,
        RUN,
        None,
        &pushes,
        "the conflict wake",
        &[],
    )
    .await;
    let event = h.db.query_opt_text(
        "SELECT delivered_event_id FROM attention_pushes WHERE key LIKE 'direct:reconcile:conflict-episode:%'", (),
    ).await.unwrap().unwrap();
    assert_eq!(
        h.db.query_opt_i64("SELECT COUNT(*) FROM events WHERE id=?1", (event.clone(),))
            .await
            .unwrap(),
        Some(1)
    );
    assert!(
        crate::orchestrator::attention_push::pending_deliverable_live(
            &h.db,
            JOB,
            crate::orchestrator::attention_push::Boundary::Event,
        )
        .await
        .unwrap()
        .is_empty()
    );
    crate::orchestrator::attention_push::revert_delivery(&h.db, &event)
        .await
        .unwrap();
    assert_eq!(
        episode_state(&h).await,
        "queued",
        "failed launch returns the episode too"
    );
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        &h.db,
        JOB,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await
    .unwrap();
    crate::messages::transcript::insert_attention_push_events(
        &h.orch,
        RUN,
        None,
        &pushes,
        "retried conflict wake",
        &[],
    )
    .await;
    assert_eq!(
        episode_state(&h).await,
        "delivered",
        "durable consumption, not enqueue, proves delivery"
    );
    wake::clean(
        &h.orch,
        &h.db,
        "proj-1",
        BRANCH,
        "resolved-source",
        "base-2",
    )
    .await
    .unwrap();
    assert!(wake::status(&h.db, "proj-1", BRANCH)
        .await
        .unwrap()
        .is_none());
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source-1",
            base_head: "base-1",
            paths: &paths,
            detail: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        episode_count(&h).await,
        2,
        "identical coordinates can recur"
    );
    assert_eq!(to(&directs(&h).await, RUN).len(), 2);
    let old = wake::begin(&h.db, "proj-1", BRANCH).await.unwrap();
    wake::resolved(&h.db, "proj-1", BRANCH).await.unwrap();
    wake::observe_ordered(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "stale",
            base_head: "stale",
            paths: &paths,
            detail: None,
        },
        old,
    )
    .await
    .unwrap();
    assert!(
        wake::status(&h.db, "proj-1", BRANCH)
            .await
            .unwrap()
            .is_none(),
        "terminal PR proof supersedes an in-flight observation"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_order_rejects_stale_clean_and_stale_conflict() {
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_order");
    let paths = vec!["shared.txt".to_string()];
    let old = wake::begin(&h.db, "proj-1", BRANCH).await.unwrap();
    let current = wake::begin(&h.db, "proj-1", BRANCH).await.unwrap();
    wake::observe_ordered(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "current-source",
            base_head: "current-base",
            paths: &paths,
            detail: None,
        },
        current,
    )
    .await
    .unwrap();
    wake::clean_ordered(
        &h.orch,
        &h.db,
        "proj-1",
        BRANCH,
        "old-source",
        "old-base",
        old,
    )
    .await
    .unwrap();
    assert!(wake::status(&h.db, "proj-1", BRANCH)
        .await
        .unwrap()
        .is_some());
    let old_conflict = wake::begin(&h.db, "proj-1", BRANCH).await.unwrap();
    let clean = wake::begin(&h.db, "proj-1", BRANCH).await.unwrap();
    wake::clean_ordered(
        &h.orch,
        &h.db,
        "proj-1",
        BRANCH,
        "clean-source",
        "clean-base",
        clean,
    )
    .await
    .unwrap();
    wake::observe_ordered(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "old-source",
            base_head: "old-base",
            paths: &paths,
            detail: None,
        },
        old_conflict,
    )
    .await
    .unwrap();
    assert!(wake::status(&h.db, "proj-1", BRANCH)
        .await
        .unwrap()
        .is_none());
    assert_eq!(episode_count(&h).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_finished_producer_and_closed_session_refusal() {
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_finished_producer");
    h.db.execute_script(format!(
        "INSERT INTO sessions(id,job_id,status,created_at,updated_at)
         VALUES ('owner-session','{JOB}','open',1,1);
         UPDATE jobs SET status='complete', current_session_id='owner-session' WHERE id='{JOB}';
         INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,opened_at,updated_at)
         VALUES ('pr-owner','{JOB}','proj-1','issue-1','PR','{BRANCH}','main','open',1,1);"
    )).await.unwrap();
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &[],
            detail: Some("The provider reports a conflict; paths could not be computed."),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        h.db.query_opt_text("SELECT owner_job_id FROM branch_conflict_episodes", ())
            .await
            .unwrap()
            .as_deref(),
        Some(JOB)
    );
    let all = to(&directs(&h).await, RUN);
    assert_eq!(all.len(), 1);
    assert!(all[0].1.contains("provider reports"));
    assert!(all[0].1.contains("paths could not be computed"));
    assert_eq!(
        h.db.query_opt_text("SELECT current_session_id FROM jobs WHERE id=?1", (JOB,))
            .await
            .unwrap()
            .as_deref(),
        Some("owner-session")
    );
    assert_ne!(episode_state(&h).await, "delivered");
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        &h.db,
        JOB,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await
    .unwrap();
    crate::messages::transcript::insert_attention_push_events(
        &h.orch,
        RUN,
        Some("owner-session"),
        &pushes,
        &all[0].1,
        &[],
    )
    .await;
    assert_eq!(episode_state(&h).await, "delivered");
    assert_eq!(
        h.db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE session_id='owner-session'",
            ()
        )
        .await
        .unwrap(),
        Some(1)
    );
    wake::resolved(&h.db, "proj-1", BRANCH).await.unwrap();
    h.db.execute("UPDATE sessions SET status='closed',terminal_reason='operator closed' WHERE id='owner-session'", ()).await.unwrap();
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    let status = wake::status(&h.db, "proj-1", BRANCH)
        .await
        .unwrap()
        .unwrap();
    assert!(
        status.contains("cannot be resumed") && status.contains("session is closed"),
        "{status}"
    );
    assert_eq!(
        to(&directs(&h).await, RUN).len(),
        1,
        "a closed session never creates a replacement agent"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_without_a_pr_keeps_the_branch_stand_in() {
    let h = harness_or_skip!("episode_stand_in");
    add_tasks(&h).await;
    h.db.execute("UPDATE jobs SET status='complete' WHERE id=?1", (JOB,))
        .await
        .unwrap();
    crate::orchestrator::conflict_wake::observe(
        &h.orch,
        &h.db,
        crate::orchestrator::conflict_wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &["shared.txt".to_string()],
            detail: None,
        },
    )
    .await
    .unwrap();
    let owner =
        h.db.query_opt_text("SELECT owner_job_id FROM branch_conflict_episodes", ())
            .await
            .unwrap()
            .unwrap();
    assert_ne!(
        owner, JOB,
        "an ended owner without a PR retains the existing stand-in rule"
    );
    assert!([TASK, "job-prep-idle"].contains(&owner.as_str()), "{owner}");
    assert_eq!(episode_state(&h).await, "queued");
    assert_eq!(directs(&h).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_notifies_status_transitions_not_repeated_polls() {
    use crate::orchestrator::conflict_wake as wake;
    use crate::services::testing::{CapturingEmitter, TestServicesBuilder};
    let h = harness_or_skip!("episode_status_invalidation");
    let emitter = Arc::new(CapturingEmitter::new());
    let orch = Orchestrator::builder(
        h.orch.db.clone(),
        Arc::new(
            TestServicesBuilder::new()
                .with_emitter(emitter.clone())
                .build(),
        ),
        h.orch.config_dir.clone(),
    )
    .jj_binary_path(&h.orch.jj_binary_path)
    .build();
    let notices = || {
        emitter
            .events_named("db-change")
            .into_iter()
            .filter(|event| event["table"] == "branch_conflict_episodes")
            .collect::<Vec<_>>()
    };
    wake::observe(
        &orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(notices().len(), 1);
    wake::observe(
        &orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "new-source",
            base_head: "new-base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        notices().len(),
        1,
        "an unchanged queued episode cannot create a refresh loop"
    );
    let pushes = crate::orchestrator::attention_push::pending_deliverable_live(
        &h.db,
        JOB,
        crate::orchestrator::attention_push::Boundary::Event,
    )
    .await
    .unwrap();
    crate::messages::transcript::insert_attention_push_events(
        &orch,
        RUN,
        None,
        &pushes,
        "conflict",
        &[],
    )
    .await;
    assert_eq!(notices().len(), 2, "consumption updates a mounted PR");
    wake::observe(
        &orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "new-source",
            base_head: "new-base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(notices().len(), 2);
    wake::clean(&orch, &h.db, "proj-1", BRANCH, "resolved", "base")
        .await
        .unwrap();
    assert_eq!(notices().len(), 3);
    assert!(notices()
        .iter()
        .all(|event| event["projectId"] == "proj-1" && event["branch"] == BRANCH));
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_close_retires_queued_notice_and_rejects_late_enqueue() {
    use crate::orchestrator::attention_push::{pending_deliverable_live, Boundary};
    use crate::orchestrator::conflict_wake as wake;
    let h = harness_or_skip!("episode_retire_queued");
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    let (id, key) =
        h.db.query_one(
            "SELECT id,message_key FROM branch_conflict_episodes",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        pending_deliverable_live(&h.db, JOB, Boundary::Event)
            .await
            .unwrap()
            .len(),
        1
    );
    wake::clean(&h.orch, &h.db, "proj-1", BRANCH, "resolved", "base")
        .await
        .unwrap();
    assert!(pending_deliverable_live(&h.db, JOB, Boundary::Event)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        wake::enqueue_episode(&h.db, &id, JOB, "stale conflict", &key)
            .await
            .unwrap(),
        None,
        "a close that wins the transaction prevents a late enqueue"
    );
    assert_eq!(h.db.query_opt_i64(
        "SELECT COUNT(*) FROM attention_pushes WHERE key=?1 AND retired_at IS NOT NULL AND delivered_event_id IS NULL",
        (format!("direct:reconcile:{key}"),),
    ).await.unwrap(), Some(1), "retirement never fabricates consumption");
    wake::observe(
        &h.orch,
        &h.db,
        wake::Observation {
            project_id: "proj-1",
            branch: BRANCH,
            source_head: "source",
            base_head: "base",
            paths: &[],
            detail: None,
        },
    )
    .await
    .unwrap();
    let pending = pending_deliverable_live(&h.db, JOB, Boundary::Event)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1, "recurrence carries only the new episode");
    assert_ne!(pending[0].key, format!("direct:reconcile:{key}"));
    wake::resolved(&h.db, "proj-1", BRANCH).await.unwrap();
    assert!(
        pending_deliverable_live(&h.db, JOB, Boundary::Event)
            .await
            .unwrap()
            .is_empty(),
        "terminal PR closure retires queued notices too"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn conflict_episode_cached_child_session_does_not_wake_through_parent_hold() {
    let h = harness_or_skip!("episode_cached_parent_hold");
    h.commit(&h.branch_ws, BRANCH, "shared.txt", "original\nowner\n");
    h.advance_main("shared.txt", "original\nbase\n");
    h.db.execute_script(
        "CREATE TRIGGER fail_episode_enqueue BEFORE INSERT ON messages
         WHEN NEW.id LIKE 'reconcile:conflict-episode:%'
         BEGIN SELECT RAISE(ABORT, 'injected enqueue failure'); END;",
    )
    .await
    .unwrap();
    assert!(matches!(
        h.prepare(PreparationPurpose::OwnerCommit).await,
        Err(PreparationRefusal::Conflict(_))
    ));
    assert_eq!(episode_state(&h).await, "pending");
    h.db.execute_script(format!(
        "DROP TRIGGER fail_episode_enqueue;
         INSERT INTO jj_reconcile_items(intent_id,bookmark,status,updated_at,resolution_state,diagnostic_version)
         SELECT intent_id,'main','completed',2,'open',1 FROM jj_reconcile_items WHERE bookmark='{BRANCH}' LIMIT 1;"
    )).await.unwrap();
    assert!(matches!(
        h.prepare(PreparationPurpose::OwnerMerge).await,
        Err(PreparationRefusal::HeldByParentConflict(_))
    ));
    assert!(
        to(&directs(&h).await, RUN).is_empty(),
        "a cached child conflict cannot retry its wake while the parent holds it"
    );
    assert_eq!(episode_state(&h).await, "pending");
}
