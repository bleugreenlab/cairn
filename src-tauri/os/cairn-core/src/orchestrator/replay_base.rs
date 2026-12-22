use std::fmt;
use std::path::Path;

use cairn_db::turso::params;

use cairn_core_base::jj::JjEnv;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BaseSource {
    Recorded,
    PullRequestTarget,
    ProjectDefault,
}

impl BaseSource {
    pub fn describe(self) -> &'static str {
        match self {
            BaseSource::Recorded => "the base this branch recorded",
            BaseSource::PullRequestTarget => "the branch its pull request targets",
            BaseSource::ProjectDefault => "the project's default branch",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedBase {
    pub branch: String,
    pub commit: String,
    pub source: BaseSource,
    pub superseded: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BaseResolutionError {
    NothingRecorded {
        branch: String,
    },
    Unresolvable {
        branch: String,
        candidate: String,
        source: BaseSource,
        diagnostic: String,
    },
    NoSurvivingBase {
        branch: String,
        recorded: String,
        tried: Vec<String>,
    },
}

impl fmt::Display for BaseResolutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BaseResolutionError::NothingRecorded { branch } => write!(
                f,
                "`{branch}` has no base branch recorded, so there is nothing to replay it onto."
            ),
            BaseResolutionError::Unresolvable {
                branch,
                candidate,
                source: BaseSource::Recorded,
                diagnostic,
            } => write!(
                f,
                "`{branch}` records the base `{candidate}`, and the store could not say which \
                 commit that names: {diagnostic}. A name resolving to several commits at once is \
                 the usual cause. Nothing was substituted for it, because a branch whose base is \
                 unknown must not be moved onto a base someone guessed."
            ),
            BaseResolutionError::Unresolvable {
                branch,
                candidate,
                source,
                diagnostic,
            } => write!(
                f,
                "`{branch}` records a base that no longer exists in the store, so it would fall \
                 back to `{candidate}`, {} — and the store could not say which commit THAT names \
                 either: {diagnostic}. A name resolving to several commits at once is the usual \
                 cause. Nothing beyond it was tried: the fallback exists to find where this work \
                 is still going, not to keep asking until some branch answers.",
                source.describe()
            ),
            BaseResolutionError::NoSurvivingBase {
                branch,
                recorded,
                tried,
            } => {
                write!(
                    f,
                    "`{branch}` records the base `{recorded}`, which no longer exists in the \
                     store — the usual cause is that its parent merged and the branch was \
                     deleted. "
                )?;
                if tried.is_empty() {
                    write!(
                        f,
                        "Nothing else names where this work is going: it has no open pull request \
                         and its project records no default branch."
                    )
                } else {
                    write!(
                        f,
                        "The branches that would stand in for it do not resolve either ({}), so \
                         there is nowhere to replay it onto.",
                        tried
                            .iter()
                            .map(|name| format!("`{name}`"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                }
            }
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BaseCandidates {
    pub recorded: Option<String>,
    pub(crate) pull_request_target: Option<String>,
    pub project_default: Option<String>,
}

impl BaseCandidates {
    pub(crate) fn with_session_fallback(mut self, session_base: Option<&str>) -> Self {
        if self.recorded.is_none() {
            self.recorded = session_base
                .filter(|base| !base.is_empty())
                .map(str::to_string);
        }
        self
    }
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.is_empty())
}

pub async fn load_base_candidates(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<BaseCandidates> {
    let mut rows = conn
        .query(
            "SELECT j.base_branch,
                    p.default_branch,
                    (SELECT mr.target_branch
                       FROM merge_requests mr
                      WHERE mr.project_id = j.project_id
                        AND mr.source_branch = j.branch
                        AND mr.status NOT IN ('merged', 'closed')
                      ORDER BY mr.opened_at DESC
                      LIMIT 1)
             FROM jobs j JOIN projects p ON p.id = j.project_id
             WHERE j.id = ?1 LIMIT 1",
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(BaseCandidates::default());
    };
    Ok(BaseCandidates {
        recorded: non_empty(row.opt_text(0)?),
        project_default: non_empty(row.opt_text(1)?),
        pull_request_target: non_empty(row.opt_text(2)?),
    })
}

pub(crate) async fn load_base_candidates_for_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<BaseCandidates, String> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move { load_base_candidates(conn, &job_id).await })
    })
    .await
    .map_err(|error| format!("load replay base candidates: {error}"))
}

// WHY: `jj log -r <name>` errors on a name that is not there, so the exact-bookmark
// form is asked first to tell a deleted base from a broken store.
fn resolve_one(jj: &JjEnv, store: &Path, name: &str) -> Result<Option<String>, String> {
    if let Some(commit) = cairn_core_base::jj::base_commit_checked(jj, store, name)? {
        return Ok(Some(commit));
    }
    // WHY: as a revset the bare name is the local bookmark, which may lag origin.
    if cairn_core_base::jj::declared_origin_authority(store).contains(name) {
        return Ok(None);
    }
    match cairn_core_base::jj::revset_commit_checked(jj, store, name) {
        Ok(commit) => Ok(commit),
        Err(error) => {
            log::debug!("replay base `{name}` did not resolve as a revset either: {error}");
            Ok(None)
        }
    }
}

pub fn resolve_base(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    candidates: &BaseCandidates,
) -> Result<ResolvedBase, BaseResolutionError> {
    resolve_with(|name| resolve_one(jj, store, name), branch, candidates)
}

fn resolve_with(
    mut ask: impl FnMut(&str) -> Result<Option<String>, String>,
    branch: &str,
    candidates: &BaseCandidates,
) -> Result<ResolvedBase, BaseResolutionError> {
    let Some(recorded) = candidates.recorded.clone() else {
        return Err(BaseResolutionError::NothingRecorded {
            branch: branch.to_string(),
        });
    };

    let unresolvable = |candidate: &str, source, diagnostic| BaseResolutionError::Unresolvable {
        branch: branch.to_string(),
        candidate: candidate.to_string(),
        source,
        diagnostic,
    };

    match ask(&recorded) {
        Ok(Some(commit)) => {
            return Ok(ResolvedBase {
                branch: recorded,
                commit,
                source: BaseSource::Recorded,
                superseded: None,
            })
        }
        Ok(None) => {}
        Err(diagnostic) => return Err(unresolvable(&recorded, BaseSource::Recorded, diagnostic)),
    }

    let mut tried: Vec<String> = Vec::new();
    for (candidate, source) in [
        (
            candidates.pull_request_target.as_deref(),
            BaseSource::PullRequestTarget,
        ),
        (
            candidates.project_default.as_deref(),
            BaseSource::ProjectDefault,
        ),
    ] {
        let Some(candidate) = candidate else { continue };
        if candidate == recorded || tried.iter().any(|seen| seen == candidate) {
            continue;
        }
        match ask(candidate) {
            Ok(Some(commit)) => {
                return Ok(ResolvedBase {
                    branch: candidate.to_string(),
                    commit,
                    source,
                    superseded: Some(recorded),
                })
            }
            Ok(None) => tried.push(candidate.to_string()),
            Err(diagnostic) => return Err(unresolvable(candidate, source, diagnostic)),
        }
    }

    Err(BaseResolutionError::NoSurvivingBase {
        branch: branch.to_string(),
        recorded,
        tried,
    })
}

pub(crate) async fn repoint_recorded_base(
    db: &LocalDb,
    _guard: &crate::orchestrator::JjStoreGuard,
    job_id: &str,
    base_branch: &str,
) -> Result<(), String> {
    let changed = db
        .execute(
            "UPDATE jobs SET base_branch = ?2, updated_at = ?3 WHERE id = ?1",
            params![job_id, base_branch, chrono::Utc::now().timestamp()],
        )
        .await
        .map_err(|error| format!("could not repoint job {job_id} onto `{base_branch}`: {error}"))?;
    if changed != 1 {
        return Err(format!(
            "job {job_id} disappeared before its base could be corrected"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn migrated_db() -> LocalDb {
        cairn_core_base::storage::migrated_test_db("replay-base-test.db").await
    }

    async fn seed(db: &LocalDb) {
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
              VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
              VALUES ('issue-1', 'proj-1', 1, 'Child', 'active', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, branch, base_branch, created_at, updated_at)
              VALUES ('job-child', 'proj-1', 'issue-1', 'running', 'agent/child', 'agent/parent', 1, 1);
            ",
        )
        .await
        .unwrap();
    }

    async fn candidates_for(db: &LocalDb, job_id: &str) -> BaseCandidates {
        let job_id = job_id.to_string();
        db.read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move { load_base_candidates(conn, &job_id).await })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn candidates_carry_the_record_the_pull_request_and_the_project_default() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute(
            "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES ('mr-1', 'job-child', 'proj-1', 'issue-1', 'PR', 'agent/child', 'main', 'open', 1, 1)",
            (),
        )
        .await
        .unwrap();

        let candidates = candidates_for(&db, "job-child").await;
        assert_eq!(candidates.recorded.as_deref(), Some("agent/parent"));
        assert_eq!(candidates.pull_request_target.as_deref(), Some("main"));
        assert_eq!(candidates.project_default.as_deref(), Some("main"));
    }

    #[tokio::test]
    async fn a_closed_pull_request_is_not_a_destination() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute(
            "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES ('mr-1', 'job-child', 'proj-1', 'issue-1', 'PR', 'agent/child', 'release', 'merged', 1, 1)",
            (),
        )
        .await
        .unwrap();

        let candidates = candidates_for(&db, "job-child").await;
        assert_eq!(candidates.pull_request_target, None);
    }

    #[tokio::test]
    async fn an_empty_recorded_base_is_no_base_at_all() {
        let db = migrated_db().await;
        seed(&db).await;
        db.execute(
            "UPDATE jobs SET base_branch = '' WHERE id = 'job-child'",
            (),
        )
        .await
        .unwrap();

        let candidates = candidates_for(&db, "job-child").await;
        assert_eq!(candidates.recorded, None);
    }

    #[test]
    fn a_historical_session_only_fills_a_missing_recorded_destination() {
        let candidates = BaseCandidates {
            recorded: Some("agent/parent".into()),
            ..BaseCandidates::default()
        };
        assert_eq!(
            candidates
                .clone()
                .with_session_fallback(Some("integration"))
                .recorded
                .as_deref(),
            Some("agent/parent")
        );
        assert_eq!(
            BaseCandidates::default()
                .with_session_fallback(Some("integration"))
                .recorded
                .as_deref(),
            Some("integration")
        );
        assert_eq!(
            candidates.clone().with_session_fallback(None).recorded,
            candidates.recorded
        );
        assert_eq!(
            candidates.clone().with_session_fallback(Some("")).recorded,
            candidates.recorded
        );
    }

    #[tokio::test]
    async fn re_pointing_replaces_the_dead_name_on_the_job() {
        let db = migrated_db().await;
        seed(&db).await;

        let home = tempfile::tempdir().unwrap();
        let state = std::sync::Arc::new(cairn_core_base::db::DbState::new(
            std::sync::Arc::new(migrated_db().await),
            std::sync::Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(
                    home.path().join("search.db"),
                )
                .unwrap(),
            ),
        ));
        let orch = crate::orchestrator::Orchestrator::builder(
            state,
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            home.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let guard = orch
            .acquire_jj_store_lock(
                Path::new("/fixture/store"),
                crate::orchestrator::StoreLockClass::Foreground,
                "test replay-base correction",
            )
            .await;
        repoint_recorded_base(&db, &guard, "job-child", "main")
            .await
            .unwrap();

        assert_eq!(
            candidates_for(&db, "job-child").await.recorded.as_deref(),
            Some("main")
        );
        let missing = repoint_recorded_base(&db, &guard, "missing-job", "main")
            .await
            .unwrap_err();
        assert!(missing.contains("disappeared"), "{missing}");
        assert_eq!(
            candidates_for(&db, "job-child").await.recorded.as_deref(),
            Some("main")
        );
    }

    struct Store {
        answers: Vec<(&'static str, Result<Option<String>, String>)>,
        asked: std::cell::RefCell<Vec<String>>,
    }

    impl Store {
        fn new(answers: Vec<(&'static str, Result<Option<String>, String>)>) -> Self {
            Store {
                answers,
                asked: std::cell::RefCell::new(Vec::new()),
            }
        }

        fn ask(&self, name: &str) -> Result<Option<String>, String> {
            self.asked.borrow_mut().push(name.to_string());
            self.answers
                .iter()
                .find(|(candidate, _)| *candidate == name)
                .map(|(_, answer)| answer.clone())
                .unwrap_or(Ok(None))
        }
    }

    fn present(commit: &str) -> Result<Option<String>, String> {
        Ok(Some(commit.to_string()))
    }

    fn absent() -> Result<Option<String>, String> {
        Ok(None)
    }

    fn unreadable() -> Result<Option<String>, String> {
        Err("resolved to more than one commit (conflicted bookmark name)".to_string())
    }

    fn candidates(recorded: &str, pull_request: Option<&str>, default: &str) -> BaseCandidates {
        BaseCandidates {
            recorded: Some(recorded.to_string()),
            pull_request_target: pull_request.map(str::to_string),
            project_default: Some(default.to_string()),
        }
    }

    #[test]
    fn a_gone_base_prefers_the_pull_requests_target_over_the_default() {
        let store = Store::new(vec![
            ("agent/parent", absent()),
            ("release/2", present("commit-release")),
            ("main", present("commit-main")),
        ]);

        let resolved = resolve_with(
            |name| store.ask(name),
            "agent/child",
            &candidates("agent/parent", Some("release/2"), "main"),
        )
        .expect("the pull request names where this work is going");

        assert_eq!(resolved.branch, "release/2");
        assert_eq!(resolved.source, BaseSource::PullRequestTarget);
        assert_eq!(
            store.asked.borrow().as_slice(),
            ["agent/parent", "release/2"],
            "the default is never reached once something more specific answers"
        );
    }

    #[test]
    fn an_unreadable_fallback_refuses_instead_of_reaching_past_it() {
        let store = Store::new(vec![
            ("agent/parent", absent()),
            ("release/2", unreadable()),
            ("main", present("commit-main")),
        ]);

        let error = resolve_with(
            |name| store.ask(name),
            "agent/child",
            &candidates("agent/parent", Some("release/2"), "main"),
        )
        .expect_err("an unreadable destination is not a destination");

        assert_eq!(
            error,
            BaseResolutionError::Unresolvable {
                branch: "agent/child".into(),
                candidate: "release/2".into(),
                source: BaseSource::PullRequestTarget,
                diagnostic: "resolved to more than one commit (conflicted bookmark name)".into(),
            },
            "the refusal names the candidate nobody could read, not the recorded base"
        );
        assert_eq!(
            store.asked.borrow().as_slice(),
            ["agent/parent", "release/2"],
            "the project default is never even asked, so it cannot be silently substituted"
        );
    }

    #[test]
    fn a_fallback_repeating_the_recorded_base_is_skipped() {
        let store = Store::new(vec![
            ("agent/parent", absent()),
            ("main", present("commit-main")),
        ]);

        let resolved = resolve_with(
            |name| store.ask(name),
            "agent/child",
            &candidates("agent/parent", Some("agent/parent"), "main"),
        )
        .expect("the project default still answers");

        assert_eq!(resolved.source, BaseSource::ProjectDefault);
        assert_eq!(
            store.asked.borrow().as_slice(),
            ["agent/parent", "main"],
            "a name already proven gone is not asked about twice"
        );
    }

    use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
    use cairn_core_base::jj::{ensure_project_store, JjEnv};
    use std::path::PathBuf;
    use tempfile::TempDir;

    struct StoreFixture {
        _home: TempDir,
        _project: TempDir,
        jj: JjEnv,
        store: PathBuf,
        main: String,
        parent: String,
    }

    fn store_fixture() -> Option<StoreFixture> {
        let bin = jj_bin()?;
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        init_project(project.path());
        let main = git_stdout(project.path(), &["rev-parse", "HEAD"]);
        git(project.path(), &["checkout", "-q", "-b", "agent/parent"]);
        std::fs::write(project.path().join("parent.rs"), "parent\n").unwrap();
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-q", "-m", "parent"]);
        let parent = git_stdout(project.path(), &["rev-parse", "HEAD"]);
        git(project.path(), &["checkout", "-q", "main"]);

        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let store = home.path().join("jj-stores").join("proj");
        ensure_project_store(&jj, &store, project.path()).unwrap();
        Some(StoreFixture {
            _home: home,
            _project: project,
            jj,
            store,
            main,
            parent,
        })
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_live_recorded_base_outranks_every_fallback() {
        let Some(fx) = store_fixture() else {
            eprintln!("skipping a_live_recorded_base_outranks_every_fallback: no jj");
            return;
        };

        let resolved = resolve_base(
            &fx.jj,
            &fx.store,
            "agent/child",
            &BaseCandidates {
                recorded: Some("agent/parent".into()),
                pull_request_target: Some("main".into()),
                project_default: Some("main".into()),
            },
        )
        .expect("a base that is present resolves");

        assert_eq!(resolved.branch, "agent/parent");
        assert_eq!(resolved.commit, fx.parent);
        assert_eq!(resolved.source, BaseSource::Recorded);
        assert_eq!(resolved.superseded, None, "nothing was superseded");
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_deleted_base_falls_through_to_the_pull_requests_target() {
        let Some(fx) = store_fixture() else {
            eprintln!("skipping a_deleted_base_falls_through_to_the_pull_requests_target: no jj");
            return;
        };

        let resolved = resolve_base(
            &fx.jj,
            &fx.store,
            "agent/child",
            &BaseCandidates {
                recorded: Some("agent/deleted-parent".into()),
                pull_request_target: Some("main".into()),
                project_default: Some("main".into()),
            },
        )
        .expect("a base that is gone is not the end of the road");

        assert_eq!(resolved.branch, "main");
        assert_eq!(resolved.commit, fx.main);
        assert_eq!(resolved.source, BaseSource::PullRequestTarget);
        assert_eq!(
            resolved.superseded.as_deref(),
            Some("agent/deleted-parent"),
            "the dead name is carried back so the caller can say what happened"
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_deleted_base_falls_through_to_the_project_default() {
        let Some(fx) = store_fixture() else {
            eprintln!("skipping a_deleted_base_falls_through_to_the_project_default: no jj");
            return;
        };

        let resolved = resolve_base(
            &fx.jj,
            &fx.store,
            "agent/child",
            &BaseCandidates {
                recorded: Some("agent/deleted-parent".into()),
                pull_request_target: None,
                project_default: Some("main".into()),
            },
        )
        .expect("the project default is the floor");

        assert_eq!(resolved.branch, "main");
        assert_eq!(resolved.source, BaseSource::ProjectDefault);

        let project = fx._project.path();
        git(project, &["remote", "add", "origin", "/fixture/origin"]);
        cairn_core_base::jj::declare_origin_authority(&fx.store, "main").unwrap();
        let on_main = BaseCandidates {
            recorded: Some("main".into()),
            ..BaseCandidates::default()
        };
        resolve_base(&fx.jj, &fx.store, "agent/child", &on_main)
            .expect_err("the local default never stands in for an unread origin");

        git(
            project,
            &["update-ref", "refs/remotes/origin/main", &fx.parent],
        );
        cairn_core_base::jj::import_git_with_remote_authority(&fx.jj, &fx.store, "main").unwrap();
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
            Some(fx.main.as_str()),
            "the premise: the local default lags origin"
        );
        let resolved = resolve_base(&fx.jj, &fx.store, "agent/child", &on_main).unwrap();
        assert_eq!(
            (resolved.branch.as_str(), resolved.commit),
            ("main", fx.parent)
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_base_with_no_survivor_refuses_and_names_what_it_tried() {
        let Some(fx) = store_fixture() else {
            eprintln!("skipping a_base_with_no_survivor_refuses_and_names_what_it_tried: no jj");
            return;
        };

        let error = resolve_base(
            &fx.jj,
            &fx.store,
            "agent/child",
            &BaseCandidates {
                recorded: Some("agent/deleted-parent".into()),
                pull_request_target: Some("agent/also-gone".into()),
                project_default: Some("release/never-existed".into()),
            },
        )
        .expect_err("there is nowhere to land");

        let BaseResolutionError::NoSurvivingBase { tried, .. } = &error else {
            panic!("a gone base with no survivor is not any other kind of failure: {error:?}");
        };
        assert_eq!(tried, &["agent/also-gone", "release/never-existed"]);
    }
}
