use crate::connection::ExecutorConnectionState;
use cairn_common::executor_protocol::{
    ExecutorMessage, GithubCredentialEvidence, ProjectCapability,
};
use cairn_common::git_credential::normalise_repository;
use cairn_core_base::storage::{LocalDb, RowExt};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LearnedRequirement {
    pub project_id: String,
    pub capability: ProjectCapability,
    pub evidence_repository: Option<String>,
    pub executor_id: String,
    pub observation_id: String,
    pub first_learned_at_ms: u64,
    pub last_seen_at_ms: u64,
}

pub type LearnedRepositories = BTreeMap<String, Vec<Option<String>>>;

type Key = (String, ProjectCapability, Option<String>);

impl LearnedRequirement {
    fn key(&self) -> Key {
        (
            self.project_id.clone(),
            self.capability,
            self.evidence_repository.clone(),
        )
    }
}

#[derive(Clone, Default)]
pub struct LearnedRequirements {
    rows: Arc<Mutex<BTreeMap<Key, LearnedRequirement>>>,
    db: Arc<OnceLock<Arc<LocalDb>>>,
    // WHY: each store write copies what memory holds at that moment, one at a time, so a learn
    // and a forget that overlap leave the store equal to memory whichever finishes last.
    writes: Arc<tokio::sync::Mutex<()>>,
}

fn canonical(repository: &str) -> String {
    normalise_repository(repository).unwrap_or_else(|| repository.to_string())
}

impl LearnedRequirements {
    pub fn github_repositories(&self) -> LearnedRepositories {
        let mut repositories = LearnedRepositories::new();
        for row in self.rows.lock().unwrap().values() {
            match row.capability {
                ProjectCapability::GithubCredential => repositories
                    .entry(row.project_id.clone())
                    .or_default()
                    .push(row.evidence_repository.clone()),
            }
        }
        repositories
    }

    pub fn all(&self) -> Vec<LearnedRequirement> {
        self.rows.lock().unwrap().values().cloned().collect()
    }

    fn is_attached(&self) -> bool {
        self.db.get().is_some()
    }

    pub async fn attach(&self, db: Arc<LocalDb>) -> Result<(), String> {
        let _writing = self.writes.lock().await;
        let mut renamed = Vec::new();
        for mut row in load_all(&db).await? {
            let stored = row.key();
            row.evidence_repository = row.evidence_repository.as_deref().map(canonical);
            if row.key() != stored {
                renamed.push(stored);
            }
            self.rows.lock().unwrap().entry(row.key()).or_insert(row);
        }
        let _ = self.db.set(db.clone());
        let held = self.all().into_iter().map(|row| (row.key(), Some(row)));
        let replaced = renamed.into_iter().map(|key| (key, None));
        write_rows(&db, held.chain(replaced).collect()).await
    }

    pub async fn learn(
        &self,
        project_id: &str,
        capability: ProjectCapability,
        evidence_repository: Option<String>,
        executor_id: &str,
        observation_id: &str,
        now_ms: u64,
    ) -> Result<(), String> {
        let key = (
            project_id.to_string(),
            capability,
            evidence_repository.as_deref().map(canonical),
        );
        {
            let mut rows = self.rows.lock().unwrap();
            let row = rows
                .entry(key.clone())
                .or_insert_with(|| LearnedRequirement {
                    project_id: project_id.to_string(),
                    capability,
                    evidence_repository: key.2.clone(),
                    executor_id: String::new(),
                    observation_id: String::new(),
                    first_learned_at_ms: now_ms,
                    last_seen_at_ms: now_ms,
                });
            row.executor_id = executor_id.to_string();
            row.observation_id = observation_id.to_string();
            row.last_seen_at_ms = now_ms;
        }
        if self.is_attached() {
            self.store(vec![key]).await
        } else {
            Ok(())
        }
    }

    fn take(&self, matches: impl Fn(&LearnedRequirement) -> bool) -> Vec<LearnedRequirement> {
        let mut rows = self.rows.lock().unwrap();
        let keys: Vec<Key> = rows
            .values()
            .filter(|row| matches(row))
            .map(LearnedRequirement::key)
            .collect();
        keys.iter().filter_map(|key| rows.remove(key)).collect()
    }

    async fn store_removal(&self, removed: &[LearnedRequirement]) -> Result<(), String> {
        let stored = self
            .store(removed.iter().map(LearnedRequirement::key).collect())
            .await;
        if stored.is_err() {
            let mut rows = self.rows.lock().unwrap();
            for row in removed {
                rows.entry(row.key()).or_insert_with(|| row.clone());
            }
        }
        stored
    }

    async fn store(&self, keys: Vec<Key>) -> Result<(), String> {
        let db = self.db.get().ok_or(NOT_LOADED)?;
        let _writing = self.writes.lock().await;
        let rows = {
            let held = self.rows.lock().unwrap();
            keys.into_iter()
                .map(|key| {
                    let row = held.get(&key).cloned();
                    (key, row)
                })
                .collect()
        };
        write_rows(db, rows).await
    }
}

const NOT_LOADED: &str =
    "the learned project requirements have not loaded from the database, so none can be forgotten yet";

pub async fn load_all(db: &LocalDb) -> Result<Vec<LearnedRequirement>, String> {
    let rows = db
        .query_all(
            "SELECT project_id, requirement, evidence_repository, executor_id, observation_id,
                    first_learned_at_ms, last_seen_at_ms
               FROM project_learned_requirements",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.i64(5)?,
                    row.i64(6)?,
                ))
            },
        )
        .await
        .map_err(|error| format!("load learned project requirements: {error}"))?;
    Ok(rows
        .into_iter()
        .filter_map(
            |(project_id, requirement, repository, executor_id, observation_id, first, last)| {
                Some(LearnedRequirement {
                    project_id,
                    capability: ProjectCapability::parse(&requirement)?,
                    evidence_repository: (!repository.is_empty()).then_some(repository),
                    executor_id,
                    observation_id,
                    first_learned_at_ms: u64::try_from(first).unwrap_or_default(),
                    last_seen_at_ms: u64::try_from(last).unwrap_or_default(),
                })
            },
        )
        .collect())
}

async fn write_rows(
    db: &LocalDb,
    rows: Vec<(Key, Option<LearnedRequirement>)>,
) -> Result<(), String> {
    db.write(|conn| {
        let rows = rows.clone();
        Box::pin(async move {
            for ((project_id, capability, repository), row) in rows {
                let repository = repository.unwrap_or_default();
                let Some(row) = row else {
                    conn.execute(
                        "DELETE FROM project_learned_requirements
                          WHERE project_id = ?1 AND requirement = ?2 AND evidence_repository = ?3",
                        (project_id, capability.as_str(), repository),
                    )
                    .await?;
                    continue;
                };
                conn.execute(
                    "INSERT INTO project_learned_requirements
                          (project_id, requirement, evidence_repository, executor_id, observation_id,
                           first_learned_at_ms, last_seen_at_ms)
                          VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(project_id, requirement, evidence_repository) DO UPDATE SET
                          executor_id = excluded.executor_id,
                          observation_id = excluded.observation_id,
                          first_learned_at_ms = excluded.first_learned_at_ms,
                          last_seen_at_ms = excluded.last_seen_at_ms",
                    (
                        project_id,
                        capability.as_str(),
                        repository,
                        row.executor_id,
                        row.observation_id,
                        i64::try_from(row.first_learned_at_ms).unwrap_or(i64::MAX),
                        i64::try_from(row.last_seen_at_ms).unwrap_or(i64::MAX),
                    ),
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("store learned project requirements: {error}"))
}

fn requestable(entry: &ExecutorConnectionState) -> Option<&GithubCredentialEvidence> {
    entry
        .advertisement
        .capabilities
        .github_credential
        .as_ref()
        .filter(|evidence| evidence.accepts_requests)
}

// WHY: a repository learned between `Ready` and an executor's first evidence had no proof that
// the executor takes the request, so each new measurement is compared with what is wanted now.
pub(crate) fn request_missing_repositories(entry: &ExecutorConnectionState) {
    let Some(evidence) = requestable(entry) else {
        return;
    };
    let repositories = crate::preparation::github_probe_repositories(entry);
    if evidence.probed_repositories != repositories {
        let _ = entry
            .sender
            .send(ExecutorMessage::GithubProbeRequest { repositories });
    }
}

impl<H: Send + 'static> crate::runtime::FleetRuntime<H> {
    pub fn attach_learned_requirements_store(self: &Arc<Self>, db: Arc<LocalDb>) {
        let fleet = self.clone();
        cairn_common::task::spawn_onto(
            tokio::runtime::Handle::try_current().ok().as_ref(),
            async move {
                if let Err(error) = fleet.learned_requirements.attach(db).await {
                    log::warn!("{error}");
                }
                fleet.stamp_learned_repositories();
            },
            || {
                log::error!(
                "learned project requirement store could not start; requirements learned from now on hold until this runner restarts"
            )
            },
        );
    }

    pub fn retire_public_requirements(
        self: &Arc<Self>,
        public: &[String],
        executor_id: &str,
    ) -> bool {
        if public.is_empty() || !self.learned_requirements.is_attached() {
            return false;
        }
        let retired = self.learned_requirements.take(|row| {
            row.evidence_repository
                .as_ref()
                .is_some_and(|repository| public.contains(repository))
        });
        if retired.is_empty() {
            return false;
        }
        self.stamp_learned_repositories();
        for row in &retired {
            log::info!(
                "project {} no longer requires {} for {}: executor {executor_id} measured the repository public",
                row.project_id,
                row.capability,
                row.evidence_repository.as_deref().unwrap_or_default(),
            );
        }
        let fleet = self.clone();
        cairn_common::task::spawn(async move {
            if let Err(error) = fleet.learned_requirements.store_removal(&retired).await {
                log::warn!("{error}");
                fleet.stamp_learned_repositories();
            }
        });
        true
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub async fn learn_project_requirement(
        &self,
        project_id: &str,
        capability: ProjectCapability,
        evidence_repository: Option<String>,
        executor_id: &str,
        observation_id: &str,
    ) {
        let before = self.learned_requirements.github_repositories();
        let stored = self
            .learned_requirements
            .learn(
                project_id,
                capability,
                evidence_repository.clone(),
                executor_id,
                observation_id,
                crate::unix_time_ms(),
            )
            .await;
        if let Err(error) = stored {
            log::warn!("{error}");
        }
        self.stamp_learned_repositories();
        if before.get(project_id)
            != self
                .learned_requirements
                .github_repositories()
                .get(project_id)
        {
            log::info!(
                "project {project_id} now requires {capability} for {}: learned from check observation \
                 {observation_id} on executor {executor_id}",
                evidence_repository.as_deref().unwrap_or("an unnamed repository")
            );
        }
    }

    pub async fn forget_learned_requirement(
        &self,
        project_id: &str,
        repository: Option<&str>,
    ) -> Result<Vec<LearnedRequirement>, String> {
        if !self.learned_requirements.is_attached() {
            return Err(NOT_LOADED.into());
        }
        let repository = repository.map(canonical);
        let forgotten = self.learned_requirements.take(|row| {
            row.project_id == project_id
                && (repository.is_none() || row.evidence_repository == repository)
        });
        self.stamp_learned_repositories();
        let stored = self.learned_requirements.store_removal(&forgotten).await;
        self.stamp_learned_repositories();
        stored.map(|()| forgotten)
    }

    pub fn stamp_learned_repositories(&self) {
        let mut connections = self.connections.lock();
        let learned = Arc::new(self.learned_requirements.github_repositories());
        for entry in connections.values_mut() {
            if entry.learned_repositories == learned {
                continue;
            }
            entry.learned_repositories = learned.clone();
            request_missing_repositories(entry);
        }
    }

    pub fn request_github_probe(&self, executor_id: &str) -> Result<(), String> {
        let connections = self.connections.lock();
        let entry = connections
            .get(executor_id)
            .ok_or("it is not attached; it probes GitHub again when it reconnects")?;
        if requestable(entry).is_none() {
            return Err("it has not reported a GitHub probe that takes requests, either because its first probe has not finished or because its executor build is older; it probes again on its own schedule".into());
        }
        entry
            .sender
            .send(ExecutorMessage::GithubProbeRequest {
                repositories: crate::preparation::github_probe_repositories(entry),
            })
            .map_err(|_| "its link is closing; it probes GitHub again when it reconnects".into())
    }

    pub fn learned_project_requirements(&self) -> Vec<LearnedRequirement> {
        self.learned_requirements.all()
    }

    pub fn declared_project_capabilities(&self) -> Vec<(String, Vec<ProjectCapability>)> {
        let mut declared: Vec<(String, Vec<ProjectCapability>)> = self
            .known_project_requirements
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, requirements)| !requirements.capabilities.is_empty())
            .map(|(project_id, requirements)| {
                (project_id.clone(), requirements.capabilities.clone())
            })
            .collect();
        declared.sort();
        declared
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::FleetRuntime;
    use crate::testing::fleet_entry;

    const TM: &str = "2856b070-e753-428b-90d0-584cda7994d4";
    const TM_CARDS: &str = "https://github.com/bleugreen/tm-cards";
    const TURSO: &str = "https://github.com/bleugreen/turso";
    const GITHUB: ProjectCapability = ProjectCapability::GithubCredential;

    fn repositories(learned: &LearnedRequirements, project_id: &str) -> Vec<Option<String>> {
        learned
            .github_repositories()
            .remove(project_id)
            .unwrap_or_default()
    }

    async fn learn(learned: &LearnedRequirements, repository: Option<&str>, at: u64) {
        learned
            .learn(
                TM,
                GITHUB,
                repository.map(str::to_string),
                "bginf-sp1",
                &format!("observation-{at}"),
                at,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_learned_requirement_survives_rebuilding_from_the_database() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("learned-requirements.db").await);
        let learned = LearnedRequirements::default();
        learn(&learned, Some(&format!("{TM_CARDS}.git")), 1_000).await;
        learned.attach(db.clone()).await.unwrap();
        learn(&learned, Some(TM_CARDS), 2_000).await;

        let rebuilt = LearnedRequirements::default();
        rebuilt.attach(db.clone()).await.unwrap();
        assert_eq!(
            rebuilt.all(),
            vec![LearnedRequirement {
                project_id: TM.into(),
                capability: GITHUB,
                evidence_repository: Some(TM_CARDS.into()),
                executor_id: "bginf-sp1".into(),
                observation_id: "observation-2000".into(),
                first_learned_at_ms: 1_000,
                last_seen_at_ms: 2_000,
            }]
        );
        assert!(repositories(&rebuilt, "other").is_empty());

        for (project, requirement, repository) in [
            ("p", "gpu", ""),
            (
                "q",
                "github-credential",
                "https://GitHub.com/bleugreen/turso.git",
            ),
        ] {
            db.execute(
                "INSERT INTO project_learned_requirements VALUES (?1, ?2, ?3, 'm', 'o', 1, 1)",
                (project, requirement, repository),
            )
            .await
            .unwrap();
        }
        let canonicalised = LearnedRequirements::default();
        canonicalised.attach(db.clone()).await.unwrap();
        assert_eq!(repositories(&canonicalised, "q"), [Some(TURSO.to_string())]);
        assert_eq!(
            load_all(&db).await.unwrap().len(),
            2,
            "a capability this build does not know is skipped, and a respelled repository is one row"
        );
    }

    #[tokio::test]
    async fn rows_learned_before_repositories_joined_the_key_are_kept() {
        use cairn_core_base::storage::{MigrationRunner, TURSO_MIGRATIONS};
        let home = tempfile::tempdir().unwrap();
        let db = Arc::new(LocalDb::open(home.path().join("earlier.db")).await.unwrap());
        let position = TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == "learned_requirements_per_repository")
            .unwrap();
        MigrationRunner::new(TURSO_MIGRATIONS[..position].to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute(
            "INSERT INTO project_learned_requirements VALUES
                ('p', 'github-credential', 'https://github.com/bleugreen/turso', 'm', 'o', 1, 2),
                ('q', 'github-credential', NULL, 'm', 'o', 3, 4)",
            (),
        )
        .await
        .unwrap();
        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();
        let learned = LearnedRequirements::default();
        learned.attach(db).await.unwrap();
        assert_eq!(repositories(&learned, "p"), [Some(TURSO.to_string())]);
        assert_eq!(repositories(&learned, "q"), [None]);
        assert_eq!(
            learned
                .all()
                .iter()
                .map(|row| (row.first_learned_at_ms, row.last_seen_at_ms))
                .collect::<Vec<_>>(),
            [(1, 2), (3, 4)]
        );
    }

    #[tokio::test]
    async fn retiring_a_public_repository_keeps_evidence_that_named_none() {
        for (case, order) in [
            ("unnamed first", [None, Some(TURSO)]),
            ("named first", [Some(TURSO), None]),
        ] {
            let db = Arc::new(cairn_core_base::storage::migrated_test_db("learned-none.db").await);
            let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
            pool.learned_requirements.attach(db.clone()).await.unwrap();
            for repository in order {
                pool.learn_project_requirement(
                    "p",
                    GITHUB,
                    repository.map(str::to_string),
                    "local",
                    "o",
                )
                .await;
            }
            assert!(pool.retire_public_requirements(&[TURSO.to_string()], "bbs"));
            assert_eq!(
                repositories(&pool.learned_requirements, "p"),
                [None],
                "{case}"
            );
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while load_all(&db).await.unwrap() != pool.learned_project_requirements() {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .expect(case);
        }
    }

    #[tokio::test]
    async fn a_removal_that_fails_part_way_changes_neither_memory_nor_the_store() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("learned-partial.db").await);
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        pool.learned_requirements.attach(db.clone()).await.unwrap();
        for repository in [TM_CARDS, TURSO] {
            pool.learn_project_requirement("p", GITHUB, Some(repository.into()), "local", "o")
                .await;
        }
        let before = pool.learned_project_requirements();
        assert_eq!(
            before[1].evidence_repository.as_deref(),
            Some(TURSO),
            "the refused delete is the second"
        );
        db.execute_batch(
            "CREATE TRIGGER refuse_turso BEFORE DELETE ON project_learned_requirements
             WHEN OLD.evidence_repository LIKE '%/turso'
             BEGIN SELECT RAISE(ABORT, 'refused'); END",
        )
        .await
        .unwrap();
        pool.forget_learned_requirement("p", None)
            .await
            .unwrap_err();
        assert_eq!(pool.learned_project_requirements(), before);
        assert_eq!(load_all(&db).await.unwrap(), before);
    }

    #[tokio::test]
    async fn forgetting_is_durable_and_reaches_every_attached_machine() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("learned-forget.db").await);
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        pool.learn_project_requirement("p", GITHUB, Some(TURSO.into()), "local", "o")
            .await;
        assert!(pool
            .forget_learned_requirement("p", None)
            .await
            .unwrap_err()
            .contains("not loaded"));
        assert_eq!(pool.learned_project_requirements().len(), 1);

        pool.learned_requirements.attach(db.clone()).await.unwrap();
        pool.learn_project_requirement("p", GITHUB, Some(TM_CARDS.into()), "local", "o")
            .await;
        let (id, mut entry) = fleet_entry("bbs", "linux", 0, &[]);
        let (sender, mut frames) = tokio::sync::mpsc::unbounded_channel();
        entry.sender = sender;
        pool.connections.lock().insert(id.clone(), entry);
        pool.stamp_learned_repositories();
        assert!(
            frames.try_recv().is_err(),
            "an older executor is sent nothing"
        );
        assert!(pool
            .request_github_probe(&id)
            .unwrap_err()
            .contains("older"));
        let mut advertisement = (*pool.connections.lock()[&id].advertisement).clone();
        advertisement.capabilities.github_credential = Some(GithubCredentialEvidence {
            state: cairn_common::executor_protocol::GithubCredentialState::Unmeasured {
                reason: "first".into(),
            },
            measured_at_unix_ms: 1,
            probed_repositories: Vec::new(),
            repositories: Vec::new(),
            accepts_requests: true,
        });
        pool.update_advertisement_with(&id, 1, advertisement.clone(), |_| {})
            .unwrap();
        let mut probed = || match frames.try_recv() {
            Ok(ExecutorMessage::GithubProbeRequest { repositories }) => repositories,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            probed(),
            [TM_CARDS, TURSO],
            "what was learned before its evidence"
        );
        pool.update_advertisement_with(&id, 1, advertisement, |_| {})
            .unwrap();

        let forgotten = pool
            .forget_learned_requirement("p", Some(&format!("{TURSO}.git")))
            .await
            .unwrap();
        assert_eq!(forgotten.len(), 1);
        assert_eq!(probed(), [TM_CARDS]);
        assert_eq!(
            pool.connections.lock()[&id].learned_repositories["p"],
            [Some(TM_CARDS.to_string())]
        );
        let rebuilt = LearnedRequirements::default();
        rebuilt.attach(db.clone()).await.unwrap();
        assert_eq!(repositories(&rebuilt, "p"), [Some(TM_CARDS.to_string())]);

        pool.request_github_probe(&id).unwrap();
        assert_eq!(probed(), [TM_CARDS]);
        assert!(pool
            .request_github_probe("absent")
            .unwrap_err()
            .contains("not attached"));

        db.execute_batch("DROP TABLE project_learned_requirements")
            .await
            .unwrap();
        pool.forget_learned_requirement("p", None)
            .await
            .unwrap_err();
        assert_eq!(
            pool.learned_project_requirements().len(),
            1,
            "a row that could not be deleted still stands"
        );
    }

    #[tokio::test]
    async fn a_repository_measured_public_retires_only_its_own_rows() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("learned-public.db").await);
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        pool.learned_requirements.attach(db.clone()).await.unwrap();
        for repository in [TURSO, TM_CARDS] {
            pool.learn_project_requirement("p", GITHUB, Some(repository.into()), "local", "o")
                .await;
        }
        assert!(!pool.retire_public_requirements(&[], "bbs"));
        assert!(pool.retire_public_requirements(&[TURSO.to_string()], "bbs"));
        assert!(!pool.retire_public_requirements(&[TURSO.to_string()], "bbs"));
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while load_all(&db).await.unwrap().len() != 1 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the retired row leaves the database");
        assert_eq!(
            load_all(&db).await.unwrap()[0]
                .evidence_repository
                .as_deref(),
            Some(TM_CARDS)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn overlapping_learning_and_forgetting_leave_the_store_equal_to_memory() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("learned-race.db").await);
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        pool.learned_requirements.attach(db.clone()).await.unwrap();
        for _ in 0..20 {
            let learning = tokio::spawn({
                let pool = pool.clone();
                async move {
                    pool.learn_project_requirement("p", GITHUB, Some(TURSO.into()), "m", "o")
                        .await
                }
            });
            let forgetting = tokio::spawn({
                let pool = pool.clone();
                async move { pool.forget_learned_requirement("p", None).await }
            });
            learning.await.unwrap();
            forgetting.await.unwrap().unwrap();
            assert_eq!(
                load_all(&db).await.unwrap(),
                pool.learned_project_requirements()
            );
        }
    }
}
