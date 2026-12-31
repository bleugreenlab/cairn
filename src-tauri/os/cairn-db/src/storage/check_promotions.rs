use super::{DbResult, LocalDb, RowExt};
use crate::turso::params;

pub const BATCH_CADENCE: &str = "batch";

#[derive(Debug, Clone, Copy)]
pub enum LandedConfig<'a> {
    InTree,
    Workspace { store_sha: &'a str },
}

#[derive(Debug, Clone, Copy)]
pub struct BatchLanding<'a> {
    pub project_id: &'a str,
    pub tested_commit: &'a str,
    pub landed_commit: &'a str,
    pub landed_tree: &'a str,
    pub config: LandedConfig<'a>,
    pub base_commit: &'a str,
    pub publication_id: &'a str,
}

const PROMOTE_SQL: &str = "INSERT INTO check_main_promotions (
        project_id, landed_commit_sha, check_name, verdict_platform, source_observation_id,
        tree_hash, input_hash, environment_fingerprint, verdict_environment_hash,
        result_schema_version, landed_config_source, landed_defined_by_commit_sha,
        landed_config_project_id, landed_config_store_sha, base_commit_sha, publication_id,
        promoted_at)
     SELECT o.project_id, ?3, o.check_name, o.verdict_platform, o.id,
            o.tree_hash, o.input_hash, o.environment_fingerprint, o.verdict_environment_hash,
            o.result_schema_version, ?5, CASE WHEN ?5 = 'in_tree' THEN ?3 END,
            CASE WHEN ?5 = 'workspace' THEN o.project_id END, ?6, ?7, ?8, ?9
       FROM check_result_observations o
            INDEXED BY idx_check_result_observations_project_commit
      WHERE o.project_id = ?1 AND o.commit_sha = ?2 AND o.tree_hash = ?4
        AND o.cadence = 'batch' AND o.verdict = 'passed' AND o.exit_code = 0
        AND o.complete = 1 AND o.failure_kind IS NULL AND o.reusable = 1
        AND COALESCE(o.deferred_count, 0) = 0 AND o.selection = 'full'
        AND o.verdict_platform IS NOT NULL AND o.verdict_environment_hash IS NOT NULL
        AND o.config_source = ?5 AND o.config_store_sha IS ?6
        AND NOT EXISTS (SELECT 1 FROM check_main_promotions pm
                         WHERE pm.source_observation_id = o.id AND pm.landed_commit_sha = ?3)
     ON CONFLICT(source_observation_id, landed_commit_sha) DO NOTHING";

pub async fn promote_batch_landing(
    db: &LocalDb,
    landing: BatchLanding<'_>,
    now_ms: i64,
) -> DbResult<u64> {
    let (config_source, store_sha) = match landing.config {
        LandedConfig::InTree => ("in_tree", None),
        LandedConfig::Workspace { store_sha } => ("workspace", Some(store_sha)),
    };
    db.execute(
        PROMOTE_SQL,
        params![
            landing.project_id,
            landing.tested_commit,
            landing.landed_commit,
            landing.landed_tree,
            config_source,
            store_sha,
            landing.base_commit,
            landing.publication_id,
            now_ms
        ],
    )
    .await
}

pub async fn newest_promoted_run(
    db: &LocalDb,
    project_id: &str,
    check_name: &str,
    verdict_platform: &str,
) -> DbResult<Option<(String, i64)>> {
    db.query_opt(
        "SELECT pm.landed_commit_sha, o.ran_at
           FROM check_main_promotions pm INDEXED BY idx_check_main_promotions_recent
           JOIN check_result_observations o ON o.id = pm.source_observation_id
          WHERE pm.project_id = ?1 AND pm.check_name = ?2 AND pm.verdict_platform = ?3
            AND o.complete = 1
          ORDER BY pm.promoted_at DESC LIMIT 1",
        (
            project_id.to_string(),
            check_name.to_string(),
            verdict_platform.to_string(),
        ),
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{migrated_test_db, TEST_PROJECT_SQL};

    const LANDING: BatchLanding<'static> = BatchLanding {
        project_id: "project",
        tested_commit: "head",
        landed_commit: "landed",
        landed_tree: "tree",
        config: LandedConfig::InTree,
        base_commit: "base",
        publication_id: "publication",
    };

    async fn observe(db: &LocalDb, id: &str, overrides: &[(&str, &str)]) {
        let mut columns = vec![
            ("id", format!("'{id}'")),
            ("project_id", "'project'".into()),
            ("commit_sha", "'head'".into()),
            ("tree_hash", "'tree'".into()),
            ("check_name", "'tests'".into()),
            ("input_hash", "'input'".into()),
            ("environment_fingerprint", "'environment'".into()),
            ("exit_code", "0".into()),
            ("verdict", "'passed'".into()),
            ("failure_kind", "NULL".into()),
            ("complete", "1".into()),
            ("reusable", "1".into()),
            ("parser_version", "1".into()),
            ("result_schema_version", "1".into()),
            ("ran_at", "7".into()),
            ("duration_ms", "1".into()),
            ("cadence", format!("'{BATCH_CADENCE}'")),
            ("output_tail", "''".into()),
            ("verdict_platform", "'linux'".into()),
            ("verdict_environment_hash", "'verdict-environment'".into()),
            ("selection", "'full'".into()),
            ("deferred_count", "0".into()),
            ("config_source", "'in_tree'".into()),
            ("defined_by_commit_sha", "'head'".into()),
            ("config_project_id", "NULL".into()),
            ("config_store_sha", "NULL".into()),
        ];
        for (name, value) in overrides {
            let column = columns
                .iter_mut()
                .find(|(column, _)| column == name)
                .expect("a known observation column");
            column.1 = value.to_string();
        }
        let names: Vec<&str> = columns.iter().map(|(name, _)| *name).collect();
        let values: Vec<&str> = columns.iter().map(|(_, value)| value.as_str()).collect();
        db.execute(
            format!(
                "INSERT INTO check_result_observations ({}) VALUES ({})",
                names.join(", "),
                values.join(", ")
            ),
            (),
        )
        .await
        .unwrap();
    }

    async fn insert_directly(db: &LocalDb, id: &str, tree: &str) -> DbResult<u64> {
        db.execute(
            "INSERT INTO check_main_promotions (
                 project_id, landed_commit_sha, check_name, verdict_platform,
                 source_observation_id, tree_hash, input_hash, environment_fingerprint,
                 verdict_environment_hash, result_schema_version, landed_config_source,
                 landed_defined_by_commit_sha, base_commit_sha, publication_id, promoted_at)
             VALUES ('project', 'landed', 'tests', 'linux', ?1, ?2, 'input', 'environment',
                     'verdict-environment', 1, 'in_tree', 'landed', 'base', 'publication', 9)",
            params![id, tree],
        )
        .await
    }

    async fn promoted(db: &LocalDb) -> i64 {
        db.query_opt_i64("SELECT COUNT(*) FROM check_main_promotions", ())
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn a_green_full_batch_run_is_promoted_once_and_read_as_mains() {
        let db = migrated_test_db("promote-green").await;
        db.execute(TEST_PROJECT_SQL, ()).await.unwrap();
        observe(&db, "green", &[]).await;

        assert_eq!(promote_batch_landing(&db, LANDING, 9).await.unwrap(), 1);
        assert_eq!(promote_batch_landing(&db, LANDING, 10).await.unwrap(), 0);
        assert_eq!(
            newest_promoted_run(&db, "project", "tests", "linux")
                .await
                .unwrap(),
            Some(("landed".to_string(), 7))
        );
    }

    #[tokio::test]
    async fn the_writer_and_the_trigger_each_refuse_what_cannot_answer_for_main() {
        let cases: &[(&str, &[(&str, &str)])] = &[
            ("filtered", &[("selection", "'filtered'")]),
            ("unselected", &[("selection", "NULL")]),
            ("red", &[("verdict", "'failed'"), ("exit_code", "1")]),
            ("infrastructure", &[("failure_kind", "'timeout'")]),
            ("incomplete", &[("complete", "0")]),
            ("unreusable", &[("reusable", "0")]),
            ("deferred", &[("deferred_count", "1")]),
            ("manual", &[("cadence", "'manual'")]),
            ("other-tree", &[("tree_hash", "'elsewhere'")]),
        ];
        let db = migrated_test_db("promote-refusals").await;
        db.execute(TEST_PROJECT_SQL, ()).await.unwrap();
        for (id, overrides) in cases {
            observe(&db, id, overrides).await;
            assert_eq!(
                promote_batch_landing(&db, LANDING, 9).await.unwrap(),
                0,
                "{id}"
            );
            let error = insert_directly(&db, id, "tree").await.expect_err(id);
            assert!(
                error.to_string().contains("main promotion"),
                "{id}: {error}"
            );
        }
        assert_eq!(promoted(&db).await, 0);

        observe(&db, "green", &[]).await;
        insert_directly(&db, "green", "other")
            .await
            .expect_err("the promoted tree must be the observed one");
        assert_eq!(insert_directly(&db, "green", "tree").await.unwrap(), 1);
    }

    #[tokio::test]
    async fn a_workspace_run_is_promoted_only_under_the_configuration_it_ran() {
        let db = migrated_test_db("promote-workspace").await;
        db.execute(TEST_PROJECT_SQL, ()).await.unwrap();
        observe(
            &db,
            "workspace",
            &[
                ("config_source", "'workspace'"),
                ("defined_by_commit_sha", "NULL"),
                ("config_project_id", "'project'"),
                ("config_store_sha", "'store'"),
            ],
        )
        .await;
        for (config, expected) in [
            (LandedConfig::InTree, 0),
            (LandedConfig::Workspace { store_sha: "newer" }, 0),
            (LandedConfig::Workspace { store_sha: "store" }, 1),
        ] {
            let landing = BatchLanding { config, ..LANDING };
            assert_eq!(
                promote_batch_landing(&db, landing, 9).await.unwrap(),
                expected,
                "{config:?}"
            );
        }
    }
}
