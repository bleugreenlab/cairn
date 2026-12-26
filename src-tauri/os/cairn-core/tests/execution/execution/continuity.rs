use cairn_core::execution::continuity::*;
use cairn_core::models::Continuity;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;

mod tests {
    use super::*;

    fn commit(tag: &str) -> String {
        format!("{tag}{}", "0".repeat(40 - tag.len()))
    }

    fn ancestry(pairs: &[(&str, &str)]) -> impl Fn(&str, &str) -> bool {
        let owned: Vec<(String, String)> = pairs
            .iter()
            .map(|(tip, dest)| (commit(tip), commit(dest)))
            .collect();
        move |tip: &str, dest: &str| tip == dest || owned.iter().any(|(a, b)| a == tip && b == dest)
    }

    fn work(job: &str, seq: i64, head: &str) -> PriorWork {
        PriorWork {
            job_id: job.to_string(),
            node_uri: Some(format!("cairn://p/cairn/4602/{seq}/builder")),
            branch: format!("agent/cairn-4602-builder-{}", seq - 1),
            head: commit(head),
            disposition: Disposition::Reachable,
        }
    }

    #[test]
    fn the_head_that_contains_every_other_is_the_latest() {
        let outcome = decide(
            &Continuity::Auto,
            &commit("base"),
            vec![work("job-2", 2, "later"), work("job-1", 1, "early")],
            ancestry(&[("later", "base"), ("early", "base"), ("later", "early")]),
        );
        assert_eq!(outcome.adopt_head(), Some(commit("later").as_str()));
    }

    #[test]
    fn unrelated_heads_refuse_rather_than_discard_one() {
        let outcome = decide(
            &Continuity::Auto,
            &commit("base"),
            vec![work("job-2", 2, "forkb"), work("job-1", 1, "forka")],
            ancestry(&[("forka", "base"), ("forkb", "base")]),
        );
        assert_eq!(outcome.adopt_head(), None);
        outcome.refusal().expect("an undecidable topology blocks");
    }

    #[test]
    fn a_head_already_in_the_base_is_not_carried() {
        let outcome = decide(
            &Continuity::Auto,
            &commit("base"),
            vec![work("job-1", 1, "landed")],
            ancestry(&[("base", "landed")]),
        );
        assert_eq!(outcome.adopt_head(), None);
        assert!(outcome.refusal().is_none(), "nothing to decide");
        outcome.briefing().expect("the head is still named");
    }

    #[test]
    fn an_explicit_coordinate_settles_an_undecidable_topology() {
        let candidates = vec![work("job-2", 2, "forkb"), work("job-1", 1, "forka")];
        let relation = &[("forka", "base"), ("forkb", "base")];
        for coordinate in [
            "cairn://p/cairn/4602/1/builder",
            "agent/cairn-4602-builder-0",
            &commit("forka")[..8],
        ] {
            let outcome = decide(
                &Continuity::From(coordinate.to_string()),
                &commit("base"),
                candidates.clone(),
                ancestry(relation),
            );
            assert_eq!(
                outcome.adopt_head(),
                Some(commit("forka").as_str()),
                "`{coordinate}` should name execution 1's head"
            );
        }
    }

    #[test]
    fn an_explicit_coordinate_overrides_a_prior_classification_but_not_the_base() {
        for disposition in [Disposition::Superseded, Disposition::Rejected] {
            let mut set_aside = work("job-1", 1, "dead");
            set_aside.disposition = disposition;
            let outcome = decide(
                &Continuity::From("agent/cairn-4602-builder-0".to_string()),
                &commit("base"),
                vec![set_aside],
                ancestry(&[("dead", "base")]),
            );
            assert_eq!(
                outcome.adopt_head(),
                Some(commit("dead").as_str()),
                "an explicit decision reaches past {disposition:?}"
            );
        }

        let outcome = decide(
            &Continuity::From("agent/cairn-4602-builder-0".to_string()),
            &commit("base"),
            vec![work("job-1", 1, "landed")],
            ancestry(&[("base", "landed")]),
        );
        assert!(
            matches!(outcome, Continuation::Fresh { .. }),
            "a landed explicit source starts at the base rather than behind it"
        );
    }
}

mod enumeration_tests {
    use super::*;
    use cairn_core::models::{
        ExecutionSnapshot, RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType,
    };

    fn snapshot_with(continuity: Continuity) -> String {
        let mut snapshot = ExecutionSnapshot::new(
            RecipeSnapshot {
                id: "build".to_string(),
                name: "Build".to_string(),
                description: None,
                trigger: RecipeTrigger::Manual,
                nodes: vec![],
                edges: vec![],
            },
            Default::default(),
            Default::default(),
            TriggerContext {
                issue_id: Some("issue-1".to_string()),
                project_id: "proj-1".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        snapshot.continuity = continuity;
        snapshot.to_json().unwrap()
    }

    async fn seed(series: &[(i64, i64, Continuity, Option<&str>)]) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("continuity-enumeration.db").await;
        let series: Vec<(i64, i64, String, Option<String>)> = series
            .iter()
            .map(|(seq, started, continuity, branch)| {
                (
                    *seq,
                    *started,
                    snapshot_with(continuity.clone()),
                    branch.map(ToString::to_string),
                )
            })
            .collect();
        db.write(move |conn| {
            let series = series.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                     VALUES ('proj-1','default','Proj','proj','/repo',1,1)",
                    (),
                ).await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-1','proj-1',4602,'Retry me','active',1,1)",
                    (),
                ).await?;
                for (seq, started, snapshot, branch) in &series {
                    let exec_id = format!("exec-{seq}");
                    conn.execute(
                        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, lifecycle)
                         VALUES (?1,'build','issue-1','proj-1','failed',?2,?3,?4,'superseded')",
                        params![exec_id.as_str(), started, seq, snapshot.as_str()],
                    ).await?;
                    if let Some(branch) = branch {
                        conn.execute(
                            "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, branch, created_at, updated_at)
                             VALUES (?1,?2,'builder-node','issue-1','proj-1','Builder','builder','failed',?3,?4,?4)",
                            params![format!("job-{seq}"), exec_id.as_str(), branch.as_str(), started],
                        ).await?;
                    }
                }
                Ok(())
            })
        })
        .await
        .unwrap();
        db
    }

    fn branches(candidates: &[PriorCandidate]) -> Vec<&str> {
        candidates.iter().map(|c| c.branch.as_str()).collect()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_successor_sees_its_predecessors_branch() {
        let db = seed(&[
            (1, 10, Continuity::Auto, Some("agent/b-0")),
            (2, 20, Continuity::Auto, None),
        ])
        .await;
        let found = prior_branch_bearing_jobs(&db, "issue-1", "exec-2")
            .await
            .unwrap();
        assert_eq!(
            found[0].node_uri.as_deref(),
            Some("cairn://p/proj/4602/1/builder"),
            "the immutable node reference names the execution that left the work"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_clean_decision_still_binds_the_retry_after_it() {
        let db = seed(&[
            (1, 10, Continuity::Auto, Some("agent/b-0")),
            (2, 20, Continuity::Clean, Some("agent/b-1")),
            (3, 30, Continuity::Auto, None),
        ])
        .await;
        let found = prior_branch_bearing_jobs(&db, "issue-1", "exec-3")
            .await
            .unwrap();

        assert_eq!(
            branches(&found),
            vec!["agent/b-1", "agent/b-0"],
            "both are still ENUMERATED — supersession is never silence"
        );
        assert!(
            found[1].superseded,
            "execution 1's head stays on the far side of execution 2's decision"
        );
        assert!(
            !found[0].superseded,
            "the deciding execution's own branch is not superseded by its own decision"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_decision_that_never_minted_a_branch_draws_no_boundary() {
        let db = seed(&[
            (1, 10, Continuity::Auto, Some("agent/b-0")),
            (2, 20, Continuity::From("agent/typo".to_string()), None),
            (3, 30, Continuity::Auto, None),
        ])
        .await;
        let found = prior_branch_bearing_jobs(&db, "issue-1", "exec-3")
            .await
            .unwrap();
        assert_eq!(branches(&found), vec!["agent/b-0"]);
        assert!(
            !found[0].superseded,
            "a request that failed must not suppress a predecessor's real commits"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_later_decision_does_not_reach_backwards() {
        let db = seed(&[
            (1, 10, Continuity::Auto, Some("agent/b-0")),
            (2, 20, Continuity::Auto, None),
            (3, 30, Continuity::Clean, Some("agent/b-2")),
        ])
        .await;
        let found = prior_branch_bearing_jobs(&db, "issue-1", "exec-2")
            .await
            .unwrap();
        assert_eq!(branches(&found), vec!["agent/b-0"]);
        assert!(!found[0].superseded);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_legacy_sequenceless_row_orders_transitively_against_sequenced_ones() {
        let db = seed(&[
            (1, 300, Continuity::Auto, Some("agent/b-0")),
            (2, 100, Continuity::Auto, Some("agent/b-1")),
        ])
        .await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, lifecycle)
                     VALUES ('exec-legacy','build','issue-1','proj-1','failed',200,NULL,'{}','superseded')",
                    (),
                ).await?;
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, branch, created_at, updated_at)
                     VALUES ('job-legacy','exec-legacy','builder-node','issue-1','proj-1','Builder','builder','failed','agent/legacy',200,200)",
                    (),
                ).await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        let found = prior_branch_bearing_jobs(&db, "issue-1", "exec-2")
            .await
            .unwrap();
        assert_eq!(
            branches(&found),
            vec!["agent/b-0", "agent/legacy"],
            "an unsequenced row is older than every sequenced one, whatever its clock said"
        );

        let from_legacy = prior_branch_bearing_jobs(&db, "issue-1", "exec-legacy")
            .await
            .unwrap();
        assert!(from_legacy.is_empty(), "got {:?}", branches(&from_legacy));
    }
}
