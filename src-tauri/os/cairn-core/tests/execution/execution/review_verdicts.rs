use cairn_core::execution::review_verdicts::*;
use std::path::Path;

mod tests {
    use super::*;

    fn bundled(yaml: &str) -> cairn_core::models::ExecutionSnapshot {
        let recipe = cairn_core::models::RecipeFile::from_yaml(yaml)
            .unwrap()
            .into_recipe(Some("default".into()), None);
        cairn_core::models::ExecutionSnapshot::new(
            cairn_core::models::RecipeSnapshot {
                id: recipe.id,
                name: recipe.name,
                description: recipe.description,
                trigger: recipe.trigger,
                nodes: recipe.nodes,
                edges: recipe.edges,
            },
            Default::default(),
            Default::default(),
            cairn_core::models::TriggerContext {
                issue_id: Some("i".into()),
                project_id: "p".into(),
                trigger_type: cairn_core::models::TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        )
    }

    fn duplicate(
        snapshot: &cairn_core::models::ExecutionSnapshot,
        names: &[&str],
    ) -> cairn_core::models::ExecutionSnapshot {
        let mut out = snapshot.clone();
        let copied: std::collections::HashMap<String, String> = snapshot
            .recipe
            .nodes
            .iter()
            .filter(|node| names.contains(&node.name.as_str()))
            .map(|node| (node.id.clone(), format!("{}-b", node.id)))
            .collect();
        for node in &snapshot.recipe.nodes {
            if let Some(id) = copied.get(&node.id) {
                let mut copy = node.clone();
                copy.id = id.clone();
                out.recipe.nodes.push(copy);
            }
        }
        for edge in &snapshot.recipe.edges {
            let (source, target) = (
                copied.get(&edge.source_node_id),
                copied.get(&edge.target_node_id),
            );
            if source.is_none() && target.is_none() {
                continue;
            }
            let mut copy = edge.clone();
            copy.id = format!("{}-b", edge.id);
            copy.source_node_id = source.cloned().unwrap_or(copy.source_node_id);
            copy.target_node_id = target.cloned().unwrap_or(copy.target_node_id);
            out.recipe.edges.push(copy);
        }
        out
    }

    #[tokio::test]
    async fn a_recipe_is_reviewed_reviewless_or_ambiguous_by_the_verdicts_it_produces() {
        let db = cairn_core_base::storage::migrated_test_db("recipe-review.db").await;
        let build = bundled(include_str!(
            "../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
        ));
        let executions = [
            (
                "chore",
                bundled(include_str!(
                    "../../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml"
                )),
            ),
            (
                "inference-generate",
                bundled(include_str!(
                    "../../../../cairn-domain/tests/fixtures/legacy-recipes/inference-generate.yaml"
                )),
            ),
            ("two-reviews", duplicate(&build, &["Review", "Verdict"])),
            ("build", build),
        ];
        let mut script =
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/nonexistent','1','1');"
                .to_string();
        for (n, (id, snapshot)) in executions.iter().enumerate() {
            let json = snapshot.to_json().unwrap().replace('\'', "''");
            script.push_str(&format!(
                "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
                   VALUES('i-{id}','p',{number},'I','active',1,1);
                 INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
                   VALUES('{id}','{id}','i-{id}','p','running',1,1,'{json}');",
                number = n + 1
            ));
        }
        db.execute_script(script).await.unwrap();
        for (id, expected) in [
            ("chore", RecipeReview::Reviewless),
            ("build", RecipeReview::Reviewed),
            ("inference-generate", RecipeReview::Reviewless),
            ("two-reviews", RecipeReview::Ambiguous),
            ("missing", RecipeReview::NoSnapshot),
        ] {
            assert_eq!(recipe_review(&db, id).await.unwrap(), expected, "{id}");
        }
    }

    #[tokio::test]
    async fn approval_requires_the_latest_verdict_and_proof_for_each_replay() {
        let db = cairn_core_base::storage::migrated_test_db("review-approval.db").await;
        let recipe = cairn_core::models::RecipeFile::from_yaml(include_str!(
            "../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
        ))
        .unwrap()
        .into_recipe(Some("default".into()), None);
        let reviewer_id = recipe
            .nodes
            .iter()
            .find(|node| {
                node.agent_config
                    .as_ref()
                    .and_then(|config| config.agent_config_id.as_deref())
                    == Some("pr-review")
            })
            .unwrap()
            .id
            .clone();
        let mut build = cairn_core::models::ExecutionSnapshot::new(
            cairn_core::models::RecipeSnapshot {
                id: recipe.id,
                name: recipe.name,
                description: recipe.description,
                trigger: recipe.trigger,
                nodes: recipe.nodes,
                edges: recipe.edges,
            },
            Default::default(),
            Default::default(),
            cairn_core::models::TriggerContext {
                issue_id: Some("i".into()),
                project_id: "p".into(),
                trigger_type: cairn_core::models::TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        cairn_core::execution::branch_target::prune_for_contribution(&mut build).unwrap();
        let snapshot = build.to_json().unwrap().replace('\'', "''");
        db.execute_script(format!(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/nonexistent','1','1');
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',7,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','build','i','p','running',1,1,'{snapshot}');
             INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('review','e','{reviewer_id}','i','p','Review','review','idle',1,1);
             UPDATE jobs SET branch = 'b' WHERE id = 'review';
             INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, written_at_commit)
               VALUES('legacy','review','review',1,'{{\"approval\":\"approve\"}}',1,'review',9,9,'A'),
                     ('unattributed','review','review-verdict',1,'{{\"verdict\":\"approved\"}}',9,'old-verdict',9,9,'A');
             UPDATE artifacts SET written_by_job_id = 'review' WHERE id = 'legacy';"
        ))
        .await
        .unwrap();
        let approval = |head| require_approval(&db, Path::new("/nonexistent"), "e", "p", "b", head);
        let missing = approval("A").await.unwrap_err();
        assert!(missing.contains("No review verdict was recorded"));
        assert!(missing.contains("cairn://p/proj/7/1/review"));

        db.execute_script(
            "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, written_at_commit)
               VALUES('v1','review','review-verdict',1,'{\"verdict\":\"approved\"}',1,'verdict',2,2,'A');
             UPDATE artifacts SET written_by_job_id = 'review' WHERE id = 'v1';
             INSERT INTO branch_advance_acceptances
               (id, project_id, store_path, branch, head_before, head_after, base_branch,
                base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
                status, created_at)
               VALUES('a1','p','/store','b','A','R1','main','base','op','[]','[]','accepted',3),
                     ('a2','p','/store','b','R1','R2','main','base','op','[]','[]','accepted',4),
                     ('a3','p','/store','b','R2','R3','main','base','op','[]','[]','accepted',5),
                     ('a4','p','/store','b','R2','R4','main','base','op','[]','[]','accepted',6);
             INSERT INTO replay_comparisons
               (project_id, store_path, bookmark, before_commit, after_commit, outcome, reason, observed_ms)
               VALUES('p','/store','b','A','R1','unchanged',NULL,3),
                     ('p','/store-alias','b','R1','R2','unchanged',NULL,4),
                     ('p','/store','b','R2','R3','unreadable','unavailable',5),
                     ('p','/store','other','R2','R4','unchanged',NULL,6);"
        ).await.unwrap();

        let heads = |steps: Vec<ReplayPredecessor>| {
            steps.into_iter().map(|step| step.head).collect::<Vec<_>>()
        };
        assert_eq!(
            heads(
                proven_unchanged_predecessors(&db, "p", "b", "R2")
                    .await
                    .unwrap()
            ),
            ["R1", "A"]
        );
        for head in ["B", "R3", "R4"] {
            assert!(proven_unchanged_predecessors(&db, "p", "b", head)
                .await
                .unwrap()
                .is_empty());
        }

        let exact = approval("A").await.unwrap();
        assert_eq!(exact.version, 1);
        assert_eq!(exact.verdict_uri, "cairn://p/proj/7/1/review/verdict");
        assert_eq!(approval("R2").await.unwrap().commit, "A");
        assert!(review_covers_head(&db, "p", "b", "R1", "R2").await.unwrap());
        assert!(!review_covers_head(&db, "p", "b", "A", "R3").await.unwrap());
        for head in ["B", "R3", "R4"] {
            let refused = approval(head).await.unwrap_err();
            assert!(refused.contains(&format!("approved `A`, not head `{head}`")));
        }

        db.execute_script(
            "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, written_at_commit)
               VALUES('v2','review','review-verdict',1,'{\"verdict\":\"changes_requested\",\"findings\":[{\"summary\":\"Fix it\",\"detail\":\"An open finding\"}]}',2,'verdict',2,2,'R2');
             UPDATE artifacts SET written_by_job_id = 'review' WHERE id = 'v2';
             UPDATE jobs SET rounds_stopped_at = 7 WHERE id = 'review';"
        ).await.unwrap();
        let refused = approval("R2").await.unwrap_err();
        assert!(refused.contains("requested changes at `R2`"));
        assert!(refused.contains("1 open findings"));
        assert!(refused.contains("filer to grant another round"));
        assert!(!refused.contains("Nothing was"), "{refused}");

        db.execute_script(
            "INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('builder','e','builder-node','i','p','Builder','builder','idle',1,1);
             INSERT INTO jobs(id,execution_id,parent_job_id,issue_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('sub','e','review','i','p','Sub','sub','idle',1,1),
                     ('adhoc','e','builder','i','p','PR Review','adhoc','idle',1,1);
             INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, written_at_commit, written_by_job_id)
               VALUES('v3','review','review-verdict',1,'{\"verdict\":\"approved\"}',3,'verdict',10,10,'G','review'),
                     ('forged','review','review-verdict',1,'{\"verdict\":\"changes_requested\",\"findings\":[{\"summary\":\"x\",\"detail\":\"y\"}]}',4,'verdict',11,11,'G','builder');",
        )
        .await
        .unwrap();
        assert_eq!(approval("G").await.unwrap().version, 3);
        for job in ["builder", "sub", "adhoc"] {
            db.execute_script(format!(
                "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, written_at_commit, written_by_job_id)
                   VALUES('own','{job}','review-verdict',1,'{{\"verdict\":\"approved\"}}',1,'verdict',12,12,'Z','{job}');"
            ))
            .await
            .unwrap();
            assert!(approval("Z").await.is_err(), "{job}");
            db.execute_script("DELETE FROM artifacts WHERE id = 'own';")
                .await
                .unwrap();
        }

        let mut bare = build.clone();
        bare.recipe.nodes.clear();
        bare.recipe.edges.clear();
        let bare_json = bare.to_json().unwrap().replace('\'', "''");
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i2','p',8,'I2','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('e2','build','i2','p','running',1,1,'{bare_json}');"
        ))
        .await
        .unwrap();
        let stale = require_approval(&db, Path::new("/nonexistent"), "e2", "p", "b", "H")
            .await
            .unwrap_err();
        assert!(
            stale.contains(
                "execution has no single review of its builder that produces a review verdict"
            ) && stale.contains("append `{}`")
                && !stale.contains("Message"),
            "{stale}"
        );

        require_verdict_node(&db, &build).await.unwrap();
        let mut unjudged = build.clone();
        let verdict = unjudged
            .recipe
            .nodes
            .iter()
            .find(|node| node.name == "Verdict")
            .unwrap()
            .id
            .clone();
        unjudged.recipe.nodes.retain(|node| node.id != verdict);
        unjudged
            .recipe
            .edges
            .retain(|edge| edge.source_node_id != verdict && edge.target_node_id != verdict);
        let refused = require_verdict_node(&db, &unjudged).await.unwrap_err();
        assert!(refused.contains("Send review:true"), "{refused}");

        let mut isolated = build.clone();
        isolated
            .recipe
            .nodes
            .iter_mut()
            .find(|node| node.name == "Review")
            .and_then(|node| node.agent_config.as_mut())
            .and_then(|config| config.git_config.as_mut())
            .expect("the bundled review declares its branch mode")
            .branch_mode = cairn_core::models::BranchMode::Isolate;
        let refused = require_verdict_node(&db, &isolated).await.unwrap_err();
        assert!(refused.contains("Send review:true"), "{refused}");

        let duplicate = |snapshot: &cairn_core::models::ExecutionSnapshot, names: &[&str]| {
            let mut out = snapshot.clone();
            let copied: std::collections::HashMap<String, String> = snapshot
                .recipe
                .nodes
                .iter()
                .filter(|node| names.contains(&node.name.as_str()))
                .map(|node| (node.id.clone(), format!("{}-b", node.id)))
                .collect();
            for node in &snapshot.recipe.nodes {
                if let Some(id) = copied.get(&node.id) {
                    let mut copy = node.clone();
                    copy.id = id.clone();
                    out.recipe.nodes.push(copy);
                }
            }
            for edge in &snapshot.recipe.edges {
                let (source, target) = (
                    copied.get(&edge.source_node_id),
                    copied.get(&edge.target_node_id),
                );
                if source.is_none() && target.is_none() {
                    continue;
                }
                let mut copy = edge.clone();
                copy.id = format!("{}-b", edge.id);
                copy.source_node_id = source.cloned().unwrap_or(copy.source_node_id);
                copy.target_node_id = target.cloned().unwrap_or(copy.target_node_id);
                out.recipe.edges.push(copy);
            }
            out
        };
        db.execute_script(
            "INSERT INTO branch_advance_acceptances
               (id, project_id, store_path, branch, head_before, head_after, base_branch,
                base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
                status, created_at)
               VALUES('cycle','p','/store','b','R2','A','main','base','op','[]','[]','accepted',7);
             INSERT INTO replay_comparisons
               (project_id, store_path, bookmark, before_commit, after_commit, outcome, reason, observed_ms)
               VALUES('p','/store','b','R2','A','unchanged',NULL,7),
                     ('p','/store','b','R1','R2','changed',NULL,8);"
        ).await.unwrap();
        assert!(proven_unchanged_predecessors(&db, "p", "b", "R2")
            .await
            .unwrap()
            .is_empty());
        db.execute_script("DELETE FROM replay_comparisons WHERE outcome = 'changed';")
            .await
            .unwrap();
        assert_eq!(
            heads(
                proven_unchanged_predecessors(&db, "p", "b", "R2")
                    .await
                    .unwrap()
            ),
            ["R1", "A"]
        );

        let two_pairs = duplicate(&build, &["Builder", "Review", "Verdict"]);
        assert!(require_verdict_node(&db, &two_pairs).await.is_err());
        let two_reviews = duplicate(&build, &["Review", "Verdict"]);
        assert!(require_verdict_node(&db, &two_reviews).await.is_err());
    }

    struct Chain {
        db: cairn_core_base::storage::LocalDb,
    }

    impl Chain {
        async fn new(name: &str) -> Self {
            let db = cairn_core_base::storage::migrated_test_db(name).await;
            db.execute_script(
                "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                   VALUES('p','default','P','proj','/nonexistent','1','1');",
            )
            .await
            .unwrap();
            Self { db }
        }

        async fn replay(&self, before: &str, after: &str, outcome: &str) {
            let (outcome, regenerable) = match outcome {
                "regenerable" => ("changed", 1),
                outcome => (outcome, 0),
            };
            self.db
                .execute_script(format!(
                    "INSERT INTO branch_advance_acceptances
                       (id, project_id, store_path, branch, head_before, head_after, base_branch,
                        base_commit, captured_operation, dropped_commits_json,
                        inherited_drops_json, status, created_at)
                       VALUES('{before}-{after}','p','/s','b','{before}','{after}','main','base',
                              'op','[]','[]','accepted',1);
                     INSERT INTO replay_comparisons
                       (project_id, store_path, bookmark, before_commit, after_commit, outcome,
                        regenerable_only, observed_ms)
                       VALUES('p','/s','b','{before}','{after}','{outcome}',{regenerable},1);"
                ))
                .await
                .unwrap();
        }

        async fn regeneration(&self, rule: &str, at: &str, state: &str, commit: Option<&str>) {
            self.db
                .execute(
                    "INSERT INTO branch_regenerations
                       (project_id, store_path, bookmark, install_group, rule_json, stale_json,
                        installed_head, base_commit, state, commit_id, created_ms, updated_ms)
                       VALUES('p','/s','b','g',?1,'[]',?2,'base',?3,?4,1,1)",
                    (
                        format!(r#"{{"paths":["{rule}"],"regenerate":"r","check":"c"}}"#),
                        at.to_string(),
                        state.to_string(),
                        commit.map(str::to_string),
                    ),
                )
                .await
                .unwrap();
        }

        async fn covers(&self, head: &str) -> bool {
            review_covers_head(&self.db, "p", "b", "A", head)
                .await
                .unwrap()
        }
    }

    #[tokio::test]
    async fn an_approval_crosses_finished_regenerations_and_check_lanes_do_not() {
        let chain = Chain::new("approval-regenerated.db").await;
        chain.replay("A", "R", "regenerable").await;
        chain.regeneration("x", "R", "succeeded", Some("X")).await;
        chain.regeneration("y", "X", "succeeded", Some("Y")).await;
        chain.replay("Y", "U", "unchanged").await;
        chain.replay("U", "N", "regenerable").await;
        chain.regeneration("x", "N", "succeeded", None).await;
        for head in ["Y", "U", "N"] {
            assert!(chain.covers(head).await, "{head}");
        }
        for head in ["R", "X"] {
            assert!(
                !chain.covers(head).await,
                "{head} still holds the outputs its child regenerated"
            );
        }
        for (head, credited) in [("R", 0), ("X", 0), ("Y", 0), ("U", 1), ("N", 0)] {
            let steps = proven_unchanged_predecessors(&chain.db, "p", "b", head)
                .await
                .unwrap();
            assert_eq!(steps.len(), credited, "{head}");
        }

        chain.replay("Y", "C", "changed").await;
        chain.replay("authored", "D", "regenerable").await;
        for head in ["C", "D", "authored"] {
            assert!(!chain.covers(head).await, "{head}");
        }
    }

    #[tokio::test]
    async fn an_unfinished_regeneration_holds_the_approval_until_its_rule_succeeds() {
        for state in ["pending", "running", "failed", "superseded", "cleared"] {
            let chain = Chain::new(&format!("approval-{state}.db")).await;
            chain.replay("A", "R", "regenerable").await;
            chain
                .regeneration("x", "R", state, Some("not-a-link"))
                .await;
            assert!(!chain.covers("R").await, "{state}");
            assert!(!chain.covers("not-a-link").await, "{state}");

            chain.replay("R", "S", "regenerable").await;
            chain.regeneration("y", "S", "succeeded", Some("T")).await;
            assert!(!chain.covers("T").await, "{state}: another rule succeeded");
            chain.regeneration("x", "T", "succeeded", Some("V")).await;
            assert!(
                chain.covers("V").await,
                "{state}: the same rule succeeded later"
            );
            for earlier in ["T", "R"] {
                assert!(
                    !chain.covers(earlier).await,
                    "{state}: {earlier} stays stale"
                );
            }
        }

        for (at, name) in [("R", "sibling-before"), ("X", "sibling-after")] {
            let chain = Chain::new(&format!("approval-{name}.db")).await;
            chain.replay("A", "R", "regenerable").await;
            chain.regeneration("x", "R", "succeeded", Some("X")).await;
            chain.regeneration("y", at, "failed", None).await;
            assert!(!chain.covers("X").await, "{name}");
        }

        let moved = Chain::new("approval-moved.db").await;
        moved.replay("A", "R", "regenerable").await;
        moved.replay("R", "U", "unchanged").await;
        assert!(moved.covers("U").await);
        moved.regeneration("x", "U", "failed", None).await;
        assert!(
            !moved.covers("U").await,
            "a regeneration that moved to a later head and failed there still counts"
        );
    }
}
