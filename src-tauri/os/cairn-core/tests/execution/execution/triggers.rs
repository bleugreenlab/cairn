use cairn_core::execution::triggers::dispatch_event_recipes_for_test as dispatch_event_recipes;
use cairn_core::execution::triggers::*;
use cairn_core::models::{
    ExecutionSnapshot, JobEndedEvent, Recipe, RecipeNodeType, RecipeTrigger, SkillCalledEvent,
    TriggerScope, TriggerType,
};

mod tests {
    use super::*;
    use cairn_core::models::{
        AgentFilter, AgentFilterMode, EventFilter, NodePosition, RecipeNode, TriggerConfig,
    };

    #[tokio::test]
    async fn remembered_issue_declines_events_before_accumulating() {
        use crate::execution::gates::env;
        use cairn_core::execution::gates::sweep::testing::count;
        use serde_json::json;

        let env = env("remembered-event-admission.db").await;
        env.db.execute(
            "INSERT INTO executions(id, recipe_id, issue_id, status, started_at, seq, snapshot)
             VALUES('steward', 'build', 'i2', 'complete', 1, 1, ?1)",
            (r#"{"contribution":{"contributionId":"c","upstreamFullName":"a/b","prNumber":1,"headRepository":"fork/b","headRef":"topic","baseRef":"main"}}"#,),
        ).await.unwrap();
        let env = tokio::task::spawn_blocking(move || {
            let filter = serde_json::from_value(json!({"every": 2, "groupBy": "skillId"})).unwrap();
            let mut job = make_job_ended_recipe("job", None);
            let mut skill = make_skill_called_recipe("skill", Some(filter));
            for recipe in [&mut job, &mut skill] {
                recipe.nodes[0].trigger_config.as_mut().unwrap().scope = Some(TriggerScope::Issue);
            }
            dispatch_event_recipes(
                &env.orch,
                vec![job.clone()],
                TriggerType::JobEnded,
                json!({}),
                Some("i2"),
                "p",
                None,
            );
            dispatch_event_recipes(
                &env.orch,
                vec![skill],
                TriggerType::SkillCalled,
                json!({"skillId":"review"}),
                Some("i2"),
                "p",
                None,
            );
            dispatch_event_recipes(
                &env.orch,
                vec![job.clone()],
                TriggerType::JobEnded,
                json!({}),
                Some("i3"),
                "p",
                None,
            );
            job.nodes[0].trigger_config.as_mut().unwrap().scope = Some(TriggerScope::Project);
            dispatch_event_recipes(
                &env.orch,
                vec![job],
                TriggerType::JobEnded,
                json!({}),
                Some("i2"),
                "p",
                None,
            );
            env
        })
        .await
        .unwrap();
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i2'"
            )
            .await,
            1
        );
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM trigger_accumulator_state").await,
            0
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i3'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id IS NULL AND project_id = 'p'"
            )
            .await,
            1
        );
    }

    fn make_job_ended_recipe(name: &str, filter: Option<EventFilter>) -> Recipe {
        Recipe {
            execution: None,
            branch_targets: cairn_db::models::default_branch_targets(),
            id: format!("recipe-{}", name),
            name: name.to_string(),
            description: None,
            trigger: RecipeTrigger::JobEnded,
            workspace_id: None,
            project_id: None,
            is_system: false,
            version: 1,
            parent_recipe_id: None,
            child_recipe_id: None,
            nodes: vec![RecipeNode {
                id: "trigger-1".to_string(),
                node_type: RecipeNodeType::Trigger,
                name: "Trigger".to_string(),
                position: NodePosition { x: 0.0, y: 0.0 },
                parent_id: None,
                trigger_config: Some(TriggerConfig {
                    trigger_type: RecipeTrigger::JobEnded,
                    scope: None,
                    schedule_config: None,
                    event_filter: filter,
                }),
                agent_config: None,
                action_config: None,
                checkpoint_config: None,
                artifact_config: None,
                condition_config: None,
                decision_config: None,
                context_config: None,
            }],
            edges: vec![],
            created_at: 0,
            updated_at: 0,
        }
    }

    fn make_skill_called_recipe(name: &str, filter: Option<EventFilter>) -> Recipe {
        Recipe {
            execution: None,
            branch_targets: cairn_db::models::default_branch_targets(),
            id: format!("recipe-{}", name),
            name: name.to_string(),
            description: None,
            trigger: RecipeTrigger::SkillCalled,
            workspace_id: None,
            project_id: None,
            is_system: false,
            version: 1,
            parent_recipe_id: None,
            child_recipe_id: None,
            nodes: vec![RecipeNode {
                id: "trigger-1".to_string(),
                node_type: RecipeNodeType::Trigger,
                name: "Trigger".to_string(),
                position: NodePosition { x: 0.0, y: 0.0 },
                parent_id: None,
                trigger_config: Some(TriggerConfig {
                    trigger_type: RecipeTrigger::SkillCalled,
                    scope: None,
                    schedule_config: None,
                    event_filter: filter,
                }),
                agent_config: None,
                action_config: None,
                checkpoint_config: None,
                artifact_config: None,
                condition_config: None,
                decision_config: None,
                context_config: None,
            }],
            edges: vec![],
            created_at: 0,
            updated_at: 0,
        }
    }

    fn make_job_ended_event(status: &str, agent_config_id: Option<&str>) -> JobEndedEvent {
        JobEndedEvent {
            event_id: "test-job-id".to_string(),
            source_job_id: "test-job-id".to_string(),
            project_key: "TST".to_string(),
            issue_number: Some(1),
            execution_seq: Some(1),
            agent_config_id: agent_config_id.map(String::from),
            node_name: Some("Builder".to_string()),
            status: status.to_string(),
            completed_at: 0,
            transcript_uri: Some("cairn://TST/1/1/Builder/chat".to_string()),
        }
    }

    fn make_skill_called_event(skill_id: &str) -> SkillCalledEvent {
        SkillCalledEvent {
            event_id: format!("test-run:{}", skill_id),
            source_job_id: "test-job-id".to_string(),
            skill_id: skill_id.to_string(),
            skill_name: "Test Skill".to_string(),
            project_key: "TST".to_string(),
            issue_number: Some(1),
            execution_seq: Some(1),
            node_name: Some("Builder".to_string()),
            transcript_uri: Some("cairn://TST/1/1/Builder/chat".to_string()),
        }
    }

    #[test]
    fn test_is_event_triggered() {
        use cairn_core::models::{RecipeSnapshot, TriggerContext};
        use std::collections::HashMap;

        let make_snapshot = |tt: TriggerType| ExecutionSnapshot {
            contribution: None,
            cut: None,
            adopted_branch: None,
            provenance: None,
            neutral_owner_body: None,
            pinned_skill_packages: Default::default(),
            launch_adjustments: Vec::new(),
            task_skills: Default::default(),
            continuity: Default::default(),
            branch_target: Default::default(),
            recipe: RecipeSnapshot {
                id: "r".to_string(),
                name: "R".to_string(),
                description: None,
                trigger: RecipeTrigger::Manual,
                nodes: vec![],
                edges: vec![],
            },
            agents: HashMap::new(),
            skills: HashMap::new(),
            trigger_context: TriggerContext {
                issue_id: None,
                project_id: "p".to_string(),
                trigger_type: tt,

                event_payload: None,
                initiated_via: None,
            },
            inline_delegated_packets: vec![],
            created_at: 0,
        };

        assert!(!is_event_triggered(&make_snapshot(TriggerType::Manual)));
        assert!(is_event_triggered(&make_snapshot(TriggerType::JobEnded)));
        assert!(is_event_triggered(&make_snapshot(TriggerType::SkillCalled)));
    }

    #[test]
    fn job_ended_no_filter_matches_any_event() {
        let recipe = make_job_ended_recipe("no-filter", None);
        assert!(matches_job_ended(
            &recipe,
            &make_job_ended_event("complete", None)
        ));
    }

    #[test]
    fn job_ended_node_filter_exclude_rejects_listed_agent() {
        let recipe = make_job_ended_recipe(
            "exclude",
            Some(EventFilter {
                job_status: None,
                skill_ids: None,
                node_filter: Some(AgentFilter {
                    mode: AgentFilterMode::Exclude,
                    ids: vec!["build".to_string()],
                }),
                every: None,
                group_by: None,
                accumulation_scope: None,
                time_window_secs: None,
            }),
        );
        assert!(!matches_job_ended(
            &recipe,
            &make_job_ended_event("complete", Some("build"))
        ));
        assert!(matches_job_ended(
            &recipe,
            &make_job_ended_event("complete", Some("review"))
        ));
    }

    #[test]
    fn job_ended_node_filter_empty_ids_matches_all() {
        let recipe = make_job_ended_recipe(
            "empty-ids",
            Some(EventFilter {
                job_status: None,
                skill_ids: None,
                node_filter: Some(AgentFilter {
                    mode: AgentFilterMode::Allow,
                    ids: vec![],
                }),
                every: None,
                group_by: None,
                accumulation_scope: None,
                time_window_secs: None,
            }),
        );
        assert!(matches_job_ended(
            &recipe,
            &make_job_ended_event("complete", Some("anything"))
        ));
    }

    #[test]
    fn job_ended_combined_filters_both_must_pass() {
        let recipe = make_job_ended_recipe(
            "combined",
            Some(EventFilter {
                job_status: Some(vec!["complete".to_string()]),
                skill_ids: None,
                node_filter: Some(AgentFilter {
                    mode: AgentFilterMode::Allow,
                    ids: vec!["build".to_string()],
                }),
                every: None,
                group_by: None,
                accumulation_scope: None,
                time_window_secs: None,
            }),
        );
        assert!(matches_job_ended(
            &recipe,
            &make_job_ended_event("complete", Some("build"))
        ));
        assert!(!matches_job_ended(
            &recipe,
            &make_job_ended_event("failed", Some("build"))
        ));
        assert!(!matches_job_ended(
            &recipe,
            &make_job_ended_event("complete", Some("review"))
        ));
    }

    #[test]
    fn manual_recipe_never_matches_job_ended() {
        let recipe = Recipe {
            execution: None,
            branch_targets: cairn_db::models::default_branch_targets(),
            id: "manual".to_string(),
            name: "Manual".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            workspace_id: None,
            project_id: None,
            is_system: false,
            version: 1,
            parent_recipe_id: None,
            child_recipe_id: None,
            nodes: vec![],
            edges: vec![],
            created_at: 0,
            updated_at: 0,
        };
        assert!(!matches_job_ended(
            &recipe,
            &make_job_ended_event("complete", None)
        ));
    }

    #[test]
    fn skill_called_no_filter_matches_any_skill() {
        let recipe = make_skill_called_recipe("no-filter", None);
        assert!(matches_skill_called(
            &recipe,
            &make_skill_called_event("anything")
        ));
    }

    #[test]
    fn skill_called_filter_accepts_multiple_skills() {
        let recipe = make_skill_called_recipe(
            "multi-skill",
            Some(EventFilter {
                job_status: None,
                skill_ids: Some(vec!["code-review".to_string(), "testing".to_string()]),
                node_filter: None,
                every: None,
                group_by: None,
                accumulation_scope: None,
                time_window_secs: None,
            }),
        );
        assert!(matches_skill_called(
            &recipe,
            &make_skill_called_event("code-review")
        ));
        assert!(matches_skill_called(
            &recipe,
            &make_skill_called_event("testing")
        ));
        assert!(!matches_skill_called(
            &recipe,
            &make_skill_called_event("deploy")
        ));
    }

    #[test]
    fn job_ended_recipe_never_matches_skill_called() {
        let recipe = make_job_ended_recipe("je", None);
        assert!(!matches_skill_called(
            &recipe,
            &make_skill_called_event("anything")
        ));
    }
}
