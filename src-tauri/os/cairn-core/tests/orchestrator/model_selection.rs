use cairn_core::execution::model_selection::{
    select, ResolvedConstraints, SelectionContext, TopOfAllotment,
};
use cairn_core::internal::orchestrator::model_selection::*;
use cairn_core::models::PresetOptionValue;
use cairn_models::interface::Catalog;
use cairn_models::supply::SupplyInputs;
use cairn_models::types::catalog::VerbKind;

mod sub_model_tests {
    use super::*;
    use cairn_core::execution::model_selection::testing::{catalog, models, NOW};
    use cairn_core::execution::model_selection::NoLaunchRequirements;

    fn choose(
        caller: (Option<&str>, Option<&str>),
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<SubModelChoice, String> {
        choose_in(catalog(), caller, model, effort)
    }

    fn choose_with_claude_cli(
        caller: (Option<&str>, Option<&str>),
        model: Option<&str>,
    ) -> Result<SubModelChoice, String> {
        use cairn_models::types::catalog::{ServedVerb, Wire};
        let mut catalog = catalog();
        for provider in &mut catalog.providers {
            if provider.descriptor.key == "claude" {
                provider.serves = ServedVerb::conversation(Wire::ClaudeStreamJson);
            }
        }
        choose_in(catalog, caller, model, None)
    }

    fn choose_in(
        catalog: Catalog,
        caller: (Option<&str>, Option<&str>),
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<SubModelChoice, String> {
        let models = models();
        let caller = CallerLevel {
            band: caller.0.map(str::to_string),
            effort: caller.1.map(str::to_string),
        };
        choose_sub_model(&models, &catalog, &caller, model, effort, |allotment| {
            let ctx = SelectionContext {
                models: &models,
                catalog: &catalog,
                requirements: &NoLaunchRequirements,
                supply: SupplyInputs {
                    store: None,
                    project_id: None,
                    role: None,
                    model: None,
                    committed: &[],
                    waiting: Some(&[]),
                    waiting_incomplete: false,
                    assignments_incomplete: false,
                    subscription_rates: &|_| None,
                    provider_windows: &|_| None,
                    now: NOW,
                },
            };
            select(
                &ctx,
                allotment,
                VerbKind::Complete,
                &ResolvedConstraints::default(),
                &TopOfAllotment,
            )
            .map_err(String::from)
        })
    }

    #[test]
    fn the_default_is_the_lowest_band_and_never_escalates() {
        let choice = choose((Some("lg"), None), None, None).unwrap();
        assert_eq!(choice.band.as_deref(), Some("sm"));
        assert_eq!(choice.model_ref, "claude/haiku");
        assert!(choose((None, None), None, None).is_ok());
        let refused = choose((None, None), Some("md"), None).unwrap_err();
        assert!(refused.contains("the lowest band"), "{refused}");
    }

    #[test]
    fn a_band_or_model_above_the_caller_is_refused_naming_both_bands() {
        assert_eq!(
            choose((Some("lg"), None), Some("md"), None)
                .unwrap()
                .band
                .as_deref(),
            Some("md")
        );
        let refused = choose((Some("sm"), None), Some("md"), None).unwrap_err();
        assert!(
            refused.contains("band md") && refused.contains("band, sm"),
            "{refused}"
        );
        let refused = choose((Some("md"), None), Some("claude/opus"), None).unwrap_err();
        assert!(
            refused.contains("band lg") && refused.contains("band, md"),
            "{refused}"
        );
        let refused = choose((Some("lg"), None), Some("codex/gpt-5.6-terra"), None).unwrap_err();
        assert!(refused.contains("on no band"), "{refused}");
    }

    #[test]
    fn offers_that_start_a_process_per_call_are_never_chosen() {
        let choice = choose_with_claude_cli((Some("lg"), None), Some("md")).unwrap();
        assert_eq!(choice.model_ref, "opencode-go/glm-5.3");
        let refused = choose_with_claude_cli((Some("lg"), None), None).unwrap_err();
        assert!(
            refused.contains("pool sm: claude/haiku completes only by starting a provider process"),
            "{refused}"
        );
        let refused =
            choose_with_claude_cli((Some("lg"), None), Some("claude/sonnet")).unwrap_err();
        assert!(refused.contains("claude-stream-json"), "{refused}");
    }

    #[test]
    fn effort_is_capped_at_the_callers_own() {
        let refused = choose((Some("lg"), Some("medium")), None, Some("high")).unwrap_err();
        assert!(
            refused.contains("above the caller's own effort, medium"),
            "{refused}"
        );
        let choice = choose((Some("lg"), Some("medium")), None, Some("low")).unwrap();
        assert_eq!(
            choice.options.get("reasoningEffort"),
            Some(&PresetOptionValue::Str("low".into()))
        );
        assert!(choose((Some("lg"), None), None, Some("max")).is_ok());
        assert!(choose((Some("lg"), None), None, Some("turbo")).is_err());
    }
}

mod committed_assignment_tests {
    use super::*;
    use cairn_core_base::storage::LocalDb;

    #[tokio::test]
    async fn committed_assignment_crosses_the_reading_at_its_first_run_start() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("orch.db"))
            .await
            .unwrap();
        let reading_at = 31 * 86400 + 30;
        let first_start = reading_at + 1;
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,execution_id,project_id,issue_id,status,agent_config_id,model,created_at,updated_at)
               VALUES('j','e','p','i','running','Reviewer','opus',1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,account_id,created_at,updated_at)
               VALUES('s','j','claude','open',1,'account',1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
               VALUES('never-started','p','j','s','exited',NULL,'fresh',1,2),
                     ('resume','p','j','s','live',{first_start}+5,'resume',{first_start}+4,{first_start}+5),
                     ('first','p','j','s','exited',{first_start},'fresh',2,{first_start}+2);"
        ))
        .await
        .unwrap();

        assert!(committed_assignments(&db, reading_at, None)
            .await
            .unwrap()
            .is_empty());

        let now = first_start + 6;
        let assignments = committed_assignments(&db, now, None).await.unwrap();
        let [assignment] = assignments.as_slice() else {
            panic!("one committed assignment per started session");
        };
        assert!((reading_at..=now).contains(&assignment.assigned_at));
        assert_eq!(assignment.assigned_at, first_start);
        assert_eq!(assignment.account_id, "account");
        assert_eq!(assignment.model, "opus");
        assert_eq!(assignment.role.as_deref(), Some("Reviewer"));
        assert!(committed_assignments(&db, now, Some("j"))
            .await
            .unwrap()
            .is_empty());
    }
}
