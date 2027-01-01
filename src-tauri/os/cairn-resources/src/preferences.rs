use cairn_common::requests::MAX_PROJECT_PREFERENCES_BYTES;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::operator_requests::project_preferences;
use serde_json::json;

pub(crate) async fn read(
    orch: &Orchestrator,
    project: &str,
    as_json: bool,
) -> Result<String, String> {
    let saved = project_preferences::read(orch, project).await?;
    let proposals = project_preferences::open_proposals(orch, &saved.project_id).await?;
    if as_json {
        let proposals: Vec<_> = proposals
            .iter()
            .map(|(request, act)| {
                json!({
                    "request": request.uri,
                    "thread": act.thread_uri,
                    "body": act.body,
                    "bytes": act.body.len(),
                    "fromRevision": act.from_revision,
                    "createdAt": request.created_at,
                })
            })
            .collect();
        return serde_json::to_string_pretty(&json!({
            "uri": cairn_uri::build_project_preferences_uri(&saved.project_key),
            "body": saved.body,
            "bytes": saved.body.len(),
            "maxBytes": MAX_PROJECT_PREFERENCES_BYTES,
            "revision": saved.revision,
            "updatedAt": saved.updated_at,
            "proposals": proposals,
        }))
        .map_err(|error| error.to_string());
    }
    let body = if saved.body.is_empty() {
        "None set."
    } else {
        &saved.body
    };
    let mut out = format!(
        "# Project preferences\n\n{body}\n\n---\n{} of {MAX_PROJECT_PREFERENCES_BYTES} bytes · revision {}\n",
        saved.body.len(),
        saved.revision
    );
    if !proposals.is_empty() {
        out.push_str("\n## Waiting for the operator\n");
        for (request, act) in proposals {
            out.push_str(&format!(
                "\n{} from {}:\n\n{}\n",
                request.uri,
                act.thread_uri,
                if act.body.is_empty() {
                    "(clears the preferences)"
                } else {
                    &act.body
                }
            ));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutations::dispatch::dispatch_resource_change;
    use crate::read::produce_cairn_resource;
    use cairn_common::contract::ChangeItem;
    use cairn_core::internal::callback::types::McpCallbackRequest;

    const URI: &str = "cairn://p/project/preferences";

    async fn fixture() -> Orchestrator {
        let orch = crate::test_support::test_orchestrator(
            cairn_core_base::storage::migrated_test_db("preferences-resource.db").await,
        );
        orch.db
            .local
            .execute_script(
                "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('project','default','P','project','/tmp/preferences',1,1);
                 INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('thread','project','devops',1,1);
                 INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('issue','project',1,'Ask','active','thread',1,1);
                 INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('execution','recipe','issue','project','running',1,1);
                 INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('job','execution','issue','project','Builder','running',1,1,'builder');
                 INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('thread-job','project','thread','Thread','running',1,1,'thread');
                 INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('run','project','issue','job','live',1,1,'resume');
                 INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('thread-run','project','thread-job','live',1,1,'resume');",
            )
            .await
            .unwrap();
        orch
    }

    fn request(run: &str) -> McpCallbackRequest {
        McpCallbackRequest {
            run_id: Some(run.into()),
            ..Default::default()
        }
    }

    async fn read_as(orch: &Orchestrator, run: &str, query: &str) -> String {
        produce_cairn_resource(orch, &request(run), &format!("{URI}{query}"))
            .await
            .content
    }

    async fn write(
        orch: &Orchestrator,
        run: &str,
        mode: &str,
        payload: serde_json::Value,
        dry_run: bool,
    ) -> Result<String, String> {
        let item: ChangeItem =
            serde_json::from_value(json!({"target": URI, "mode": mode, "payload": payload}))
                .unwrap();
        dispatch_resource_change(orch, &request(run), 0, &item, dry_run)
            .await
            .map(|applied| applied.summary)
            .map_err(|failure| failure.error)
    }

    #[tokio::test]
    async fn every_agent_reads_the_text_its_size_and_the_open_proposals() {
        let orch = fixture().await;
        let empty = read_as(&orch, "run", "").await;
        assert!(
            empty.contains("None set.") && empty.contains("0 of 4096 bytes"),
            "{empty}"
        );

        orch.db
            .local
            .execute(
                "UPDATE projects SET preferences = '- Demand évidence.', preferences_revision = 2",
                (),
            )
            .await
            .unwrap();
        write(
            &orch,
            "thread-run",
            "append",
            json!({"content": "- Be brief."}),
            false,
        )
        .await
        .unwrap();
        let text = read_as(&orch, "run", "").await;
        assert!(
            text.contains("- Demand évidence.") && text.contains("## Waiting for the operator"),
            "{text}"
        );
        let document: serde_json::Value =
            serde_json::from_str(&read_as(&orch, "run", "?format=json").await).unwrap();
        assert_eq!(document["body"], "- Demand évidence.");
        assert_eq!(document["bytes"], "- Demand évidence.".len());
        assert_eq!(document["maxBytes"], 4096);
        assert_eq!(document["revision"], 2);
        assert_eq!(document["proposals"].as_array().unwrap().len(), 1);
        assert_eq!(
            document["proposals"][0]["body"],
            "- Demand évidence.\n- Be brief."
        );
        assert_eq!(
            document["proposals"][0]["thread"],
            "cairn://p/project/t/devops"
        );
    }

    #[tokio::test]
    async fn writes_are_proposals_from_threads_and_refusals_say_what_to_do() {
        let orch = fixture().await;
        let refused = write(&orch, "run", "append", json!({"content": "- Mine"}), false)
            .await
            .unwrap_err();
        assert!(
            refused.contains("Only a thread")
                && refused.contains("Message cairn://p/project/t/devops"),
            "{refused}"
        );
        let over = write(
            &orch,
            "thread-run",
            "replace",
            json!({"content": "x".repeat(5000)}),
            false,
        )
        .await
        .unwrap_err();
        assert!(
            over.contains("5000 bytes") && over.contains("4096 bytes"),
            "{over}"
        );
        let missing = write(
            &orch,
            "thread-run",
            "patch",
            json!({"old_string": "absent", "new_string": "x"}),
            false,
        )
        .await
        .unwrap_err();
        assert!(missing.contains("not found"), "{missing}");

        let preview = write(
            &orch,
            "thread-run",
            "append",
            json!({"content": "- One"}),
            true,
        )
        .await
        .unwrap();
        assert!(preview.contains("Would ask"), "{preview}");
        let document = read_as(&orch, "thread-run", "?format=json").await;
        assert!(document.contains("\"proposals\": []"), "{document}");

        let filed = write(
            &orch,
            "thread-run",
            "append",
            json!({"content": "- One"}),
            false,
        )
        .await
        .unwrap();
        assert!(filed.contains("have not changed yet"), "{filed}");
        let again = write(
            &orch,
            "thread-run",
            "append",
            json!({"content": "- Two"}),
            false,
        )
        .await
        .unwrap();
        assert!(again.contains("includes and replaces"), "{again}");
    }
}
