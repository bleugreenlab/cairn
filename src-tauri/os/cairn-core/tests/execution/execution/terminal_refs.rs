use cairn_core::execution::terminal_refs::*;
use cairn_core_base::storage::LocalDb;

mod tests {
    use super::*;

    const HOME: &str = "cairn://p/cairn/7/1/builder";

    async fn seed_same_slug_scopes(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','Cairn','cairn','/tmp/p',1,1);
             INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) VALUES ('i7','p',7,'T','active',1,1);
             INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) VALUES ('i8','p',8,'U','active',1,1);
             INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES ('e7','recipe','i7','p','running',1,1);
             INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES ('e8','recipe','i8','p','running',1,1);
             INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('job-7','e7','i7','p','Builder','running',1,1,'builder');
             INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('job-8','e8','i8','p','Builder','running',1,1,'builder');
             INSERT INTO job_terminals (id,job_id,session_id,command,status,created_at,slug,output_tail) VALUES ('t-node','job-7','s-node','bun dev:instance','running',1,'dev','node output');
             INSERT INTO job_terminals (id,job_id,session_id,command,status,created_at,slug,output_tail) VALUES ('t-other','job-8','s-other','bun dev:instance','running',1,'dev','other node output');
             INSERT INTO job_terminals (id,project_id,session_id,command,status,created_at,slug,output_tail) VALUES ('t-project','p','s-project','bun dev:instance','running',1,'dev','project output');",
        )
        .await
        .unwrap();
        db
    }

    fn caller() -> TerminalCaller<'static> {
        TerminalCaller {
            job_id: "job-7",
            home: HOME,
            project_key: "cairn",
        }
    }

    async fn session_of(db: &LocalDb, target: &ResolvedTerminal) -> Option<String> {
        lookup_terminal_for_wake(db, &target.owner, &target.slug)
            .await
            .unwrap()
            .and_then(|row| row.session_id)
    }

    #[tokio::test]
    async fn every_ref_resolves_in_the_scope_it_names_even_beside_a_same_slug_terminal() {
        let db = seed_same_slug_scopes("terminal_ref_scopes.db").await;
        let caller = caller();
        let project_owner = TerminalOwner::Project {
            project_id: "p".into(),
        };
        let own_owner = TerminalOwner::Job {
            job_id: "job-7".into(),
        };
        let cases = [
            (
                "cairn://p/cairn/terminal/dev",
                &project_owner,
                "cairn://p/cairn/terminal/dev",
                "s-project",
            ),
            (
                "cairn://p/CAIRN/terminal/dev",
                &project_owner,
                "cairn://p/cairn/terminal/dev",
                "s-project",
            ),
            (
                "cairn:@/terminal/dev",
                &project_owner,
                "cairn://p/cairn/terminal/dev",
                "s-project",
            ),
            (
                "cairn:~/terminal/dev",
                &own_owner,
                "cairn://p/cairn/7/1/builder/terminal/dev",
                "s-node",
            ),
            (
                "dev",
                &own_owner,
                "cairn://p/cairn/7/1/builder/terminal/dev",
                "s-node",
            ),
            (
                "cairn://p/cairn/7/1/builder/terminal/dev",
                &own_owner,
                "cairn://p/cairn/7/1/builder/terminal/dev",
                "s-node",
            ),
        ];
        for (reference, owner, uri, session) in cases {
            let target = resolve_terminal_ref(&db, &caller, reference).await.unwrap();
            assert_eq!(&target.owner, owner, "{reference}");
            assert_eq!(target.slug, "dev", "{reference}");
            assert_eq!(target.uri, uri, "{reference}");
            assert_eq!(
                session_of(&db, &target).await.as_deref(),
                Some(session),
                "{reference} must bind the terminal it names, not a same-slug one elsewhere"
            );
        }

        let other = resolve_terminal_ref(&db, &caller, "cairn://p/cairn/8/1/builder/terminal/dev")
            .await
            .unwrap();
        assert_eq!(
            other.owner,
            TerminalOwner::Job {
                job_id: "job-8".into()
            }
        );
        assert_eq!(session_of(&db, &other).await.as_deref(), Some("s-other"));
    }

    #[tokio::test]
    async fn a_ref_outside_the_terminal_vocabulary_is_refused_by_name() {
        let db = seed_same_slug_scopes("terminal_ref_refusals.db").await;
        let caller = caller();
        for reference in [
            "cairn://p/cairn/7/1/builder/todos",
            "cairn:~/terminal/",
            "https://example.com/terminal/dev",
            "",
        ] {
            resolve_terminal_ref(&db, &caller, reference)
                .await
                .unwrap_err();
        }
        resolve_terminal_ref(&db, &caller, "cairn://p/other/terminal/dev")
            .await
            .unwrap_err();
        resolve_terminal_ref(&db, &caller, "cairn://p/cairn/99/1/builder/terminal/dev")
            .await
            .unwrap_err();
    }

    #[test]
    fn a_home_names_its_project() {
        assert_eq!(
            project_key_of_home("cairn://p/cairn/t/design-review").unwrap(),
            "cairn"
        );
        assert!(project_key_of_home("cairn:~/").is_err());
    }
}
