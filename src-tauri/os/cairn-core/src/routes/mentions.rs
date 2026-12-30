use cairn_core_base::storage::LocalDb;

// WHY: A path such as src/lib also parses as a thread URI;
// require a known thread before treating it as a mention.
pub(crate) async fn structural_mentions(db: &LocalDb, text: &str) -> Vec<String> {
    let mut mentions: Vec<String> = Vec::new();
    for found in cairn_uri::scan_uris(text) {
        let uri = found.resource.to_uri();
        if !mentions.contains(&uri) {
            mentions.push(uri);
        }
    }
    for candidate in text.split(|character: char| {
        !character.is_ascii_alphanumeric() && !matches!(character, '-' | '/')
    }) {
        let Some((project, home)) = cairn_uri::parse_thread_mention(candidate) else {
            continue;
        };
        let uri = cairn_uri::build_thread_uri(&project, &home);
        if mentions.contains(&uri) || !thread_exists(db, &project, &home).await {
            continue;
        }
        mentions.push(uri);
    }
    mentions
}

async fn thread_exists(db: &LocalDb, project: &str, home: &cairn_uri::ThreadHome) -> bool {
    cairn_core_base::threads::address::thread_id_by_home(db, project, home)
        .await
        .ok()
        .flatten()
        .is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn db() -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("structural-mentions.db").await;
        db.execute_batch(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','Cairn','cairn','/tmp/cairn',1,1);
             INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('t','p','harness','active',1,1);",
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn mentions_are_parsed_uris_and_existing_qualified_threads_only() {
        let db = db().await;
        let text = "See cairn://p/cairn/42 and cairn://posts/7, ask cairn/harness, \
                    not harness alone, not src/lib, not cairn://nonsense here, \
                    and cairn://p/cairn/42 again.";
        assert_eq!(
            structural_mentions(&db, text).await,
            vec![
                "cairn://p/cairn/42",
                "cairn://posts/7",
                "cairn://p/cairn/t/harness"
            ]
        );
        assert!(
            structural_mentions(&db, "harness and cairn:// prose")
                .await
                .is_empty(),
            "a bare thread name and unparseable cairn:// prose name nothing"
        );
    }

    #[tokio::test]
    async fn a_qualified_child_thread_name_mentions_the_child() {
        let db = db().await;
        crate::threads::crud::create(
            &db,
            cairn_db::models::CreateThread {
                project_id: "p".into(),
                name: Some("latency".into()),
                jurisdiction: Some("Latency metrics".into()),
                definition: None,
                model: None,
                parent_thread_id: Some("t".into()),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            structural_mentions(
                &db,
                "ask cairn/harness/latency, then cairn/harness, not cairn/harness/missing"
            )
            .await,
            vec![
                "cairn://p/cairn/t/harness/latency",
                "cairn://p/cairn/t/harness"
            ]
        );
        assert_eq!(
            structural_mentions(
                &db,
                "cairn://p/cairn/t/harness, cairn/harness, cairn/t/harness/latency, cairn/issues"
            )
            .await,
            vec![
                "cairn://p/cairn/t/harness",
                "cairn://p/cairn/t/harness/latency"
            ]
        );
    }
}
