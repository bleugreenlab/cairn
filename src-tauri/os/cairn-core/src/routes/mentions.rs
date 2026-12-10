//! The structural references a fact row's `mentions` field holds.
//!
//! One vocabulary for every source that carries `mentions`, so one predicate
//! shape (`mentions: <uri>`) matches a post, a comment, and a thread's own
//! utterance alike. A reference is structural or it is nothing: there is no
//! prose or keyword reading here.

use crate::storage::LocalDb;

/// Every structural reference in `text`, canonical and deduplicated, in the
/// order first written.
///
/// Two shapes count. Any candidate [`cairn_uri::scan_uris`] hands to
/// the one URI parser and gets back a resource, so prose about "cairn://" that
/// does not parse names nothing. And a project-qualified thread name
/// (`project/thread`, or `project/parent/child` for a child thread), which is
/// how people name a thread in prose, included
/// only when that thread exists: `src/lib` parses as a thread URI too, and a
/// path is not a mention. A bare thread name is ordinary language and never a
/// reference.
///
/// Only that a thread exists is checked here. Which job a mention reaches is
/// decided at delivery, so the row never freezes a session that may rotate.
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
        if !matches!(candidate.split('/').count(), 2 | 3) {
            continue;
        }
        let Some((project, home)) = cairn_uri::parse_uri(&format!("cairn://p/{candidate}"))
            .as_ref()
            .and_then(cairn_uri::thread_root)
        else {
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
    crate::threads::thread_id_by_home(db, project, home)
        .await
        .ok()
        .flatten()
        .is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn db() -> LocalDb {
        let db = crate::storage::migrated_test_db("structural-mentions.db").await;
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
                "cairn://p/cairn/harness"
            ]
        );
        assert!(
            structural_mentions(&db, "harness and cairn:// prose")
                .await
                .is_empty(),
            "a bare thread name and unparseable cairn:// prose name nothing"
        );
    }

    /// A child is named in prose by its project and both its names, and the
    /// mention is the child's address, not its parent's.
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
                migrated_from_number: None,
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
            vec!["cairn://p/cairn/harness/latency", "cairn://p/cairn/harness"]
        );
    }
}
