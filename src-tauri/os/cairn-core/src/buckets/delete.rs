//! Deleting a path (a tombstone) and deleting a bucket.
//!
//! Neither touches bytes. A path's delete is a tombstone row that supersedes
//! its live binding and carries the deleter's principal and appearance in
//! the creator columns, so every act on a path leaves an attributed row. A
//! bucket's delete marks the bucket deleted and leaves every binding in
//! place; GC reaps the blobs once their retention runs out from the delete.

use cairn_common::authorization::{AuthorityAction, AuthorityMutation};
use cairn_common::buckets::BucketPath;

use super::authorize::{authorize, Ask};
use super::events::GrantScope;
use super::{
    head_conn, int, load_live_bucket, now_ms, opt_text, text, BucketActor, BucketError,
    BucketService,
};

impl BucketService<'_> {
    /// Tombstone the live binding at `path`. Returns the tombstone's id.
    pub async fn delete_path(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &str,
    ) -> Result<String, BucketError> {
        let path = BucketPath::parse(path).map_err(BucketError::Invalid)?;
        let bucket = load_live_bucket(self.db(), bucket_id).await?;
        let attempt = uuid::Uuid::new_v4().to_string();
        let scope = GrantScope {
            bucket_id: bucket.id.clone(),
            bucket_uri: bucket.uri(),
            path: Some(path.as_str().to_string()),
            method: "DELETE",
            sha256: None,
            size: None,
        };
        authorize(
            self.orch,
            actor,
            Ask {
                bucket: &bucket,
                path: Some(path.as_str()),
                action: AuthorityAction::Write,
                mutation: Some(AuthorityMutation::Delete),
                grant_id: &attempt,
                scope: &scope,
            },
        )
        .await?;
        let commit_sha = match actor.run() {
            Some(run) => crate::runs::branch::resolve_current_for_run(self.orch, &run.run_id)
                .await
                .ok()
                .map(|coordinate| coordinate.commit_id),
            None => None,
        };
        let now = now_ms();
        let run = actor.run().cloned();
        let (principal_json, appearance_json) = (actor.principal_json(), actor.appearance_json());
        let (bucket_id, path_text, path_uri) = (
            bucket.id.clone(),
            path.as_str().to_string(),
            bucket.path_uri(path.as_str()),
        );
        let tombstone = self
            .db()
            .exclusive(move |conn| {
                let (bucket_id, path, path_uri, run, commit_sha) = (
                    bucket_id.clone(),
                    path_text.clone(),
                    path_uri.clone(),
                    run.clone(),
                    commit_sha.clone(),
                );
                let (principal_json, appearance_json) =
                    (principal_json.clone(), appearance_json.clone());
                Box::pin(async move {
                    let Some(head) = head_conn(conn, &bucket_id, &path)
                        .await?
                        .filter(|head| head.is_binding)
                    else {
                        return Ok(Err(BucketError::Conflict(format!(
                            "nothing is bound at {path_uri} to delete"
                        ))));
                    };
                    let id = uuid::Uuid::now_v7().to_string();
                    conn.execute(
                        "UPDATE bucket_objects SET superseded_by = ?2, superseded_at = ?3
                          WHERE id = ?1 AND superseded_by IS NULL",
                        vec![text(&head.id), text(&id), int(now)],
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO bucket_objects
                           (id, bucket_id, path, kind, sha256, size_bytes, creator_principal_json,
                            creator_appearance_json, run_id, job_id, issue_uri, commit_sha, created_at)
                         VALUES (?1, ?2, ?3, 'tombstone', NULL, 0, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                        vec![
                            text(&id),
                            text(&bucket_id),
                            text(&path),
                            text(&principal_json),
                            text(&appearance_json),
                            opt_text(run.as_ref().map(|run| run.run_id.as_str())),
                            opt_text(run.as_ref().map(|run| run.job_id.as_str())),
                            opt_text(run.as_ref().and_then(|run| run.issue_uri.as_deref())),
                            opt_text(commit_sha.as_deref()),
                            int(now),
                        ],
                    )
                    .await?;
                    Ok(Ok(id))
                })
            })
            .await?;
        match tombstone {
            Ok(id) => Ok(id),
            Err(error) => Err(self.refused(actor, &attempt, &scope, &error).await),
        }
    }

    /// Delete bucket `bucket_id`: it takes no more writes and frees its name,
    /// and its bindings stay as history.
    pub async fn delete_bucket(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
    ) -> Result<(), BucketError> {
        let bucket = load_live_bucket(self.db(), bucket_id).await?;
        let attempt = uuid::Uuid::new_v4().to_string();
        let scope = GrantScope {
            bucket_id: bucket.id.clone(),
            bucket_uri: bucket.uri(),
            path: None,
            method: "DELETE",
            sha256: None,
            size: None,
        };
        authorize(
            self.orch,
            actor,
            Ask {
                bucket: &bucket,
                path: None,
                action: AuthorityAction::Write,
                mutation: Some(AuthorityMutation::Delete),
                grant_id: &attempt,
                scope: &scope,
            },
        )
        .await?;
        let changed = self
            .db()
            .execute(
                "UPDATE buckets
                    SET deleted_at = ?2, deleted_by_principal_json = ?3, deleted_by_appearance_json = ?4
                  WHERE id = ?1 AND deleted_at IS NULL",
                vec![
                    text(&bucket.id),
                    int(now_ms()),
                    text(&actor.principal_json()),
                    text(&actor.appearance_json()),
                ],
            )
            .await?;
        if changed == 0 {
            return Err(BucketError::NotFound(format!(
                "bucket {} was already deleted",
                bucket.uri()
            )));
        }
        Ok(())
    }
}
