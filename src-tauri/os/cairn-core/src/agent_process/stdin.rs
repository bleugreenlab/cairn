pub use cairn_session::agent_process::stdin::*;

/// A stored image a message names but that was not attached to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnattachedImage {
    pub uri: String,
    pub reason: String,
}

/// A message ready for delivery, and the images it names that were left out.
///
/// When any were left out, `content.text` already ends with [`Self::note`], so
/// the recipient reads the same line the transcript records. The caller's own
/// text above it is unchanged, image references included.
#[derive(Debug)]
pub(crate) struct ResolvedMessage {
    pub content: MessageContent,
    pub unattached: Vec<UnattachedImage>,
}

impl ResolvedMessage {
    /// One line naming each image left out and why; `None` when every image
    /// was attached.
    pub fn note(&self) -> Option<String> {
        unattached_note(&self.unattached)
    }

    /// Record the note on the recipient's transcript, where the operator and
    /// whoever sent the message (reading the recipient's chat) see it. Called
    /// once per live delivery; a replay of stored history re-derives the same
    /// text without recording it again. A failed record costs only the
    /// transcript row, never the delivery.
    pub fn record_note(
        &self,
        orch: &crate::orchestrator::Orchestrator,
        run_id: &str,
        session_id: Option<&str>,
        turn_id: Option<&str>,
    ) {
        let Some(note) = self.note() else {
            return;
        };
        let raw = serde_json::json!({
            "subtype": "images_not_attached",
            "images": self
                .unattached
                .iter()
                .map(|image| serde_json::json!({"uri": image.uri, "reason": image.reason}))
                .collect::<Vec<_>>(),
        });
        if let Err(error) = crate::messages::transcript::insert_system_message_sync(
            orch, run_id, session_id, turn_id, &note, raw,
        ) {
            log::warn!("failed to record unattached-image note for run {run_id}: {error}");
        }
    }
}

fn unattached_note(unattached: &[UnattachedImage]) -> Option<String> {
    if unattached.is_empty() {
        return None;
    }
    let items = unattached
        .iter()
        .map(|image| format!("{} {}", image.uri, image.reason))
        .collect::<Vec<_>>()
        .join("; ");
    Some(format!("Not attached by Cairn: {items}."))
}

/// Attach the stored images a message embeds with Markdown image syntax.
///
/// Only images in the authorized project are read. An image in another project
/// is left unattached without touching its bytes, and an image that cannot be
/// fetched (retired, removed, unregistered, unreadable) is left unattached too;
/// either way the text is delivered and the result names what was left out.
/// What still fails the delivery is the authorized project itself being
/// unresolvable, or its key no longer matching the authority the caller holds.
pub(crate) async fn resolve_stable_images(
    db: &cairn_core_base::db::DbState,
    authorized_project_id: &str,
    authorized_project_key: &str,
    text: impl Into<String>,
) -> Result<ResolvedMessage, String> {
    let mut text = text.into();
    let mut seen = std::collections::HashSet::new();
    let mut images = Vec::new();
    let mut unattached = Vec::new();
    let mut owning_db = None;
    for found in cairn_uri::scan_markdown_stored_images(&text) {
        let uri = found.uri;
        if !seen.insert(uri.clone()) {
            continue;
        }
        let cairn_uri::CairnResource::ProjectImage { project, reference } = found.resource else {
            continue;
        };
        if !project.eq_ignore_ascii_case(authorized_project_key) {
            unattached.push(UnattachedImage {
                uri,
                reason: "belongs to another project".to_string(),
            });
            continue;
        }
        let owning_db = match &owning_db {
            Some(owning_db) => owning_db,
            None => owning_db.insert(
                authorized_owning_db(db, authorized_project_id, authorized_project_key).await?,
            ),
        };
        match cairn_core_base::attachments::fetch_image(
            owning_db,
            authorized_project_id,
            authorized_project_key,
            &reference,
        )
        .await
        {
            Ok(image) => images.push(MessageImage {
                mime_type: image.media_type,
                bytes: image.bytes,
                stored_uri: Some(uri),
            }),
            Err(error) => {
                log::warn!("failed to resolve durable image {uri}; leaving it unattached: {error}");
                unattached.push(UnattachedImage {
                    uri,
                    reason: format!("could not be read ({error})"),
                });
            }
        }
    }
    if let Some(note) = unattached_note(&unattached) {
        text.push_str("\n\n");
        text.push_str(&note);
    }
    Ok(ResolvedMessage {
        content: MessageContent { text, images },
        unattached,
    })
}

/// The database that owns the authorized project, once its key is confirmed
/// to still be the one the caller's authority names.
async fn authorized_owning_db(
    db: &cairn_core_base::db::DbState,
    authorized_project_id: &str,
    authorized_project_key: &str,
) -> Result<std::sync::Arc<cairn_core_base::storage::LocalDb>, String> {
    let owning_db = cairn_core_base::projects::crud::owning_db(db, authorized_project_id).await?;
    let authorized_project =
        cairn_core_base::projects::crud::get_db(&owning_db, authorized_project_id)
            .await?
            .ok_or_else(|| format!("authorized project not found: {authorized_project_id}"))?;
    if !authorized_project
        .key
        .eq_ignore_ascii_case(authorized_project_key)
    {
        return Err("durable image authority no longer matches the current project".into());
    }
    Ok(owning_db)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::attachments::{AttachmentProvenance, AttachmentScope};
    use std::sync::Arc;

    /// Another project's image is left out on authority alone: resolving a
    /// message that names only such an image issues no read at all, so neither
    /// its reference row nor its blob is touched, even though the image is
    /// stored and readable under its own project's authority.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn another_projects_image_is_never_read() {
        let db = cairn_core_base::storage::migrated_test_db("stable-images-foreign.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','Project','proj','/tmp/p',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('other','w','Other','agg','/tmp/o',1,1);",
        )
        .await
        .unwrap();
        let foreign = cairn_core_base::attachments::store_attachment_bytes(
            &db,
            &AttachmentScope::new("other", "agg"),
            b"\x89PNG\r\n\x1a\nforeign".to_vec(),
            "shot.png",
            None,
            &AttachmentProvenance::default(),
        )
        .await
        .unwrap()
        .uri;
        let local = cairn_core_base::attachments::store_attachment_bytes(
            &db,
            &AttachmentScope::new("p", "proj"),
            b"\x89PNG\r\n\x1a\nlocal".to_vec(),
            "shot.png",
            None,
            &AttachmentProvenance::default(),
        )
        .await
        .unwrap()
        .uri;
        let index_dir = tempfile::tempdir().unwrap();
        let state = cairn_core_base::db::DbState::new(
            Arc::new(db),
            Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(
                    index_dir.path().join("search"),
                )
                .unwrap(),
            ),
        );
        let text = format!("quoted: ![shot]({foreign})");

        let reads_before = state.local.read_statement_count();
        let resolved = resolve_stable_images(&state, "p", "proj", text.clone())
            .await
            .expect("another project's image does not fail the delivery");
        assert_eq!(state.local.read_statement_count(), reads_before);

        assert!(resolved.content.images.is_empty());
        assert_eq!(
            resolved.unattached,
            vec![UnattachedImage {
                uri: foreign.clone(),
                reason: "belongs to another project".to_string(),
            }]
        );
        assert_eq!(
            resolved.content.text,
            format!("{text}\n\nNot attached by Cairn: {foreign} belongs to another project.")
        );

        let missing = "cairn://p/proj/999999/images/999999";
        let resolved = resolve_stable_images(
            &state,
            "p",
            "proj",
            format!("{text}\n![missing]({missing})\n![local]({local})"),
        )
        .await
        .unwrap();
        let rewritten = resolved.content.with_text("replacement text");
        let [image] = rewritten.images.as_slice() else {
            panic!("only the readable, authorized image should be attached");
        };
        assert_eq!(image.stored_uri.as_deref(), Some(local.as_str()));
        assert_eq!(resolved.unattached.len(), 2);
        assert_eq!(resolved.unattached[1].uri, missing);
    }
}
