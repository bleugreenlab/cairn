pub use cairn_session::agent_process::stdin::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnattachedImage {
    pub uri: String,
    pub reason: String,
}

impl UnattachedImage {
    pub fn for_text_model(uri: String) -> Self {
        Self {
            uri,
            reason: "was not shown, because this model does not take images".to_string(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ResolvedMessage {
    pub content: MessageContent,
    pub unattached: Vec<UnattachedImage>,
}

impl ResolvedMessage {
    pub fn note(&self) -> Option<String> {
        unattached_note(&self.unattached)
    }

    // WHY: Live delivery records the same omission line sent to the recipient. History replay rebuilds the line without adding a transcript row.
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

pub(crate) fn unattached_note(unattached: &[UnattachedImage]) -> Option<String> {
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

pub(crate) async fn resolve_stable_images(
    db: &cairn_core_base::db::DbState,
    authorized_project_id: &str,
    authorized_project_key: &str,
    text: impl Into<String>,
) -> Result<ResolvedMessage, String> {
    let mut text = text.into();
    let linked = cairn_uri::scan_markdown_stored_images(&text)
        .into_iter()
        .map(|found| found.uri)
        .collect();
    let (images, unattached) =
        fetch_project_images(db, authorized_project_id, authorized_project_key, linked).await?;
    if let Some(note) = unattached_note(&unattached) {
        text.push_str("\n\n");
        text.push_str(&note);
    }
    Ok(ResolvedMessage {
        content: MessageContent { text, images },
        unattached,
    })
}

pub(crate) fn withheld_from_text_model(content: MessageContent) -> ResolvedMessage {
    let unattached: Vec<_> = content
        .images
        .into_iter()
        .map(|image| {
            UnattachedImage::for_text_model(image.stored_uri.unwrap_or_else(|| "an image".into()))
        })
        .collect();
    let mut text = content.text;
    if let Some(note) = unattached_note(&unattached) {
        text.push_str("\n\n");
        text.push_str(&note);
    }
    ResolvedMessage {
        content: MessageContent::text(text),
        unattached,
    }
}

pub(crate) async fn fetch_project_images(
    db: &cairn_core_base::db::DbState,
    authorized_project_id: &str,
    authorized_project_key: &str,
    uris: Vec<String>,
) -> Result<(Vec<MessageImage>, Vec<UnattachedImage>), String> {
    let mut seen = std::collections::HashSet::new();
    let mut images = Vec::new();
    let mut unattached = Vec::new();
    let mut owning_db = None;
    for uri in uris {
        if !seen.insert(uri.clone()) {
            continue;
        }
        let Some(cairn_uri::CairnResource::ProjectImage { project, reference }) =
            cairn_uri::parse_uri(&uri)
        else {
            continue;
        };
        // WHY: Reject foreign project references before any attachment lookup.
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
    Ok((images, unattached))
}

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
