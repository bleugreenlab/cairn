use super::image_fit::{fit, Wanted};
use crate::agent_process::stdin::{fetch_project_images, unattached_note, UnattachedImage};
use crate::messages::queued::QueuedMessage;
use crate::orchestrator::Orchestrator;
use base64::Engine;
use cairn_common::executor_protocol::{relay_wire_len, RELAY_RESPONSE_BYTE_BUDGET};
use cairn_common::read::ImageBlock;
use cairn_core_base::storage::RowExt;
use cairn_image_shape::Limits;
use std::collections::HashMap;

const RELAY_ENVELOPE_BYTES: usize = 64 * 1024;

#[derive(Default)]
pub struct Pictures {
    room: Option<Option<Limits>>,
    prepared: HashMap<String, Prepared>,
    delivered: Vec<ImageBlock>,
}

struct Prepared {
    content: String,
    images: Vec<ImageBlock>,
    notes: String,
}

impl Pictures {
    pub(super) fn room(&mut self, orch: &Orchestrator, run_id: &str) -> Option<Limits> {
        *self.room.get_or_insert_with(|| {
            crate::backends::tool_result_image_limits_for_run(orch, Some(run_id))
        })
    }

    pub(super) fn spend(&mut self, bytes: usize, images: usize) {
        if let Some(Some(room)) = &mut self.room {
            *room = room.without(bytes, images);
        }
    }

    pub(super) fn notes_for(&self, message: &QueuedMessage) -> Option<&str> {
        if message.attached_images().is_empty() {
            return Some("");
        }
        self.prepared
            .get(&message.id)
            .filter(|prepared| prepared.content == message.content)
            .map(|prepared| prepared.notes.as_str())
    }

    pub(super) fn deliver(&mut self, message: &QueuedMessage) {
        // WHY: an edit can remove the images after they were prepared.
        if message.attached_images().is_empty() || self.notes_for(message).is_none() {
            return;
        }
        if let Some(prepared) = self.prepared.remove(&message.id) {
            self.delivered.extend(prepared.images);
        }
    }

    pub fn take_delivered(&mut self) -> Vec<ImageBlock> {
        std::mem::take(&mut self.delivered)
    }

    pub(super) async fn prepare(
        &mut self,
        orch: &Orchestrator,
        run_id: &str,
        job_id: &str,
        beside_tool_images: bool,
    ) {
        let pending =
            crate::messages::queued::peek_tool_boundary_for_job_async(&orch.db.local, job_id)
                .await
                .unwrap_or_default();
        let messages: Vec<_> = pending
            .into_iter()
            .filter(|message| self.notes_for(message).is_none())
            .collect();
        if messages.is_empty() {
            return;
        }
        let refuses_images = crate::backends::run_refuses_images(orch, run_id);
        let mut found = Vec::with_capacity(messages.len());
        for message in &messages {
            let uris = message.attached_images().to_vec();
            found.push(if refuses_images {
                let withheld = uris
                    .into_iter()
                    .map(UnattachedImage::for_text_model)
                    .collect();
                (Vec::new(), withheld)
            } else {
                fetch_for_job(orch, job_id, uris).await
            });
        }

        let counts: Vec<usize> = found.iter().map(|(images, _)| images.len()).collect();
        let mut notes: Vec<Vec<String>> = found
            .iter()
            .map(|(_, unattached)| unattached_note(unattached).into_iter().collect())
            .collect();
        let images: Vec<ImageBlock> = found.into_iter().flat_map(|(images, _)| images).collect();

        let mut shown: Vec<Vec<ImageBlock>> = Vec::with_capacity(messages.len());
        match self.room(orch, run_id) {
            Some(room) if !images.is_empty() => {
                // WHY: a message usually corrects the agent, and a tool's image can be read again,
                // so the message is fitted first; half the room stays for the tool's own images.
                let room = if beside_tool_images {
                    room.share(2)
                } else {
                    room
                };
                let fitted = fit(room, images.into_iter().map(Wanted::addressed).collect()).await;
                self.spend(fitted.sent_bytes, fitted.sent_images);
                let mut each = fitted.each.into_iter();
                let mut summary = fitted.summary;
                for (count, notes) in counts.iter().zip(&mut notes) {
                    let mut blocks = Vec::new();
                    for one in each.by_ref().take(*count) {
                        if one.blocks.is_empty() {
                            notes.extend(summary.take());
                        }
                        notes.extend(one.note);
                        blocks.extend(one.blocks);
                    }
                    shown.push(blocks);
                }
            }
            _ => {
                let mut each = images.into_iter();
                shown.extend(
                    counts
                        .iter()
                        .map(|count| each.by_ref().take(*count).collect()),
                );
            }
        }

        for ((message, images), notes) in messages.into_iter().zip(shown).zip(notes) {
            let notes = notes.iter().map(|note| format!("\n\n{note}")).collect();
            self.prepared.insert(
                message.id,
                Prepared {
                    content: message.content,
                    images,
                    notes,
                },
            );
        }
    }
}

async fn fetch_for_job(
    orch: &Orchestrator,
    job_id: &str,
    uris: Vec<String>,
) -> (Vec<ImageBlock>, Vec<UnattachedImage>) {
    let fetched = match job_project(orch, job_id).await {
        Ok((project_id, project_key)) => {
            fetch_project_images(&orch.db, &project_id, &project_key, uris.clone()).await
        }
        Err(error) => Err(error),
    };
    match fetched {
        Ok((images, unattached)) => {
            let engine = base64::engine::general_purpose::STANDARD;
            let blocks = images
                .into_iter()
                .map(|image| ImageBlock {
                    data: engine.encode(&image.bytes),
                    mime_type: image.mime_type,
                    uri: image.stored_uri,
                    at: None,
                })
                .collect();
            (blocks, unattached)
        }
        Err(error) => {
            log::warn!("images attached to a message for job {job_id} could not be read: {error}");
            let unattached = uris
                .into_iter()
                .map(|uri| UnattachedImage {
                    uri,
                    reason: format!("could not be read ({error})"),
                })
                .collect();
            (Vec::new(), unattached)
        }
    }
}

async fn job_project(orch: &Orchestrator, job_id: &str) -> Result<(String, String), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    db.query_opt(
        "SELECT p.id, p.key FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
        (job_id.to_string(),),
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "the job's project is unavailable".to_string())
}

// WHY: an answer over the relay's budget is refused whole, which would lose a message already
// recorded as delivered.
pub fn drop_images_beyond_the_relay(
    content: &str,
    reminders: &mut [String],
    images: &mut Vec<ImageBlock>,
) {
    let text: usize = relay_wire_len(content)
        + reminders
            .iter()
            .map(|text| relay_wire_len(text))
            .sum::<usize>()
        + RELAY_ENVELOPE_BYTES;
    let mut bytes = text + images.iter().map(|image| image.data.len()).sum::<usize>();
    while bytes > RELAY_RESPONSE_BYTE_BUDGET {
        let Some(dropped) = images.pop() else {
            return;
        };
        bytes -= dropped.data.len();
        let uri = dropped.uri.as_deref();
        let carrier = reminders
            .iter()
            .rposition(|text| uri.is_some_and(|uri| text.contains(uri)))
            .or(reminders.len().checked_sub(1));
        if let Some(carrier) = carrier {
            reminders[carrier].push_str(&format!(
                "\n\n{}",
                cairn_image_shape::not_shown_note(
                    "it is too large to send beside this result; read it in a call of its own",
                    uri,
                )
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_edit_after_the_images_were_prepared_takes_them_back() {
        use crate::messages::queued::{
            claim_tool_boundary_by_id_async, enqueue_idempotent_attributed,
            peek_tool_boundary_for_job_async, update_content, Delivery,
        };
        let db = cairn_core_base::storage::migrated_test_db("prepared-then-edited.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at)
               VALUES('job-a','p','running',1,1);",
        )
        .await
        .unwrap();
        let uri = "cairn://p/p/images/1";
        let source = cairn_db::operator_deliveries::OperatorSource {
            text: "look".into(),
            generated: format!("![Pasted image]({uri})"),
            attachment_uris: vec![uri.into()],
            comment_ranges: None,
        };
        let actor = cairn_common::identity::PrincipalRef::Machine {
            device_id: "fixture".into(),
        };
        enqueue_idempotent_attributed(
            &db,
            "job-a",
            &source.compose(),
            Delivery::Steer,
            "qm",
            &actor,
            Some(&source),
        )
        .unwrap();
        let peek = || async {
            peek_tool_boundary_for_job_async(&db, "job-a")
                .await
                .unwrap()
                .remove(0)
        };
        let before = peek().await;
        assert_eq!(before.attached_images(), [uri]);
        let mut pictures = Pictures::default();
        pictures.prepared.insert(
            before.id.clone(),
            Prepared {
                content: before.content.clone(),
                images: vec![ImageBlock::stored("image/png", "QQ==", uri)],
                notes: String::new(),
            },
        );

        assert!(update_content(&db, "qm", "never mind").unwrap());
        assert!(!claim_tool_boundary_by_id_async(&db, &before).await.unwrap());
        let after = peek().await;
        assert_eq!(pictures.notes_for(&after), Some(""));
        pictures.deliver(&after);
        assert!(pictures.take_delivered().is_empty());

        db.execute(
            "UPDATE queued_messages SET operator_source_payload = NULL WHERE id = 'qm'",
            (),
        )
        .await
        .unwrap();
        assert!(
            !claim_tool_boundary_by_id_async(&db, &after).await.unwrap(),
            "the same text under another record is not the message that was read"
        );
        assert!(claim_tool_boundary_by_id_async(&db, &peek().await)
            .await
            .unwrap());
    }

    #[test]
    fn an_image_the_relay_cannot_carry_is_named_instead_of_sent() {
        let block = |number: usize, bytes: usize| {
            ImageBlock::stored(
                "image/png",
                "A".repeat(bytes),
                format!("cairn://p/x/1/images/{number}"),
            )
        };
        let mut reminders = vec![
            "look ![Pasted image](cairn://p/x/1/images/1) ![Pasted image](cairn://p/x/1/images/2)"
                .to_string(),
            "another notice".to_string(),
        ];
        let mut images = vec![block(1, 1024), block(2, RELAY_RESPONSE_BYTE_BUDGET)];
        drop_images_beyond_the_relay("ok", &mut reminders, &mut images);
        assert_eq!(images, [block(1, 1024)]);
        assert!(
            reminders[0].contains("too large to send") && reminders[0].contains("images/2`"),
            "{reminders:?}"
        );
        assert_eq!(reminders[1], "another notice");
    }
}
