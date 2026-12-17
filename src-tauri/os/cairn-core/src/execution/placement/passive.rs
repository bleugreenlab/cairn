//! Queue application owns the obligation; attention owns proof of delivery.
use super::projection::Owner;
use crate::orchestrator::Orchestrator;
use cairn_attention::push::{self, QueuePlacementSummary};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;
use std::sync::Arc;

/// Resolve only an existing session. Passive completion must not create one or
/// wake a dormant owner. The obligation survives until its next session exists.
pub async fn recipient_for_owner(
    orch: &Orchestrator,
    owner_key: &str,
) -> Result<Option<(Arc<LocalDb>, String)>, String> {
    let owner: Owner = serde_json::from_str(owner_key).map_err(|e| e.to_string())?;
    let Some(thread_id) = owner.thread_id else {
        return Ok(None);
    };
    for db in orch.db.all_dbs().await {
        let thread_id = thread_id.clone();
        let project_id = owner.project_id.clone();
        let recipient = db
            .read(move |conn| {
                let thread_id = thread_id.clone();
                let project_id = project_id.clone();
                Box::pin(async move {
                    let mut rows = conn.query(
                    "SELECT 1 FROM threads WHERE id=?1 AND project_id=?2 AND status='active'",
                    params![thread_id.as_str(), project_id.as_str()],
                ).await?;
                    if rows.next().await?.is_none() {
                        return Ok(None);
                    }
                    cairn_attention::wakes::thread_session_conn(conn, &thread_id).await
                })
            })
            .await
            .map_err(|e| e.to_string())?;
        if let Some(recipient) = recipient {
            return Ok(Some((db, recipient)));
        }
    }
    Ok(None)
}

/// Render ranking facts without changing their existing space-separated form.
pub fn summary_text(summary: &serde_json::Value, notes: &[serde_json::Value]) -> String {
    let ranking = if let Some(items) = summary.get("items").and_then(|v| v.as_object()) {
        items
            .values()
            .filter_map(|v| {
                if let Some(text) = v.as_str() {
                    return Some(text.to_owned());
                }
                Some(format!(
                    "{}: queued {}",
                    v.get("reference")?.as_str()?,
                    v.get("position")?.as_u64()?
                ))
            })
            .collect::<Vec<_>>()
            .join(" ")
    } else {
        summary
            .get("ranking_text")
            .or_else(|| summary.get("text"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_owned()
    };
    std::iter::once(ranking.as_str())
        .chain(notes.iter().filter_map(|v| v.as_str()))
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Persist facts on the existing owner carrier; never create a session or wake.
/// The caller's transaction can commit the fact and its source evidence together.
pub async fn queue_note(
    conn: &TrackedConnection,
    owner: &Owner,
    note: &str,
    now: i64,
) -> DbResult<()> {
    if note.is_empty() {
        return Ok(());
    }
    let key = owner.key();
    let id = format!("rescore:{key}");
    let mut rows = conn
        .query(
            "SELECT payload FROM queue_placement_jobs WHERE id=?1",
            params![id.as_str()],
        )
        .await?;
    let mut payload: serde_json::Value = rows
        .next()
        .await?
        .map(|row| row.text(0))
        .transpose()?
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    drop(rows);
    let mut notes = payload
        .get("queue_notes")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    if notes.iter().any(|value| value.as_str() == Some(note)) {
        return Ok(());
    }
    notes.push(serde_json::Value::String(note.to_owned()));
    if notes.len() > 8 {
        notes.drain(..notes.len() - 8);
    }
    let mut summary = payload
        .get("queue_summary")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    if summary.get("items").is_none() && summary.get("ranking_text").is_none() {
        summary["ranking_text"] = summary
            .get("text")
            .cloned()
            .unwrap_or_else(|| serde_json::json!(""));
    }
    summary["text"] = serde_json::Value::String(summary_text(&summary, &notes));
    payload["queue_notes"] = serde_json::Value::Array(notes);
    payload["queue_summary"] = summary;
    conn.execute(
        "INSERT INTO queue_placement_jobs
         (id,project_id,owner_key,kind,state,summary_generation,created_at,updated_at,payload)
         VALUES(?1,?2,?3,'rescore','completed',1,?4,?4,?5)
         ON CONFLICT(id) DO UPDATE SET summary_generation=summary_generation+1,
         operational_payload_pruned_at=NULL,updated_at=?4,payload=?5",
        params![id, owner.project_id.as_str(), key, now, payload.to_string()],
    )
    .await?;
    Ok(())
}

const SUMMARY_PAGE_SIZE: i64 = 16;

type SummaryCarrier = (String, String, i64, i64);

async fn summary_page(db: &LocalDb, pending: bool) -> Result<Vec<SummaryCarrier>, String> {
    db.write(move |conn| {
        Box::pin(async move {
            let lane = if pending { "pending" } else { "reconcile" };
            let mut cursor_rows = conn
                .query(
                    "SELECT after_id FROM queue_summary_cursors WHERE lane=?1",
                    params![lane],
                )
                .await?;
            let cursor = match cursor_rows.next().await? {
                Some(row) => row.text(0)?,
                None => String::new(),
            };
            drop(cursor_rows);
            let predicate = if pending {
                " AND summary_delivered_generation < summary_generation"
            } else {
                ""
            };
            let sql = format!(
                "SELECT id, owner_key, summary_generation, summary_delivered_generation
            FROM queue_placement_jobs WHERE kind='rescore' AND summary_generation > 0
            {predicate} AND id > ?1 ORDER BY id LIMIT ?2"
            );
            let mut rows = conn.query(&sql, params![cursor, SUMMARY_PAGE_SIZE]).await?;
            let mut result = Vec::new();
            while let Some(row) = rows.next().await? {
                result.push((row.text(0)?, row.text(1)?, row.i64(2)?, row.i64(3)?));
            }
            drop(rows);
            let after = result.last().map(|row| row.0.as_str()).unwrap_or("");
            conn.execute(
                "INSERT INTO queue_summary_cursors(lane,after_id) VALUES(?1,?2)
            ON CONFLICT(lane) DO UPDATE SET after_id=excluded.after_id",
                params![lane, after],
            )
            .await?;
            Ok(result)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

/// Call after application, on recovery/sweep, and before rebuilding a seed.
/// Application atomically increments a single owner carrier row's
/// summary_generation and merges payload.queue_summary = {"text":"..."}.
/// Delivered generation is only a projection of the reversible carrying receipt.
/// Even fully acknowledged carriers must be reconciled: failed handoffs can
/// reverse that receipt after its projection was written. Enumeration uses only
/// the partial covering carrier index; payload is fetched separately by identity.
pub async fn publish_pending_summaries(orch: &Orchestrator) -> Result<usize, String> {
    // Independent cursors reserve capacity for pending work without starving
    // receipt reversals on acknowledged carriers. Advance before external I/O:
    // a missing session or failing destination cannot monopolize a page.
    let mut summaries = summary_page(&orch.db.local, true).await?;
    for row in summary_page(&orch.db.local, false).await? {
        if !summaries.iter().any(|pending| pending.0 == row.0) {
            summaries.push(row);
        }
    }
    publish_summaries(orch, summaries).await
}

/// Targeted seed publication cannot wait for a fleet reconciliation page.
pub async fn publish_summary_for_owner(
    orch: &Orchestrator,
    owner: &Owner,
) -> Result<usize, String> {
    let id = format!("rescore:{}", owner.key());
    let summaries = orch
        .db
        .local
        .query_all(
            "SELECT id,owner_key,summary_generation,summary_delivered_generation
         FROM queue_placement_jobs WHERE id=?1 AND summary_generation > 0",
            params![id],
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?, row.i64(3)?)),
        )
        .await
        .map_err(|e| e.to_string())?;
    publish_summaries(orch, summaries).await
}

/// Derive novelty from reversible carrying receipts, never from a generation
/// projection: an unrelated note can advance that generation.
async fn delivered_placements(
    db: &LocalDb,
    recipient: &str,
    owner_key: &str,
    carrier: &serde_json::Value,
    execution_ids: &std::collections::BTreeSet<String>,
) -> Result<std::collections::BTreeMap<String, usize>, String> {
    if execution_ids.is_empty() {
        return Ok(Default::default());
    }
    let recipient = recipient.to_owned();
    let key = format!("{}{}", push::QUEUE_PLACEMENT_PREFIX, owner_key);
    let carrier = carrier.clone();
    let execution_ids = execution_ids.clone();
    db.read(move |conn| {
        let (recipient, key, carrier, execution_ids) = (
            recipient.clone(),
            key.clone(),
            carrier.clone(),
            execution_ids.clone(),
        );
        Box::pin(async move {
            let mut remaining = execution_ids;
            let mut delivered = std::collections::BTreeMap::new();
            let mut rows = conn
                .query(
                    "SELECT content_ref FROM attention_pushes WHERE recipient=?1 AND key=?2
                 AND delivered_event_id IS NOT NULL ORDER BY created_at DESC, rowid DESC",
                    params![recipient, key],
                )
                .await?;
            while !remaining.is_empty() {
                let Some(row) = rows.next().await? else {
                    break;
                };
                let Ok(previous) = serde_json::from_str::<QueuePlacementSummary>(&row.text(0)?)
                else {
                    continue;
                };
                for (id, placement) in previous.placements {
                    if remaining.remove(&id) {
                        delivered.insert(id, placement.position);
                    }
                }
                // Historic bundles have execution-keyed prose only on their carrier.
                // Match exact sentences, rather than guessing identity from a title.
                if let Some(items) = carrier.get("items").and_then(|v| v.as_object()) {
                    for (id, value) in items {
                        if !remaining.contains(id) {
                            continue;
                        }
                        let Some(sentence) = value.as_str() else {
                            continue;
                        };
                        if !previous.text.contains(sentence) {
                            continue;
                        }
                        if let Some(position) = sentence
                            .rsplit_once(": queued ")
                            .and_then(|(_, n)| n.trim_end_matches('.').parse::<usize>().ok())
                        {
                            remaining.remove(id);
                            delivered.insert(id.clone(), position);
                        }
                    }
                }
            }
            Ok(delivered)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn publish_summaries(
    orch: &Orchestrator,
    summaries: Vec<SummaryCarrier>,
) -> Result<usize, String> {
    let mut published = 0;
    let mut queue = None;
    let mut references = std::collections::BTreeMap::new();
    for (job_id, owner_key, generation, _delivered_generation) in summaries {
        // A newer application may commit between enumeration and this lookup.
        // Its payload must never be published under the older generation.
        let Some(payload) = orch
            .db
            .local
            .query_opt_text(
                "SELECT payload FROM queue_placement_jobs WHERE id=?1 AND summary_generation=?2",
                params![job_id.as_str(), generation],
            )
            .await
            .map_err(|e| e.to_string())?
        else {
            continue;
        };
        let payload: serde_json::Value =
            serde_json::from_str(&payload).map_err(|e| e.to_string())?;
        let Some(summary) = payload.get("queue_summary") else {
            continue;
        };
        let notes = payload
            .get("queue_notes")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let Some((db, recipient)) = recipient_for_owner(orch, &owner_key).await? else {
            continue;
        };
        let mut placements = std::collections::BTreeMap::new();
        if let Some(items) = summary
            .get("items")
            .and_then(|v| v.as_object())
            .filter(|items| !items.is_empty())
        {
            // Keep the queue reconciliation future out of callers' launch stacks.
            let queue = match &queue {
                Some(queue) => queue,
                None => queue.insert(Box::pin(crate::execution::queue::read(orch)).await?),
            };
            for id in items.keys() {
                let Some(item) = queue.items.iter().find(|item| &item.execution_id == id) else {
                    continue;
                };
                let Some(position) = item.in_line() else {
                    continue;
                };
                if !references.contains_key(&item.issue_id) {
                    let mut reference = None;
                    for source in orch.db.all_dbs().await {
                        reference = source.query_opt_text(
                            "SELECT p.key || '/' || i.number FROM issues i JOIN projects p ON p.id=i.project_id WHERE i.id=?1",
                            params![item.issue_id.as_str()],
                        ).await.map_err(|e| e.to_string())?;
                        if reference.is_some() {
                            break;
                        }
                    }
                    references.insert(item.issue_id.clone(), reference);
                }
                if let Some(reference) = references.get(&item.issue_id).and_then(|v| v.clone()) {
                    placements.insert(
                        id.clone(),
                        push::QueuePlacement {
                            reference,
                            position,
                        },
                    );
                }
            }
        }
        let delivered = if placements.is_empty() {
            Default::default()
        } else {
            delivered_placements(
                &db,
                &recipient,
                &owner_key,
                summary,
                &placements.keys().cloned().collect(),
            )
            .await?
        };
        // Retire absent memberships on the carrier too, so a later session or
        // unrelated note cannot resurrect their old placement.
        let mut retained = summary.clone();
        if let Some(items) = retained.get_mut("items").and_then(|v| v.as_object_mut()) {
            items.retain(|id, _| placements.contains_key(id));
        }
        retained["text"] = serde_json::Value::String(summary_text(&retained, &notes));
        if retained != *summary {
            orch.db.local.execute(
                "UPDATE queue_placement_jobs SET payload=json_set(payload,'$.queue_summary',json(?1))
                 WHERE id=?2 AND summary_generation=?3",
                params![retained.to_string(), job_id.as_str(), generation],
            ).await.map_err(|e| e.to_string())?;
        }
        placements.retain(|id, placement| delivered.get(id) != Some(&placement.position));
        let summary = QueuePlacementSummary {
            job_id: job_id.clone(),
            generation,
            text: notes
                .iter()
                .filter_map(|v| v.as_str())
                .collect::<Vec<_>>()
                .join("\n"),
            placements,
        };
        let (created, delivered) = crate::orchestrator::attention_delivery::publish_queue_summary(
            &db, &recipient, &owner_key, &summary,
        )
        .await?;
        published += usize::from(created);
        let acknowledged = if delivered { generation } else { 0 };
        orch.db
            .local
            .write(move |conn| {
                let job_id = job_id.clone();
                Box::pin(async move {
                    conn.execute(
                        "UPDATE queue_placement_jobs SET summary_delivered_generation=?1
                     WHERE id=?2 AND summary_generation=?3",
                        params![acknowledged, job_id, generation],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(published)
}

/// Read the already published obligation without consuming it.
pub async fn pending_summary_for_owner(
    orch: &Orchestrator,
    owner_key: &str,
) -> Result<Option<String>, String> {
    let Some((db, recipient)) = recipient_for_owner(orch, owner_key).await? else {
        return Ok(None);
    };
    let text = push::pending_queue_placement_text(&db, &recipient)
        .await
        .map_err(|e| e.to_string())?;
    Ok((!text.is_empty()).then_some(text))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn placement_receipts_survive_reopen_and_changed_position_is_novel_once() {
        use crate::orchestrator::attention_delivery::testing::seed;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("novelty.db");
        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        seed(&db, "active", None, None).await;
        let carrier = serde_json::json!({"items":{"exec-1":"Old title: queued 3."}});
        let execution_ids = ["exec-1".to_owned()].into();
        let summary = QueuePlacementSummary {
            job_id: "rescore:owner".into(),
            generation: 1,
            placements: Default::default(),
            text: "Old title: queued 3.".into(),
        };
        crate::orchestrator::attention_delivery::publish_queue_summary(
            &db, "watcher", "owner", &summary,
        )
        .await
        .unwrap();
        db.execute_script(
            "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at)
             VALUES('carry-old','run-1',1,1,'attention:briefing','{}',1);
             UPDATE attention_pushes SET delivered_event_id='carry-old' WHERE recipient='watcher';",
        )
        .await
        .unwrap();
        drop(db);
        let db = LocalDb::open(&path).await.unwrap();
        let delivered = delivered_placements(&db, "watcher", "owner", &carrier, &execution_ids)
            .await
            .unwrap();
        assert_eq!(delivered.get("exec-1"), Some(&3));
        assert_ne!(delivered.get("exec-1"), Some(&2));
        let summary = QueuePlacementSummary {
            job_id: "rescore:owner".into(),
            generation: 2,
            placements: [(
                "exec-1".into(),
                push::QueuePlacement {
                    reference: "proj/2".into(),
                    position: 2,
                },
            )]
            .into(),
            text: String::new(),
        };
        assert_eq!(summary.render_text(), "proj/2: queued 2");
        crate::orchestrator::attention_delivery::publish_queue_summary(
            &db, "watcher", "owner", &summary,
        )
        .await
        .unwrap();
        db.execute_script(
            "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at)
             VALUES('carry-new','run-1',2,2,'attention:briefing','{}',2);
             UPDATE attention_pushes SET delivered_event_id='carry-new' WHERE delivered_event_id IS NULL;"
        ).await.unwrap();
        assert_eq!(
            delivered_placements(&db, "watcher", "owner", &carrier, &execution_ids)
                .await
                .unwrap()
                .get("exec-1"),
            Some(&2)
        );
        push::revert_delivery(&db, "carry-new").await.unwrap();
        assert_eq!(
            delivered_placements(&db, "watcher", "owner", &carrier, &execution_ids)
                .await
                .unwrap()
                .get("exec-1"),
            Some(&3)
        );
    }

    #[tokio::test]
    async fn notes_are_bounded_preserve_ranking_and_do_not_schedule_work() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(&temp.path().join("notes.db"))
            .await
            .unwrap();
        let owner = Owner {
            project_id: "p".into(),
            thread_id: Some("t".into()),
        };
        let key = owner.key();
        let id = format!("rescore:{key}");
        db.execute("INSERT INTO queue_placement_jobs(id,owner_key,kind,state,payload) VALUES(?1,?2,'rescore','completed',?3)",
            params![id.as_str(),key,serde_json::json!({"queue_summary":{"items":{"a":"A: queued 2."},"text":"A: queued 2."},"other":true}).to_string()]).await.unwrap();
        db.write(move |conn| {
            let owner = owner.clone();
            Box::pin(async move {
                for n in 0..10 {
                    queue_note(conn, &owner, &format!("note {n}"), n).await?;
                }
                queue_note(conn, &owner, "note 9", 11).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let payload = db.query_opt_text("SELECT payload FROM queue_placement_jobs WHERE id=?1 AND state='completed' AND summary_generation=10 AND generation=0",params![id]).await.unwrap().unwrap();
        let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(payload["queue_notes"].as_array().unwrap().len(), 8);
        assert_eq!(payload["queue_notes"][0], "note 2");
        assert_eq!(payload["other"], true);
        assert_eq!(
            payload["queue_summary"]["text"],
            "A: queued 2.\nnote 2\nnote 3\nnote 4\nnote 5\nnote 6\nnote 7\nnote 8\nnote 9"
        );
        assert!(super::super::store::due(&db, 100, 10)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn pages_are_bounded_fair_and_resume_after_reopen() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("summary-pages.db");
        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        db.write(|conn| Box::pin(async move {
            for at in 0..40 {
                let id = format!("rescore:{at:03}");
                conn.execute(
                    "INSERT INTO queue_placement_jobs(id,owner_key,kind,summary_generation,summary_delivered_generation)
                     VALUES(?1,?1,'rescore',1,?2)",
                    params![id, if at < 20 { 0 } else { 1 }],
                ).await?;
            }
            Ok(())
        })).await.unwrap();
        let first = summary_page(&db, true).await.unwrap();
        assert_eq!(first.len(), 16);
        assert_eq!(first[0].0, "rescore:000");
        drop(db);
        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        let second = summary_page(&db, true).await.unwrap();
        assert_eq!(second.len(), 4);
        assert_eq!(second[0].0, "rescore:016");
        assert!(summary_page(&db, true).await.unwrap().is_empty());
        assert_eq!(summary_page(&db, true).await.unwrap()[0].0, "rescore:000");
        let mut all = Vec::new();
        for _ in 0..3 {
            all.extend(summary_page(&db, false).await.unwrap());
        }
        assert_eq!(all.len(), 40);
        assert_eq!(
            all.last().unwrap().0,
            "rescore:039",
            "acknowledged carriers are revisited independently of pending backlog"
        );
        assert!(summary_page(&db, false).await.unwrap().is_empty());
        assert_eq!(summary_page(&db, false).await.unwrap()[0].0, "rescore:000");
    }
}
