use std::collections::HashMap;

use cairn_db::turso::params;
use serde_json::Value;

use cairn_core_base::db::DbState;
use cairn_core_base::storage::{LocalDb, RowExt};

pub(crate) const RETIRED_ARC_NAME: &str = "arc";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IntentImportReport {
    pub intents: usize,
    pub questions: usize,
    pub errors: Vec<String>,
}

pub async fn import_arc_intents(db: &DbState) -> IntentImportReport {
    let mut report = IntentImportReport::default();
    for store in db.all_dbs().await {
        import_database(&store, &mut report).await;
    }
    report
}

#[derive(Debug, Clone, Default)]
struct ThreadArc {
    newest: Option<(Value, i64)>,
    questions: Option<(Vec<Value>, i64)>,
}

pub async fn import_database(db: &LocalDb, report: &mut IntentImportReport) {
    let rows = match db
        .query_all(
            "SELECT j.thread_id, a.data, a.updated_at FROM artifacts a
             JOIN jobs j ON j.id = a.job_id
             WHERE a.output_name = ?1 AND j.thread_id IS NOT NULL AND json_valid(a.data)
             ORDER BY j.thread_id, a.updated_at DESC, a.version DESC",
            params![RETIRED_ARC_NAME],
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            let message = format!("intent import could not read arcs: {error}");
            tracing::error!("{message}");
            report.errors.push(message);
            return;
        }
    };
    let mut arcs: HashMap<String, ThreadArc> = HashMap::new();
    let mut order: Vec<String> = Vec::new();
    for (thread_id, data, updated_at) in rows {
        let Ok(data) = serde_json::from_str::<Value>(&data) else {
            continue;
        };
        let arc = arcs.entry(thread_id.clone()).or_insert_with(|| {
            order.push(thread_id.clone());
            ThreadArc::default()
        });
        if arc.questions.is_none() {
            if let Some(questions) = data.get("open_questions").and_then(Value::as_array) {
                arc.questions = Some((questions.clone(), updated_at));
            }
        }
        if arc.newest.is_none() {
            arc.newest = Some((data, updated_at));
        }
    }
    for thread_id in order {
        if !cairn_core_base::threads::store::is_valid_thread_id(&thread_id) {
            tracing::warn!(thread = %thread_id, "intent import skipped a thread with an invalid id");
            continue;
        }
        // WHY: the marker that says a thread's questions were copied lives in its file, so once the
        // record is in the database every boot would copy them again.
        let path = cairn_core_base::threads::store::store_path(&thread_id);
        if !path.is_file() || store_imported(db, &thread_id).await {
            continue;
        }
        let arc = arcs.remove(&thread_id).unwrap_or_default();
        match import_thread(&thread_id, arc).await {
            Ok((intent, questions)) => {
                if intent || questions > 0 {
                    crate::orchestrator::wakes::conditions::notify_thread_db_written(
                        &thread_id,
                        &[],
                    );
                }
                report.intents += usize::from(intent);
                report.questions += questions;
            }
            Err(error) => {
                let message = format!("intent import failed for thread {thread_id}: {error}");
                tracing::error!("{message}");
                report.errors.push(message);
            }
        }
    }
}

async fn store_imported(db: &LocalDb, thread_id: &str) -> bool {
    let marker = db
        .query_opt_i64(
            "SELECT 1 FROM thread_store_imports WHERE thread_id = ?1",
            (thread_id.to_string(),),
        )
        .await;
    !matches!(marker, Ok(None))
}

async fn import_thread(thread_id: &str, arc: ThreadArc) -> Result<(bool, usize), String> {
    let intent = arc
        .newest
        .as_ref()
        .and_then(|(data, at)| arc_intent(data).map(|(current, working)| (current, working, *at)));
    let questions: Vec<(String, String, i64)> = arc
        .questions
        .map(|(questions, at)| {
            questions
                .iter()
                .filter_map(|question| {
                    let text = question
                        .get("question")
                        .and_then(Value::as_str)
                        .or_else(|| question.as_str())
                        .map(str::trim)
                        .filter(|text| !text.is_empty())?;
                    Some((text.to_string(), refs_json(question.get("provenance")), at))
                })
                .collect()
        })
        .unwrap_or_default();
    if intent.is_none() && questions.is_empty() {
        return Ok((false, 0));
    }
    let store = cairn_core_base::threads::store::open(thread_id).await?;
    store
        .write(move |conn| {
            let intent = intent.clone();
            let questions = questions.clone();
            Box::pin(async move {
                let mut wrote_intent = false;
                if let Some((current, working, at)) = intent {
                    wrote_intent = conn
                        .execute(
                            "UPDATE intent SET current_intent = ?1, working = ?2, updated_at = ?3
                             WHERE id = 1 AND updated_at IS NULL",
                            params![current, working, iso(at)],
                        )
                        .await?
                        > 0;
                }
                let mut copied = 0;
                if !questions.is_empty() {
                    let mut marker = conn
                        .query("SELECT 1 FROM _cairn_arc_imports WHERE id = 1", ())
                        .await?;
                    let marked = marker.next().await?.is_some();
                    drop(marker);
                    if !marked {
                        for (note, refs, at) in &questions {
                            conn.execute(
                                "INSERT INTO journal(ts, kind, note, refs) VALUES (?1, 'question', ?2, ?3)",
                                params![iso(*at), note.as_str(), refs.as_str()],
                            )
                            .await?;
                            copied += 1;
                        }
                        conn.execute(
                            "INSERT INTO _cairn_arc_imports(id, rulings_copied) VALUES (1, 0)",
                            (),
                        )
                        .await?;
                    }
                }
                Ok((wrote_intent, copied))
            })
        })
        .await
        .map_err(cairn_core_base::threads::store::sanitize_error)
}

#[doc(hidden)]
pub fn arc_intent(data: &Value) -> Option<(String, String)> {
    let text = |key: &str| {
        data.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default()
            .to_string()
    };
    let (current, working) = (text("current_intent"), text("working"));
    if !current.is_empty() || !working.is_empty() {
        return Some((current, working));
    }
    let free_form = ["content", "body"]
        .into_iter()
        .map(text)
        .find(|value| !value.is_empty())
        .or_else(|| {
            let mut rest = data.as_object()?.clone();
            rest.remove("rulings");
            rest.remove("open_questions");
            (!rest.is_empty()).then(|| Value::Object(rest).to_string())
        })?;
    Some((free_form, String::new()))
}

#[doc(hidden)]
pub fn refs_json(provenance: Option<&Value>) -> String {
    let refs: Vec<&str> = match provenance {
        Some(Value::Array(items)) => items.iter().filter_map(Value::as_str).collect(),
        Some(Value::String(uri)) if !uri.trim().is_empty() => vec![uri.as_str()],
        _ => Vec::new(),
    };
    serde_json::to_string(&refs).unwrap_or_else(|_| "[]".to_string())
}

fn iso(at: i64) -> String {
    chrono::DateTime::from_timestamp(at, 0)
        .map(|time| time.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| at.to_string())
}
