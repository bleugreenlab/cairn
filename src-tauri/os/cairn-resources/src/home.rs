use super::common::{lookup_project_by_key, read_resource};
use cairn_common::query::QueryParam;
use cairn_core_base::storage::events::columns::PROSE_SHAPE;
use cairn_core_base::storage::events::history::{EventFilter, HistoryReader, HotRow};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_core_base::{resource_support::paging::ReadLimits, storage::sql_limit};
use serde::Serialize;
use std::collections::HashMap;
const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 200;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HomeEntry {
    pub at: i64,
    pub id: String,
    pub kind: String,
    pub author: String,
    pub target: Option<String>,
    pub body: String,
    pub source: String,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HomePayload {
    pub project: String,
    pub entries: Vec<HomeEntry>,
    pub next_cursor: Option<String>,
}

pub(crate) async fn read_project_home(
    db: &LocalDb,
    key: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    let query = match parse_params(params, limits) {
        Ok(v) => v,
        Err(e) => return Err(e),
    };
    let (requested_key, limit, before, json) =
        (key.to_owned(), query.limit, query.before, query.json);
    let candidates = match read_resource(db, move |conn| {
        Box::pin(async move {
            let project = lookup_project_by_key(conn, &requested_key).await?;
            home_candidates(conn, &project.project_id, &requested_key, limit, before)
                .await
                .map_err(|e| format!("Failed to read project home: {e}"))
        })
    })
    .await
    {
        Ok(v) => v,
        Err(e) => return Err(e),
    };
    let payload = match hydrate_home_candidates(db, key, limit, candidates).await {
        Ok(v) => v,
        Err(e) => return Err(format!("Failed to read project home: {e}")),
    };
    if json {
        serde_json::to_string(&payload).map_err(|e| format!("Failed to render project home: {e}"))
    } else {
        Ok(render(&payload))
    }
}
struct HomeQuery {
    limit: Option<usize>,
    before: Option<(i64, String)>,
    json: bool,
}

fn parse_params(params: &[QueryParam], limits: ReadLimits) -> Result<HomeQuery, String> {
    let (mut limit, mut before, mut json) = (None, None, false);
    for p in params {
        match p.key.as_str() {
            "limit" => {
                let requested: usize = p
                    .value
                    .parse()
                    .map_err(|_| "Home limit must be an integer.")?;
                match limits {
                    ReadLimits::Paged if !(1..=MAX_LIMIT).contains(&requested) => {
                        return Err(format!("Home limit must be between 1 and {MAX_LIMIT}."));
                    }
                    ReadLimits::Whole if requested == 0 => {
                        return Err("Home limit must be a positive integer.".into());
                    }
                    _ => limit = Some(requested),
                }
            }
            "before" => {
                let (at, id) = p
                    .value
                    .split_once(':')
                    .ok_or("Home cursor must be EPOCH:ID.")?;
                before = Some((
                    at.parse()
                        .map_err(|_| "Home cursor epoch must be an integer.")?,
                    id.into(),
                ));
            }
            "format" if p.value == "json" => json = true,
            "format" => return Err("Home format must be json.".into()),
            key => return Err(format!("Unsupported project home query parameter: {key}")),
        }
    }
    Ok(HomeQuery {
        limit: limits.limit(limit, DEFAULT_LIMIT, None),
        before,
        json,
    })
}
pub async fn query_project_home(
    db: &LocalDb,
    project_id: &str,
    key: &str,
    limit: usize,
    before: Option<(i64, String)>,
) -> cairn_db::storage::DbResult<HomePayload> {
    let project_id = project_id.to_owned();
    let requested_key = key.to_owned();
    let candidates = db
        .read(move |conn| {
            Box::pin(async move {
                home_candidates(conn, &project_id, &requested_key, Some(limit), before).await
            })
        })
        .await?;
    hydrate_home_candidates(db, key, Some(limit), candidates).await
}

async fn hydrate_home_candidates(
    db: &LocalDb,
    key: &str,
    limit: Option<usize>,
    candidates: Vec<HomeCandidate>,
) -> cairn_db::storage::DbResult<HomePayload> {
    let mut selected = Vec::with_capacity(candidates.len());
    let mut hot_rows = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let is_event = candidate.event.is_some();
        if let Some(row) = candidate.event {
            hot_rows.push(row);
        }
        selected.push((candidate.entry, is_event));
    }
    // WHY: the database read is closed before reconstruction or archive access.
    let mut bodies: HashMap<_, _> = HistoryReader::new(db)
        .hydrate_selected_hot_rows(hot_rows, EventFilter::default())
        .await?
        .into_iter()
        .map(|row| (row.event.id, row.event.data))
        .collect();
    let mut entries = Vec::with_capacity(selected.len());
    for (mut entry, is_event) in selected {
        let data = if is_event {
            let Some(body) = bodies.remove(&entry.id) else {
                continue;
            };
            body
        } else {
            entry.body
        };
        let Some(body) = home_entry_body(data) else {
            continue;
        };
        entry.body = body;
        entries.push(entry);
    }
    let next_cursor = limit
        .is_some_and(|limit| entries.len() == limit)
        .then(|| entries.last().map(|e| format!("{}:{}", e.at, e.id)))
        .flatten();
    Ok(HomePayload {
        project: key.into(),
        entries,
        next_cursor,
    })
}

struct HomeCandidate {
    entry: HomeEntry,
    event: Option<HotRow>,
}

async fn home_candidates(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    key: &str,
    limit: Option<usize>,
    before: Option<(i64, String)>,
) -> cairn_db::storage::DbResult<Vec<HomeCandidate>> {
    let (at, id) = before
        .map(|(a, i)| (Some(a), Some(i)))
        .unwrap_or((None, None));
    let mut rows = conn
        .query(
            &home_sql(),
            cairn_db::turso::params![project_id, at, id, sql_limit(limit)],
        )
        .await?;
    let mut candidates = Vec::new();
    let mut turns = Vec::new();
    while let Some(r) = rows.next().await? {
        turns.push(match (r.opt_text(9)?, r.opt_text(10)?, r.opt_i64(11)?) {
            (Some(job), Some(session), Some(sequence)) => Some((job, session, sequence)),
            _ => None,
        });
        let kind = r.text(2)?;
        let source = r.opt_text(6)?.map_or_else(
            || cairn_uri::build_project_uri(key),
            |path| thread_uri(key, &path),
        );
        candidates.push(HomeCandidate {
            entry: HomeEntry {
                at: r.i64(0)?,
                id: r.text(1)?,
                author: r.opt_text(3)?.unwrap_or_else(|| source.clone()),
                target: r.opt_text(4)?.map(|path| thread_uri(key, &path)),
                body: r.opt_text(5)?.unwrap_or_default(),
                source: format!(
                    "{source}/{}",
                    if kind == "say" { "chat" } else { "messages" }
                ),
                kind,
            },
            event: r
                .opt_text(7)?
                .map(|_| HotRow::from_row_at(&r, 12))
                .transpose()?,
        });
    }
    drop(rows);
    let mut numbers: HashMap<String, cairn_db::storage::address_lookup::JobTurnNumbers> =
        HashMap::new();
    for (candidate, turn) in candidates.iter_mut().zip(turns) {
        let Some((job, session, sequence)) = turn else {
            continue;
        };
        if !numbers.contains_key(&job) {
            let loaded = cairn_db::storage::address_lookup::job_turn_numbers(conn, &job).await?;
            numbers.insert(job.clone(), loaded);
        }
        if let Some(number) = numbers[&job].number(&session, sequence) {
            candidate.entry.source = format!("{}/turn/{number}", candidate.entry.source);
        }
    }
    Ok(candidates)
}

fn thread_uri(key: &str, path: &str) -> String {
    let home = match path.split_once('/') {
        Some((parent, name)) => cairn_uri::ThreadHome::nested(parent, name),
        None => cairn_uri::ThreadHome::top(path),
    };
    cairn_uri::build_thread_uri(key, &home)
}

fn home_entry_body(body: String) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|value| {
            value
                .get("content")
                .and_then(|content| content.as_str())
                .map(str::to_owned)
        })
        .or(Some(body))
        .filter(|body| !body.trim().is_empty())
}

fn home_sql() -> String {
    let prose = PROSE_SHAPE;
    let hot_columns = HotRow::columns(Some("e"));
    let thread_path = "COALESCE(parent.name||'/','')||t.name";
    format!(
        r#"
WITH thread_jobs AS (
 SELECT j.id job_id,{thread_path} thread_path FROM threads t
 LEFT JOIN threads parent ON parent.id=t.parent_thread_id
 JOIN jobs j ON j.thread_id=t.id AND j.parent_job_id IS NULL AND j.uri_segment='thread'
 WHERE t.project_id=?1
), thread_runs AS (
 SELECT r.id run_id,tj.thread_path thread_path,tj.job_id job_id FROM thread_jobs tj
 JOIN runs r ON r.job_id=tj.job_id
), home_entries AS (
 SELECT * FROM (
  SELECT pick.at at,pick.id id,'say' kind,NULL author,NULL target,
  tr.thread_path source,pick.run_id run_id,pick.event_rowid event_rowid,
  tr.job_id job_id,pick.session_id session_id,pick.seq seq
  FROM (
   SELECT e.created_at at,e.id id,e.run_id run_id,tu.session_id session_id,tu.sequence seq,e.rowid event_rowid
   FROM thread_runs tr
   CROSS JOIN events e INDEXED BY idx_events_home_prose ON e.run_id=tr.run_id AND e.event_type='assistant'
   JOIN turns tu ON tu.id=e.turn_id
   WHERE {prose}
   AND (?2 IS NULL OR e.created_at<?2 OR (e.created_at=?2 AND e.id<?3))
   ORDER BY e.created_at DESC,e.id DESC LIMIT ?4
  ) pick
  JOIN thread_runs tr ON tr.run_id=pick.run_id
  ORDER BY pick.at DESC,pick.id DESC LIMIT ?4
 )
 UNION ALL
 SELECT * FROM (
  SELECT pick.at,pick.id,'say','operator',NULL,
  tr.thread_path,pick.run_id,pick.event_rowid,
  tr.job_id,pick.session_id,pick.seq
  FROM (
   SELECT e.created_at at,e.id id,e.run_id run_id,tu.session_id session_id,tu.sequence seq,e.rowid event_rowid
   FROM thread_runs tr
   CROSS JOIN events e INDEXED BY idx_events_home_prose ON e.run_id=tr.run_id AND e.event_type='user'
   JOIN turns tu ON tu.id=e.turn_id AND tu.start_reason IN ('initial','follow_up')
   WHERE {prose}
   AND NOT EXISTS(SELECT 1 FROM attention_pushes ap WHERE ap.delivered_event_id=e.id)
   AND (?2 IS NULL OR e.created_at<?2 OR (e.created_at=?2 AND e.id<?3))
   ORDER BY e.created_at DESC,e.id DESC LIMIT ?4
  ) pick
  JOIN thread_runs tr ON tr.run_id=pick.run_id
  ORDER BY pick.at DESC,pick.id DESC LIMIT ?4
 )
 UNION ALL
 SELECT * FROM (
  SELECT pick.at,pick.id,'message',m.sender_name,
  pick.recipient_thread,
  COALESCE(sender.thread_path,pick.recipient_thread),NULL,NULL,NULL,NULL,NULL
  FROM (
   SELECT m.created_at at,m.id id,
   (SELECT tj.thread_path FROM message_recipients mr
     JOIN thread_jobs tj ON tj.job_id=mr.recipient_job_id
     WHERE mr.message_id=m.id ORDER BY mr.position LIMIT 1) recipient_thread
   FROM messages m
   LEFT JOIN thread_runs sender ON sender.run_id=m.sender_run_id
   WHERE m.channel_type='direct'
   AND (sender.run_id IS NOT NULL OR EXISTS(SELECT 1 FROM message_recipients mr
     JOIN thread_jobs tj ON tj.job_id=mr.recipient_job_id WHERE mr.message_id=m.id))
   AND (?2 IS NULL OR m.created_at<?2 OR (m.created_at=?2 AND m.id<?3))
   ORDER BY m.created_at DESC,m.id DESC LIMIT ?4
  ) pick
  JOIN messages m ON m.id=pick.id
  LEFT JOIN thread_runs sender ON sender.run_id=m.sender_run_id
  ORDER BY pick.at DESC,pick.id DESC LIMIT ?4
 )
 UNION ALL
 SELECT * FROM (
  SELECT pick.at,pick.id,'message',m.sender_name,{thread_path},{thread_path},NULL,NULL,NULL,NULL,NULL
  FROM (
   SELECT m.created_at at,m.id id FROM messages m
   JOIN threads t ON t.id=m.channel_id AND t.project_id=?1
   WHERE m.channel_type='thread'
   AND (?2 IS NULL OR m.created_at<?2 OR (m.created_at=?2 AND m.id<?3))
   ORDER BY m.created_at DESC,m.id DESC LIMIT ?4
  ) pick
  JOIN messages m ON m.id=pick.id
  JOIN threads t ON t.id=m.channel_id
  LEFT JOIN threads parent ON parent.id=t.parent_thread_id
  ORDER BY pick.at DESC,pick.id DESC LIMIT ?4
 )
 UNION ALL
 SELECT * FROM (
  SELECT pick.at,pick.id,'message',m.sender_name,NULL,NULL,NULL,NULL,NULL,NULL,NULL
  FROM (
   SELECT m.created_at at,m.id id FROM messages m INDEXED BY idx_messages_channel
   WHERE m.channel_type='project' AND m.channel_id=?1 AND trim(m.content)!=''
   AND (?2 IS NULL OR m.created_at<?2 OR (m.created_at=?2 AND m.id<?3))
   ORDER BY m.created_at DESC,m.id DESC LIMIT ?4
  ) pick
  JOIN messages m ON m.id=pick.id
  ORDER BY pick.at DESC,pick.id DESC LIMIT ?4
 )
), selected_keys AS (
 SELECT * FROM home_entries ORDER BY at DESC,id DESC LIMIT ?4
)
SELECT pick.at,pick.id,pick.kind,pick.author,pick.target,m.content,pick.source,
       pick.run_id,pick.event_rowid,pick.job_id,pick.session_id,pick.seq,{hot_columns}
FROM selected_keys pick
LEFT JOIN events e ON e.rowid=pick.event_rowid
LEFT JOIN messages m ON pick.event_rowid IS NULL AND m.id=pick.id
ORDER BY pick.at DESC,pick.id DESC"#
    )
}
fn render(p: &HomePayload) -> String {
    let mut out = format!("# {} home\n\n", p.project);
    for e in p.entries.iter().rev() {
        let t = e
            .target
            .as_ref()
            .map(|v| format!(" → {v}"))
            .unwrap_or_default();
        out.push_str(&format!(
            "## {}{} · {}\n\n{}\n\nSource: {}\n\n",
            e.author, t, e.at, e.body, e.source
        ));
    }
    out
}
#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::migrated_test_db;

    #[tokio::test]
    async fn project_messages_are_scoped_and_paginate_with_thread_entries() {
        let db = migrated_test_db("home-project-messages.db").await;
        seed_project_with_thread(&db).await;
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('q','default','Other','other','/tmp/other',1,1);
             INSERT INTO messages(id,channel_type,channel_id,sender_name,content,created_at)
             VALUES ('pm30','project','p','operator','project newest',30),
                    ('pm25','project','p','teammate','project equal timestamp',25),
                    ('pm20','project','p','operator','project older',20),
                    ('tm25','thread','t','general','thread equal timestamp',25),
                    ('foreign','project','q','operator','other project',100),
                    ('wrong-kind','issue','p','operator','not a project channel',90),
                    ('blank','project','p','operator','   ',80);",
        )
        .await
        .unwrap();
        let page = |before: Option<(i64, String)>| {
            let db = &db;
            async move {
                query_project_home(db, "p", "proj", 2, before)
                    .await
                    .unwrap()
            }
        };
        let first = page(None).await;
        assert_eq!(
            first
                .entries
                .iter()
                .map(|e| e.id.as_str())
                .collect::<Vec<_>>(),
            vec!["pm30", "tm25"]
        );
        let message = &first.entries[0];
        assert_eq!(message.kind, "message");
        assert_eq!(message.author, "operator");
        assert_eq!(message.body, "project newest");
        assert_eq!(message.source, "cairn://p/proj/messages");
        assert_eq!(message.target, None);
        let (at, id) = first.next_cursor.as_ref().unwrap().split_once(':').unwrap();
        let second = page(Some((at.parse().unwrap(), id.to_string()))).await;
        assert_eq!(
            second
                .entries
                .iter()
                .map(|e| e.id.as_str())
                .collect::<Vec<_>>(),
            vec!["pm25", "pm20"]
        );
        let (at, id) = second
            .next_cursor
            .as_ref()
            .unwrap()
            .split_once(':')
            .unwrap();
        assert!(page(Some((at.parse().unwrap(), id.to_string())))
            .await
            .entries
            .is_empty());
    }

    #[tokio::test]
    async fn includes_live_and_archived_transcript_prose_once() {
        let db = migrated_test_db("home-archived-transcript.db").await;
        let archived = serde_json::json!({"content":"archived assistant"}).to_string();
        let blob = cairn_core_base::storage::compress(archived.as_bytes()).unwrap();
        db.write(move |conn| {
            let blob = blob.clone();
            Box::pin(async move {
            for sql in [
                "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','default','Project','proj','/tmp/proj',1,1)",
                "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES ('t','p','general',1,1)",
                "INSERT INTO jobs(id,project_id,thread_id,status,uri_segment,created_at,updated_at) VALUES ('j','p','t','complete','thread',1,1)",
                "INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES ('r','j','exited',1,1)",
                "INSERT INTO turns(id,session_id,run_id,sequence,start_reason,created_at,updated_at) VALUES ('ta','s','r',1,'initial',1,1),('tu','s','r',2,'follow_up',2,2)",
                "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at,turn_id) VALUES ('live','r',2,2,'user','{\"content\":\"live operator\"}',2,'tu')",
            ] {
                conn.execute(sql, ()).await?;
            }
            conn.execute(
                "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at,turn_id,storage_mode,data_blob,codec) VALUES ('archived','r',1,1,'assistant','{\"archived\":\"zstd\"}',1,'ta','zstd',?1,'zstd_v1')",
                (blob,),
            ).await?;
            Ok(())
        })}).await.unwrap();

        let statements = db.read_statement_count();
        let checkouts = db.read_checkout_count();
        let payload = query_project_home(&db, "p", "proj", 20, None)
            .await
            .unwrap();
        assert_eq!(db.read_statement_count() - statements, 2);
        assert_eq!(db.read_checkout_count() - checkouts, 1);

        assert_eq!(
            payload
                .entries
                .iter()
                .filter(|e| e.body == "archived assistant")
                .count(),
            1
        );
        assert_eq!(
            payload
                .entries
                .iter()
                .filter(|e| e.body == "live operator")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn hot_candidate_hydration_stays_one_statement_and_checkout_up_to_512() {
        use cairn_db::storage::history_pack::testing::{publish_for_test, seed_fixture_execution};

        let db = migrated_test_db("home-hot-read-count").await;
        seed_fixture_execution(&db, "home-hot-read-count").await;
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES ('t','p','general',1,1);
             UPDATE jobs SET thread_id='t',uri_segment='thread' WHERE id='job-1';
             UPDATE turns SET start_reason='initial';",
        ).await.unwrap();
        db.write(|conn| {
            Box::pin(async move {
                for i in 0..512 {
                    let run = if i % 2 == 0 { "run-1" } else { "run-2" };
                    let turn = if i % 2 == 0 { "turn-1" } else { "turn-2" };
                    let kind = if i % 2 == 0 { "assistant" } else { "user" };
                    conn.execute(
                        "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at,turn_id)
                         VALUES (?1,?2,?3,?4,?5,?6,?4,?7)",
                        cairn_db::turso::params![
                            format!("home-count-{i}"), run, 100 + i, 1_000 + i, kind,
                            format!(r#"{{"content":"entry {i}"}}"#), turn,
                        ],
                    ).await?;
                }
                Ok(())
            })
        }).await.unwrap();

        for catalogued in [false, true] {
            if catalogued {
                publish_for_test(&db, "exec-1").await;
            }
            for limit in [1, 512] {
                let statements = db.read_statement_count();
                let checkouts = db.read_checkout_count();
                let transactions = db.read_transaction_count();
                let page = query_project_home(&db, "p", "proj", limit, None)
                    .await
                    .unwrap();
                assert_eq!(page.entries.len(), limit);
                assert_eq!(page.entries[0].body, "entry 511");
                assert_eq!(
                    page.entries.last().unwrap().body,
                    format!("entry {}", 512 - limit)
                );
                assert_eq!(
                    db.read_statement_count() - statements,
                    2,
                    "catalogued={catalogued}, candidates={limit}: one candidate-and-body statement and one turn numbering for the thread",
                );
                assert_eq!(
                    db.read_checkout_count() - checkouts,
                    1,
                    "catalogued={catalogued}, candidates={limit}: one pooled read",
                );
                assert_eq!(db.read_transaction_count() - transactions, 1);
                assert_eq!(db.live_connections(), 0);
            }
            let statements = db.read_statement_count();
            let checkouts = db.read_checkout_count();
            let rendered = read_project_home(&db, "proj", &[], ReadLimits::Paged)
                .await
                .unwrap();
            assert!(rendered.contains("entry 511"));
            assert_eq!(db.read_statement_count() - statements, 3);
            assert_eq!(db.read_checkout_count() - checkouts, 1);

            let statements = db.read_statement_count();
            let checkouts = db.read_checkout_count();
            let page = query_project_home(&db, "p", "proj", 512, Some((0, String::new())))
                .await
                .unwrap();
            assert!(page.entries.is_empty());
            assert!(page.next_cursor.is_none());
            assert_eq!(db.read_statement_count() - statements, 1);
            assert_eq!(db.read_checkout_count() - checkouts, 1);
        }
    }

    async fn packed_home_fixture(
        name: &str,
    ) -> (
        LocalDb,
        cairn_db::storage::history_pack::testing::FixtureEvents,
    ) {
        use cairn_db::storage::history_pack::testing::{publish_for_test, seed_fixture_execution};

        let db = migrated_test_db(name).await;
        let events = seed_fixture_execution(&db, name).await;
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES ('t','p','general',1,1);
             UPDATE jobs SET thread_id='t',uri_segment='thread' WHERE id='job-1';
             UPDATE turns SET start_reason='initial';
             INSERT INTO messages(id,channel_type,channel_id,sender_name,content,created_at)
               VALUES ('home-message','thread','t','someone','a thread message',15);",
        )
        .await
        .unwrap();
        publish_for_test(&db, "exec-1").await;
        (db, events)
    }

    #[tokio::test]
    async fn reconstructed_home_pages_match_forced_pack_hydration() {
        use cairn_db::storage::events::history::HistorySource;
        use cairn_db::storage::history_pack::testing::read_both;

        let (db, events) = packed_home_fixture("home-pack-parity").await;
        let (hot, pack) = read_both(&db, || async {
            let first = query_project_home(&db, "p", "proj", 2, None).await.unwrap();
            let (at, id) = first.next_cursor.as_ref().unwrap().split_once(':').unwrap();
            let second = query_project_home(
                &db,
                "p",
                "proj",
                2,
                Some((at.parse().unwrap(), id.to_owned())),
            )
            .await
            .unwrap();
            (first, second)
        })
        .await;
        assert_eq!(
            serde_json::to_value(&hot).unwrap(),
            serde_json::to_value(&pack).unwrap()
        );
        let entries: Vec<_> = hot.0.entries.iter().chain(&hot.1.entries).collect();
        assert_eq!(entries.len(), 4);
        assert_eq!(
            entries
                .iter()
                .find(|entry| entry.id == events.restored)
                .unwrap()
                .body,
            "the restored body",
        );
        assert_eq!(
            entries
                .iter()
                .find(|entry| entry.id == "home-message")
                .unwrap()
                .body,
            "a thread message",
        );
        assert_eq!(db.live_connections(), 0);

        db.execute(
            "UPDATE events SET data='{\"content\":\"hot changed\"}' WHERE id=?1",
            (events.second_run.as_str(),),
        )
        .await
        .unwrap();
        assert_eq!(
            query_project_home(&db, "p", "proj", 1, None)
                .await
                .unwrap()
                .entries[0]
                .body,
            "hot changed",
        );
        db.set_history_source_override(Some(HistorySource::Pack));
        let packed = query_project_home(&db, "p", "proj", 1, None).await.unwrap();
        db.set_history_source_override(None);
        assert_eq!(packed.entries[0].body, "second run");
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test]
    async fn thread_session_prose_is_never_archived_out_of_home() {
        use cairn_db::storage::history_pack::testing::{
            archive_for_test, publish_for_test, seed_fixture_execution,
        };

        let db = migrated_test_db("home-thread-never-archived").await;
        seed_fixture_execution(&db, "home-thread-never-archived").await;
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES ('t','p','general',1,1);
             UPDATE jobs SET thread_id='t',uri_segment='thread',issue_id=NULL WHERE id='job-1';
             UPDATE executions SET issue_id=NULL WHERE id='exec-1';
             UPDATE turns SET start_reason='initial';",
        )
        .await
        .unwrap();
        publish_for_test(&db, "exec-1").await;
        let pages = || async {
            let first = query_project_home(&db, "p", "proj", 2, None).await.unwrap();
            let (at, id) = first.next_cursor.as_ref().unwrap().split_once(':').unwrap();
            let rest = query_project_home(
                &db,
                "p",
                "proj",
                50,
                Some((at.parse().unwrap(), id.to_owned())),
            )
            .await
            .unwrap();
            serde_json::to_value((first, rest)).unwrap()
        };
        let before = pages().await;
        let events = || async {
            db.query_opt_i64("SELECT COUNT(*) FROM events", ())
                .await
                .unwrap()
        };
        let hot_events = events().await;

        archive_for_test(&db).await;
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM history_tier WHERE evicted_at IS NOT NULL",
                ()
            )
            .await
            .unwrap(),
            Some(0),
            "a thread's host execution owns no issue, so it is never archived"
        );
        assert_eq!(events().await, hot_events);
        assert_eq!(pages().await, before);
    }

    #[tokio::test]
    async fn evicted_home_candidates_use_pack_but_unmapped_candidates_keep_selected_hot_rows() {
        let (db, _) = packed_home_fixture("home-mixed-eviction").await;
        let expected = query_project_home(&db, "p", "proj", 20, None)
            .await
            .unwrap();
        db.execute_script(
            "UPDATE events SET data='{\"content\":\"changed hot prose\"}' WHERE event_type IN ('assistant','user') AND turn_id IS NOT NULL;
             UPDATE history_tier SET evicted_at=5;
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES ('hot-run','job-1','exited',30,30);
             INSERT INTO turns(id,session_id,run_id,sequence,start_reason,created_at,updated_at)
               VALUES ('hot-turn','hot-session','hot-run',1,'initial',30,30);
             INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at,turn_id)
               VALUES ('unmapped-hot-event','hot-run',1,30,'assistant','{\"content\":\"unmapped hot prose\"}',30,'hot-turn');",
        ).await.unwrap();
        db.mark_history_evicted();

        let statements = db.read_statement_count();
        let checkouts = db.read_checkout_count();
        let actual = query_project_home(&db, "p", "proj", 20, None)
            .await
            .unwrap();
        assert_eq!(actual.entries[0].id, "unmapped-hot-event");
        assert_eq!(actual.entries[0].body, "unmapped hot prose");
        assert_eq!(
            serde_json::to_value(&actual.entries[1..]).unwrap(),
            serde_json::to_value(&expected.entries).unwrap(),
        );
        assert_eq!(
            db.read_statement_count() - statements,
            3,
            "one candidate/body statement, one turn numbering for the thread and one batched source lookup; no hot row seeks"
        );
        assert_eq!(db.read_checkout_count() - checkouts, 2);
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test]
    async fn thread_turn_sources_use_the_job_wide_turn_number() {
        let db = migrated_test_db("home-multi-session-thread").await;
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','default','Project','proj','/tmp/proj',1,1);
             INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES ('t','p','general',1,1);
             INSERT INTO jobs(id,project_id,thread_id,status,uri_segment,created_at,updated_at) VALUES ('j','p','t','idle','thread',1,1);
             INSERT INTO runs(id,job_id,session_id,status,run_seq,created_at,updated_at)
               VALUES ('r1','j','s1','exited',1,1,1),('r2','j','s2','exited',2,5,5);
             INSERT INTO turns(id,session_id,run_id,sequence,start_reason,created_at,updated_at)
               VALUES ('a1','s1','r1',1,'initial',1,1),('a2','s1','r1',2,'follow_up',2,2),
                      ('b1','s2','r2',1,'follow_up',5,5);
             INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at,turn_id)
               VALUES ('early','r1',1,2,'assistant','{\"content\":\"first session\"}',2,'a2'),
                      ('late','r2',1,5,'assistant','{\"content\":\"second session\"}',5,'b1');",
        )
        .await
        .unwrap();
        let page = query_project_home(&db, "p", "proj", 20, None)
            .await
            .unwrap();
        let sources: Vec<(&str, &str)> = page
            .entries
            .iter()
            .map(|e| (e.id.as_str(), e.source.as_str()))
            .collect();
        assert_eq!(
            sources,
            [
                ("late", "cairn://p/proj/t/general/chat/turn/3"),
                ("early", "cairn://p/proj/t/general/chat/turn/2"),
            ]
        );
    }

    struct HomeQuarantine(std::path::PathBuf);

    impl Drop for HomeQuarantine {
        fn drop(&mut self) {
            use cairn_db::storage::quarantine::{quarantine, QuarantineSet};
            quarantine().install_for(&self.0, QuarantineSet::default());
        }
    }

    #[tokio::test]
    async fn home_withholds_quarantined_live_and_archived_prose_after_packing() {
        use cairn_db::storage::history_pack::testing::read_both;
        use cairn_db::storage::quarantine::{
            quarantine, withheld_notice, QuarantineSet, TRANSCRIPT_EVENT_SINK,
        };

        let (db, events) = packed_home_fixture("home-quarantine").await;
        let guard = HomeQuarantine(std::path::PathBuf::from("home-quarantine-test"));
        quarantine().install_for(
            &guard.0,
            QuarantineSet::from_entries(
                [events.plain, events.restored, events.second_run]
                    .into_iter()
                    .map(|id| {
                        (
                            TRANSCRIPT_EVENT_SINK.to_string(),
                            id,
                            "home-incident".to_string(),
                        )
                    }),
            ),
        );
        let (hot, pack) = read_both(&db, || async {
            query_project_home(&db, "p", "proj", 20, None)
                .await
                .unwrap()
        })
        .await;
        assert_eq!(
            serde_json::to_value(&hot).unwrap(),
            serde_json::to_value(&pack).unwrap()
        );
        assert_eq!(hot.entries.len(), 4);
        for entry in &hot.entries {
            assert_eq!(
                entry.body,
                if entry.kind == "say" {
                    withheld_notice("home-incident")
                } else {
                    "a thread message".to_string()
                },
            );
        }
        let rendered = read_project_home(&db, "proj", &[], ReadLimits::Paged)
            .await
            .unwrap();
        assert!(rendered.contains(&withheld_notice("home-incident")));
        assert!(!rendered.contains("the restored body"));
        assert!(!rendered.contains("second run"));
        assert!(!rendered.contains("the task"));
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test]
    async fn the_prose_predicate_tolerates_a_body_that_is_not_json() {
        let db = migrated_test_db("home-prose-nonjson.db").await;
        let sql = format!(
            "SELECT {PROSE_SHAPE} FROM (SELECT 'this is not json' AS data, \
             NULL AS storage_mode, NULL AS data_blob, NULL AS codec) e"
        );
        let verdict = db
            .read(move |conn| {
                let sql = sql.clone();
                Box::pin(async move {
                    let mut rows = conn.query(&sql, ()).await?;
                    let row = rows.next().await?.expect("one row");
                    row.i64(0)
                })
            })
            .await
            .expect("the prose predicate must not raise on a body that is not JSON");
        assert_eq!(verdict, 0, "a body that is not JSON is not prose");
    }

    #[tokio::test]
    async fn home_plan_never_scans_the_event_corpus() {
        let db = migrated_test_db("home-plan.db").await;
        let sql = format!("EXPLAIN QUERY PLAN {}", home_sql());
        let plan = db
            .read(move |conn| {
                let sql = sql.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            &sql,
                            cairn_db::turso::params!["p", None::<i64>, None::<String>, 50i64],
                        )
                        .await?;
                    let mut steps = Vec::new();
                    while let Some(row) = rows.next().await? {
                        steps.push(row.text(3)?);
                    }
                    Ok(steps)
                })
            })
            .await
            .unwrap();
        let plan_text = plan.join("\n");

        assert!(
            !plan_text.contains("SCAN events"),
            "a scan of `events` means Home is reading the whole corpus to find \
             one page of thread prose:\n{plan_text}"
        );
        assert!(
            plan_text.contains("idx_events_home_prose"),
            "the candidate walk must reach events through the prose index; any \
             other path has to open and parse each row to reject it:\n{plan_text}"
        );
    }

    #[tokio::test]
    async fn direct_messages_resolve_their_thread_end() {
        let db = migrated_test_db("home-direct-messages.db").await;
        seed_project_with_thread(&db).await;
        db.write(|conn| {
            Box::pin(async move {
                for sql in [
                    "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES ('t2','p','testing',1,1)",
                    "INSERT INTO jobs(id,project_id,thread_id,status,uri_segment,created_at,updated_at) VALUES ('j3','p','t2','complete','thread',1,1)",
                    "INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES ('r3','j3','exited',1,1)",
                    "INSERT INTO messages(id,channel_type,sender_name,sender_run_id,content,created_at) VALUES ('from','direct','general','r','sent from a thread',30)",
                    "INSERT INTO message_recipients(message_id,position,recipient_job_id,recipient_run_id,created_at) VALUES ('from',0,'outsider-job','outsider',30)",
                    "INSERT INTO messages(id,channel_type,sender_name,sender_run_id,content,created_at) VALUES ('to','direct','someone','outsider','sent to a thread',20)",
                    "INSERT INTO message_recipients(message_id,position,recipient_job_id,recipient_run_id,created_at) VALUES ('to',0,'j','r',20)",
                    "INSERT INTO messages(id,channel_type,sender_name,sender_run_id,content,created_at) VALUES ('both','direct','general','r','thread to thread',10)",
                    "INSERT INTO message_recipients(message_id,position,recipient_job_id,recipient_run_id,created_at) VALUES ('both',0,'j3','r3',10)",
                    "INSERT INTO messages(id,channel_type,sender_name,sender_run_id,content,created_at) VALUES ('cc','direct','someone','outsider','to two threads',5)",
                    "INSERT INTO message_recipients(message_id,position,recipient_job_id,recipient_run_id,created_at) VALUES ('cc',0,'j3','r3',5),('cc',1,'j','r',5)",
                    "INSERT INTO messages(id,channel_type,sender_name,sender_run_id,content,created_at) VALUES ('neither','direct','someone','outsider','not a thread at either end',40)",
                    "INSERT INTO message_recipients(message_id,position,recipient_job_id,recipient_run_id,created_at) VALUES ('neither',0,NULL,'other',40)",
                ] {
                    conn.execute(sql, ()).await?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();

        let payload = query_project_home(&db, "p", "proj", 20, None)
            .await
            .unwrap();
        let seen: Vec<_> = payload
            .entries
            .iter()
            .map(|e| (e.id.as_str(), e.target.as_deref(), e.source.as_str()))
            .collect();

        assert_eq!(
            seen,
            vec![
                ("from", None, "cairn://p/proj/t/general/messages"),
                (
                    "to",
                    Some("cairn://p/proj/t/general"),
                    "cairn://p/proj/t/general/messages"
                ),
                (
                    "both",
                    Some("cairn://p/proj/t/testing"),
                    "cairn://p/proj/t/general/messages"
                ),
                (
                    "cc",
                    Some("cairn://p/proj/t/testing"),
                    "cairn://p/proj/t/testing/messages"
                ),
            ],
            "a direct message belongs to Home exactly when a thread run sits on \
             one of its ends, and is attributed to that end"
        );
    }

    #[tokio::test]
    async fn a_child_threads_entries_name_it_beneath_its_parent() {
        let db = migrated_test_db("home-child-thread.db").await;
        seed_project_with_thread(&db).await;
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,parent_thread_id,created_at,updated_at) VALUES ('c','p','latency','t',1,1);
             UPDATE jobs SET thread_id='c' WHERE id='j';
             INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at,turn_id)
               VALUES ('spoken','r',1,1,'assistant','{\"content\":\"child speech\"}',30,'tu');
             INSERT INTO messages(id,channel_type,channel_id,sender_name,content,created_at)
               VALUES ('posted','thread','c','someone','to the child',20);
             INSERT INTO messages(id,channel_type,sender_name,sender_run_id,content,created_at)
               VALUES ('direct','direct','someone','outsider','straight to the child',10);
             INSERT INTO message_recipients(message_id,position,recipient_job_id,recipient_run_id,created_at)
               VALUES ('direct',0,'j','r',10);",
        )
        .await
        .unwrap();
        let payload = query_project_home(&db, "p", "proj", 20, None)
            .await
            .unwrap();
        let child = "cairn://p/proj/t/general/latency";
        assert_eq!(payload.entries.len(), 3);
        assert_eq!(payload.entries[0].author, child);
        assert!(payload.entries[0]
            .source
            .starts_with(&format!("{child}/chat")));
        for entry in &payload.entries[1..] {
            assert_eq!(entry.target.as_deref(), Some(child), "{}", entry.id);
            assert_eq!(entry.source, format!("{child}/messages"), "{}", entry.id);
        }
    }

    #[tokio::test]
    async fn delivered_attention_pushes_stay_out_of_home() {
        let db = migrated_test_db("home-attention-pushes.db").await;
        seed_project_with_thread(&db).await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at,turn_id)
                     VALUES ('spoken','r',1,1,'user','{\"content\":\"a person said this\"}',10,'tu'),
                            ('pushed','r',2,2,'user','{\"content\":\"a push delivered this\"}',20,'tu')",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO attention_pushes(id,recipient,content_ref,wake,boundary,\"key\",delivered_event_id,created_at)
                     VALUES ('ap','j','cairn://p/proj/1','wake','turn','k','pushed',20)",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        let payload = query_project_home(&db, "p", "proj", 20, None)
            .await
            .unwrap();
        assert_eq!(
            payload
                .entries
                .iter()
                .map(|e| e.id.as_str())
                .collect::<Vec<_>>(),
            vec!["spoken"],
            "an entry the operator was already pushed must not be restated here"
        );
    }

    async fn seed_project_with_thread(db: &LocalDb) {
        db.write(|conn| {
            Box::pin(async move {
                for sql in [
                    "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','default','Project','proj','/tmp/proj',1,1)",
                    "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES ('t','p','general',1,1)",
                    "INSERT INTO jobs(id,project_id,thread_id,status,uri_segment,created_at,updated_at) VALUES ('j','p','t','complete','thread',1,1)",
                    "INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES ('r','j','exited',1,1)",
                    "INSERT INTO turns(id,session_id,run_id,sequence,start_reason,created_at,updated_at) VALUES ('tu','s','r',1,'initial',1,1)",
                ] {
                    conn.execute(sql, ()).await?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn pagination_merges_branches_in_global_order() {
        let db = migrated_test_db("home-branch-pagination.db").await;
        db.write(move |conn| {
            Box::pin(async move {
                for sql in [
                    "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','default','Project','proj','/tmp/proj',1,1)",
                    "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES ('t','p','general',1,1)",
                    "INSERT INTO jobs(id,project_id,thread_id,status,uri_segment,created_at,updated_at) VALUES ('j','p','t','complete','thread',1,1)",
                    "INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES ('r','j','exited',1,1)",
                    "INSERT INTO turns(id,session_id,run_id,sequence,start_reason,created_at,updated_at) VALUES ('tu','s','r',1,'initial',1,1)",
                    "INSERT INTO events(id,run_id,sequence,timestamp,event_type,data,created_at,turn_id) VALUES ('e10','r',1,10,'user','{\"content\":\"e10\"}',10,'tu'),('e30','r',2,30,'user','{\"content\":\"e30\"}',30,'tu')",
                    "INSERT INTO messages(id,channel_type,channel_id,sender_name,content,created_at) VALUES ('m20','thread','t','someone','m20',20),('m40','thread','t','someone','m40',40)",
                ] {
                    conn.execute(sql, ()).await?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();

        let page = |before: Option<(i64, String)>| {
            let db = &db;
            async move {
                query_project_home(db, "p", "proj", 2, before)
                    .await
                    .unwrap()
            }
        };

        let first = page(None).await;
        assert_eq!(
            first.entries.iter().map(|e| e.at).collect::<Vec<_>>(),
            vec![40, 30],
            "newest page must merge both branches in global order"
        );

        let cursor = first.next_cursor.clone().expect("more entries remain");
        let (at, id) = cursor.split_once(':').unwrap();
        let second = page(Some((at.parse().unwrap(), id.to_string()))).await;
        assert_eq!(
            second.entries.iter().map(|e| e.at).collect::<Vec<_>>(),
            vec![20, 10],
            "the cursor must resume across branch boundaries without gaps"
        );
    }
}
