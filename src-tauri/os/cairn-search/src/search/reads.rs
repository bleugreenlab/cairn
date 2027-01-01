use std::sync::Arc;
use std::time::Instant;

pub use cairn_core::internal::search_port::SearchRecords;
pub(crate) use cairn_core::internal::search_port::{
    normalise_for_match, short_commit, StoredResult,
};
use cairn_core::internal::search_port::{section_rank, Reservation};
#[cfg(test)]
use cairn_core::internal::search_port::{RECENT_PER_RUN, RESERVE_BLOCK};

use cairn_db::turso::Value;

use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_embeddings::turns::{elapsed_ms, Decline, LaneTiming, QueryVector};

pub(crate) const STORED_DEPTH: usize = 100;

#[derive(Debug, Clone)]
pub(crate) struct SearchTiming {
    started: Instant,
    pub scope_ms: Option<u64>,
    pub lexical_ms: Option<u64>,
    pub section_ms: Option<u64>,
    pub embed_wait_ms: Option<u64>,
    pub embed_ms: Option<u64>,
    pub vector_load_ms: Option<u64>,
    pub scan_ms: Option<u64>,
    pub resolve_ms: Option<u64>,
    pub fuse_ms: Option<u64>,
    pub cold: bool,
    pub background_in_flight: bool,
    pub decline: Option<Decline>,
    pub query_vector: Option<QueryVector>,
    pub(super) web: WebAudit,
    pub(super) call: SearchCall,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Carrier {
    Search,
    Read,
}

impl Carrier {
    fn as_str(self) -> &'static str {
        match self {
            Self::Search => "search",
            Self::Read => "read",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchCall {
    pub carrier: Carrier,
    pub batch_size: usize,
}

impl Default for SearchCall {
    fn default() -> Self {
        Self {
            carrier: Carrier::Read,
            batch_size: 1,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TreeSearched {
    pub revision: Option<String>,
    pub files: usize,
    pub first: usize,
}

impl SearchTiming {
    pub(crate) fn starting_at(started: Instant) -> Self {
        Self {
            started,
            scope_ms: None,
            lexical_ms: None,
            section_ms: None,
            embed_wait_ms: None,
            embed_ms: None,
            vector_load_ms: None,
            scan_ms: None,
            resolve_ms: None,
            fuse_ms: None,
            cold: false,
            background_in_flight: false,
            decline: None,
            query_vector: None,
            web: WebAudit::default(),
            call: super::run::current_call(),
        }
    }

    pub(crate) fn absorb(&mut self, lane: &LaneTiming) {
        self.embed_wait_ms = lane.embed_started.map(|sent| {
            u64::try_from(sent.saturating_duration_since(self.started).as_millis())
                .unwrap_or(u64::MAX)
        });
        self.embed_ms = lane.embed_ms;
        self.vector_load_ms = lane.vector_load_ms;
        self.scan_ms = lane.scan_ms;
        self.cold = lane.cold;
        self.background_in_flight = lane.background_in_flight;
        self.decline = lane.decline;
        self.query_vector = lane.query_vector.clone();
    }

    pub(crate) fn started(&self) -> Instant {
        self.started
    }

    pub(crate) fn total_ms(&self) -> u64 {
        elapsed_ms(self.started)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Blended,
    Lexical,
    Web,
    Pattern,
    Structure,
    Names,
}

impl Mode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Blended => "blended",
            Self::Lexical => "lexical",
            Self::Web => "web",
            Self::Pattern => "pattern",
            Self::Structure => "structure",
            Self::Names => "names",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct WebAudit {
    pub status: Option<&'static str>,
    pub refusal: Option<&'static str>,
    pub hits: Option<usize>,
    pub ms: Option<u64>,
    pub redirect: Option<cairn_uri::legacy::Legacy>,
    pub call: Option<OutboundCall>,
}

#[derive(Debug, Clone)]
pub(super) struct OutboundCall {
    pub at: i64,
    pub principal: String,
    pub run_id: String,
    pub automatic: bool,
    pub provider: String,
    pub credential: String,
    pub outcome: &'static str,
    pub duration_ms: u64,
    pub hits: Option<usize>,
}

#[derive(Debug, Clone)]
pub(crate) struct SearchRecord {
    pub id: i64,
    pub created_at: i64,
    pub scope_kind: &'static str,
    pub mode: Mode,
    pub timing: SearchTiming,
    pub total_ms: u64,
    pub hits: usize,
    pub run_id: Option<String>,
    pub project_id: Option<String>,
    pub scope_uri: String,
    pub query: String,
    pub filters: String,
    pub results: Vec<StoredResult>,
    pub section: Vec<StoredResult>,
    pub tree: Option<TreeSearched>,
}

pub(crate) fn caller_of(run_id: Option<&str>) -> Option<String> {
    let mut digest = cairn_core::internal::orchestrator::session::sha256_hex(run_id?);
    digest.truncate(16);
    Some(digest)
}

pub(crate) fn query_key(query: &str) -> String {
    query
        .split_whitespace()
        .map(str::to_lowercase)
        .collect::<Vec<_>>()
        .join(" ")
}

pub(crate) fn record(db: Arc<LocalDb>, records: Arc<SearchRecords>, search: SearchRecord) {
    records.begin_write(search.id);
    cairn_common::task::spawn(async move {
        let (id, run_id) = (search.id, search.run_id.clone());
        let call = search.timing.web.call.clone();
        let saved = match insert(&db, search).await {
            Ok(()) => Some(id),
            Err(error) => {
                log::debug!("search: recording a search failed: {error}");
                None
            }
        };
        records.end_write(id);
        if let Some(run_id) = run_id {
            if saved.is_some() {
                for (rank, at) in records.committed(&run_id, id) {
                    mark_opened(db.clone(), id, rank, at);
                }
            } else {
                records.failed(&run_id, id);
            }
        }
        if let Some(call) = call {
            write_call(&db, &call, saved).await;
        }
    });
}

pub(super) fn record_call(db: Arc<LocalDb>, call: Option<OutboundCall>) {
    if let Some(call) = call {
        cairn_common::task::spawn(async move {
            write_call(&db, &call, None).await;
        });
    }
}

async fn write_call(db: &LocalDb, call: &OutboundCall, id: Option<i64>) {
    if let Err(error) = insert_call(db, call, id).await {
        log::warn!("search: recording an outbound call failed: {error}");
    }
}

async fn insert_call(
    db: &LocalDb,
    call: &OutboundCall,
    search_read_id: Option<i64>,
) -> DbResult<()> {
    let text = |s: &str| Value::Text(s.to_string());
    let hits = call.hits.map_or(Value::Null, |hits| {
        Value::Integer(i64::try_from(hits).unwrap_or(i64::MAX))
    });
    db.execute(
        "INSERT INTO outbound_calls (created_at, principal, run_id, initiation, slot, provider,
         credential_ref, outcome, result_count, duration_ms, search_read_id)
         VALUES (?1, ?2, ?3, ?4, 'web-search', ?5, ?6, ?7, ?8, ?9, ?10)",
        vec![
            Value::Integer(call.at),
            text(&call.principal),
            text(&call.run_id),
            text(if call.automatic {
                "automatic"
            } else {
                "explicit"
            }),
            text(&call.provider),
            text(&call.credential),
            text(call.outcome),
            hits,
            Value::Integer(i64::try_from(call.duration_ms).unwrap_or(i64::MAX)),
            search_read_id.map_or(Value::Null, Value::Integer),
        ],
    )
    .await
    .map(drop)
}

pub(super) fn mint(records: &SearchRecords, db: &Arc<LocalDb>) -> Option<i64> {
    records.mint(|reservation| spawn_reservation(reservation, db))
}

pub(super) fn reserve_ahead(records: &SearchRecords, db: &Arc<LocalDb>) {
    records.reserve_ahead(|reservation| spawn_reservation(reservation, db));
}

fn spawn_reservation(reservation: Reservation, db: &Arc<LocalDb>) {
    let db = Arc::clone(db);
    cairn_common::task::spawn(async move {
        match extend(&reservation, &db).await {
            Ok(floor) => reservation.complete(floor),
            Err(error) => log::debug!("search: reserving search ids failed: {error}"),
        }
    });
}

#[cfg(test)]
pub(super) async fn reserved(records: &SearchRecords, db: &Arc<LocalDb>) {
    reserve_ahead(records, db);
    for _ in 0..500 {
        if records.has_reserved_ids() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("no search id block was reserved");
}

async fn extend(reservation: &Reservation, db: &LocalDb) -> DbResult<i64> {
    let floor = match reservation.floor() {
        Some(reserved) => reserved,
        None => db
            .query_all(
                "SELECT MAX(COALESCE((SELECT high FROM search_id_watermark WHERE id = 1), 0), \
                 COALESCE((SELECT MAX(id) FROM search_reads), 0))",
                (),
                |row| row.i64(0),
            )
            .await?
            .into_iter()
            .next()
            .unwrap_or(0),
    };
    let reserved = reservation.high_watermark(floor);
    db.execute(
        "INSERT INTO search_id_watermark (id, high) VALUES (1, ?1) \
         ON CONFLICT(id) DO UPDATE SET high = MAX(high, excluded.high)",
        vec![Value::Integer(reserved)],
    )
    .await?;
    Ok(floor)
}

pub(crate) fn mark_opened(db: Arc<LocalDb>, search_id: i64, rank: i64, at: i64) {
    cairn_common::task::spawn(async move {
        if let Err(error) = write_opened(&db, search_id, rank, at).await {
            log::debug!("search: marking a result opened failed: {error}");
        }
    });
}

async fn write_opened(db: &LocalDb, search_id: i64, rank: i64, at: i64) -> DbResult<()> {
    db.execute(
        "UPDATE search_results SET opened_at = MIN(COALESCE(opened_at, ?1), ?1) \
         WHERE search_id = ?2 AND rank = ?3",
        vec![
            Value::Integer(at),
            Value::Integer(search_id),
            Value::Integer(rank),
        ],
    )
    .await
    .map(drop)
}

pub(crate) fn count_reread(db: Arc<LocalDb>, search_id: i64) {
    cairn_common::task::spawn(async move {
        if let Err(error) = db
            .execute(
                "UPDATE search_reads SET rereads = rereads + 1, last_reread_at = ?1 WHERE id = ?2",
                vec![Value::Integer(now_ms()), Value::Integer(search_id)],
            )
            .await
        {
            log::debug!("search: counting a stored search's read failed: {error}");
        }
    });
}

const RESULTS_PER_INSERT: usize = 100;

async fn insert(db: &LocalDb, search: SearchRecord) -> DbResult<()> {
    let job_id = match search.run_id.as_deref() {
        Some(run_id) => cairn_core_base::run_context::lookup_run_by_id(db, run_id)
            .await
            .ok()
            .map(|run| run.job_id),
        None => None,
    };
    let ms = |value: Option<u64>| {
        value.map_or(Value::Null, |ms| {
            Value::Integer(i64::try_from(ms).unwrap_or(i64::MAX))
        })
    };
    let text = |value: Option<String>| value.map_or(Value::Null, Value::Text);
    let timing = &search.timing;
    let query = (search.mode != Mode::Web
        && timing.web.status != Some("auto")
        && timing.web.call.is_none())
    .then(|| super::resource::Scrubber::new().scrub(&search.query));
    let (vector, model, dims) = match &timing.query_vector {
        Some(vector) => (
            Value::Blob(
                vector
                    .values
                    .iter()
                    .flat_map(|value| value.to_le_bytes())
                    .collect(),
            ),
            Value::Text(vector.model.clone()),
            Value::Integer(i64::from(vector.dims)),
        ),
        None => (Value::Null, Value::Null, Value::Null),
    };
    let params: Vec<Value> = vec![
        Value::Integer(search.id),
        Value::Integer(search.created_at),
        Value::Text(search.scope_kind.to_string()),
        Value::Text(search.mode.as_str().to_string()),
        ms(timing.lexical_ms),
        ms(timing.embed_wait_ms),
        ms(timing.embed_ms),
        ms(timing.vector_load_ms),
        ms(timing.scan_ms),
        ms(timing.resolve_ms),
        ms(timing.fuse_ms),
        ms(Some(search.total_ms)),
        Value::Integer(i64::from(timing.cold)),
        Value::Integer(i64::from(timing.background_in_flight)),
        text(timing.decline.map(|decline| decline.as_str().to_string())),
        Value::Integer(i64::try_from(search.hits).unwrap_or(i64::MAX)),
        text(caller_of(search.run_id.as_deref())),
        text(search.run_id.clone()),
        text(job_id),
        text(search.project_id.clone()),
        Value::Text(search.scope_uri.clone()),
        text(query.as_deref().map(query_key)),
        text(query),
        Value::Text(search.filters.clone()),
        Value::Integer(search.results.len() as i64),
        vector,
        model,
        dims,
        text(timing.web.status.map(str::to_string)),
        text(timing.web.refusal.map(str::to_string)),
        ms(timing.web.hits.and_then(|hits| u64::try_from(hits).ok())),
        ms(timing.web.ms),
        text(timing.web.redirect.map(|legacy| legacy.name().to_string())),
        Value::Text(timing.call.carrier.as_str().to_string()),
        Value::Integer(i64::try_from(timing.call.batch_size).unwrap_or(i64::MAX)),
        text(search.tree.as_ref().and_then(|tree| tree.revision.clone())),
        ms(search
            .tree
            .as_ref()
            .and_then(|tree| u64::try_from(tree.files).ok())),
        ms(timing.scope_ms),
        ms(timing.section_ms),
    ];
    let id = search.id;
    let first = search.tree.as_ref().map_or(0, |tree| tree.first);
    let ranked: Vec<(i64, StoredResult)> = search
        .results
        .into_iter()
        .enumerate()
        .map(|(position, result)| ((first + position) as i64 + 1, result))
        .chain(
            search
                .section
                .into_iter()
                .enumerate()
                .map(|(position, result)| (section_rank(position), result)),
        )
        .collect();
    db.write(move |conn| {
        let params = params.clone();
        let ranked = ranked.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO search_reads (id, created_at, scope_kind, mode, lexical_ms, \
                 embed_wait_ms, embed_ms, vector_load_ms, scan_ms, resolve_ms, fuse_ms, total_ms, \
                 cold, background_in_flight, decline, hits, caller, run_id, job_id, project_id, \
                 scope_uri, query_key, query, filters, stored, query_vector, vector_model, \
                 vector_dims, web, web_refusal, web_hits, web_ms, redirected_from, carrier, \
                 batch_size, revision, matched_files, scope_ms, section_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, \
                 ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31, ?32, ?33, \
                 ?34, ?35, ?36, ?37, ?38, ?39)",
                params,
            )
            .await?;
            for page in ranked.chunks(RESULTS_PER_INSERT) {
                let rows = vec!["(?, ?, ?, ?)"; page.len()].join(", ");
                let values: Vec<Value> = page
                    .iter()
                    .flat_map(|(rank, result)| {
                        [
                            Value::Integer(id),
                            Value::Integer(*rank),
                            Value::Text(result.uri.clone()),
                            Value::Text(result.kind.clone()),
                        ]
                    })
                    .collect();
                conn.execute(
                    &format!(
                        "INSERT INTO search_results (search_id, rank, uri, kind) VALUES {rows}"
                    ),
                    values,
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_matches_its_result_whatever_page_or_view_it_names() {
        let stored = normalise_for_match("cairn://p/Cairn/9051/1/builder/chat/turn/3");
        for read in [
            "cairn://p/cairn/9051/1/builder/chat/turn/3?offset=10&limit=5",
            "cairn://p/cairn/9051/1/builder/chat/turn/3/",
            "cairn://p/CAIRN/9051/1/builder/chat/turn/3?grep=foo&-C=2",
        ] {
            assert_eq!(normalise_for_match(read), stored, "{read}");
        }
        assert_ne!(
            normalise_for_match("cairn://p/cairn/messages?issue=7"),
            normalise_for_match("cairn://p/cairn/messages"),
            "a key that names the target stays"
        );
    }

    #[test]
    fn a_run_remembers_its_newest_searches_only() {
        let records = SearchRecords::default();
        let result = |uri: &str| StoredResult {
            uri: uri.to_string(),
            kind: "issue".to_string(),
        };
        records.remember(
            "run",
            1,
            &[result("cairn://p/a/1"), result("cairn://p/a/2")],
        );
        records.remember("run", 2, &[result("cairn://p/a/2")]);
        for id in [1, 2] {
            records.committed("run", id);
        }
        assert_eq!(records.note_open("run", "cairn://p/a/2", 5), Some((2, 1)));
        assert_eq!(records.note_open("run", "cairn://p/a/1", 5), Some((1, 1)));
        assert_eq!(records.note_open("other", "cairn://p/a/1", 5), None);
        for id in 3..3 + RECENT_PER_RUN as i64 {
            records.remember("run", id, &[]);
        }
        assert_eq!(records.note_open("run", "cairn://p/a/1", 5), None);
    }

    #[test]
    fn a_file_result_is_opened_with_or_without_the_commit_searched() {
        let commit = "8cb642f6c8e3cacab731c6e4d115a772d9d86ada";
        let records = SearchRecords::default();
        let result = StoredResult {
            uri: "file:src/a.rs?offset=6".to_string(),
            kind: "file".to_string(),
        };
        records.remember_from("run", 1, 4, &[result], Some(commit));
        records.committed("run", 1);
        for read in [
            "file:src/a.rs?offset=2&limit=9".to_string(),
            format!("file:src/a.rs?branch={commit}"),
            "file:src/a.rs?branch=8cb642f6c8e3&offset=6".to_string(),
        ] {
            assert_eq!(
                records.note_open("run", &normalise_for_match(&read), 5),
                Some((1, 5)),
                "{read}"
            );
        }
        assert_eq!(
            records.note_open("run", "file:src/a.rs?branch=main", 5),
            None
        );
    }

    #[test]
    fn an_open_before_the_record_commits_waits_for_it() {
        let records = SearchRecords::default();
        let result = StoredResult {
            uri: "cairn://p/a/7".to_string(),
            kind: "issue".to_string(),
        };
        records.remember("run", 9, &[result]);
        assert_eq!(records.note_open("run", "cairn://p/a/7", 100), None);
        assert_eq!(records.note_open("run", "cairn://p/a/7", 200), None);
        assert_eq!(
            records.committed("run", 9),
            vec![(1, 100)],
            "the first open stands"
        );
        assert_eq!(records.note_open("run", "cairn://p/a/7", 300), Some((9, 1)));

        records.remember(
            "run",
            10,
            &[StoredResult {
                uri: "cairn://p/a/8".to_string(),
                kind: "issue".to_string(),
            }],
        );
        assert_eq!(records.note_open("run", "cairn://p/a/8", 400), None);
        for id in 11..11 + RECENT_PER_RUN as i64 {
            records.remember("run", id, &[]);
        }
        assert_eq!(records.note_open("run", "cairn://p/a/8", 500), None);
        assert_eq!(records.committed("run", 10), vec![(1, 400)]);
    }

    #[tokio::test]
    async fn every_web_refusal_reason_is_recorded() {
        use super::super::outbound::Refusal;

        let config = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(config.path().join("refusals.db"))
            .await
            .unwrap();
        let mut lost = Vec::new();
        for (id, refusal) in (1..).zip(Refusal::ALL) {
            let mut timing = SearchTiming::starting_at(Instant::now());
            timing.web.status = Some("refused");
            timing.web.refusal = Some(refusal.name());
            let search = SearchRecord {
                id,
                created_at: 1,
                scope_kind: "project",
                mode: Mode::Lexical,
                timing,
                total_ms: 1,
                hits: 0,
                run_id: None,
                project_id: None,
                scope_uri: "cairn://p/a".to_string(),
                query: "quill".to_string(),
                filters: String::new(),
                results: Vec::new(),
                section: Vec::new(),
                tree: None,
            };
            if let Err(error) = insert(&db, search).await {
                lost.push(format!("{}: {error}", refusal.name()));
            }
        }
        assert!(lost.is_empty(), "{lost:#?}");
        let stored = db
            .query_all(
                "SELECT web_refusal FROM search_reads ORDER BY id",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        let names: Vec<_> = Refusal::ALL.iter().map(|refusal| refusal.name()).collect();
        assert_eq!(stored, names);
    }

    #[tokio::test]
    async fn the_earliest_open_stands_whichever_write_lands_first() {
        let config = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(config.path().join("opens.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO search_results (search_id, rank, uri, kind) VALUES (1, 1, 'cairn://p/a/7', 'issue')",
        )
        .await
        .unwrap();
        write_opened(&db, 1, 1, 200).await.unwrap();
        write_opened(&db, 1, 1, 100).await.unwrap();
        write_opened(&db, 1, 1, 300).await.unwrap();
        let opened: i64 = db
            .query_one("SELECT opened_at FROM search_results", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(opened, 100);
    }

    #[tokio::test]
    async fn minting_never_waits_on_the_reservation_write() {
        let config = tempfile::tempdir().unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(config.path().join("mint.db"))
                .await
                .unwrap(),
        );
        let records = SearchRecords::default();
        // WHY: The current-thread runtime cannot run the spawned reservation until this task yields.
        assert_eq!(mint(&records, &db), None, "no block is reserved yet");
        assert_eq!(mint(&records, &db), None, "one reservation in flight");
        reserved(&records, &db).await;
        let first = mint(&records, &db).unwrap();
        let mut last = first;
        for _ in 1..(RESERVE_BLOCK * 2) {
            match mint(&records, &db) {
                Some(id) => {
                    assert_eq!(id, last + 1);
                    last = id;
                }
                None => tokio::task::yield_now().await,
            }
        }
        assert!(
            last >= first + RESERVE_BLOCK,
            "the next block was reserved ahead"
        );
    }

    #[tokio::test]
    async fn a_minted_id_is_never_reused() {
        let config = tempfile::tempdir().unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(config.path().join("mint.db"))
                .await
                .unwrap(),
        );
        let first = SearchRecords::default();
        reserved(&first, &db).await;
        let a = mint(&first, &db).unwrap();
        let b = mint(&first, &db).unwrap();
        assert_eq!(b, a + 1);
        let restarted = SearchRecords::default();
        reserved(&restarted, &db).await;
        let c = mint(&restarted, &db).unwrap();
        assert!(c > b, "{c} after {b}");
        db.execute_script(format!(
            "INSERT INTO search_reads (id, created_at, scope_kind, mode, total_ms, cold, \
             background_in_flight, hits) VALUES ({c}, 1, 'project', 'lexical', 1, 0, 0, 0); \
             DELETE FROM search_reads;"
        ))
        .await
        .unwrap();
        let again = SearchRecords::default();
        reserved(&again, &db).await;
        assert!(mint(&again, &db).unwrap() > c);
    }
}
