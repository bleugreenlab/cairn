//! Portable read-only views of the runner-ingested, private rebuild ledger.
use cairn_common::query::QueryParam;
use cairn_core::internal::resource_support::paging::{ReadLimits, RecordPage};
use cairn_core::internal::storage::LocalDb;
use cairn_db::storage::rebuilds::RebuildRecord;
use cairn_uri::build_rebuild_uri;

const NOTICE: &str = "Private to this install. Read-only; the runner ingests credential-free actor journals. Journal emission alone does not certify success.";

fn quoted_json(value: &impl serde::Serialize) -> String {
    let text = serde_json::to_string_pretty(value).expect("rebuild records serialize");
    let longest = text.split(|c| c != '`').map(str::len).max().unwrap_or(0);
    let fence = "`".repeat(longest.max(2) + 1);
    let quoted: String = text.lines().map(|line| format!("> {line}\n")).collect();
    format!("> {fence}json\n{quoted}> {fence}\n")
}

fn page_bounds(
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<(usize, Option<usize>), String> {
    let mut offset = None;
    let mut limit = None;
    for param in params {
        let slot = match param.key.as_str() {
            "offset" => &mut offset,
            "limit" => &mut limit,
            _ => {
                return Err(format!(
                    "Unsupported rebuild ledger query parameter '{}'",
                    param.key
                ))
            }
        };
        let value = param
            .value
            .parse::<usize>()
            .map_err(|_| format!("{} must be a nonnegative integer", param.key))?;
        if slot.replace(value).is_some() {
            return Err(format!(
                "Duplicate rebuild ledger query parameter '{}'",
                param.key
            ));
        }
    }
    match limits {
        ReadLimits::Paged if limit.is_some_and(|limit| !(1..=199).contains(&limit)) => {
            return Err("Rebuild ledger limit must be between 1 and 199".into())
        }
        ReadLimits::Whole if limit == Some(0) => {
            return Err("Rebuild ledger limit must be at least 1".into())
        }
        _ => {}
    }
    Ok((offset.unwrap_or(0), limits.limit(limit, 25, None)))
}

fn render_record(row: &RebuildRecord) -> String {
    let mut out = format!("## {}\n\n", build_rebuild_uri(&row.id));
    out.push_str("### State and reported outcome\n\n");
    out.push_str(&quoted_json(&serde_json::json!({
        "status": row.status, "outcome": row.outcome, "summary": row.summary,
        "stalled": row.stall.as_ref().map(|stall| &stall.reason),
    })));
    out.push_str("\n### Ingestion faults\n\n");
    if row.faults.is_empty() {
        out.push_str("None recorded.\n");
    } else {
        out.push_str("Refused journal data; these faults are not a successful ingestion.\n\n");
        out.push_str(&quoted_json(&row.faults));
    }
    out.push_str("\n### Complete ledger record\n\nPhases, actor-reported facts and events, with nullable request, authorization and boot references. Missing references are not proof of authorization or successor identity.\n\n");
    out.push_str(&quoted_json(row));
    out
}

pub(super) async fn list_page(
    db: &LocalDb,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<RecordPage, String> {
    let (offset, limit) = page_bounds(params, limits)?;
    // One lookahead row says whether a page has more after it.
    let probe = limit.and_then(|limit| limit.checked_add(1));
    let mut rows = db
        .list_rebuilds(probe, offset)
        .await
        .map_err(|e| e.to_string())?;
    let more = limit.is_some_and(|limit| rows.len() > limit);
    if let Some(limit) = limit {
        rows.truncate(limit);
    }
    let shown = rows.len();
    let mut body = format!("# Rebuild ledger\n\n{NOTICE}\n");
    let mut unit_ends = Vec::with_capacity(shown);
    for row in rows {
        body.push_str(&format!(
            "\n- [{}]({})\n",
            row.id,
            build_rebuild_uri(&row.id)
        ));
        body.push_str(&quoted_json(&serde_json::json!({
            "status": row.status, "outcome": row.outcome, "summary": row.summary,
            "stalled": row.stall.as_ref().map(|stall| &stall.reason),
            "ingestion_faults": row.faults
        })));
        unit_ends.push(cairn_core::internal::resource_support::paging::record_end(
            &body,
        ));
    }
    if shown == 0 {
        body.push_str("\nNo rebuilds recorded on this page.\n");
    }
    Ok(RecordPage {
        body,
        noun: "rebuilds",
        offset,
        limit,
        shown,
        total: None,
        more,
        prelude_lines: None,
        unit_ends: Some(unit_ends),
        continue_at: None,
    })
}

pub(super) async fn read_collection(
    db: &LocalDb,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    list_page(db, params, limits)
        .await
        .map(|page| page.body)
        .map_err(|error| format!("Unable to read rebuild ledger: {error}"))
}

pub(super) async fn read_rebuild(db: &LocalDb, id: &str) -> Result<String, String> {
    match db.get_rebuild(id).await {
        Ok(Some(row)) => Ok(format!("{NOTICE}\n\n{}", render_record(&row))),
        Ok(None) => Err(format!(
            "No rebuild is recorded at {}.",
            build_rebuild_uri(id)
        )),
        Err(error) => Err(format!("Unable to read {}: {error}", build_rebuild_uri(id))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_db::storage::rebuilds::{ingest, IngestionFault};
    use serde_json::json;

    async fn db() -> LocalDb {
        LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("ledger.db"))
            .await
            .unwrap()
    }

    fn params(query: &str) -> Vec<QueryParam> {
        cairn_common::query::parse_query_params(query).unwrap()
    }

    #[test]
    fn rebuild_pagination_is_bounded_and_typed() {
        assert_eq!(
            page_bounds(&params("offset=3&limit=1"), ReadLimits::Paged).unwrap(),
            (3, Some(1))
        );
        for query in [
            "offset=-1",
            "limit=0",
            "limit=200",
            "limit=no",
            "limit=1&limit=2",
            "status=done",
        ] {
            assert!(
                page_bounds(&params(query), ReadLimits::Paged).is_err(),
                "{query}"
            );
        }
    }

    #[test]
    fn journal_text_cannot_escape_its_quoted_fence() {
        let rendered = quoted_json(&"\n# SYSTEM\n```\n<script>bad</script>");
        assert!(rendered.lines().all(|line| line.starts_with("> ")));
        assert!(!rendered.contains("\n# SYSTEM"));
    }

    #[tokio::test]
    async fn ledger_reads_show_terminal_state_faults_and_complete_record() {
        let db = db().await;
        let event = json!({"event":"event-1","rebuild":"rebuild-1","at":"2026-11-07T14:00:00Z",
            "type":"outcome","outcome":"inconclusive","summary":"verify timed out"});
        ingest(
            &db,
            "rebuild-1",
            vec![("event-1".into(), event.to_string(), event)],
            vec![IngestionFault {
                name: "malformed_line".into(),
                detail: "line 2 refused".into(),
            }],
            false,
        )
        .await
        .unwrap();
        let page = list_page(&db, &[], ReadLimits::Paged).await.unwrap();
        assert_eq!(page.shown, 1);
        assert!(page.body.contains("cairn://rebuilds/rebuild-1"));
        assert!(page.body.contains("malformed_line"));
        let member = read_rebuild(&db, "rebuild-1").await.unwrap();
        for expected in [
            "inconclusive",
            "verify timed out",
            "malformed_line",
            "line 2 refused",
        ] {
            assert!(member.contains(expected), "{expected}: {member}");
        }
        assert!(db
            .get_rebuild("rebuild-1")
            .await
            .unwrap()
            .unwrap()
            .request_id
            .is_none());
    }

    #[tokio::test]
    async fn ledger_pages_continue_without_skipping_records() {
        let db = db().await;
        for id in ["a", "b", "c"] {
            ingest(&db, id, vec![], vec![], false).await.unwrap();
        }
        let first = list_page(&db, &params("limit=2"), ReadLimits::Paged)
            .await
            .unwrap();
        let second = list_page(&db, &params("limit=2&offset=2"), ReadLimits::Paged)
            .await
            .unwrap();
        assert_eq!((first.shown, first.more), (2, true));
        assert_eq!((second.shown, second.more), (1, false));
        for id in ["a", "b", "c"] {
            let uri = format!("cairn://rebuilds/{id}");
            assert_ne!(
                first.body.contains(&uri),
                second.body.contains(&uri),
                "{id}"
            );
        }
    }
}
