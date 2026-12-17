//! What the filing receipt adds to a filing's reply, measured at the write
//! boundary: issue appends through [`dispatch_resource_change`] inside the
//! filing batch scope the write handler opens, one filing per batch and five
//! per batch. For each filing it times the whole append and reads the
//! receipt's own end-to-end time from `issue_filing_lookups.elapsed_ms` (the
//! receipt runs after the issue exists, so the rest is the reply without it).
//!
//! ```text
//! CAIRN_FILING_BENCH_CASES=bench/search-ranking/filing-cases.json \
//!   cargo test -p cairn-resources --lib filing_receipt_bench -- --ignored --nocapture
//! ```
//!
//! The corpus is the cases' titles and descriptions filed as issues of one
//! project, `CAIRN_FILING_BENCH_COPIES` times over (default 10); the filings
//! are the duplicate cases' titles, so most receipts search, match and show.

use super::issue_mutation_tests::{change_item, seed_running_node, seeded_orch};
use super::*;
use cairn_core::issues::crud as issue_crud;
use cairn_core::models::CreateIssue;
use cairn_core_base::services::RealClock;
use cairn_core_base::storage::RowExt;
use std::time::{Duration, Instant};

fn percentiles(name: &str, mut ms: Vec<f64>) {
    ms.sort_by(f64::total_cmp);
    let at = |p: f64| ms[((p * ms.len() as f64) as usize).min(ms.len() - 1)];
    println!(
        "{name}: n={} p50={:.1} p95={:.1} p99={:.1} max={:.1} ms",
        ms.len(),
        at(0.50),
        at(0.95),
        at(0.99),
        ms[ms.len() - 1]
    );
}

async fn receipt_ms(orch: &Orchestrator, title: &str) -> (f64, String) {
    for _ in 0..200 {
        let row = orch
            .db
            .local
            .query_opt(
                "SELECT l.elapsed_ms, l.outcome FROM issue_filing_lookups l
                   JOIN issues i ON i.id = l.issue_id WHERE i.title = ?1",
                (title.to_string(),),
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        if let Some((ms, outcome)) = row {
            return (ms as f64, outcome);
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("no filing lookup recorded for {title}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; reads the case file named by CAIRN_FILING_BENCH_CASES"]
async fn filing_receipt_bench() {
    let path = std::env::var("CAIRN_FILING_BENCH_CASES").expect("CAIRN_FILING_BENCH_CASES");
    let copies: usize = std::env::var("CAIRN_FILING_BENCH_COPIES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(10);
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let orch = seeded_orch().await;
    let (_, _, run_id) = seed_running_node(&orch).await;
    let project_id = orch
        .db
        .local
        .query_opt_text(
            "SELECT id FROM projects WHERE key = 'CAIRN' OR key = 'cairn'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    let author =
        cairn_core_base::issues::authorship::installation_machine_authorship("bench", 1).unwrap();
    for copy in 0..copies {
        for case in &cases {
            issue_crud::create(
                &orch.db.local,
                &RealClock,
                CreateIssue {
                    project_id: project_id.clone(),
                    title: format!("{} {copy}", case["title"].as_str().unwrap_or_default()),
                    description: case["description"].as_str().map(str::to_string),
                    backend_override: None,
                    label_ids: None,
                },
                author.clone(),
            )
            .await
            .unwrap();
        }
    }
    let index = orch.db.search_index();
    let indexed = index.rebuild(&orch.db.local).await.unwrap();
    // The index's reader sees a commit a moment after it lands.
    let probe = cases
        .iter()
        .find_map(|case| case["title"].as_str())
        .unwrap()
        .to_string();
    let mut visible = 0;
    for _ in 0..100 {
        visible = cairn_core::search::resource::issue_matches(
            &index,
            &probe,
            std::slice::from_ref(&project_id),
            None,
            vec![],
            20,
        )
        .unwrap()
        .matches
        .len();
        if visible > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    println!("indexed {indexed} documents; a corpus title finds {visible}");
    assert!(visible > 0, "the corpus is not searchable");
    // Filings are a later second than the corpus, as live ones are.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let titles: Vec<String> = cases
        .iter()
        .filter(|case| case["source"] == "duplicate")
        .filter_map(|case| case["title"].as_str().map(str::to_string))
        .collect();
    let request = McpCallbackRequest {
        run_id: Some(run_id),
        ..super::issue_mutation_tests::request()
    };
    let file = |title: String| {
        let (orch, request) = (orch.clone(), request.clone());
        async move {
            let item = change_item(
                "cairn://p/cairn/issues",
                ChangeMode::Append,
                Some(serde_json::json!({ "title": title })),
            );
            dispatch_resource_change(&orch, &request, 0, &item, false)
                .await
                .unwrap();
        }
    };
    // Warm the index and the database as a running app's are.
    cairn_core::execution::placement::filing::scope(file("warm-up filing".into())).await;

    let (mut total, mut receipt, mut without, mut shown) = (vec![], vec![], vec![], 0);
    for (n, title) in titles.iter().enumerate() {
        let title = format!("{title} (single {n})");
        let started = Instant::now();
        cairn_core::execution::placement::filing::scope(file(title.clone())).await;
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        let (added, outcome) = receipt_ms(&orch, &title).await;
        shown += usize::from(outcome == "shown");
        total.push(ms);
        receipt.push(added);
        without.push(ms - added);
    }
    println!(
        "single filings: {} of {} showed candidates",
        shown,
        titles.len()
    );
    let outcomes = orch
        .db
        .local
        .query_all(
            "SELECT outcome || ':' || COALESCE(detail, ''), COUNT(*) FROM issue_filing_lookups GROUP BY 1",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .unwrap();
    println!("outcomes: {outcomes:?}");
    percentiles("single: reply", total);
    percentiles("single: added by the receipt", receipt);
    percentiles("single: reply without the receipt", without);

    let (mut total, mut receipt) = (vec![], vec![]);
    for (n, batch) in titles.chunks(5).enumerate() {
        let batch: Vec<String> = batch
            .iter()
            .map(|title| format!("{title} (batch {n})"))
            .collect();
        let started = Instant::now();
        cairn_core::execution::placement::filing::scope(async {
            for title in &batch {
                file(title.clone()).await;
            }
        })
        .await;
        total.push(started.elapsed().as_secs_f64() * 1000.0);
        let mut added = 0.0;
        for title in &batch {
            added += receipt_ms(&orch, title).await.0;
        }
        receipt.push(added);
    }
    percentiles("batch of 5: reply", total);
    percentiles("batch of 5: added by the receipts", receipt);
}
