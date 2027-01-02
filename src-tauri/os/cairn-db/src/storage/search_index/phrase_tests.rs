use super::query_text::split_quoted;
use super::search_document::SearchDocument;
use super::tests::{dated_fixture, ordered_ids, ranked_ids, ranking_fixture};
use super::*;
use crate::models::{SearchContentType, SearchFilters, SearchOrder};

#[tokio::test]
async fn a_quoted_phrase_matches_only_its_words_together() {
    let far = format!(
        "Kernel kernel kernel. {} then sir Kernel spoke",
        "pad ".repeat(200)
    );
    let (_dir, index) = ranking_fixture(&[
        ("upper", "SIR KERNEL answered"),
        ("latency", "the sir-kernel latency report"),
        ("bench", "KernelBench results for Sir KernelBench"),
        ("apart", "Sir, a word about the Kernel"),
        ("reversed", "kernel sir"),
        ("far", &far),
        ("only-latency", "latency latency latency"),
    ])
    .await;
    let ids = |query: &str| {
        let mut ids = ranked_ids(&index, query);
        ids.sort();
        ids
    };
    let phrase = ["far", "latency", "upper"];
    for query in [
        "\"Sir Kernel\"",
        "\u{201c}sir kernel\u{201d}",
        "\"Sir Kernel\" \"--\"",
        "\"Sir Kernel\" latency",
        "latency (\"Sir Kernel\")",
    ] {
        assert_eq!(ids(query), phrase, "{query}");
    }
    assert_eq!(ranked_ids(&index, "\"Sir Kernel\" latency")[0], "latency");
    assert_eq!(
        ids("\"kernel\""),
        ["apart", "far", "latency", "reversed", "upper"],
        "one quoted word is that whole word"
    );
    assert!(ids("\"kern\"").is_empty());
    assert!(ids("\"kernel answered\" \"sir kernel\"") == ["upper"]);
    assert!(ids("\"Sir Nobody\" latency").is_empty());
    assert!(ids("\"\"").is_empty());
    assert_eq!(ids("\"Sir Kernel"), ids("Sir Kernel"), "an unmatched quote");
    assert!(ids("Sir Kernel").contains(&"bench".to_string()));

    let keys = index
        .search_keys(
            "\"Sir Kernel\"",
            &SearchFilters::default(),
            Some(&["p".to_string()]),
            Some(2),
        )
        .unwrap();
    assert_eq!((keys.hits.len(), keys.matched), (2, 3));

    let hits = index
        .search_in_projects("\"Sir Kernel\"", None, &["p".to_string()])
        .unwrap();
    let far = hits.iter().find(|hit| hit.id == "far").unwrap();
    assert!(
        far.snippet.text.contains("sir Kernel spoke"),
        "the excerpt shows the phrase: {:?}",
        far.snippet
    );
}

#[test]
fn a_quote_opens_only_outside_a_word() {
    for (query, spans, loose) in [
        ("\"a b\" c", vec!["a b"], "  c"),
        ("x \"a\" \"b\"", vec!["a", "b"], "x    "),
        ("5\" x 6\"", vec![], "5\" x 6\""),
        ("a \"b", vec![], "a \"b"),
        ("\u{201c}\u{e9} b\u{201d}", vec!["\u{e9} b"], " "),
    ] {
        assert_eq!(split_quoted(query), (spans, loose.to_string()), "{query}");
    }
    assert!(quotes_phrase("see \"a b\""));
    assert!(!quotes_phrase("see \"--\" \"b"));
}

#[tokio::test]
async fn a_dated_order_reaches_the_ends_past_the_depth_relevance_keeps() {
    let start = 1_700_000_000;
    let weak = format!("{} kernel bench", "unrelated ".repeat(300));
    let strong = "kernel bench kernel bench";
    let docs: Vec<(String, &str, i64)> = (0..250)
        .map(|at| {
            let body = if at == 0 || at == 249 { &weak } else { strong };
            (format!("d{at:03}"), body, start + at * 86_400)
        })
        .collect();
    let mut docs: Vec<(&str, &str, i64)> = docs
        .iter()
        .map(|(key, body, at)| (key.as_str(), *body, *at))
        .collect();
    docs.push(("stray", "kernel alone", start - 10));
    docs.push(("longer", "kernel benchmarks", start - 20));
    docs.push(("undated", "kernel bench", 0));
    let (_dir, index) = dated_fixture(&docs).await;

    assert!(
        !ordered_ids(&index, "kernel bench", SearchOrder::Relevance, 100)
            .contains(&"d000".to_string())
    );
    for query in ["kernel bench", "\"kernel bench\""] {
        assert_eq!(
            ordered_ids(&index, query, SearchOrder::Oldest, 3),
            ["d000", "d001", "d002"],
            "{query}"
        );
        assert_eq!(
            ordered_ids(&index, query, SearchOrder::Newest, 3),
            ["d249", "d248", "d247"],
            "{query}"
        );
    }
    let filters = SearchFilters {
        order: SearchOrder::Oldest,
        ..Default::default()
    };
    let found = index
        .search_keys("kernel bench", &filters, Some(&["p".to_string()]), Some(2))
        .unwrap();
    let keys: Vec<&str> = found.hits.iter().map(|(key, _)| key.as_str()).collect();
    assert_eq!(
        (keys, found.matched),
        (vec!["issue:d000", "issue:d001"], 250)
    );
    assert!(ordered_ids(&index, "kernel/99999", SearchOrder::Oldest, 3).is_empty());
}

#[tokio::test]
async fn equal_dates_keep_one_order_at_every_depth() {
    let (_dir, index) = dated_fixture(&[
        ("z-first", "kestrel", 100),
        ("d", "kestrel kestrel", 200),
        ("b", "a kestrel among many other unrelated words", 200),
        ("a-last", "kestrel", 300),
    ])
    .await;
    index
        .with_writer(|writer| {
            for id in ["c", "a"] {
                writer.add_document(index.tantivy_document(SearchDocument {
                    source_id: id.to_string(),
                    content_type: SearchContentType::Issue,
                    project_id: "p".to_string(),
                    issue_id: None,
                    job_id: None,
                    thread_id: None,
                    role: String::new(),
                    title: String::new(),
                    body: "kestrel in a later segment".to_string(),
                    operator_authored: None,
                    authored_event: None,
                    created_at: 200,
                    turn_id: None,
                    party_threads: Vec::new(),
                    party_issues: Vec::new(),
                    recipient_jobs: Vec::new(),
                }))?;
            }
            writer.commit()?;
            Ok(())
        })
        .unwrap();
    index.reader.reload().unwrap();
    assert!(index.reader.searcher().segment_readers().len() > 1);

    for (order, every) in [
        (
            SearchOrder::Oldest,
            ["z-first", "a", "b", "c", "d", "a-last"],
        ),
        (
            SearchOrder::Newest,
            ["a-last", "a", "b", "c", "d", "z-first"],
        ),
    ] {
        for depth in 1..=every.len() {
            assert_eq!(
                ordered_ids(&index, "kestrel", order, depth),
                every[..depth],
                "{order:?} at {depth}"
            );
        }
    }
}
