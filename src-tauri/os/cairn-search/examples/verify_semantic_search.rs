use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::storage::{LocalDb, MigrationRunner, SearchIndex, TURSO_MIGRATIONS};
use cairn_embeddings::embedder::Corpus;
use cairn_embeddings::gateway_embedder;
use cairn_embeddings::turns::{
    embed_pending, pending_count, turn_excerpts, Scope, SemanticSearch, SWEEP_LIMIT,
};
use cairn_search::{search_content, SemanticLane};

async fn register_anonymous_device() -> String {
    let base =
        std::env::var("CAIRN_API_URL").unwrap_or_else(|_| "https://api.cairn.computer".to_string());
    let body: serde_json::Value = cairn_tls::client()
        .clone()
        .post(format!("{base}/tokens/device/anonymous"))
        .json(&serde_json::json!({ "device_id": uuid::Uuid::new_v4().to_string() }))
        .send()
        .await
        .expect("anonymous device registration request")
        .json()
        .await
        .expect("anonymous device registration response");
    body["token"]
        .as_str()
        .expect("anonymous device response carries a token")
        .to_string()
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    cairn_checkenv::install_checkout_identity(env!("CARGO_MANIFEST_DIR"));
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some((db_path, queries)) = args.split_first() else {
        eprintln!("usage: verify_semantic_search <DB_PATH> <QUERY>...");
        std::process::exit(1);
    };

    let jwt = match std::env::var("CAIRN_DEVICE_JWT")
        .ok()
        .filter(|jwt| !jwt.is_empty())
    {
        Some(jwt) => jwt,
        None => register_anonymous_device().await,
    };
    let embedder = gateway_embedder(jwt);

    let db = std::sync::Arc::new(
        LocalDb::open(std::path::PathBuf::from(db_path))
            .await
            .expect("open database"),
    );
    let applied = MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .expect("apply migrations");
    eprintln!("applied {} migration(s)", applied.len());

    let budget: usize = std::env::var("SWEEP_TURNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2000);
    let key = embedder
        .active(cairn_embeddings::Corpus::Turns)
        .expect("the gateway offer is always selected here");
    eprintln!(
        "{} turn(s) pending; sweeping up to {budget}",
        pending_count(&db, &key).await.unwrap_or(0)
    );

    let started = std::time::Instant::now();
    let mut embedded = 0usize;
    while embedded < budget {
        match embed_pending(
            &db,
            embedder.as_ref(),
            Scope::History { floor: None },
            SWEEP_LIMIT,
        )
        .await
        {
            Ok(Some(summary)) => {
                embedded += summary.embedded + summary.tombstoned;
                if !summary.remaining {
                    break;
                }
                if embedded.is_multiple_of(SWEEP_LIMIT * 8) {
                    eprintln!("  ... {embedded} turns in {:?}", started.elapsed());
                }
            }
            Ok(None) => {
                eprintln!("gateway declined (no account) — stopping");
                break;
            }
            Err(error) => {
                eprintln!("sweep failed: {error}");
                break;
            }
        }
    }
    eprintln!("swept {embedded} turn(s) in {:?}\n", started.elapsed());

    let index = std::env::var("SEARCH_INDEX")
        .ok()
        .map(|path| SearchIndex::open_or_create(path).expect("open search index"));

    let semantic = std::sync::Arc::new(SemanticSearch::new());
    semantic
        .refresh(&db, embedder.active(Corpus::Turns), 0, false)
        .await
        .expect("load the turn vectors");
    for query in queries {
        println!("=== {query} ===");
        let started = std::time::Instant::now();
        let scored = match semantic
            .rank_turns(
                &db,
                embedder.as_ref(),
                None,
                query,
                Some(15),
                started + std::time::Duration::from_secs(30),
                &mut Default::default(),
            )
            .await
        {
            Ok(scored) => scored,
            Err(decline) => {
                println!("  ({})\n", decline.line());
                continue;
            }
        };
        let elapsed = started.elapsed();
        let turn_ids: Vec<String> = scored.iter().map(|t| t.turn_id.clone()).collect();
        let excerpts = turn_excerpts(&db, &turn_ids, 220).await;
        for turn in &scored {
            let excerpt = excerpts
                .get(&turn.turn_id)
                .map(|e| e.text.replace('\n', " "))
                .unwrap_or_else(|| "(no excerpt)".to_string());
            println!("  {:.3}  {excerpt}", turn.similarity);
        }
        println!("  [ranked in {elapsed:?}]");

        let Some(index) = index.as_ref() else {
            println!();
            continue;
        };
        let text_only = search_content(&db, index, query, None, ReadLimits::Paged, None)
            .await
            .expect("text-only search");
        let started = std::time::Instant::now();
        let fused = search_content(
            &db,
            index,
            query,
            None,
            ReadLimits::Paged,
            Some(SemanticLane {
                db: db.clone(),
                search: semantic.clone(),
                embedder: embedder.clone(),
            }),
        )
        .await
        .expect("fused search");
        let elapsed = started.elapsed();

        let text_ids: std::collections::HashSet<&str> =
            text_only.iter().map(|r| r.id.as_str()).collect();
        println!(
            "  -- fused: {} row(s) in {elapsed:?} (text-only: {}) --",
            fused.len(),
            text_only.len()
        );
        for (position, result) in fused.iter().enumerate().take(12) {
            let lane = if text_ids.contains(result.id.as_str()) {
                "text"
            } else {
                "SEM "
            };
            println!(
                "  {position:>2} {lane} {} ×{}  {}",
                result.uri,
                result.hit_count,
                result
                    .snippet
                    .iter()
                    .map(|span| span.text.as_str())
                    .collect::<String>()
                    .chars()
                    .take(90)
                    .collect::<String>()
            );
        }
        println!();
    }
}
