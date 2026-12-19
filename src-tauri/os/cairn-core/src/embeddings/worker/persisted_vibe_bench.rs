use super::*;
use crate::embeddings::embedder::{
    stub::ScriptedSource, EmbedGate, EmbedSource, FacetEmbedder, SelectedEmbedOffer,
};
use crate::embeddings::vibes::{axis_key, AxisSet, VibeAxis};
use cairn_core_base::storage::{RowExt, SearchIndex};
use cairn_models::interface::embed::{EmbedError, EmbedRequest, Embeddings};
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};

pub(super) static SELECTION_PROBES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

struct Provider {
    source: Arc<ScriptedSource>,
    barrier: Mutex<Option<(oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    delay: Duration,
}

impl EmbedSource for Provider {
    fn selection(&self) -> Option<String> {
        self.source.selection()
    }
    fn configured(&self) -> bool {
        self.source.configured()
    }
    fn offer(&self) -> Option<SelectedEmbedOffer> {
        self.source.offer()
    }
    fn embed(
        &self,
        selection: &str,
        request: &EmbedRequest,
        cancel: &AtomicBool,
    ) -> Result<Embeddings, EmbedError> {
        let barrier = self.barrier.lock().unwrap().take();
        if let Some((started, release)) = barrier {
            started.send(()).unwrap();
            release.recv_timeout(Duration::from_secs(30)).unwrap();
        }
        std::thread::sleep(self.delay);
        self.source.embed(selection, request, cancel)
    }
}

struct Persisted(mpsc::UnboundedSender<(usize, Instant, usize)>);

impl EventEmitter for Persisted {
    fn emit(&self, event: &str, payload: Value) -> Result<(), String> {
        if event == "db-change"
            && payload["table"] == "event_vibes"
            && payload["action"] == "upsert"
        {
            let at = Instant::now();
            let id = payload["eventId"].as_str().unwrap();
            self.0
                .send((
                    id.parse().unwrap(),
                    at,
                    SELECTION_PROBES.load(Ordering::Relaxed),
                ))
                .unwrap();
        }
        Ok(())
    }

    fn emit_empty(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
}

const VISIBLE: usize = 200;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scenario {
    Burst,
    Promotion,
    Sustained,
}

fn session(id: usize, depth: usize, scenario: Scenario) -> &'static str {
    match id {
        0 => "hold",
        id if id <= depth && scenario == Scenario::Promotion => "c",
        id if id <= depth => ["d", "e"][id % 2],
        id => ["a", "b"][id % 2],
    }
}

fn event(id: usize, session: &str) -> EmbedJob {
    EmbedJob::Event {
        session_id: session.into(),
        event_id: id.to_string(),
        text: format!("Transcript event {id} for chat {session}"),
        position: Some(PositionMeta::new(session, PositionKind::Agent, 1.0)),
    }
}

async fn run_scenario(scenario: Scenario, depth: usize, delay: Duration) {
    let temp = tempfile::tempdir().unwrap();
    let local = Arc::new(
        LocalDb::open_migrated_for_test(temp.path().join("bench.db"))
            .await
            .unwrap(),
    );
    let index = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let dbs = Arc::new(DbState::new(local.clone(), index));
    let n = depth
        + 1
        + if scenario == Scenario::Promotion {
            0
        } else {
            VISIBLE
        };
    let mut seed = String::from("
        INSERT INTO workspaces(id,name,created_at,updated_at) VALUES ('bench','Bench',1,1);
        INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
            VALUES ('bench','bench','Bench','BENCH','/bench',1,1);
        INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES ('bench','bench','running',1,1);
    ");
    use std::fmt::Write;
    for (seq, session) in ["hold", "a", "b", "c", "d", "e"].into_iter().enumerate() {
        writeln!(seed, "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
            VALUES ('{session}','bench','codex','open',{seq},1,1);
            INSERT INTO runs(id,project_id,job_id,session_id,status,start_mode,created_at,updated_at)
            VALUES ('{session}','bench','bench','{session}','exited','new',1,1);").unwrap();
    }
    seed.push_str("INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at) VALUES ");
    for id in 0..n {
        let session = session(id, depth, scenario);
        if id != 0 {
            seed.push(',');
        }
        write!(
            seed,
            "('{id}','{session}','{session}',{id},{id},'assistant','{{}}',1)"
        )
        .unwrap();
    }
    local.execute_batch(&seed).await.unwrap();

    let vibes = Arc::new(VibeState::empty());
    vibes.insert(AxisSet {
        model: axis_key("cairn", "cohere-embed-v4", Some(3)),
        dims: 3,
        axes: ["phase", "friction"]
            .into_iter()
            .map(|name| VibeAxis {
                name: name.into(),
                vector: vec![1.0, 0.0, 0.0],
                percentiles: (0..=100).map(|i| i as f32 / 100.0).collect(),
            })
            .collect(),
    });
    let (finished, mut notifications) = mpsc::unbounded_channel();
    let (started, in_flight) = oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    let source = ScriptedSource::new("persisted-vibe-bench");
    source.answer((0..n).map(|_| Ok(())).collect());
    let embedder = Arc::new(FacetEmbedder::new(
        Arc::new(Provider {
            source: source.clone(),
            barrier: Mutex::new(Some((started, held))),
            delay,
        }),
        Arc::new(EmbedGate::default()),
    ));

    let (sender, receiver) = EmbedSender::channel();
    let visibility = SessionVisibility::default();
    let mut owner = visibility.open();
    owner.replace(vec!["a".into(), "b".into()]);
    SELECTION_PROBES.store(0, Ordering::Relaxed);
    let _worker = spawn_embed_worker(
        receiver,
        embedder,
        dbs,
        Some(vibes),
        Arc::new(Persisted(finished)),
        &visibility,
    );
    sender.send(event(0, "hold")).unwrap();
    tokio::time::timeout(Duration::from_secs(30), in_flight)
        .await
        .unwrap()
        .unwrap();
    for id in 1..=depth {
        sender
            .send(event(id, session(id, depth, scenario)))
            .unwrap();
    }

    let opened = Instant::now();
    let mut sent = Vec::new();
    let baseline_probes = SELECTION_PROBES.load(Ordering::Relaxed);
    if scenario == Scenario::Promotion {
        owner.replace(vec!["c".into()]);
        release.send(()).unwrap();
    } else {
        let interval = Duration::from_millis(20);
        let mut release = Some(release);
        for id in (depth + 1)..n {
            let step = if scenario == Scenario::Burst { 4 } else { 1 };
            let due = opened + interval * ((id - depth - 1) / step) as u32;
            if due > Instant::now() {
                tokio::time::sleep_until(due.into()).await;
            }
            let job = event(id, session(id, depth, scenario));
            sent.push((due, Instant::now()));
            sender.send(job).unwrap();
            if let Some(release) = release.take() {
                release.send(()).unwrap();
            }
        }
    }
    let end = Instant::now();
    let mut completions = vec![None; n];
    let mut probe_end = baseline_probes;
    for _ in 0..n {
        let (id, at, probes) = tokio::time::timeout(Duration::from_secs(60), notifications.recv())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "timed out: {scenario:?} depth {depth}, {} of {n} persisted",
                    completions.iter().flatten().count()
                )
            })
            .unwrap();
        assert!(completions[id].replace(at).is_none(), "duplicate {id}");
        if id > depth {
            probe_end = probe_end.max(probes);
        }
    }
    let stored = local
        .query_one("SELECT COUNT(*) FROM event_vibes", (), |row| row.i64(0))
        .await
        .unwrap();
    assert_eq!(stored as usize, n);
    let requests = source.sent();
    assert_eq!(requests[0].texts.len(), 1);
    assert_eq!(requests.iter().map(|r| r.texts.len()).sum::<usize>(), n);
    let completions: Vec<_> = completions.into_iter().map(Option::unwrap).collect();
    let background = &completions[1..depth + 1];
    let completed_during = background.iter().filter(|&&at| at <= end).count();
    let drain = background
        .iter()
        .max()
        .map_or(Duration::ZERO, |&at| at.saturating_duration_since(end));
    let ms = |duration: Duration| duration.as_secs_f64() * 1000.0;
    let provider_items: std::collections::BTreeMap<_, usize> =
        requests
            .iter()
            .fold(Default::default(), |mut histogram, r| {
                *histogram.entry(r.texts.len()).or_default() += 1;
                histogram
            });
    let mut result = json!({
        "scenario": format!("{scenario:?}"),
        "depth": depth,
        "provider_delay_ms": ms(delay),
        "provider_request_size_histogram": provider_items,
        "persisted": n,
        "background_completed_during_ingress": completed_during,
        "background_drained_after_ingress": depth - completed_during,
        "background_drain_ms": ms(drain),
    });
    if scenario == Scenario::Promotion {
        result["open_to_first_queued_ms"] = json!(ms(*background.iter().min().unwrap() - opened));
    } else {
        let mut latencies: Vec<_> = sent
            .iter()
            .zip(&completions[depth + 1..])
            .map(|(&(_, sent), &done)| done - sent)
            .collect();
        latencies.sort_unstable();
        result["visible_p50_ms"] = json!(ms(latencies[99]));
        result["visible_p95_ms"] = json!(ms(latencies[189]));
        result["max_offered_arrival_slip_ms"] =
            json!(ms(sent.iter().map(|&(due, at)| at - due).max().unwrap()));
        if probe_end != baseline_probes {
            result["selection_probes_per_visible"] =
                json!((probe_end - baseline_probes) as f64 / VISIBLE as f64);
        }
    }
    println!("PERSISTED_VIBE {result}");
    if let Ok(path) = std::env::var("CAIRN_BATCH_PROGRESS") {
        let _ = std::fs::write(path, format!("Completed {scenario:?}, depth {depth}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "wall-clock benchmark; run explicitly with --ignored --nocapture"]
async fn persisted_vibe_benchmark() {
    let delay = std::env::var("CAIRN_VIBE_DELAY_MS").map_or(10, |s| s.parse().unwrap());
    let delay = Duration::from_millis(delay);
    for depth in [0, 64, 1_000, 10_000] {
        run_scenario(Scenario::Burst, depth, delay).await;
    }
    run_scenario(Scenario::Promotion, 1_000, delay).await;
    run_scenario(Scenario::Sustained, 1_000, delay).await;
}
