use super::super::corpus::*;
use super::machines::{
    covered_runner_rows, modeled_executor, retained_spans, runner_event_kind, self_update_effect,
};
use super::output::{write_extracted, OutputGuard};
use super::regions::{split_windows, validate_capture_window};
use super::rows::{entry_admission_kind, Row, RunnerRow};
use super::{extract_with_options, ExtractOptions};
use crate::runner_events::RunnerEventKind;
use cairn_common::executor_protocol::{PlacementWorkClass, EXECUTOR_PROTOCOL_VERSION};
use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
use cairn_db::turso::Builder;
use serde_json::{json, Value as Json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[test]
fn pre_seat_window_and_joined_origin_boundaries() {
    assert!(validate_capture_window(SEAT_MODEL_CUTOFF_UNIX_MS - 1).is_ok());
    assert!(validate_capture_window(SEAT_MODEL_CUTOFF_UNIX_MS).is_err());
    assert!(validate_capture_window(SEAT_MODEL_CUTOFF_UNIX_MS + 1).is_err());
    use RequestOrigin::*;
    for (cadence, expected) in [
        (Some("requested"), RequestOriginRequestedCadence),
        (Some("write"), RequestOriginOrdinary),
        (Some("handoff"), RequestOriginOrdinary),
        (Some("carried"), RequestOriginOrdinary),
        (Some("main_cadence"), RequestOriginMainCadence),
        (Some("unknown"), JoinedOriginIncomplete),
        (None, JoinedOriginIncomplete),
    ] {
        assert_eq!(RequestOrigin::from_cadence(cadence), expected);
        assert_eq!(RequestOrigin::of_joined([expected, expected]), expected);
    }
    assert_eq!(RequestOrigin::of_joined([]), NoJoin);
    assert_eq!(
        RequestOrigin::of_joined([
            RequestOrigin::from_cadence(Some("write")),
            RequestOrigin::from_cadence(Some("handoff")),
        ]),
        RequestOriginOrdinary
    );
    assert_eq!(
        RequestOrigin::of_joined([RequestOriginRequestedCadence, RequestOriginOrdinary,]),
        JoinedOriginConflict
    );
    assert_eq!(
        RequestOrigin::of_joined([RequestOriginOrdinary, JoinedOriginIncomplete,]),
        JoinedOriginConflict
    );
}
fn machine() -> Machine {
    serde_json::from_value(json!({
    "id":"secret-host","os":"linux","arch":"x86_64","role":"general","cores":8,
    "concurrency_limit":8,"total_memory_bytes":34359738368u64,"memory_budget_bytes":17179869184u64,
    "compile_slots":1,"toolchains":["secret-toolchain"],"disk_free_bytes":1099511627776u64,
    "peer_protocol_version":cairn_common::executor_protocol::PeerProtocol::CURRENT.version(),
    "colocated":true,"derived":false
})).unwrap()
}
fn snapshot(path: &Path) -> Vec<Option<Vec<u8>>> {
    cairn_db::storage::db_set_paths(path)
        .iter()
        .map(|p| std::fs::read(p).ok())
        .collect()
}
#[tokio::test]
async fn single_pass_extraction_matches_legacy_corpus_bytes() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path();
    std::fs::create_dir(temp.path().join(".cairn")).unwrap();
    std::fs::write(
        temp.path().join(".cairn/config.yaml"),
        "checks:\n  alpha:\n    command: cargo test -p alpha\n  beta:\n    command: bun test beta\n",
    )
    .unwrap();
    let git = |args: &[&str]| {
        let output = cairn_common::git_command::git()
            .current_dir(repo)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{:?}", output);
    };
    git(&["init", "--initial-branch=fixture"]);
    git(&["add", ".cairn/config.yaml"]);
    git(&[
        "-c",
        "user.name=Fixture",
        "-c",
        "user.email=fixture@example.test",
        "-c",
        "commit.gpgsign=false",
        "commit",
        "-m",
        "fixture",
    ]);
    let path = repo.join("cairn.db");
    let db = Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let epoch = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS;
    for sql in [
        "CREATE TABLE cairn_schema_migrations(version TEXT PRIMARY KEY, name TEXT, applied_at INTEGER)",
        "INSERT INTO cairn_schema_migrations VALUES('0001','fixture',1)",
        "CREATE TABLE projects(id TEXT PRIMARY KEY, repo_path TEXT)",
        "CREATE TABLE execution_queue(event_id TEXT PRIMARY KEY,entry_id TEXT,request_id TEXT,project_id TEXT,state TEXT,executor_id TEXT,generation INTEGER,decline_reason TEXT,constraints_json TEXT,scoring_json TEXT,horizon_unix_ms INTEGER,created_at INTEGER,sequence INTEGER,attempt_id TEXT)",
        "CREATE TABLE runner_events(id TEXT PRIMARY KEY,kind TEXT,occurred_at_ms INTEGER,executor_id TEXT,detail_json TEXT)",
        "CREATE TABLE check_requests(request_id TEXT,project_id TEXT,commit_sha TEXT,suite TEXT,id TEXT PRIMARY KEY,selection TEXT,consumer TEXT,cadence TEXT)",
        "CREATE TABLE check_result_observations(id TEXT PRIMARY KEY,project_id TEXT,commit_sha TEXT,check_name TEXT,executor_id TEXT,executor_connection_generation INTEGER,executor_started_at_unix_ms INTEGER,duration_ms INTEGER,phase_compile_ms INTEGER,execution_warmth TEXT,executor_device_id TEXT,toolchain_fingerprint TEXT,executor_finished_at_unix_ms INTEGER)",
        "CREATE TABLE executor_enrollments(enrolled_endpoint_id TEXT,executor_name TEXT,device_kind TEXT,PRIMARY KEY (device_kind,enrolled_endpoint_id))",
        "CREATE TABLE command_duration_profiles(command_identity TEXT,executor_class TEXT,warmth TEXT,updated_at_unix_ms INTEGER,recent_duration_ms TEXT,os TEXT,arch TEXT,toolchain_fingerprint TEXT)",
    ] {
        conn.execute(sql, ()).await.unwrap();
    }
    conn.execute(
        "INSERT INTO projects VALUES('p',?1)",
        [repo.to_str().unwrap()],
    )
    .await
    .unwrap();
    conn.execute(
        &format!("WITH RECURSIVE items(i) AS (VALUES(524) UNION ALL SELECT i-1 FROM items WHERE i>0),
            bursts(b) AS (VALUES(1),(0)), states(seq,state,delay) AS (VALUES(2,'completed',50000),(1,'claimed',40000),(0,'queued',0))
            INSERT INTO execution_queue
            SELECT printf('event-%d-%04d-%d',b,i,seq),printf('entry-%d-%04d',b,i),
                printf('request-%d-%04d',b,i),'p',state,
                CASE WHEN i=0 AND seq=1 THEN 'second-host' ELSE 'secret-host' END,
                CASE WHEN i=0 AND seq=1 THEN 8 ELSE 7 END,NULL,
                '{{\"mobility\":\"spillEligible\"}}',
                CASE WHEN i%2=0 THEN '{{\"priority\":\"reviewCheck\",\"reservation\":{{\"memoryBytes\":1,\"diskGrowthBytes\":0,\"concurrencyUnits\":1}}}}'
                ELSE '{{\"priority\":\"writeCheck\",\"reservation\":{{\"memoryBytes\":1,\"diskGrowthBytes\":0,\"concurrencyUnits\":1}}}}' END,
                {epoch}+b*9000000+1000000+i*100+150000,
                {epoch}+b*9000000+1000000+CASE WHEN seq=1 THEN (i/2)*200 ELSE i*100 END+delay,
                seq,'attempt'
            FROM items CROSS JOIN bursts CROSS JOIN states"),
        (),
    ).await.unwrap();
    for sql in [
        "INSERT INTO check_requests SELECT request_id,'p','fixture',CASE WHEN sequence=0 THEN 'alpha' ELSE 'beta' END,event_id,NULL,'requested','requested' FROM execution_queue WHERE entry_id LIKE '%-0000' AND sequence<2".into(),
        format!("INSERT INTO runner_events VALUES('runner-z','retention_pass',{epoch}+1000001,NULL,'{{}}'),('runner-a','retention_pass',{epoch}+1000001,NULL,'{{}}')"),
        "INSERT INTO check_result_observations
              SELECT 'obs-z-'||entry_id,'p','fixture','beta','secret-host',7,created_at-2000,301,0,'cold','device','toolchain',created_at-1699
              FROM execution_queue WHERE sequence=1 AND entry_id LIKE '%-0000'".into(),
        "INSERT INTO check_result_observations
              SELECT 'obs-a-'||entry_id,'p','fixture','alpha','secret-host',7,created_at-2000,300,0,'cold','device','toolchain',created_at-1700
              FROM execution_queue WHERE sequence=1 AND entry_id LIKE '%-0000'".into(),
        format!("WITH RECURSIVE filler(i) AS (VALUES(2100) UNION ALL SELECT i-1 FROM filler WHERE i>0)
               INSERT INTO check_result_observations
               SELECT printf('filler-%04d',i),'p','missing','alpha','secret-host',7,CASE WHEN i=2100 THEN 'unknown' WHEN i%2=0 THEN NULL ELSE {epoch}+5000000 END,20,0,'cold','device','toolchain',NULL FROM filler"),
    ] {
        conn.execute(&sql, ()).await.unwrap();
    }
    let check = serde_yaml::from_str("command: cargo test -p alpha").unwrap();
    let identity = crate::check_declaration::configured_check_resource_key("alpha", &check);
    conn.execute(
        "INSERT INTO command_duration_profiles
             SELECT ?1,'device:secret-host','cold',executor_finished_at_unix_ms,'[300]','linux','x86_64','toolchain'
             FROM check_result_observations WHERE id LIKE 'obs-a-%'",
        [identity],
    ).await.unwrap();
    drop(conn);
    drop(db);

    let started = std::time::Instant::now();
    const FIXTURE_PEER_PROTOCOL: u32 = 219;
    let primary = Machine {
        peer_protocol_version: cairn_common::executor_protocol::MIN_SUPPORTED_EXECUTOR_PROTOCOL,
        ..machine()
    };
    let secondary = Machine {
        id: "second-host".into(),
        colocated: false,
        ..primary.clone()
    };
    let mut result = extract_with_options(&ExtractOptions {
        clone: path,
        capacity_snapshot: CaptureSnapshot {
            machines: vec![primary, secondary],
            host_memory_groups: BTreeMap::new(),
            first_post_base_journal_at_ms: None,
        },
        capacity_snapshot_sha256: "fixture-snapshot".into(),
        base_commit: "fixture".into(),
        suite_commands: BTreeMap::new(),
        salt: [17; 32],
    })
    .await
    .unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed < std::time::Duration::from_secs(30),
        "extraction took {elapsed:?}"
    );
    let evidence = &result.tuning.traces[0].service_evidence;
    assert_eq!(
        evidence.iter().map(|e| e.duration_ms).collect::<Vec<_>>(),
        [300, 301, 300]
    );
    assert!(evidence
        .iter()
        .all(|e| e.work_class == PlacementWorkClass::ReviewChecks));
    assert_eq!(
        result.summary.tuning_sha256,
        sha256(&result.tuning.to_jsonl().unwrap())
    );
    assert_eq!(
        result.summary.heldout_sha256,
        sha256(&result.heldout.to_jsonl().unwrap())
    );

    // WHY: changes to the build's protocol and unused event vocabulary are not extraction changes.
    for corpus in [&mut result.tuning, &mut result.heldout] {
        corpus.header.peer_protocol_basis = FIXTURE_PEER_PROTOCOL;
        for machine in &mut corpus.machines {
            machine.peer_protocol_version = FIXTURE_PEER_PROTOCOL;
        }
        corpus
            .header
            .runner_events
            .kinds
            .retain(|kind| kind.rows != 0);
    }
    result
        .summary
        .outside_retained_spans
        .kinds
        .retain(|kind| kind.rows != 0);
    let tuning = result.tuning.to_jsonl().unwrap();
    let heldout = result.heldout.to_jsonl().unwrap();
    result.summary.tuning_sha256 = sha256(&tuning);
    result.summary.heldout_sha256 = sha256(&heldout);
    let bytes = [
        tuning,
        heldout,
        serde_json::to_vec_pretty(&result.provenance).unwrap(),
        serde_json::to_vec_pretty(&result.summary).unwrap(),
    ];
    println!("fixture extraction took {elapsed:?}");
    let legacy_hashes = [
        "94c50845dff236feb413281fcf8e06744eb7fd1b7517e494cf6c35c44ebd4bbe",
        "2dd292906a03082e827423fb901c4fcb516a2c6128dc423fb96c7c458574bd50",
        "0446cd334cb2fafddff0e7285ec00d093aac2bbe29fecd8c77b6d7d7acf61929",
        "d72bb00f787f5f2de1ea6c4046517e42fa73a8e4af5f8e9671deb1d305e84c81",
    ];
    for ((label, bytes), expected) in ["tuning", "heldout", "provenance", "summary"]
        .into_iter()
        .zip(bytes)
        .zip(legacy_hashes)
    {
        assert_eq!(sha256(&bytes), expected, "{label} bytes changed");
    }
}

#[tokio::test]
async fn journaled_extraction_quarantines_old_context_and_replays_the_v3_rows() {
    let db = cairn_core_base::storage::migrated_test_db("journaled-placement-extraction").await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','w','P','P','/repo',1,1);",
    )
    .await
    .unwrap();
    let epoch = SEAT_MODEL_CUTOFF_UNIX_MS + 1_000;
    let constraints = json!({"repository":"fixture","mobility":"spillEligible"});
    let original = json!({"priority":"reviewCheck","reservation":{"memoryBytes":1,"diskGrowthBytes":0,"concurrencyUnits":1}});
    let insert = |entry: &'static str, sequence: i64, state: &'static str, at: u64, score: Json| {
        let constraints = constraints.to_string();
        let db = &db;
        let horizon = at
            + if entry == "heldout" {
                6 * 60 * 60_000
            } else {
                60_000
            };
        async move {
            db.execute(
                "INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,generation,constraints_json,scoring_json,horizon_unix_ms,created_at)
                     VALUES(?1,?2,?3,'inc',?2,'attempt','p',?4,'secret-host',7,?5,?6,?7,?8)",
                cairn_db::turso::params![format!("{entry}-{sequence}"),entry,sequence,state,constraints,score.to_string(),horizon as i64,at as i64],
            ).await.unwrap();
        }
    };
    let mut old = original.clone();
    old["placement_replay_schema_version"] = json!(2);
    for (seq, state, at) in [
        (0, "queued", epoch - 100_000),
        (1, "claimed", epoch - 50_000),
        (2, "completed", epoch - 1),
    ] {
        insert("old", seq, state, at, old.clone()).await;
    }
    for (entry, start) in [("tuning", epoch), ("heldout", epoch + 9_000_000)] {
        let mut score = original.clone();
        if entry == "heldout" {
            score["priority"] = json!("agentInteractive");
        }
        score["placement_replay_schema_version"] = json!(3);
        score["peer_protocol_basis"] = json!(EXECUTOR_PROTOCOL_VERSION);
        score["waitingSinceUnixMs"] = json!(if entry == "tuning" {
            start
        } else {
            start - 200
        });
        score["structuredSeat"] = json!({"variant":"Cadence","standing_from_unix_ms":start+30_000,"answers_ordinary":false});
        let mut stale = score.clone();
        stale["processEvidenceByExecutor"] =
            json!({"detached-host": crate::process_evidence::ProcessEvidence::default()});
        stale["hardKeyFactsByExecutor"] = json!({"detached-host": {
            "total_bytes": null,
            "standing_bytes": 0,
            "memory_budget_bytes": 100,
            "bound_bytes": null,
            "context": "detached",
            "kernel_kills": true,
            "memory_fit_demand_bytes": 12,
            "memory_fit_floor_bytes": 0
        }});
        let mut first_charge = score.clone();
        first_charge["journalEvent"] = json!("memoryChargesResolved");
        first_charge["memoryChargeBytesByExecutor"] = json!({"secret-host":23,"second-host":41});
        let mut reseat = score.clone();
        reseat["structuredSeat"]["answers_ordinary"] = json!(true);
        reseat["journalEvent"] = json!("seatChanged");
        let mut final_charge = reseat.clone();
        final_charge["journalEvent"] = json!("memoryChargesResolved");
        final_charge["memoryChargeBytesByExecutor"] = json!({"secret-host":37});
        let mut binding = reseat.clone();
        binding.as_object_mut().unwrap().remove("journalEvent");
        for (seq, state, at, scoring) in [
            (0, "queued", start, score),
            (1, "queued", start + 1, first_charge),
            (2, "queued", start + 3, reseat),
            (3, "queued", start + 5, final_charge),
            (4, "queued", start + 6, stale),
            (5, "offered", start + 39_990, binding.clone()),
            (6, "claimed", start + 40_000, binding.clone()),
            (7, "completed", start + 50_000, binding),
        ] {
            insert(entry, seq, state, at, scoring).await;
        }
    }
    for (id, kind, at, detail) in [
        ("attach", "executor_attached", epoch - 2, json!({})),
        (
            "release",
            "headroom_release_sent",
            epoch + 10,
            json!({"entryId":"tuning"}),
        ),
    ] {
        db.execute("INSERT INTO runner_events(id,runner_incarnation,kind,occurred_at_ms,executor_id,generation,detail_json) VALUES(?1,'inc',?2,?3,'secret-host',7,?4)",
            cairn_db::turso::params![id,kind,at as i64,detail.to_string()]).await.unwrap();
    }
    let path = db.path().to_owned();
    drop(db);
    let options = ExtractOptions {
        clone: path.clone(),
        capacity_snapshot: CaptureSnapshot {
            machines: vec![
                machine(),
                Machine {
                    id: "second-host".into(),
                    ..machine()
                },
            ],
            host_memory_groups: BTreeMap::new(),
            first_post_base_journal_at_ms: Some(epoch - 100_000),
        },
        capacity_snapshot_sha256: "snapshot".into(),
        base_commit: "base".into(),
        suite_commands: BTreeMap::new(),
        salt: [17; 32],
    };
    let result = extract_with_options(&options).await.unwrap();
    for corpus in [&result.tuning, &result.heldout] {
        assert_eq!(corpus.header.schema_version, SCHEMA_VERSION);
        assert_eq!(corpus.header.sizing_era, SizingEra::JournaledV1);
        assert_eq!(corpus.header.seat_model, SeatModel::JournaledV1);
        assert_eq!(
            corpus.header.release_policy.new_base_first_journal_unix_ms,
            Some(epoch - 100_000)
        );
        let [trace] = corpus.traces.as_slice() else {
            panic!("one v3 trace per split")
        };
        let [arrival] = trace.arrivals.as_slice() else {
            panic!("one v3 arrival per trace")
        };
        assert!(arrival.queued_at_unix_ms >= epoch);
        assert_eq!(arrival.waiting_since_ms, 0);
        if corpus.header.split == Split::Heldout {
            assert_eq!(arrival.priority, CellPriority::AgentInteractive);
            assert_eq!(arrival.horizon_ms - arrival.at_ms, 6 * 60 * 60_000);
            assert_eq!(arrival.reserve_from_ms, 15 * 60_000);
        }
        assert_eq!(
            arrival.at_ms,
            if corpus.header.split == Split::Heldout {
                200
            } else {
                0
            }
        );
        assert!(trace.initial_running.is_empty());
        assert!(arrival.process_evidence_by_machine.is_empty());
        assert!(arrival.hard_key_facts_by_machine.is_empty());
        assert_eq!(trace.offer_latency_ms, 10);
        assert_eq!(
            arrival
                .memory_charge_bytes_by_machine
                .as_ref()
                .unwrap()
                .values()
                .copied()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([37, 41])
        );
        assert_eq!(
            trace.seat_changes.as_ref().unwrap()[0].at_ms,
            arrival.at_ms + 3
        );
    }
    assert!(result.tuning.header.runner_events.kinds.iter().any(|row| {
        row.kind == RunnerEventKind::HeadroomReleaseSent.as_str()
            && row.class == RunnerEventClass::Ignored(IgnoredRunnerEvent::HeadroomRelease)
            && row.rows == 1
    }));
    let db = cairn_core_base::storage::LocalDb::open(&path)
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,generation,constraints_json,scoring_json,horizon_unix_ms,created_at)
             SELECT event_id||'-unpriced', 'unpriced', sequence, runner_incarnation, request_id, attempt_id, project_id,
                CASE sequence WHEN 0 THEN 'queued' ELSE 'cancelled' END, NULL, NULL, constraints_json, scoring_json, horizon_unix_ms, created_at
             FROM execution_queue WHERE entry_id='tuning' AND sequence IN (0,7)"
    ).await.unwrap();
    drop(db);
    let error = extract_with_options(&options).await.err().unwrap();
    assert!(error.contains("more than 10%"), "{error}");
    let db = cairn_core_base::storage::LocalDb::open(&path)
        .await
        .unwrap();
    db.execute_script(
        "WITH copies(id) AS (VALUES(1),(2),(3),(4),(5),(6),(7),(8))
             INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,generation,constraints_json,scoring_json,horizon_unix_ms,created_at)
             SELECT event_id||'-copy-'||copies.id, entry_id||'-copy-'||copies.id, sequence, runner_incarnation, request_id, attempt_id, project_id,
                state, executor_id, generation, constraints_json, scoring_json, horizon_unix_ms, created_at
             FROM execution_queue CROSS JOIN copies WHERE entry_id='tuning'"
    ).await.unwrap();
    drop(db);
    let with_exclusion = extract_with_options(&options).await.unwrap();
    let exclusions = &with_exclusion.tuning.header.exclusions;
    assert_eq!(exclusions.retained_arrivals, 9);
    assert_eq!(exclusions.excluded_arrivals, 1);
    assert_eq!(exclusions.by_reason[0].reason, ExclusionReason::NeverPriced);
    assert_eq!(exclusions.by_reason[0].arrivals, 1);
    assert_eq!(
        with_exclusion.heldout.header.exclusions.excluded_arrivals,
        0
    );
    for (suffix, entry, at, scoring, predicate, expected) in [
        ("crossing", "old", "CASE WHEN sequence=2 THEN created_at+100 ELSE created_at END", "scoring_json", "1", "more than 10%"),
        ("seatless", "tuning", "created_at", "CASE WHEN sequence=0 THEN json_remove(scoring_json,'$.structuredSeat') ELSE scoring_json END", "1", "structuredSeat"),
        ("chargeless", "tuning", "created_at", "scoring_json", "sequence NOT IN (1,3)", "lacks final machine charges"),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let variant_path = temp.path().join("cairn.db");
        for (from, to) in cairn_db::storage::db_set_paths(&path)
            .into_iter().zip(cairn_db::storage::db_set_paths(&variant_path))
        {
            if from.exists() {
                std::fs::copy(from, to).unwrap();
            }
        }
        let db = cairn_core_base::storage::LocalDb::open(&variant_path).await.unwrap();
        db.execute_script(format!(
            "INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,generation,constraints_json,scoring_json,horizon_unix_ms,created_at)
                 SELECT event_id||'-{suffix}',entry_id||'-{suffix}',sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,generation,constraints_json,{scoring},horizon_unix_ms,{at}
                 FROM execution_queue WHERE entry_id='{entry}' AND {predicate}"
        )).await.unwrap();
        drop(db);
        let mut variant = options.clone();
        variant.clone = variant_path;
        let error = extract_with_options(&variant).await.err().unwrap();
        assert!(error.contains(expected), "{error}");
    }
}

#[tokio::test]
async fn migrated_extraction_joins_classifies_splits_and_preserves_source() {
    let db = cairn_core_base::storage::migrated_test_db("placement-extraction").await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
            VALUES('p','w','P','P','/Users/operator/secret',1,1);",
    )
    .await
    .unwrap();
    let sentinel = "/Users/operator/secret fake-api-key secret@example.com 123e4567-e89b-12d3-a456-426614174000";
    let constraints = json!({"repository":sentinel,"mobility":"spillEligible","selector":{"name":"secret-host"},"verdictPlatforms":["linux"],"homeAffinity":{"previousExecutorId":null}});
    let scoring = json!({"priority":"reviewCheck","reservation":{"memoryBytes":1,"diskGrowthBytes":0,"concurrencyUnits":1},"affinityKey":sentinel,"placementDecision":{"diagnostic":sentinel}});
    for (burst, start) in [(0, 1_000_000u64), (1, 10_000_000)] {
        for item in 0..3 {
            let start = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + start + item * 5000;
            let id = format!("raw-entry-{burst}-{item}");
            let request = format!("physical-{burst}-{item}");
            let attempt = if burst == 1 && item == 0 {
                cairn_common::executor_protocol::RESIDENCY_ACQUIRE_ATTEMPT_ID.to_owned()
            } else {
                format!("raw-attempt-{burst}-{item}")
            };
            let transitions = vec![
                (0, "queued", start),
                (1, "offered", start + 39_990),
                (2, "claimed", start + 40_000),
                (3, "completed", start + 50_000),
            ];
            for (sequence, state, at) in transitions {
                let mut row_scoring = scoring.clone();
                if burst == 1 {
                    row_scoring["placement_replay_schema_version"] = json!(2);
                }
                if sequence > 0 && item == 0 {
                    let evidence = super::super::super::resource_profiles::ProcessEvidence {
                        demand: Some(super::super::super::resource_profiles::ProcessDemand {
                            peak_bytes: if sequence == 1 { 50 } else { 99 },
                            name: Some(sentinel.into()),
                            suite: Some(sentinel.into()),
                            measured_on: Some(sentinel.into()),
                            kills_here: None,
                            basis: Default::default(),
                        }),
                        ..Default::default()
                    };
                    row_scoring["processEvidenceByExecutor"] = json!({"secret-host": evidence});
                    row_scoring["hardKeyFactsByExecutor"] = json!({"secret-host": {
                        "total_bytes": null,
                        "standing_bytes": 7,
                        "memory_budget_bytes": 100,
                        "bound_bytes": null,
                        "context": sentinel,
                        "kernel_kills": true,
                        "memory_fit_demand_bytes": if sequence == 1 { 150 } else { 199 },
                        "memory_fit_floor_bytes": 125
                    }});
                }
                db.execute("INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,generation,detail,constraints_json,scoring_json,horizon_unix_ms,created_at) VALUES(?1,?2,?3,'incarnation',?4,?11,'p',?5,'secret-host',7,?6,?7,?8,?9,?10)",
                    cairn_db::turso::params![format!("{id}-{sequence}"),id.clone(),sequence as i64,request.clone(),state,sentinel,constraints.to_string(),row_scoring.to_string(),(start+100_000) as i64,at as i64,attempt.clone()]).await.unwrap();
            }
            if item == 0 {
                db.execute("INSERT INTO check_requests(id,project_id,suite,consumer,requester_ref,priority,state,commit_sha,request_id,accepted_at_ms,state_since_ms,updated_ms,selection) VALUES(?1,'p','rust-tests','requested','operator','reviewCheck','recorded','base',?2,1,1,1,?3)",
                    cairn_db::turso::params![format!("request-{burst}"),request,if burst == 0 { None } else { Some("full") }]).await.unwrap();
            }
            if item == 1 {
                db.execute("INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,executor_id,executor_connection_generation,executor_started_at_unix_ms,phase_compile_ms,execution_warmth,output_tail) VALUES(?1,'p','base','tree','unknown-suite','input','env',0,'passed',1,1,1,1,?2,10000,'review','secret-host',7,?3,1000,'cold',?4)",
                    cairn_db::turso::params![format!("observation-{burst}"),(start+50_000) as i64,(start+40_000) as i64,sentinel]).await.unwrap();
            }
        }
    }
    for (seq, state, at) in [
        (0, "queued", 100_000u64),
        (1, "claimed", 100_001),
        (2, "completed", 1_045_000),
    ] {
        db.execute("INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,generation,constraints_json,scoring_json,horizon_unix_ms,created_at) VALUES(?1,'resident',?2,'inc','resident','a','p',?3,'secret-host',7,?4,?5,?7,?6)",
            cairn_db::turso::params![format!("resident-{seq}"),seq as i64,state,constraints.to_string(),scoring.to_string(),(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + at) as i64,(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + 2_000_000) as i64]).await.unwrap();
    }
    for (id, kind, executor, at, detail) in [
        ("rt-retention", "retention_pass", None, 1_020_000u64, "{}"),
        ("rt-started", "runner_started", None, 10_000_000, "{}"),
        (
            "rt-probe",
            "executor_reach_probed",
            Some("secret-host"),
            10_030_000,
            "not json",
        ),
        (
            "rt-refused",
            "operator_request_accept_refused",
            None,
            10_060_000,
            "{}",
        ),
        ("rt-between", "runtime_stall", None, 5_000_000, "{}"),
        ("rt-gap", "journal_gap", None, 5_000_001u64, "{}"),
        ("rt-after", "retention_pass", None, 10_060_001, "{}"),
    ] {
        db.execute("INSERT INTO runner_events(id,runner_incarnation,kind,occurred_at_ms,executor_id,detail_json) VALUES(?1,'inc',?2,?3,?4,?5)",
            cairn_db::turso::params![id,kind,(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + at) as i64,executor,detail]).await.unwrap();
    }
    let path = db.path().to_owned();
    drop(db);
    let before = snapshot(&path);
    let options = ExtractOptions {
        clone: path.clone(),
        capacity_snapshot: CaptureSnapshot {
            machines: vec![
                machine(),
                Machine {
                    id: "second-host".into(),
                    ..machine()
                },
            ],
            host_memory_groups: BTreeMap::new(),
            first_post_base_journal_at_ms: None,
        },
        capacity_snapshot_sha256: "snapshot".into(),
        base_commit: "base".into(),
        suite_commands: BTreeMap::from([(
            ("p".into(), "base".into(), "rust-tests".into()),
            "cargo test -p example".into(),
        )]),
        salt: [17; 32],
    };
    let result = extract_with_options(&options).await.unwrap();
    assert_eq!(snapshot(&path), before, "source database trio changed");
    let variant = tempfile::tempdir().unwrap();
    let variant_path = variant.path().join("cairn.db");
    for (from, to) in cairn_db::storage::db_set_paths(&path)
        .into_iter()
        .zip(cairn_db::storage::db_set_paths(&variant_path))
    {
        if from.exists() {
            std::fs::copy(from, to).unwrap();
        }
    }
    let variant_db = cairn_core_base::storage::LocalDb::open(&variant_path)
        .await
        .unwrap();
    variant_db
        .execute("UPDATE check_requests SET cadence='requested'", ())
        .await
        .unwrap();
    drop(variant_db);
    let mut variant_options = options.clone();
    variant_options.clone = variant_path.clone();
    let present = extract_with_options(&variant_options).await.unwrap();
    for corpus in [&present.tuning, &present.heldout] {
        assert_eq!(
            corpus.traces[0].arrivals[0].request_origin,
            RequestOrigin::RequestOriginRequestedCadence
        );
    }
    let variant_db = cairn_core_base::storage::LocalDb::open(&variant_path)
        .await
        .unwrap();
    variant_db
        .execute(
            "ALTER TABLE check_requests RENAME COLUMN cadence TO historical_cadence",
            (),
        )
        .await
        .unwrap();
    drop(variant_db);
    let absent = extract_with_options(&variant_options).await.unwrap();
    for corpus in [&absent.tuning, &absent.heldout] {
        assert_eq!(
            corpus.traces[0].arrivals[0].request_origin,
            RequestOrigin::JoinedOriginIncomplete
        );
        assert_eq!(corpus.request_origin_counts().joined_origin_incomplete, 1);
        assert_eq!(corpus.request_origin_counts().no_join, 2);
    }
    let variant_db = cairn_core_base::storage::LocalDb::open(&variant_path)
        .await
        .unwrap();
    variant_db.execute("INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,generation,constraints_json,scoring_json,horizon_unix_ms,created_at) VALUES('orphan-claim','orphan',1,'inc','orphan','a','p','claimed','secret-host',7,?1,?2,?3,?4)",
        cairn_db::turso::params![constraints.to_string(),scoring.to_string(),(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + 20_000_000) as i64,(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + 500_000) as i64]).await.unwrap();
    drop(variant_db);
    let mut variant_options = options.clone();
    variant_options.clone = variant_path;
    let excluded = extract_with_options(&variant_options).await.unwrap();
    for corpus in [&excluded.tuning, &excluded.heldout] {
        assert!(
            corpus.traces.is_empty(),
            "excluded regions must not supply service evidence"
        );
        assert_eq!(corpus.header.exclusions.excluded_arrivals, 3);
        assert_eq!(corpus.header.exclusions.excluded_regions, 1);
        assert_eq!(
            corpus.header.exclusions.by_reason[0].reason,
            ExclusionReason::UnknownInitialRemaining
        );
        assert!(corpus.header.exclusions.require_freeze_coverage().is_err());
        assert!(corpus
            .header
            .runner_events
            .kinds
            .iter()
            .all(|c| c.rows == 0));
        assert_eq!(
            corpus.admission_kind_evidence(),
            AdmissionKindEvidence::default()
        );
    }
    let mut mismatched_options = options.clone();
    mismatched_options
        .capacity_snapshot
        .first_post_base_journal_at_ms = Some(1);
    assert!(extract_with_options(&mismatched_options)
        .await
        .err()
        .unwrap()
        .contains("cutoff disagrees"));
    assert_eq!(
        result
            .tuning
            .header
            .release_policy
            .new_base_first_journal_unix_ms,
        Some(SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS + 10_000_000)
    );
    assert_eq!(result.tuning.traces.len(), 1);
    assert_eq!(result.heldout.traces.len(), 1);
    let heldout_trace = &result.heldout.traces[0];
    assert_eq!(heldout_trace.offer_latency_ms, 10);
    assert!(heldout_trace
        .arrivals
        .iter()
        .all(|arrival| arrival.observed_duration_ms == Some(10_000)));
    for corpus in [&result.tuning, &result.heldout] {
        assert_eq!(corpus.header.seat_model, SeatModel::Pre1502);
        assert!(!corpus.header.flags.contains(&Derivation::SyntheticQueuedAt));
        assert_eq!(
            corpus.traces[0].arrivals[0].request_origin,
            RequestOrigin::JoinedOriginIncomplete
        );
        assert_eq!(
            corpus.traces[0].arrivals[1].request_origin,
            RequestOrigin::NoJoin
        );
        for arrival in &corpus.traces[0].arrivals {
            let mut encoded = serde_json::to_value(arrival).unwrap();
            assert!(encoded.get("request_origin").is_some());
            encoded.as_object_mut().unwrap().remove("request_origin");
            assert!(serde_json::from_value::<Arrival>(encoded).is_err());
        }
        let mut missing_era = serde_json::to_value(&corpus.header).unwrap();
        missing_era.as_object_mut().unwrap().remove("seat_model");
        assert!(serde_json::from_value::<CorpusHeader>(missing_era).is_err());
        let mut unknown_era = serde_json::to_value(&corpus.header).unwrap();
        unknown_era["seat_model"] = json!("post-1502");
        assert!(serde_json::from_value::<CorpusHeader>(unknown_era).is_err());
        for arrival in &corpus.traces[0].arrivals {
            let mut encoded = serde_json::to_value(arrival).unwrap();
            encoded.as_object_mut().unwrap().remove("admission_kind");
            assert!(serde_json::from_value::<Arrival>(encoded.clone()).is_err());
            encoded["admission_kind"] = json!("acquire");
            assert!(serde_json::from_value::<Arrival>(encoded).is_err());
        }
        let header = serde_json::to_value(&corpus.header).unwrap();
        assert_eq!(header["admission_model"], "attempt-sentinel-v1");
        assert_eq!(
            header["runner_events"]["boundary"],
            "retained-trace-spans-v1"
        );
        for (field, value) in [
            ("admission_model", None),
            ("admission_model", Some(json!("attempt-sentinel-v2"))),
            ("runner_events", None),
        ] {
            let mut changed = header.clone();
            match value {
                Some(value) => changed[field] = value,
                None => drop(changed.as_object_mut().unwrap().remove(field)),
            }
            assert!(
                serde_json::from_value::<CorpusHeader>(changed).is_err(),
                "{field}"
            );
        }
        let mut short = corpus.clone();
        short.header.runner_events.kinds.pop();
        assert!(short
            .validate()
            .unwrap_err()
            .contains("registered vocabulary"));
        let mut reordered = corpus.clone();
        reordered.header.runner_events.kinds.swap(0, 1);
        assert!(reordered
            .validate()
            .unwrap_err()
            .contains("registered vocabulary"));
        assert_eq!(corpus.request_origin_counts().joined_origin_incomplete, 1);
        assert_eq!(corpus.request_origin_counts().no_join, 2);
        for arrival in &corpus.traces[0].arrivals {
            assert_eq!(
                arrival.queued_at_unix_ms,
                result.provenance.time_origins["extraction_start_unix_ms"]
                    + corpus.traces[0].source_start_ms
                    + arrival.at_ms
            );
        }
        for initial in [false, true] {
            let mut invalid = corpus.clone();
            if initial {
                let mut arrival = invalid.traces[0].arrivals[0].clone();
                arrival.id = "seeded-seat-validation".into();
                invalid.traces[0].initial_running.push(InitialRunning {
                    machine: arrival.historical_machine.clone().unwrap(),
                    arrival,
                    remaining_ms: 1,
                });
            }
            let a = if initial {
                &mut invalid.traces[0]
                    .initial_running
                    .last_mut()
                    .unwrap()
                    .arrival
            } else {
                &mut invalid.traces[0].arrivals[0]
            };
            a.queued_at_unix_ms = QUEUED_AT_EPOCH_FLOOR_UNIX_MS - 1;
            assert!(invalid.validate().unwrap_err().contains("epoch floor"));
            let a = if initial {
                &mut invalid.traces[0]
                    .initial_running
                    .last_mut()
                    .unwrap()
                    .arrival
            } else {
                &mut invalid.traces[0].arrivals[0]
            };
            a.queued_at_unix_ms = SEAT_MODEL_CUTOFF_UNIX_MS;
            assert!(invalid.validate().unwrap_err().contains("seat deployment"));
            let mut encoded = serde_json::to_value(&invalid).unwrap();
            let a = if initial {
                &mut encoded["traces"][0]["initial_running"][0]["arrival"]
            } else {
                &mut encoded["traces"][0]["arrivals"][0]
            };
            a.as_object_mut().unwrap().remove("queued_at_unix_ms");
            assert!(serde_json::from_value::<Corpus>(encoded).is_err());
            let mut encoded = serde_json::to_value(&invalid).unwrap();
            let a = if initial {
                &mut encoded["traces"][0]["initial_running"][0]["arrival"]
            } else {
                &mut encoded["traces"][0]["arrivals"][0]
            };
            a.as_object_mut().unwrap().remove("request_origin");
            assert!(serde_json::from_value::<Corpus>(encoded).is_err());
        }
        let mut inconsistent = corpus.clone();
        inconsistent.traces[0].arrivals[0].queued_at_unix_ms += 1;
        assert!(inconsistent
            .validate()
            .unwrap_err()
            .contains("inconsistent"));
        let mut relative = corpus.clone();
        for a in &mut relative.traces[0].arrivals {
            a.queued_at_unix_ms = a.at_ms;
        }
        assert!(relative.validate().unwrap_err().contains("epoch floor"));
        corpus.validate().unwrap();
        let mut invalid_standing = corpus.clone();
        let arrival = &mut invalid_standing.traces[0].arrivals[0];
        arrival.standing = true;
        arrival.reserve_from_ms = arrival.at_ms + 1;
        assert!(invalid_standing
            .validate()
            .unwrap_err()
            .contains("immediate entitlement"));
        let arrival = &mut invalid_standing.traces[0].arrivals[0];
        arrival.reserve_from_ms = arrival.at_ms;
        invalid_standing.validate().unwrap();
        assert_eq!(corpus.header.sizing_era, SizingEra::Pre8490);
        let basis = corpus.header.peer_protocol_basis;
        assert_eq!(basis, EXECUTOR_PROTOCOL_VERSION);
        let header = serde_json::to_value(&corpus.header).unwrap();
        assert_eq!(header["sizing_era"], "pre-8490");
        let decoded: CorpusHeader = serde_json::from_value(header.clone()).unwrap();
        assert_eq!(decoded.sizing_era, SizingEra::Pre8490);
        let mut absent = header.clone();
        absent.as_object_mut().unwrap().remove("sizing_era");
        assert!(serde_json::from_value::<CorpusHeader>(absent).is_err());
        let mut unbased = header.clone();
        unbased
            .as_object_mut()
            .unwrap()
            .remove("peer_protocol_basis");
        assert!(serde_json::from_value::<CorpusHeader>(unbased).is_err());
        let mut unknown = header;
        unknown["sizing_era"] = json!("post-8490");
        assert!(serde_json::from_value::<CorpusHeader>(unknown).is_err());
    }
    for (corpus, expected) in [
        (&result.tuning, RequestedSelectionProvenance::Default),
        (&result.heldout, RequestedSelectionProvenance::Full),
    ] {
        let selections: Vec<_> = corpus.traces[0]
            .arrivals
            .iter()
            .map(|a| a.requested_selection)
            .collect();
        assert_eq!(selections, vec![Some(expected), None, None]);
        let serialized = serde_json::to_value(&selections).unwrap();
        let expected_label = match expected {
            RequestedSelectionProvenance::Default => "default",
            RequestedSelectionProvenance::Full => "full",
        };
        assert_eq!(serialized, json!([expected_label, null, null]));
        for arrival in &corpus.traces[0].arrivals {
            let encoded = serde_json::to_value(arrival).unwrap();
            assert!(encoded.get("selection").is_none());
            assert_eq!(
                encoded.get("requestedSelection"),
                Some(&serde_json::to_value(arrival.requested_selection).unwrap())
            );
            let decoded: Arrival = serde_json::from_value(encoded.clone()).unwrap();
            assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
            let mut old_field = encoded;
            let requested = old_field
                .as_object_mut()
                .unwrap()
                .remove("requestedSelection")
                .unwrap();
            old_field["selection"] = requested;
            assert!(serde_json::from_value::<Arrival>(old_field).is_err());
        }
    }
    assert_eq!(result.tuning.traces[0].initial_running.len(), 1);
    assert_eq!(
        result.heldout.traces[0].arrivals[0].admission_kind,
        CellAdmissionKind::Residency
    );
    assert_eq!(
        result.tuning.admission_kind_evidence(),
        AdmissionKindEvidence {
            arrivals: AdmissionKindCounts {
                command: 3,
                residency: 0
            },
            initial_running: AdmissionKindCounts {
                command: 1,
                residency: 0
            },
        }
    );
    assert_eq!(
        result.heldout.admission_kind_evidence(),
        AdmissionKindEvidence {
            arrivals: AdmissionKindCounts {
                command: 2,
                residency: 1
            },
            initial_running: AdmissionKindCounts::default(),
        }
    );
    let observed = |c: &RunnerEventCoverage| {
        assert_eq!(c.kinds.len(), RunnerEventKind::ALL.len() - 1);
        c.kinds
            .iter()
            .filter(|k| k.rows > 0)
            .map(|k| (k.kind.clone(), k.rows))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        observed(&result.tuning.header.runner_events),
        vec![("retention_pass".to_owned(), 1)]
    );
    assert_eq!(
        observed(&result.heldout.header.runner_events),
        vec![
            ("runner_started".to_owned(), 1),
            ("executor_reach_probed".to_owned(), 1),
            ("operator_request_accept_refused".to_owned(), 1),
        ]
    );
    let outside = &result.summary.outside_retained_spans;
    assert_eq!(
        outside.boundary,
        RunnerEventBoundary::OutsideRetainedSpansV1
    );
    assert_eq!(
        outside
            .kinds
            .iter()
            .filter(|k| k.rows > 0)
            .map(|k| (k.kind.as_str(), k.rows))
            .collect::<Vec<_>>(),
        vec![
            ("runtime_stall", 1),
            ("journal_gap", 1),
            ("retention_pass", 1)
        ]
    );
    assert!(result
        .tuning
        .header
        .command_class_coverage
        .require_freeze_coverage()
        .is_err());
    assert!(result.tuning.header.release_policy.arrivals.before > 0);
    assert_eq!(result.tuning.header.release_policy.arrivals.after, 0);
    assert_eq!(result.heldout.header.release_policy.arrivals.before, 0);
    assert!(result.heldout.header.release_policy.arrivals.after > 0);
    for corpus in [&result.tuning, &result.heldout] {
        assert_eq!(corpus.header.hard_key_input_coverage.arrivals, 3);
        assert_eq!(corpus.header.hard_key_input_coverage.absent_arrivals, 3);
        assert_eq!(corpus.header.hard_key_input_coverage.machine_pairs, 6);
        assert_eq!(
            corpus.header.hard_key_input_coverage.absent_machine_pairs,
            5
        );
        assert!(corpus.traces[0]
            .arrivals
            .iter()
            .all(|a| a.flags.contains(&Derivation::HardKeyInputAbsent)));
        let facts = corpus.traces[0]
            .arrivals
            .iter()
            .flat_map(|a| a.hard_key_facts_by_machine.values())
            .next()
            .unwrap();
        assert_eq!(facts.total_bytes, None);
        assert_eq!(facts.standing_bytes, Some(7));
        assert_eq!(facts.bound_bytes, None);
        assert_eq!(facts.memory_fit_demand_bytes, Some(150));
        assert_eq!(facts.memory_fit_floor_bytes, Some(125));
        assert!(facts.context.starts_with("h:"));
        assert_eq!(corpus.header.evidence_coverage.arrivals, 3);
        assert_eq!(corpus.header.evidence_coverage.absent_arrivals, 3);
        assert_eq!(corpus.header.evidence_coverage.machine_pairs, 6);
        assert_eq!(corpus.header.evidence_coverage.absent_machine_pairs, 5);
        assert!(corpus.traces[0]
            .arrivals
            .iter()
            .all(|a| a.flags.contains(&Derivation::ProcessEvidenceAbsent)));
        let evidence = corpus.traces[0]
            .arrivals
            .iter()
            .flat_map(|a| a.process_evidence_by_machine.values())
            .next()
            .unwrap();
        let demand = evidence.demand.as_ref().unwrap();
        assert_eq!(demand.measured_on.as_deref(), Some(facts.context.as_str()));
        assert_eq!(demand.peak_bytes, 50, "first survey wins");
        assert!(demand.name.as_ref().unwrap().starts_with("h:"));
    }
    let tuning = &result.tuning.traces[0];
    let heldout = &result.heldout.traces[0];
    assert!(heldout.source_start_ms >= tuning.source_start_ms + tuning.duration_ms + 3_600_000);
    let tuning_ids: BTreeSet<_> = tuning
        .arrivals
        .iter()
        .map(|a| &a.id)
        .chain(tuning.initial_running.iter().map(|r| &r.arrival.id))
        .collect();
    assert!(heldout.arrivals.iter().all(|a| !tuning_ids.contains(&a.id)));
    assert_eq!(
        tuning
            .arrivals
            .iter()
            .filter(|a| a.command_class.is_compile_class())
            .count(),
        2
    );
    assert_eq!(
        tuning
            .arrivals
            .iter()
            .filter(|a| a.flags.contains(&Derivation::CommandClassUnknown))
            .count(),
        1
    );
    let bytes = [
        result.tuning.to_jsonl().unwrap(),
        result.heldout.to_jsonl().unwrap(),
    ]
    .concat();
    let output = String::from_utf8(bytes).unwrap();
    fn strings(value: &Json, out: &mut Vec<String>) {
        match value {
            Json::String(s) => out.push(s.clone()),
            Json::Array(a) => a.iter().for_each(|v| strings(v, out)),
            Json::Object(o) => o.values().for_each(|v| strings(v, out)),
            _ => {}
        }
    }
    let mut vocabulary = vec![
        "attempt-sentinel-v1".to_owned(),
        "command".into(),
        "residency".into(),
    ];
    strings(
        &serde_json::to_value(RunnerEventCoverage::from_rows([]).unwrap()).unwrap(),
        &mut vocabulary,
    );
    fn allowed(value: &Json, vocabulary: &[String]) {
        match value {
            Json::String(s) => {
                let opaque = s.strip_prefix("h:").is_some_and(|s| {
                    s.len() == 16
                        && s.bytes()
                            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
                }) || s
                    .strip_prefix('m')
                    .is_some_and(|s| s.len() >= 2 && s.bytes().all(|c| c.is_ascii_digit()));
                assert!(
                    opaque
                        || [
                            "header",
                            "machines",
                            "trace",
                            "tuning",
                            "heldout",
                            "pre-8490",
                            "pre-1502",
                            "joined_origin_incomplete",
                            "no_join",
                            "default",
                            "full",
                            "linux",
                            "x86_64",
                            "general",
                            "reviewCheck",
                            "reviewChecks",
                            "cargoTest",
                            "other",
                            "spillEligible",
                            "unmeasured",
                            "work_class",
                            "waiting_since",
                            "command_class",
                            "command_class_unknown",
                            "peer_features",
                            "capacity_snapshot_at_extraction",
                            "standing_residents_zero",
                            "missing_warmth_evidence",
                            "process_evidence_absent",
                            "hard_key_input_absent",
                            "thisPlatform",
                        ]
                        .contains(&s.as_str())
                        || vocabulary.iter().any(|v| v == s),
                    "non-allowlisted output string {s}"
                );
            }
            Json::Array(a) => {
                for value in a {
                    allowed(value, vocabulary);
                }
            }
            Json::Object(o) => {
                for value in o.values() {
                    allowed(value, vocabulary);
                }
            }
            _ => {}
        }
    }
    for line in output.lines() {
        allowed(&serde_json::from_str::<Json>(line).unwrap(), &vocabulary);
    }
    for secret in [
        "/Users/",
        "secret@example.com",
        "fake-api-key",
        "secret-host",
        "secret-toolchain",
        "raw-entry",
        "raw-attempt",
        cairn_common::executor_protocol::RESIDENCY_ACQUIRE_ATTEMPT_ID,
    ] {
        assert!(!output.contains(secret), "{secret}");
    }
    assert!(serde_json::to_string(&result.provenance)
        .unwrap()
        .contains("secret@example.com"));
    assert!(!serde_json::to_string(&result.provenance)
        .unwrap()
        .contains("raw-attempt"));
    let out = tempfile::tempdir().unwrap();
    let output_path = out.path().join("corpus");
    write_extracted(&output_path, &result).unwrap();
    assert!(output_path.join("provenance/source.json").is_file());
    let loaded = Corpus::load(
        &output_path.join("tuning/tuning.jsonl"),
        &result.summary.tuning_sha256,
        Split::Tuning,
    )
    .unwrap();
    assert_eq!(loaded.traces.len(), 1);
    assert!(Corpus::load(
        &output_path.join("tuning/tuning.jsonl"),
        "wrong",
        Split::Tuning
    )
    .is_err());
    let failed = out.path().join("failed");
    std::fs::create_dir(&failed).unwrap();
    {
        let _guard = OutputGuard {
            path: failed.clone(),
            committed: false,
        };
    }
    assert!(!failed.exists());
}
#[test]
fn split_requires_whole_bursts_and_a_full_purge_hour() {
    assert!(split_windows(&[(0, 100), (200, 300)]).is_err());
    let (a, b) =
        split_windows(&[(0, 100), (4_000_000, 4_000_100), (8_000_000, 8_000_100)]).unwrap();
    assert!(b[0].0 - a.last().unwrap().1 >= 3_600_000);
}
fn journal_row(attempt: &str) -> Row {
    Row {
        event: "event".into(),
        entry: "entry".into(),
        request: "request".into(),
        project: "p".into(),
        state: "queued".into(),
        machine: None,
        generation: 0,
        decline: None,
        constraints: String::new(),
        scoring: String::new(),
        horizon: 0,
        at: 0,
        sequence: 0,
        source_order: 0,
        attempt: attempt.into(),
    }
}
#[test]
fn entry_admission_kind_maps_only_the_sentinel_and_refuses_unreadable_attempts() {
    use cairn_common::executor_protocol::RESIDENCY_ACQUIRE_ATTEMPT_ID as ACQUIRE;
    assert_eq!(
        entry_admission_kind(&[journal_row(ACQUIRE), journal_row(ACQUIRE)]).unwrap(),
        CellAdmissionKind::Residency
    );
    for attempt in [
        "0193c2d4-attempt",
        "fence",
        "start-process",
        "acquire-2",
        "Acquire",
    ] {
        assert_eq!(
            entry_admission_kind(&[journal_row(attempt)]).unwrap(),
            CellAdmissionKind::Command,
            "{attempt}"
        );
    }
    assert!(entry_admission_kind(&[]).unwrap_err().contains("no rows"));
    assert!(entry_admission_kind(&[journal_row("")])
        .unwrap_err()
        .contains("empty attempt_id"));
    assert!(
        entry_admission_kind(&[journal_row(ACQUIRE), journal_row("raw")])
            .unwrap_err()
            .contains("differs between its rows")
    );
    assert_eq!(
        modeled_executor(RunnerEventKind::ExecutorDetached, Some("host".into()), 3).unwrap(),
        "host"
    );
    assert!(modeled_executor(RunnerEventKind::ExecutorDetached, None, 3)
        .unwrap_err()
        .contains("executor_detached row 3 names no executor"));
}
#[test]
fn runner_event_vocabulary_is_closed_and_self_update_phases_fail_closed() {
    let mut modeled = Vec::new();
    for kind in RunnerEventKind::ALL {
        assert_eq!(runner_event_kind(kind.as_str()).unwrap(), kind);
        if let RunnerEventClass::Modeled(m) = runner_event_class(kind) {
            modeled.push((kind, m));
        }
    }
    assert_eq!(
        modeled,
        vec![
            (
                RunnerEventKind::ExecutorAttached,
                ModeledRunnerEvent::Attach
            ),
            (
                RunnerEventKind::ExecutorDrainChanged,
                ModeledRunnerEvent::Drain
            ),
            (
                RunnerEventKind::ExecutorDetached,
                ModeledRunnerEvent::Detach
            ),
            (
                RunnerEventKind::ExecutorSelfUpdate,
                ModeledRunnerEvent::SelfUpdate
            ),
        ]
    );
    use IgnoredRunnerEvent::{DatabaseWriteHealth, OperatorAction};
    for (kind, class) in [
        (RunnerEventKind::DatabaseWriteStalled, DatabaseWriteHealth),
        (RunnerEventKind::DatabaseWriteRecovered, DatabaseWriteHealth),
        (
            RunnerEventKind::DatabaseWriteSelfRestart,
            DatabaseWriteHealth,
        ),
        (
            RunnerEventKind::DatabaseWriteSelfRestartDeclined,
            DatabaseWriteHealth,
        ),
        (
            RunnerEventKind::OperatorRequestAcceptChanged,
            OperatorAction,
        ),
        (
            RunnerEventKind::OperatorRequestAcceptRefused,
            OperatorAction,
        ),
    ] {
        assert_eq!(runner_event_class(kind), RunnerEventClass::Ignored(class));
    }
    let every = RunnerEventCoverage::from_rows(RunnerEventKind::ALL).unwrap();
    every
        .validate(RunnerEventBoundary::RetainedTraceSpansV1)
        .unwrap();
    assert!(every
        .validate(RunnerEventBoundary::OutsideRetainedSpansV1)
        .unwrap_err()
        .contains("wrong boundary"));
    assert!(every.kinds.iter().all(|c| c.rows == 1));
    let names: BTreeSet<_> = every.kinds.iter().map(|c| c.kind.as_str()).collect();
    assert_eq!(
        names.len(),
        RunnerEventKind::ALL.len(),
        "stored kind strings are distinct"
    );
    for raw in ["executor_teleported", "", "Executor_Attached"] {
        assert!(
            runner_event_kind(raw).unwrap_err().contains("unregistered"),
            "{raw:?}"
        );
    }
    use MachineEventKind::{Away, Back};
    for (detail, effect) in [
        (json!({"phase": "draining"}), Away),
        (json!({"phase": "directed"}), Away),
        (json!({"phase": "refusalStarted"}), Away),
        (json!({"phase": "updated"}), Back),
        (json!({"phase": "halted"}), Back),
        (json!({"phase": "deferred"}), Back),
        (json!({"phase": "excluded"}), Back),
        (json!({"phase": "abandoned"}), Back),
        (json!({"phase": "restarted"}), Back),
        (json!({"phase": "refusalEnded"}), Back),
        (json!({"refusing": true}), Away),
        (json!({"refusing": false}), Back),
    ] {
        assert_eq!(self_update_effect(&detail).unwrap(), effect, "{detail}");
    }
    for (detail, refusal) in [
        (json!({"phase": "teleporting"}), "unrecognized phase"),
        (json!({"phase": 7}), "not a string"),
        (json!({"refusing": "yes"}), "not a boolean"),
        (json!({}), "neither a phase nor a refusing flag"),
    ] {
        assert!(
            self_update_effect(&detail).unwrap_err().contains(refusal),
            "{detail}"
        );
    }
}
#[test]
fn split_runner_coverage_counts_each_row_once_within_closed_spans() {
    let row = |at, kind| RunnerRow {
        at,
        kind,
        id: format!("row-{at}"),
    };
    let rows = [
        row(4, RunnerEventKind::RetentionPass),
        row(5, RunnerEventKind::RunnerStarted),
        row(10, RunnerEventKind::RetentionPass),
        row(20, RunnerEventKind::OperatorRequestAcceptRefused),
        row(21, RunnerEventKind::RetentionPass),
    ];
    let covered = covered_runner_rows(&rows, &[(5, 10), (8, 20)]);
    assert_eq!(covered, vec![1, 2, 3]);
    let coverage = RunnerEventCoverage::from_rows(covered.iter().map(|&i| rows[i].kind)).unwrap();
    let count = |kind: RunnerEventKind| {
        coverage
            .kinds
            .iter()
            .find(|c| c.kind == kind.as_str())
            .unwrap()
            .rows
    };
    assert_eq!(count(RunnerEventKind::RetentionPass), 1);
    assert_eq!(count(RunnerEventKind::RunnerStarted), 1);
    assert_eq!(count(RunnerEventKind::OperatorRequestAcceptRefused), 1);
    assert_eq!(coverage.kinds.iter().map(|c| c.rows).sum::<u64>(), 3);
    assert!(covered_runner_rows(&rows, &[]).is_empty());
    let empty = serde_json::to_value(RunnerEventCoverage::from_rows([]).unwrap()).unwrap();
    assert_eq!(
        empty["kinds"].as_array().unwrap().len(),
        RunnerEventKind::ALL.len() - 1
    );
    assert!(empty["kinds"]
        .as_array()
        .unwrap()
        .iter()
        .all(|c| c["rows"] == 0));
}
#[test]
fn a_journal_gap_inside_retained_spans_refuses_freeze() {
    RunnerEventCoverage::from_rows([])
        .unwrap()
        .require_journal_integrity()
        .unwrap();
    RunnerEventCoverage::from_rows(
        RunnerEventKind::ALL
            .into_iter()
            .filter(|k| *k != RunnerEventKind::JournalGap),
    )
    .unwrap()
    .require_journal_integrity()
    .unwrap();
    let gapped =
        RunnerEventCoverage::from_rows([RunnerEventKind::JournalGap, RunnerEventKind::JournalGap])
            .unwrap();
    assert!(gapped
        .require_journal_integrity()
        .unwrap_err()
        .starts_with("2 runner-event journal gap"));
}
fn seed(corpus: &Corpus, id: &str, remaining_ms: u64) -> InitialRunning {
    let mut arrival = corpus.traces[0].arrivals[0].clone();
    arrival.id = id.into();
    InitialRunning {
        machine: "m01".into(),
        arrival,
        remaining_ms,
    }
}
fn tuning_pair() -> Corpus {
    let mut corpus = super::super::engine::tests::fixture();
    let mut second = corpus.traces[0].clone();
    second.id = "second".into();
    second.source_start_ms = 2000;
    for arrival in &mut second.arrivals {
        arrival.id = format!("second-{}", arrival.id);
    }
    let resident = seed(&corpus, "resident", 50);
    corpus.traces[0].initial_running.push(resident.clone());
    second.initial_running.push(resident);
    corpus.traces.push(second);
    corpus
}
fn heldout_at(source_start_ms: u64) -> Corpus {
    let mut corpus = super::super::engine::tests::fixture();
    corpus.header.split = Split::Heldout;
    for trace in &mut corpus.traces {
        trace.split = Split::Heldout;
        trace.id = "heldout".into();
        trace.source_start_ms = source_start_ms;
        for arrival in &mut trace.arrivals {
            arrival.id = format!("heldout-{}", arrival.id);
        }
    }
    corpus
}
#[test]
fn split_separation_refuses_cross_split_identity_overlap_and_short_purge() {
    let tuning = tuning_pair();
    assert_eq!(tuning.admission_kind_evidence().initial_running.command, 2);
    assert_eq!(
        split_separation(&tuning, &heldout_at(3000 + PURGE_GAP_MS)).unwrap(),
        SplitSeparation {
            tuning_reach_ms: Some(3000),
            heldout_first_start_ms: Some(3000 + PURGE_GAP_MS),
            gap_ms: Some(PURGE_GAP_MS),
            overlapping_trace_pairs: 0,
            shared_identities: 0,
        }
    );
    let short = split_separation(&tuning, &heldout_at(3000 + PURGE_GAP_MS - 1)).unwrap_err();
    assert!(short.contains("less than the purge hour"), "{short}");
    let overlap = split_separation(&tuning, &heldout_at(2500)).unwrap_err();
    assert!(
        overlap.contains("tuning second [2000, 3000] overlaps heldout heldout"),
        "{overlap}"
    );
    let mut long = tuning_pair();
    long.traces[1].initial_running[0].remaining_ms = 10_000;
    let reach = split_separation(&long, &heldout_at(3000 + PURGE_GAP_MS)).unwrap_err();
    assert!(reach.contains("last tuning reach 12000"), "{reach}");
    let mut seeded = heldout_at(3000 + PURGE_GAP_MS);
    let resident = seed(&seeded, "resident", 50);
    seeded.traces[0].initial_running.push(resident);
    let shared = split_separation(&tuning, &seeded).unwrap_err();
    assert!(
        shared.contains("identity resident is tuning seeded in trace"),
        "{shared}"
    );
    assert!(shared.contains("seeded in second [2000, 3000]"), "{shared}");
    assert!(shared.contains("heldout seeded in heldout"), "{shared}");
    let mut crossed = heldout_at(3000 + PURGE_GAP_MS);
    let member = seed(&crossed, "e1", 50);
    crossed.traces[0].initial_running.push(member);
    let role = split_separation(&tuning, &crossed).unwrap_err();
    assert!(
        role.contains("identity e1 is tuning member of trace"),
        "{role}"
    );
    assert!(role.contains("heldout seeded in heldout"), "{role}");
    let mut far = heldout_at(3000 + PURGE_GAP_MS);
    far.traces[0].source_start_ms = u64::MAX - 10;
    let overflow = split_separation(&tuning, &far).unwrap_err();
    assert!(
        overflow.contains("trace heldout reach overflows"),
        "{overflow}"
    );
    let mut long_seed = tuning_pair();
    long_seed.traces[1].initial_running[0].remaining_ms = u64::MAX;
    let overflow = split_separation(&long_seed, &heldout_at(3000 + PURGE_GAP_MS)).unwrap_err();
    assert!(
        overflow.contains("trace second reach overflows"),
        "{overflow}"
    );
    let mut edge = tuning_pair();
    edge.traces[1].source_start_ms = u64::MAX - 1000;
    let overflow = split_separation(&edge, &heldout_at(3000 + PURGE_GAP_MS)).unwrap_err();
    assert!(
        overflow.contains("plus the purge hour overflows"),
        "{overflow}"
    );
    assert!(split_separation(&heldout_at(0), &tuning)
        .unwrap_err()
        .contains("one capture"));
}
#[test]
fn retained_reach_includes_seed_tails_for_counting_and_separation_alike() {
    const ORIGIN: u64 = SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS;
    let mut tuning = super::super::engine::tests::fixture();
    let tail = seed(&tuning, "resident", 5000);
    tuning.traces[0].initial_running.push(tail);
    assert_eq!(retained_reach(&tuning.traces[0]).unwrap(), (0, 5000));
    let spans = retained_spans(&tuning.traces, ORIGIN).unwrap();
    assert_eq!(spans, vec![(ORIGIN, ORIGIN + 5000)]);
    let separated = split_separation(&tuning, &heldout_at(5000 + PURGE_GAP_MS)).unwrap();
    assert_eq!(separated.tuning_reach_ms, Some(spans[0].1 - ORIGIN));
    assert!(
        split_separation(&tuning, &heldout_at(5000 + PURGE_GAP_MS - 1))
            .unwrap_err()
            .contains("last tuning reach 5000")
    );
    let rows = [
        RunnerRow {
            at: ORIGIN + 3000,
            kind: RunnerEventKind::JournalGap,
            id: "gap-in-tail".into(),
        },
        RunnerRow {
            at: ORIGIN + 5001,
            kind: RunnerEventKind::JournalGap,
            id: "gap-after".into(),
        },
    ];
    let covered = covered_runner_rows(&rows, &spans);
    assert_eq!(covered, vec![0]);
    let inside = RunnerEventCoverage::from_rows(covered.iter().map(|&i| rows[i].kind)).unwrap();
    assert!(inside
        .require_journal_integrity()
        .unwrap_err()
        .starts_with("1 runner-event journal gap"));
    let outside = RunnerEventCoverage::outside_retained_spans([rows[1].kind]).unwrap();
    outside
        .validate(RunnerEventBoundary::OutsideRetainedSpansV1)
        .unwrap();
    outside.require_journal_integrity().unwrap_err();
    let shifted = retained_spans(&tuning.traces, u64::MAX - 10).unwrap_err();
    assert!(
        shifted.contains(
            "Tuning trace trace reach 5000 overflows the extraction origin 18446744073709551605"
        ),
        "{shifted}"
    );
    let mut far = tuning.clone();
    far.traces[0].source_start_ms = u64::MAX - 10;
    let reach = retained_reach(&far.traces[0]).unwrap_err();
    assert!(
        reach.contains(
            "Tuning trace trace reach overflows: source start 18446744073709551605 plus span 5000"
        ),
        "{reach}"
    );
}
