use cairn_core::messages::replacement::*;
use cairn_core::transcripts::history::{load_job_history_reporting, HistoryMode, LoadedJobHistory};
use cairn_core_base::storage::events::Reconstruction;
use cairn_core_base::storage::LocalDb;
use cairn_models::interface::rewind::{
    select_rewind, BoundCheckpoint, BoundaryEvidence, CodexHistoryMode, ColdReason,
    DeliveryPosition, ExchangeOutcome, LiveConversation, ProviderCheckpoint, ProviderPin,
    RewindProvider, RewindSelection,
};
use std::sync::Arc;

async fn opening_fixture(name: &str) -> Arc<LocalDb> {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
               VALUES('j','p','i','running','builder','builder','sess-1','opus',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('sess-1','j','claude','S','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
               VALUES('run-1','j','sess-1','exited',1,'fresh',1,1),('run-2','j','sess-1','exited',2,'resume',2,2);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at) VALUES
               ('turn-1','sess-1','run-1','j',1,'complete','initial',1,2,2),
               ('turn-2','sess-1','run-2','j',2,'complete','follow_up',3,4,4);
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at) VALUES
               ('p1','run-1','sess-1','turn-1',1,10,'system:prompt','{}',NULL,10),
               ('i1','run-1','sess-1','turn-1',2,11,'system:init','{}',NULL,11),
               ('u1','run-1','sess-1','turn-1',3,12,'user','{\"eventType\":\"user\",\"isError\":false,\"content\":\"A\"}',NULL,12),
               ('a1','run-1','sess-1','turn-1',4,13,'assistant','{\"eventType\":\"assistant\",\"isError\":false,\"content\":\"A answer\"}',NULL,13),
               ('p2','run-2','sess-1','turn-2',1,20,'system:prompt','{}',NULL,20),
               ('i2','run-2','sess-1','turn-2',2,21,'system:init','{}',NULL,21),
               ('u2','run-2','sess-1','turn-2',4,23,'user','{\"eventType\":\"user\",\"isError\":false,\"content\":\"B\"}',NULL,23),
               ('a2','run-2','sess-1','turn-2',5,24,'assistant','{\"eventType\":\"assistant\",\"isError\":false,\"content\":\"B answer\"}',NULL,24);",
        )
        .await
        .unwrap();
    Arc::new(db)
}

async fn evidence(
    db: &Arc<LocalDb>,
    captured_turn_id: &str,
    edit: impl FnOnce(&mut LoadedJobHistory),
) -> BoundaryEvidence {
    let mut history = load_job_history_reporting(db, "j", HistoryMode::Active)
        .await
        .unwrap();
    edit(&mut history);
    let cut = history
        .events
        .iter()
        .position(|event| event.id == "u2")
        .unwrap();
    let (db, captured) = (db.clone(), captured_turn_id.to_string());
    tokio::task::spawn_blocking(move || {
        boundary_evidence(
            &db,
            &BoundaryScope {
                job_id: "j",
                delivery_id: "d-b",
                cut_item_ordinal: 0,
                captured_turn_id: &captured,
                backend_id: Some("S"),
            },
            &history,
            cut,
        )
        .map_err(|_| "boundary evidence failed")
        .unwrap()
    })
    .await
    .unwrap()
}

fn selections(evidence: &BoundaryEvidence) -> [RewindSelection; 2] {
    let claude_pin = ProviderPin::built(RewindProvider::Claude).expect("Claude has a pin");
    let codex_pin = ProviderPin::built(RewindProvider::Codex).expect("Codex has a pin");
    let select = |checkpoint: ProviderCheckpoint, provider, pin| {
        select_rewind(
            Some(&BoundCheckpoint {
                delivery_id: "d-b".into(),
                checkpoint,
            }),
            evidence,
            &LiveConversation {
                provider,
                conversation_id: Some("S".into()),
                pin: Some(pin),
            },
        )
    };
    [
        select(
            ProviderCheckpoint::Claude {
                pin: claude_pin.clone(),
                conversation_id: "S".into(),
                retained_assistant_uuid: "anchor-a".into(),
            },
            RewindProvider::Claude,
            claude_pin,
        ),
        select(
            ProviderCheckpoint::Codex {
                pin: codex_pin.clone(),
                thread_id: "S".into(),
                delivered_turn_id: "provider-turn-b".into(),
                history_mode: CodexHistoryMode::Paginated,
            },
            RewindProvider::Codex,
            codex_pin,
        ),
    ]
}

fn cold(evidence: &BoundaryEvidence) -> Vec<ColdReason> {
    selections(evidence)
        .into_iter()
        .map(|selection| match selection {
            RewindSelection::Cold(reason) => reason,
            RewindSelection::Native(_) => panic!("went native: {evidence:?}"),
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ordinary_opening_after_a_completed_exchange_selects_native() {
    let db = opening_fixture("boundary_opening").await;
    let evidence = evidence(&db, "turn-2", |_| {}).await;
    assert_eq!(
        evidence,
        BoundaryEvidence {
            delivery_id: "d-b".into(),
            position: DeliveryPosition::TurnOpening,
            preceding_exchange: ExchangeOutcome::Completed,
            excluded_exchange: ExchangeOutcome::Completed,
            tool_free: true,
            source_complete: true,
        }
    );
    for selection in selections(&evidence) {
        assert!(
            matches!(selection, RewindSelection::Native(_)),
            "{selection:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn input_earlier_in_the_turn_makes_the_message_mid_turn() {
    let db = opening_fixture("boundary_steer").await;
    db.execute_script(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
               VALUES('steer','run-2','sess-1','turn-2',3,22,'user','{\"eventType\":\"user\",\"isError\":false,\"content\":\"first\"}',NULL,22);",
        )
        .await
        .unwrap();
    let evidence = evidence(&db, "turn-2", |_| {}).await;
    assert_eq!(evidence.position, DeliveryPosition::MidTurn);
    assert_eq!(cold(&evidence), [ColdReason::MidTurn; 2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_boundary_ahead_of_an_input_is_launch_bookkeeping() {
    const BOUNDARY: &str = "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
               VALUES('b2','run-2','sess-1','turn-2',3,22,'system:session_boundary','{}',NULL,22);";
    const FIRST: &str = "DELETE FROM events WHERE turn_id = 'turn-1';
             UPDATE events SET sequence = sequence + 10 WHERE id IN ('u2', 'a2');";
    const ANSWER: &str = "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
               VALUES('early','run-2','sess-1','turn-2',4,22,'assistant','{\"eventType\":\"assistant\",\"isError\":false,\"content\":\"early\"}',NULL,22);";
    for (name, script, position, reason) in [
        (
            "boundary_first",
            format!("{FIRST}{BOUNDARY}"),
            DeliveryPosition::ConversationStart,
            Some(ColdReason::FirstMessage),
        ),
        (
            "boundary_answered",
            format!("{FIRST}{BOUNDARY}{ANSWER}"),
            DeliveryPosition::MidTurn,
            Some(ColdReason::MidTurn),
        ),
        (
            "boundary_resumed",
            BOUNDARY.to_string(),
            DeliveryPosition::TurnOpening,
            None,
        ),
    ] {
        let db = opening_fixture(name).await;
        db.execute_script(&script).await.unwrap();
        let evidence = evidence(&db, "turn-2", |_| {}).await;
        assert_eq!(evidence.position, position, "{name}");
        match reason {
            Some(reason) => assert_eq!(cold(&evidence), [reason; 2], "{name}"),
            None => assert!(
                selections(&evidence)
                    .iter()
                    .all(|selection| matches!(selection, RewindSelection::Native(_))),
                "{name}"
            ),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_interrupted_automatic_successor_goes_cold() {
    let db = opening_fixture("boundary_successor").await;
    db.execute_script(
            "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
               VALUES('turn-3','sess-1','run-2','j',3,'interrupted','follow_up',5,6,6);",
        )
        .await
        .unwrap();
    let evidence = evidence(&db, "turn-3", |_| {}).await;
    assert_eq!(evidence.excluded_exchange, ExchangeOutcome::Interrupted);
    assert_eq!(
        cold(&evidence),
        [ColdReason::ExcludedExchangeNotCompleted; 2]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn incomplete_boundary_source_goes_cold() {
    let db = opening_fixture("boundary_source").await;
    for (event, status) in [
        ("a1", Some(Reconstruction::Degraded)),
        ("i2", Some(Reconstruction::Undecodable)),
        ("a2", Some(Reconstruction::Unverified)),
        ("u2", None),
    ] {
        let evidence = evidence(&db, "turn-2", |history| {
            match status {
                Some(status) => history.reconstruction.insert(event.into(), status),
                None => history.reconstruction.remove(event),
            };
        })
        .await;
        assert!(!evidence.source_complete, "{event}");
        assert_eq!(
            cold(&evidence),
            [ColdReason::SourceIncomplete; 2],
            "{event}"
        );
    }
    for status in [Reconstruction::Restored, Reconstruction::RestoredLegacy] {
        let evidence = evidence(&db, "turn-2", |history| {
            history.reconstruction.insert("a1".into(), status);
        })
        .await;
        assert!(evidence.source_complete);
    }
}
