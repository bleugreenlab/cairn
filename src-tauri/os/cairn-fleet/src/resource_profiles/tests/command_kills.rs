use super::*;

const SPECIMEN_TOTAL: u64 = 13_000_000_000;
const CROWDED_VICTIM: u64 = 3_650_722_201;

fn killed_here() -> (CommandResourceIdentity, ProfileContext) {
    (
        CommandResourceIdentity {
            version: 1,
            key: "test:rust".into(),
            suite: None,
        },
        ProfileContext {
            executor_class: "bgsrv-ub:bgsrv-ub".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            toolchain_fingerprint: "rust".into(),
        },
    )
}

async fn resolve_killed(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
) -> ResolvedResourceProfile {
    resolve_reservation(
        db,
        Some(identity),
        context,
        cold_start_prior(
            CellCommandClass::CargoTest,
            &crate::reservation_plan::PricingFacts::from(&capabilities()),
        ),
        Some(SPECIMEN_BUDGET),
        test_duration_context(),
    )
    .await
}

#[tokio::test]
async fn a_kill_beside_other_work_floors_the_demand_the_quarantine_discarded() {
    let db = Arc::new(
        cairn_core_base::storage::migrated_test_db("resource-profile-oom-crowded.db").await,
    );
    let (identity, context) = killed_here();
    let mut killed = oom_killed_for_test(CROWDED_VICTIM, Some(SPECIMEN_TOTAL), 1, 10);
    killed.peak_rss_bytes = Some(SPECIMEN_BUDGET);
    observe_memory_kill(db.clone(), Some(&identity), &context, &killed).await;
    observe_completed(
        db.clone(),
        Some(&identity),
        CellCommandClass::CargoTest,
        &context,
        &killed,
        CompletionKind::Failed,
        CompletedSource::default(),
    )
    .await;

    let profile = load_profile(db.clone(), &identity, &context)
        .await
        .unwrap()
        .expect("the kill wrote the demand row");
    assert_eq!(profile.sample_count, 1, "the kill is not a second sample");

    let resolved = resolve_killed(db, &identity, &context).await;
    assert_eq!(
        resolved.rationale.fallback,
        Some(ReservationFallback::MemoryObservationQuarantined),
        "the tree's peak is still quarantined"
    );
    assert_eq!(resolved.reservation.memory_bytes, CROWDED_VICTIM);
    assert_eq!(
        resolved.reservation.source,
        ResourceReservationSource::Unmeasured,
        "a run that died growing measured a floor, not an upper bound"
    );
    assert_eq!(
        resolved.memory_fit,
        MemoryFit::Unknown,
        "a floor under the cap is not proof the machine holds the command"
    );
}

#[test]
fn suite_ledger_keeps_the_newest_event_and_floors_on_the_largest_victim() {
    let event = |at, victim, bound: Option<u64>| MemoryKillEvent {
        pid: Some(1),
        victim_resident_bytes: Some(victim),
        killed_at_unix_ms: at,
        bound_bytes: bound,
        cause: if bound.is_some() {
            MemoryKillCause::ExecutorCgroup
        } else {
            MemoryKillCause::Unknown
        },
    };
    let kill = |event| SuiteKill {
        event: Some(event),
        machine_total_bytes: Some(64 * GIB),
        admission: KillAdmission {
            co_resident_commands: Some(0),
            memory_brake: true,
        },
    };
    let unit = event(2, 3 * GIB, Some(46 * GIB));
    let ledger = SuiteKills::default()
        .fold(&kill(event(1, GIB, None)), 1)
        .fold(&kill(unit), 2);
    assert_eq!(ledger.event, Some(unit));
    assert_eq!(ledger.alone, 2);
    assert_eq!(
        ledger.clone().fold(&kill(event(1, 9 * GIB, None)), 1),
        ledger,
        "late delivery of an older kill changes nothing"
    );
    let floor = |historical| {
        kill_floor(&MemoryKill {
            victim_resident_bytes: historical,
            killed_at_unix_ms: 2,
            alone_on_machine_bytes: None,
            event: Some(unit),
        })
    };
    assert_eq!(floor(GIB), 3 * GIB);
    assert_eq!(floor(5 * GIB), 5 * GIB);
}

#[tokio::test]
async fn start_alone_unit_kill_retains_victim_and_exact_events_not_host_floor() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("resource-profile-oom-alone.db").await);
    let (identity, context) = killed_here();
    let victim = 6_871_947_673;
    for (at, rss, bound) in [
        (10, victim, Some(8 * GIB)),
        (20, victim / 2, None),
        (20, victim / 2, None),
    ] {
        let mut meta = oom_killed_for_test(rss, Some(SPECIMEN_TOTAL), 0, at);
        if let Some(CommandStop::OomKilled { bound_bytes, .. }) = meta.stop.as_mut() {
            *bound_bytes = bound;
        }
        observe_memory_kill(db.clone(), Some(&identity), &context, &meta).await;
    }
    let resolved = resolve_killed(db.clone(), &identity, &context).await;
    assert!(!matches!(resolved.memory_fit, MemoryFit::Exceeds(_)));
    assert_eq!(resolved.reservation.memory_bytes, victim);
    let kill = resolved.rationale.memory_kill.unwrap();
    assert_eq!(kill.alone_on_machine_bytes, None);
    assert_eq!(kill.victim_resident_bytes, victim);
    let event = kill.event.unwrap();
    assert_eq!(event.victim_resident_bytes, Some(victim / 2));
    assert_eq!(event.killed_at_unix_ms, 20);
    assert_eq!(event.cause, MemoryKillCause::Unknown);
    assert_eq!(event.bound_bytes, None);
    let events = db.read(|conn| Box::pin(async move {
            let mut rows = conn.query("SELECT event_json FROM memory_kill_events WHERE scope_kind='command' ORDER BY killed_at_unix_ms", ()).await?;
            let mut events = Vec::new();
            while let Some(row) = rows.next().await? { events.push(row.get::<String>(0)?); }
            Ok(events)
        })).await.unwrap();
    assert_eq!(events.len(), 2);
    let first: MemoryKillEvent = serde_json::from_str(&events[0]).unwrap();
    assert_eq!(first.victim_resident_bytes, Some(victim));
    assert_eq!(first.bound_bytes, Some(8 * GIB));
    assert_eq!(first.cause, MemoryKillCause::ExecutorCgroup);
}

#[tokio::test]
async fn only_an_out_of_memory_kill_with_nothing_beside_it_is_alone() {
    let db = Arc::new(
        cairn_core_base::storage::migrated_test_db("resource-profile-oom-siblings.db").await,
    );
    let (identity, context) = killed_here();
    let mut not_killed = oom_killed_for_test(CROWDED_VICTIM, Some(SPECIMEN_TOTAL), 0, 5);
    not_killed.stop = None;
    observe_memory_kill(db.clone(), Some(&identity), &context, &not_killed).await;
    assert!(load_profile(db.clone(), &identity, &context)
        .await
        .unwrap()
        .is_none());

    observe_memory_kill(
        db.clone(),
        Some(&identity),
        &context,
        &oom_killed_for_test(CROWDED_VICTIM, Some(SPECIMEN_TOTAL), 0, 10),
    )
    .await;
    let kill = load_profile(db, &identity, &context)
        .await
        .unwrap()
        .unwrap()
        .memory_kill
        .unwrap();
    assert_eq!(kill.victim_resident_bytes, CROWDED_VICTIM);
    assert_eq!(kill.alone_on_machine_bytes, None);
}
