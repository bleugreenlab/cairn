use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_core::internal::orchestrator::store_lock::BranchReservations;

const WAIT: Duration = Duration::from_millis(200);

#[test]
fn a_holder_outside_any_task_is_refused_at_once_too() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let registry = BranchReservations::default();
    let store = tempfile::tempdir().unwrap();
    runtime.block_on(async {
        assert!(
            tokio::task::try_id().is_none(),
            "the fixture runs outside a task"
        );
        let held = registry
            .reserve(store.path(), &["main"], "landing", WAIT)
            .await
            .unwrap();
        let refused = registry
            .reserve(store.path(), &["main"], "nested", Duration::from_secs(30))
            .await
            .unwrap_err();
        assert!(refused.contains("not reentrant"), "{refused}");
        assert!(held.covers(store.path(), "main"));
    });
}

#[tokio::test]
async fn distinct_branches_reserve_independently() {
    let registry = BranchReservations::default();
    let store = tempfile::tempdir().unwrap();
    let landing = registry
        .reserve(store.path(), &["agent/a", "main"], "landing a", WAIT)
        .await
        .unwrap();
    let other = registry
        .reserve(store.path(), &["agent/b"], "write b", WAIT)
        .await
        .expect("an unrelated branch is never held up by a landing");
    assert!(landing.covers(store.path(), "main"));
    assert!(landing.covers(store.path(), "agent/a"));
    assert!(!landing.covers(store.path(), "agent/b"));
    assert!(other.covers(store.path(), "agent/b"));
}

#[tokio::test]
async fn a_reserved_branch_refuses_naming_its_holder_and_frees_on_drop() {
    let registry = Arc::new(BranchReservations::default());
    let store = tempfile::tempdir().unwrap();
    let landing = registry
        .reserve(store.path(), &["agent/a", "main"], "landing a", WAIT)
        .await
        .unwrap();
    let (registry2, path) = (registry.clone(), store.path().to_path_buf());
    let refused = cairn_common::task::spawn(async move {
        registry2
            .reserve(&path, &["agent/a"], "owner write", WAIT)
            .await
            .map(|_| ())
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(refused.contains("landing a"), "{refused}");
    drop(landing);
    registry
        .reserve(store.path(), &["agent/a"], "owner write", WAIT)
        .await
        .expect("released on drop");
}

#[tokio::test]
async fn a_partial_reservation_is_released_when_a_later_name_times_out() {
    let registry = Arc::new(BranchReservations::default());
    let store = tempfile::tempdir().unwrap();
    let (registry2, path) = (registry.clone(), store.path().to_path_buf());
    let (held_tx, held_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let holder = cairn_common::task::spawn(async move {
        let main = registry2
            .reserve(&path, &["main"], "import main", WAIT)
            .await
            .unwrap();
        held_tx.send(()).unwrap();
        let _ = release_rx.await;
        drop(main);
    });
    held_rx.await.unwrap();
    let refused = registry
        .reserve(store.path(), &["agent/a", "main"], "landing a", WAIT)
        .await
        .unwrap_err();
    assert!(refused.contains("import main"), "{refused}");
    registry
        .reserve(store.path(), &["agent/a"], "owner write", WAIT)
        .await
        .expect("`agent/a` was released with the failed reservation");
    release_tx.send(()).unwrap();
    holder.await.unwrap();
}

#[tokio::test]
async fn a_landed_holder_is_named_with_its_age_and_step_and_not_waited_out() {
    let registry = Arc::new(BranchReservations::default());
    let store = tempfile::tempdir().unwrap();
    let landing = registry
        .reserve(
            store.path(),
            &["agent/a", "main"],
            "landing agent/a on main",
            WAIT,
        )
        .await
        .unwrap();
    landing.landed("89867af926b0828d");
    landing.step("settling issue cairn/8439");
    landing.progress.lock().unwrap().landed.as_mut().unwrap().1 = Instant::now()
        .checked_sub(Duration::from_secs(14 * 60))
        .unwrap();

    let (registry2, path) = (registry.clone(), store.path().to_path_buf());
    let started = Instant::now();
    let refused = cairn_common::task::spawn(async move {
        registry2
            .reserve(&path, &["main"], "landing b", Duration::from_secs(600))
            .await
            .map(|_| ())
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "refused at the first recheck, not after the timeout"
    );
    assert!(
        refused.contains(
            "landing agent/a on main, whose commit 89867af9 landed 14 min ago; it is still \
                 settling issue cairn/8439"
        ),
        "{refused}"
    );
}

#[tokio::test]
async fn two_spellings_of_one_store_reserve_the_same_branch() {
    let registry = Arc::new(BranchReservations::default());
    let store = tempfile::tempdir().unwrap();
    std::fs::create_dir(store.path().join("inner")).unwrap();
    let plain = store.path().join("inner");
    let dotted = store.path().join("inner").join("..").join("inner");
    let held = registry
        .reserve(&plain, &["main"], "landing", WAIT)
        .await
        .unwrap();
    assert!(held.covers(&dotted, "main"));
    let (registry2, dotted2) = (registry.clone(), dotted.clone());
    let refused = cairn_common::task::spawn(async move {
        registry2
            .reserve(&dotted2, &["main"], "import", WAIT)
            .await
            .map(|_| ())
    })
    .await
    .unwrap();
    assert!(refused.is_err(), "the alias reserves the same slot");
}

#[tokio::test]
async fn foreign_reservations_list_only_reserved_names_not_owned_ones() {
    let registry = BranchReservations::default();
    let store = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    assert!(registry.foreign(store.path(), None).is_empty());
    let landing = registry
        .reserve(store.path(), &["agent/a", "main"], "landing a", WAIT)
        .await
        .unwrap();
    let elsewhere = registry
        .reserve(other.path(), &["main"], "landing elsewhere", WAIT)
        .await
        .unwrap();
    assert_eq!(
        registry.foreign(store.path(), None),
        vec![
            ("agent/a".to_string(), "landing a".to_string()),
            ("main".to_string(), "landing a".to_string())
        ],
        "only this store's reserved names"
    );
    assert!(
        registry.foreign(store.path(), Some(&landing)).is_empty(),
        "the owner's own reservation is not foreign"
    );
    assert_eq!(registry.foreign(store.path(), Some(&elsewhere)).len(), 2);
    drop(landing);
    assert!(
        registry.foreign(store.path(), None).is_empty(),
        "a released slot is no longer reserved"
    );
}

#[tokio::test]
async fn reserving_a_branch_this_task_holds_is_refused_at_once_and_keeps_the_hold() {
    let registry = Arc::new(BranchReservations::default());
    let store = tempfile::tempdir().unwrap();
    let held = registry
        .reserve(store.path(), &["main"], "landing", WAIT)
        .await
        .unwrap();
    let refused = registry
        .reserve(
            store.path(),
            &["agent/a", "main"],
            "nested",
            Duration::from_secs(30),
        )
        .await
        .unwrap_err();
    assert!(refused.contains("not reentrant"), "{refused}");
    assert!(
        held.covers(store.path(), "main"),
        "the existing hold is intact"
    );
    let (registry2, path) = (registry.clone(), store.path().to_path_buf());
    let still_reserved = cairn_common::task::spawn(async move {
        registry2
            .reserve(&path, &["main"], "other", WAIT)
            .await
            .is_err()
    })
    .await
    .unwrap();
    assert!(still_reserved, "`main` is still held by the landing");
    registry
        .reserve(store.path(), &["agent/a"], "later", WAIT)
        .await
        .expect("the refused attempt released `agent/a`");
}
