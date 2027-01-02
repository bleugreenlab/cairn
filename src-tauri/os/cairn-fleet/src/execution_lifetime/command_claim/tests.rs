use super::*;

#[tokio::test]
async fn changed_operator_grant_requires_positive_cancellation_acknowledgement() {
    let original = PreStartProof {
        request_id: "request".into(),
        attempt_id: "attempt".into(),
        grant_binding: [1; 32],
        wait_horizon_unix_ms: 100,
        waiting_since_unix_ms: 1,
    };
    let changed = PreStartProof {
        grant_binding: [2; 32],
        ..original.clone()
    };
    let verified = grant_matches_or_cancel(Some(&original), &original, async || {
        panic!("an exact match must not cancel")
    })
    .await;
    assert_eq!(verified, Ok(None));
    let refused = grant_matches_or_cancel(Some(&changed), &original, async || Ok(false)).await;
    assert!(refused.is_err());
    let lost =
        grant_matches_or_cancel(
            Some(&changed),
            &original,
            async || Err("link closed".into()),
        )
        .await;
    assert!(lost.is_err());
    let cancelled = grant_matches_or_cancel(Some(&changed), &original, async || Ok(true)).await;
    assert_eq!(
        cancelled,
        Ok(Some(OperatorWaitReplayOutcome::ChangedAndCancelled))
    );
}

#[test]
fn command_offer_preserves_managed_custody_for_colocated_residency() {
    let local = RepositoryLocator::ColocatedPath {
        project_id: "project".into(),
        repository_id: "repository".into(),
        absolute_path: "/workspace".into(),
    };
    let managed = command_offer_repository(local.clone(), None, false);
    assert!(matches!(managed, RepositoryLocator::ManagedObjects { .. }));
    assert_eq!(
        command_offer_repository(local.clone(), Some(&managed), true),
        managed
    );
    let unrelated = RepositoryLocator::ManagedObjects {
        project_id: "unrelated".into(),
        repository_id: "repository".into(),
        object_format: managed.identity().object_format,
    };
    assert_eq!(
        command_offer_repository(local.clone(), Some(&unrelated), true),
        local
    );
    assert_eq!(command_offer_repository(local.clone(), None, true), local);
}
