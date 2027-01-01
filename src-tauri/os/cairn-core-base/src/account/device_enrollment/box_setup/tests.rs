use super::super::{revoke_with_outcome, RevocationOutcome};
use super::*;
use crate::account::executor_enrollment;
use cairn_common::executor_protocol::{
    EnrollmentRejectionReason, ExecutorEnrollmentIdentity, ExecutorIdentity,
};
use cairn_common::operator_act::CairnosRole;

async fn database() -> (tempfile::TempDir, LocalDb) {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(dir.path().join("grants.db"))
        .await
        .unwrap();
    (dir, db)
}

fn grant(setup_id: &str, executor_id: &str) -> SetupGrant {
    SetupGrant {
        approved: BoxSetupAttestation {
            setup_id: setup_id.into(),
            measured_digest: "sha256:08".into(),
            system_disk_serial: "disk-a".into(),
            role: CairnosRole::Worker,
        },
        runner_device_id: "runner".into(),
        executor_id: executor_id.into(),
        device_id: format!("{executor_id}-device"),
        ttl_seconds: 3600,
    }
}

async fn redeem(
    db: &LocalDb,
    token: &str,
    executor_id: &str,
    attested: Option<&BoxSetupAttestation>,
) -> Result<executor_enrollment::AcceptOutcome, EnrollmentRejectionReason> {
    executor_enrollment::accept(
        db,
        token,
        &ExecutorEnrollmentIdentity::Grant {
            token: token.into(),
            expected_runner_device_id: "runner".into(),
        },
        &ExecutorIdentity {
            executor_id: executor_id.into(),
            device_id: format!("{executor_id}-device"),
            display_name: executor_id.into(),
        },
        attested,
        "runner",
        false,
    )
    .await
}

async fn count(db: &LocalDb, sql: &'static str) -> i64 {
    db.query_opt_i64(sql, ()).await.unwrap().unwrap()
}

const UNSPENT: &str = "SELECT COUNT(*) FROM executor_enrollment_grants WHERE consumed_at IS NULL";

#[tokio::test]
async fn a_wrong_or_missing_attestation_leaves_the_grant_for_the_right_one() {
    let (_dir, db) = database().await;
    let grant = grant("setup", "halo");
    let token = issue(&db, &grant).await.unwrap().unwrap();
    let approved = grant.approved.clone();
    let wrong = [
        None,
        Some(BoxSetupAttestation {
            setup_id: "other".into(),
            ..approved.clone()
        }),
        Some(BoxSetupAttestation {
            measured_digest: "sha256:09".into(),
            ..approved.clone()
        }),
        Some(BoxSetupAttestation {
            system_disk_serial: "disk-b".into(),
            ..approved.clone()
        }),
        Some(BoxSetupAttestation {
            role: CairnosRole::OrchestratorLayout,
            ..approved.clone()
        }),
    ];
    let mut said = std::collections::BTreeSet::new();
    for attested in &wrong {
        assert_eq!(
            redeem(&db, &token, "halo", attested.as_ref()).await,
            Err(EnrollmentRejectionReason::IdentityMismatch)
        );
        said.insert(
            refusal(&db, &token, "halo", attested.as_ref())
                .await
                .unwrap()
                .unwrap(),
        );
        assert_eq!(count(&db, UNSPENT).await, 1);
    }
    assert_eq!(said.len(), wrong.len());
    redeem(&db, &token, "halo", Some(&approved)).await.unwrap();
    assert_eq!(count(&db, UNSPENT).await, 0);

    let ordinary =
        executor_enrollment::create_grant(&db, "runner", Some("plain"), Some("plain-device"), 600)
            .await
            .unwrap();
    assert_eq!(
        redeem(&db, &ordinary, "plain", Some(&approved)).await,
        Err(EnrollmentRejectionReason::IdentityMismatch)
    );
    redeem(&db, &ordinary, "plain", None).await.unwrap();
}

#[tokio::test]
async fn a_retry_replaces_an_unspent_grant_and_never_follows_a_spent_one() {
    let (_dir, db) = database().await;
    let grant = grant("setup", "halo");
    let lost = issue(&db, &grant).await.unwrap().unwrap();
    let token = issue(&db, &grant).await.unwrap().unwrap();
    assert_eq!(count(&db, UNSPENT).await, 1);
    assert_eq!(
        redeem(&db, &lost, "halo", Some(&grant.approved)).await,
        Err(EnrollmentRejectionReason::Unenrolled)
    );
    redeem(&db, &token, "halo", Some(&grant.approved))
        .await
        .unwrap();
    let elsewhere = SetupGrant {
        executor_id: "halo-2".into(),
        ..grant.clone()
    };
    for retry in [&grant, &elsewhere] {
        assert_eq!(
            issue(&db, retry).await.unwrap(),
            Err(SetupGrantRefusal::AlreadyUsed)
        );
    }
    assert!(
        executor_enrollment::revoke(&db, "halo", "halo-device", "runner")
            .await
            .unwrap()
    );
    for retry in [&grant, &elsewhere] {
        assert_eq!(
            issue(&db, retry).await.unwrap(),
            Err(SetupGrantRefusal::AlreadyUsed)
        );
    }
    assert_eq!(count(&db, UNSPENT).await, 0);
}

#[tokio::test]
async fn an_executor_id_is_never_taken_over() {
    let (_dir, db) = database().await;
    issue(&db, &grant("first", "halo")).await.unwrap().unwrap();
    assert_eq!(
        issue(&db, &grant("second", "halo")).await.unwrap(),
        Err(SetupGrantRefusal::ExecutorIdTaken)
    );

    let late = grant("late", "old");
    let token = issue(&db, &late).await.unwrap().unwrap();
    db.execute(
        "INSERT INTO executor_enrollments (device_kind,enrolled_endpoint_id,device_id,runner_device_id,credential_hash,enrolled_at,expires_at,updated_at,executor_name,revoked_at) VALUES ('executor','old','before','runner','x',1,2,1,'old',2)",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        redeem(&db, &token, "old", Some(&late.approved)).await,
        Err(EnrollmentRejectionReason::IdentityMismatch)
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM executor_enrollments WHERE revoked_at IS NULL"
        )
        .await,
        0
    );
    assert_eq!(
        issue(&db, &late).await.unwrap(),
        Err(SetupGrantRefusal::ExecutorIdTaken)
    );
}

#[tokio::test]
async fn removing_a_box_before_it_joins_ends_its_grant() {
    let (_dir, db) = database().await;
    let grant = grant("setup", "halo");
    for unbound in [false, true] {
        let token = issue(&db, &grant).await.unwrap().unwrap();
        if unbound {
            db.execute(
                "UPDATE executor_enrollment_grants SET expected_device_id=NULL",
                (),
            )
            .await
            .unwrap();
        }
        assert_eq!(
            revoke_with_outcome(&db, DeviceKind::Executor, "halo", "halo-device", "runner")
                .await
                .unwrap(),
            RevocationOutcome::Missing
        );
        assert_eq!(
            redeem(&db, &token, "halo", Some(&grant.approved)).await,
            Err(EnrollmentRejectionReason::Unenrolled)
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM executor_enrollment_grants").await,
            0
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_racing_the_redemption_never_leaves_a_live_grant_after_a_spent_one() {
    let (_dir, db) = database().await;
    for round in 0..20 {
        let grant = grant(&format!("setup-{round}"), &format!("halo-{round}"));
        let token = issue(&db, &grant).await.unwrap().unwrap();
        let (joined, retried) = tokio::join!(
            redeem(&db, &token, &grant.executor_id, Some(&grant.approved)),
            issue(&db, &grant)
        );
        assert_ne!(
            joined.is_ok(),
            matches!(retried, Ok(Ok(_))),
            "round {round}"
        );
        if joined.is_ok() {
            assert_eq!(count(&db, UNSPENT).await, 0, "round {round}");
        }
        db.execute(
            "DELETE FROM executor_enrollment_grants WHERE consumed_at IS NULL",
            (),
        )
        .await
        .unwrap();
    }
}
