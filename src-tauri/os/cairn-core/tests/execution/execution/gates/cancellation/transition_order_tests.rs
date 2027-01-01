use super::{cancel, Actor};
use crate::execution::gates::env;
use cairn_core::execution::gates::sweep::testing::{count, execution, file};
use cairn_core::execution::gates::sweep::ReleaseCause;
use cairn_core::internal::execution_testing::release_conn;
use cairn_core_base::storage::LocalDb;
use serde_json::json;

async fn release(db: &LocalDb, id: String) -> bool {
    db.write(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            release_conn(
                conn,
                &*cairn_core::execution::creation::project_default_branches(
                    &cairn_common::paths::cairn_home(),
                ),
                &id,
                100,
                &ReleaseCause::Override {
                    principal: json!({"kind":"operator"}),
                },
            )
            .await
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn only_one_of_withdrawal_and_release_can_win_after_stale_preflight() {
    let env = env("cancel-release-order.db").await;
    let operator = Actor {
        kind: "operator".into(),
        id: None,
    };
    let gate = json!([{"fact":"clock","notBefore":"2099-01-01T00:00:00Z"}]);
    file(&env, 1, gate.clone()).await.unwrap();
    let withdrawn = execution(&env, 1).await.0;
    assert!(
        cairn_core::execution::gates::authoring::hold_state(&env.db, &withdrawn)
            .await
            .unwrap()
            .has_gates
    );
    cancel(
        &env.orch,
        &env.db,
        &withdrawn,
        operator.clone(),
        "held",
        false,
    )
    .await
    .unwrap();
    assert!(!release(&env.db, withdrawn).await);
    assert_eq!(execution(&env, 1).await.3, 0);

    file(&env, 2, gate).await.unwrap();
    let released = execution(&env, 2).await.0;
    cancel(
        &env.orch,
        &env.db,
        &released,
        operator.clone(),
        "held",
        true,
    )
    .await
    .unwrap();
    assert!(release(&env.db, released.clone()).await);
    assert!(
        cancel(&env.orch, &env.db, &released, operator, "held", false)
            .await
            .unwrap_err()
            .contains("cannot be withdrawn")
    );
    assert!(execution(&env, 2).await.3 > 0);
    assert_eq!(
        count(
            &env,
            "SELECT COUNT(*) FROM execution_supersessions WHERE reason='withdrawn'"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn replacement_and_withdrawal_preserve_exactly_the_committed_winner() {
    let env = env("cancel-replacement-order.db").await;
    let operator = Actor {
        kind: "operator".into(),
        id: None,
    };
    let gate = json!([{"fact":"clock","notBefore":"2099-01-01T00:00:00Z"}]);
    file(&env, 1, gate.clone()).await.unwrap();
    let old = execution(&env, 1).await.0;
    cancel(&env.orch, &env.db, &old, operator.clone(), "held", true)
        .await
        .unwrap();
    file(&env, 1, gate.clone()).await.unwrap();
    assert!(
        cancel(&env.orch, &env.db, &old, operator.clone(), "held", false)
            .await
            .unwrap_err()
            .contains("superseded")
    );
    let newest = execution(&env, 1).await.0;
    cancel(&env.orch, &env.db, &newest, operator, "held", false)
        .await
        .unwrap();
    file(&env, 1, gate).await.unwrap();
    assert_eq!(execution(&env, 1).await.1, "held");
    assert_eq!(
        count(
            &env,
            "SELECT COUNT(*) FROM executions WHERE lifecycle='pending' AND issue_id='i1'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &env,
            "SELECT COUNT(*) FROM execution_supersessions WHERE reason='withdrawn'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &env,
            "SELECT COUNT(*) FROM execution_supersessions WHERE reason='successor_created'"
        )
        .await,
        1
    );
}
