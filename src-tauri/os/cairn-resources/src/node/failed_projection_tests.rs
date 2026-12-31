async fn emitted_work(db: &cairn_core_base::storage::LocalDb) -> (i64, i64, i64) {
    use cairn_core_base::storage::RowExt;
    db.query_one(
        "SELECT (SELECT COUNT(*) FROM messages),
                    (SELECT COUNT(*) FROM attention_pushes),
                    (SELECT COUNT(*) FROM effect_outbox)",
        (),
        |row| Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn failed_projection_node_summary_names_failed_and_persisted_reason() {
    let env =
        cairn_core::internal::execution::gates::sweep::testing::env("node-failed-projection.db")
            .await;
    env.db
        .execute_script(
            "UPDATE jobs SET status = 'failed', completed_at = 30 WHERE id = 'coord';
             UPDATE runs SET status = 'crashed', error_message = 'Backend launch refused',
                             updated_at = 30 WHERE id = 'run-coord';",
        )
        .await
        .unwrap();
    let before = emitted_work(&env.db).await;
    let page = super::read_node(&env.orch, "prj", 9, 1, "coordinator", false)
        .await
        .unwrap();
    assert!(page.contains("Backend launch refused"), "{page}");
    assert_eq!(
        emitted_work(&env.db).await,
        before,
        "a passive mark emits no work"
    );
}
