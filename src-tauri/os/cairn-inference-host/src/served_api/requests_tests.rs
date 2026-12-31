use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_finished_request_writes_one_row_with_its_usage() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("served-api-ledger.db").await);
    let (client, _) = clients::mint(&db, "dig").await.unwrap();
    let usage = RelayUsage {
        input_tokens: Some(12),
        output_tokens: Some(3),
        cost: Some(0.002),
        upstream_request_id: Some("gen-1".into()),
        ..Default::default()
    };
    let row_db = db.clone();
    tokio::task::spawn_blocking(move || {
        let mut ledger = RequestLedger::begin(
            row_db,
            RelayDoor::ChatCompletions,
            Some(&client),
            true,
            Some("big".into()),
        );
        ledger.resolved("deepseek/deepseek-v4-flash-vision-exp");
        ledger.finish(200, Outcome::Answered, Some(&usage), None);
    })
    .await
    .unwrap();
    let rows = store::list_model_requests(&db, 0, None, Some(10))
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.outcome, "answered");
    assert_eq!(row.input_tokens, Some(12));
    assert_eq!(row.model_asked.as_deref(), Some("big"));
    assert!(row.principal_json.as_deref().unwrap().contains("cairn-api"));
    assert!(row
        .appearance_json
        .as_deref()
        .unwrap()
        .contains("served_api"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_ledger_records_the_client_closing() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("served-api-ledger-drop.db").await);
    drop(RequestLedger::begin(
        db.clone(),
        RelayDoor::Embeddings,
        None,
        false,
        None,
    ));
    for _ in 0..100 {
        let rows = store::list_model_requests(&db, 0, None, Some(10))
            .await
            .unwrap();
        if let Some(row) = rows.first() {
            assert_eq!(row.outcome, "client_closed");
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("the dropped ledger wrote no row");
}
