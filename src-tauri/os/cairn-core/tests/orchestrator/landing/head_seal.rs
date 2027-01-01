use cairn_core::internal::orchestrator::landing::head_seal::{
    is_retired, record, recorded, replaceable_seals, source_of, HeadSeal, SEALS_KEPT_PER_BRANCH,
};

fn seal(sealed: &str) -> HeadSeal {
    HeadSeal {
        sealed_head: sealed.to_string(),
        source_head: "source".to_string(),
        base_commit: "base".to_string(),
        tree: "tree".to_string(),
        retires_head: None,
    }
}

#[tokio::test]
async fn a_sealed_head_reads_back_as_its_source_on_its_own_branch_only() {
    let db = cairn_db::storage::migrated_test_db("head-seals").await;
    db.execute(cairn_db::storage::TEST_PROJECT_SQL, ())
        .await
        .unwrap();
    let project = db
        .query_opt_text("SELECT id FROM projects LIMIT 1", ())
        .await
        .unwrap()
        .unwrap();
    for n in 0..SEALS_KEPT_PER_BRANCH + 2 {
        let retiring = HeadSeal {
            retires_head: Some(format!("lost{n}")),
            ..seal(&format!("r{n}"))
        };
        record(&db, &project, "agent/retired", &retiring)
            .await
            .unwrap();
        record(&db, &project, "agent/retired", &seal(&format!("s{n}")))
            .await
            .unwrap();
        record(&db, &project, "agent/a", &seal(&format!("s{n}")))
            .await
            .unwrap();
    }
    record(&db, &project, "agent/a", &seal("s9")).await.unwrap();

    let read = |branch: &'static str, head: &'static str| {
        let (db, project) = (&db, &project);
        async move { source_of(db, project, branch, head).await.unwrap() }
    };
    assert_eq!(read("agent/a", "s9").await.as_deref(), Some("source"));
    assert_eq!(read("agent/b", "s9").await, None);
    assert_eq!(
        read("agent/a", "s0").await,
        None,
        "the oldest seals are pruned"
    );
    assert_eq!(
        recorded(&db, &project, "agent/a").await.unwrap().len() as i64,
        SEALS_KEPT_PER_BRANCH
    );
    let retired = recorded(&db, &project, "agent/retired").await.unwrap();
    for n in 0..SEALS_KEPT_PER_BRANCH + 2 {
        assert!(is_retired(&retired, &format!("lost{n}")), "{n} is kept");
    }
    assert_eq!(retired.len() as i64, 2 * SEALS_KEPT_PER_BRANCH + 2);
    let claims = replaceable_seals(&db, &project, "agent/a").await.unwrap();
    assert_eq!(claims[0].head_after, "base");
    assert_eq!(claims[0].dropped_commit_ids, ["s9"]);
}
