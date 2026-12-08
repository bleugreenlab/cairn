//! Moved from cairn-core `tenets/tests.rs`.

use cairn_core::tenets::testing::*;

#[tokio::test]
async fn a_dismissed_row_reads_with_who_dismissed_it_when_and_why() {
    let db = judged_tenet("tenets-dismiss-read.db").await;
    dismiss_as(
        &db,
        1,
        DESIGN,
        "cairn://p/prj/5984",
        "conditional tenet;\nthe repo is still private",
    )
    .await
    .unwrap();

    let json = cairn_resources::testing::tenets::read_entity(
        &db,
        "prj",
        "1",
        &[cairn_common::query::QueryParam {
            key: "format".into(),
            value: "json".into(),
        }],
    )
    .await
    .unwrap();
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    let row = |source: &str| {
        json["evidence"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["sourceUri"] == source)
            .cloned()
            .unwrap()
    };
    assert_eq!(
        row("cairn://p/prj/5984")["dismissal"],
        serde_json::json!({
            "at": NOV_3,
            "byThreadId": DESIGN,
            "by": "prj/design",
            "reason": "conditional tenet;\nthe repo is still private",
        })
    );
    assert!(row("cairn://p/prj/5314")["dismissal"].is_null());
}

mod errata {
    use cairn_core::internal::services::testing::CapturingEmitter;
    use cairn_core::tenets::testing::*;
    use cairn_core::tenets::{
        append_erratum, Proposal, TenetErratum, Verdict, EMPTY_ERRATUM_REFUSAL,
    };

    const CHANNELS: &str = "t-channels";

    fn with_rationale(statement: &str, rationale: &str) -> Proposal {
        Proposal {
            rationale: Some(rationale.into()),
            ..proposal(statement)
        }
    }

    /// An erratum corrects the rationale beneath an approved tenet without
    /// touching what the operator ruled on, and only the proposing thread writes
    /// one.
    #[tokio::test]
    async fn an_erratum_reads_beneath_the_rationale_and_leaves_the_verdict_alone() {
        let db = fixture("tenets-erratum.db").await;
        let emitter = CapturingEmitter::new();
        let tenet = propose_ok(
            &db,
            &design(),
            with_rationale("Measurements run on a schedule.", "Tracked in cairn/8247."),
        )
        .await;
        answer_with(&db, tenet.number, by(Verdict::Yes, human()))
            .await
            .unwrap();
        let before = view(&db, tenet.number).await;

        let channels = proposer(CHANNELS, "channels");
        let refused = append_erratum(
            &db,
            &emitter,
            40,
            PROJECT,
            tenet.number,
            CHANNELS,
            &channels.principal,
            "It is cairn/8248.",
        )
        .await
        .unwrap_err();
        assert!(refused.contains("prj/design"), "names who can: {refused}");
        assert_eq!(
            append_erratum(
                &db,
                &emitter,
                40,
                PROJECT,
                tenet.number,
                DESIGN,
                &design().principal,
                "  "
            )
            .await
            .unwrap_err(),
            EMPTY_ERRATUM_REFUSAL
        );

        append_erratum(
            &db,
            &emitter,
            50,
            PROJECT,
            tenet.number,
            DESIGN,
            &design().principal,
            "The scheduled-measurement issue is cairn/8248, not cairn/8247.",
        )
        .await
        .unwrap();

        let after = view(&db, tenet.number).await;
        assert_eq!(
            after.row, before.row,
            "statement, rationale, verdict and row untouched"
        );
        assert_eq!(
            after.errata,
            vec![TenetErratum {
                at: 50,
                by_thread_id: DESIGN.into(),
                by: "prj/design".into(),
                text: "The scheduled-measurement issue is cairn/8248, not cairn/8247.".into(),
            }]
        );

        let read = cairn_resources::testing::tenets::read_entity(&db, "prj", "1", &[])
            .await
            .unwrap();
        let at = |needle: &str| {
            read.find(needle)
                .unwrap_or_else(|| panic!("{needle} in {read}"))
        };
        assert!(at("## Rationale") < at("## Errata") && at("## Errata") < at("## Verdict"));
        assert!(read.contains(
            "- The scheduled-measurement issue is cairn/8248, not cairn/8247. (prj/design,"
        ));
        assert!(read.contains("Approved: yes"));
    }
}
