use cairn_tenets::testing::*;

async fn answer_with(
    db: &cairn_core_base::storage::LocalDb,
    number: i64,
    answer: cairn_tenets::Answer,
) -> Result<cairn_tenets::Answered, String> {
    cairn_tenets::testing::answer_with(
        db,
        std::sync::Arc::new(cairn_core::attention_host::CoreRecipients),
        number,
        answer,
    )
    .await
}

#[tokio::test]
async fn a_dismissed_row_reads_with_who_dismissed_it_when_and_why() {
    let db = judged_tenet(
        "tenets-dismiss-read.db",
        std::sync::Arc::new(cairn_core::attention_host::CoreRecipients),
    )
    .await;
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

mod amendments {
    use super::answer_with;
    use cairn_tenets::testing::*;
    use cairn_tenets::{Amendment, Proposal, Verdict};

    const CHANNELS: &str = "t-channels";

    fn with_rationale(statement: &str, rationale: &str) -> Proposal {
        Proposal {
            rationale: Some(rationale.into()),
            ..proposal(statement)
        }
    }

    async fn read(db: &cairn_core_base::storage::LocalDb, query: &[(&str, &str)]) -> String {
        let params: Vec<cairn_common::query::QueryParam> = query
            .iter()
            .map(|(key, value)| cairn_common::query::QueryParam {
                key: (*key).into(),
                value: (*value).into(),
            })
            .collect();
        cairn_resources::testing::tenets::read_entity(db, "prj", "1", &params)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn an_amended_rationale_reads_against_what_was_answered() {
        let db = fixture("tenets-amended-read.db").await;
        let tenet = propose_ok(
            &db,
            &design(),
            with_rationale(
                "Measurements run on a schedule.",
                "Tracked in cairn/8247.\nRULED OUT: ad hoc runs.",
            ),
        )
        .await;
        answer_with(&db, tenet.number, by(Verdict::Yes, human()))
            .await
            .unwrap();

        let refused = amend_as(&db, 1, CHANNELS, added("It is cairn/8248.", "wrong issue"))
            .await
            .unwrap_err();
        assert!(refused.contains("prj/design"), "names who can: {refused}");

        let amended = amend_as(
            &db,
            1,
            DESIGN,
            Amendment {
                rationale: Some("Tracked in cairn/8248.".into()),
                reason: "wrong issue number".into(),
                ..Amendment::default()
            },
        )
        .await
        .unwrap();
        assert_eq!((amended.applied, amended.awaiting), (Some(2), None));

        let page = read(&db, &[]).await;
        let at = |needle: &str| {
            page.find(needle)
                .unwrap_or_else(|| panic!("{needle} in {page}"))
        };
        assert!(at("## Rationale") < at("## Amendments") && at("## Amendments") < at("## Verdict"));
        assert!(
            page.contains("Answered at revision 1; in force: revision 2"),
            "{page}"
        );
        assert!(page.contains("Reason: wrong issue number"), "{page}");
        assert!(
            page.contains("-RULED OUT: ad hoc runs."),
            "a removed line shows: {page}"
        );
        assert!(page.contains("+Tracked in cairn/8248."), "{page}");
        assert!(page.contains("Approved: yes"));

        let first = read(&db, &[("revision", "1")]).await;
        assert!(first.contains("# Tenet #1 · revision 1"), "{first}");
        assert!(first.contains("RULED OUT: ad hoc runs."), "{first}");
        assert!(first.contains("The operator's verdict answered this revision"));
        assert!(read_err(&db, "9").await.contains("no revision 9"));
    }

    async fn read_err(db: &cairn_core_base::storage::LocalDb, revision: &str) -> String {
        cairn_resources::testing::tenets::read_entity(
            db,
            "prj",
            "1",
            &[cairn_common::query::QueryParam {
                key: "revision".into(),
                value: revision.into(),
            }],
        )
        .await
        .unwrap_err()
    }

    #[tokio::test]
    async fn an_open_rewording_reads_beside_the_wording_in_force() {
        let db = fixture("tenets-rewording-read.db").await;
        propose_ok(&db, &design(), proposal("Releases ship from main.")).await;
        answer_with(&db, 1, by(Verdict::Yes, human()))
            .await
            .unwrap();
        amend_as(
            &db,
            1,
            DESIGN,
            reworded("Releases ship from main only.", "tighter"),
        )
        .await
        .unwrap();

        let page = read(&db, &[]).await;
        assert!(
            page.starts_with(
                "# Tenet #1 · approved · rewording awaits verdict\n\nReleases ship from main.\n"
            ),
            "{page}"
        );
        assert!(
            page.contains("## Rewording awaiting the operator"),
            "{page}"
        );
        assert!(
            page.contains("- Proposed: Releases ship from main only."),
            "{page}"
        );
        assert!(page.contains("- Reason: tighter"), "{page}");
    }
}

mod place {
    use super::answer_with;
    use cairn_core_base::services::testing::CapturingEmitter;
    use cairn_tenets::testing::*;
    use cairn_tenets::{parse_structure, propose_structured, Verdict};

    async fn approved(
        db: &cairn_core_base::storage::LocalDb,
        statement: &str,
        structure: serde_json::Value,
    ) -> i64 {
        let number = propose_structured(
            db,
            &CapturingEmitter::new(),
            10,
            &design(),
            proposal(statement),
            parse_structure(&structure, "prj", "payload.").unwrap(),
        )
        .await
        .unwrap()
        .number;
        answer_with(db, number, by(Verdict::Yes, human()))
            .await
            .unwrap();
        number
    }

    #[tokio::test]
    async fn a_tenet_reads_with_its_place_in_the_tree() {
        let db = fixture("tenets-place-read.db").await;
        let top = approved(&db, "Agents organize.", serde_json::json!({"root": true})).await;
        let balance = approved(
            &db,
            "The operator gates privileged acts.",
            serde_json::json!({}),
        )
        .await;
        let leaf = approved(
            &db,
            "Fleet placement is declared.",
            serde_json::json!({
                "parent": top,
                "governs": [{"kind": "crate", "target": "cairn-fleet"}],
                "boundary_with": {"tenet": balance, "note": "autonomy vs control"}
            }),
        )
        .await;

        let page =
            cairn_resources::testing::tenets::read_entity(&db, "prj", &leaf.to_string(), &[])
                .await
                .unwrap();
        let at = |needle: &str| {
            page.find(needle)
                .unwrap_or_else(|| panic!("{needle} in {page}"))
        };
        assert!(at("## Place") < at("## Verdict"), "{page}");
        assert!(
            page.contains(&format!("- Under [#{top}](cairn://p/prj/tenets/{top})")),
            "{page}"
        );
        assert!(page.contains("Governs: `crate:cairn-fleet`"), "{page}");
        assert!(
            page.contains(&format!("Balances [#{balance}](cairn://p/prj/tenets/{balance}): The operator gates privileged acts. — autonomy vs control")),
            "{page}"
        );

        let root = cairn_resources::testing::tenets::read_entity(&db, "prj", &top.to_string(), &[])
            .await
            .unwrap();
        assert!(root.contains("- **Root**"), "{root}");
        assert!(root.contains("Children (1):"), "{root}");

        let unfiled =
            cairn_resources::testing::tenets::read_entity(&db, "prj", &balance.to_string(), &[])
                .await
                .unwrap();
        assert!(unfiled.contains("- Unfiled:"), "{unfiled}");
        assert!(
            unfiled.contains(&format!("Balances [#{leaf}]")),
            "read from either side: {unfiled}"
        );
    }
}
