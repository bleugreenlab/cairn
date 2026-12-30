use super::*;

#[test]
fn an_ad_hoc_compile_is_its_command_without_its_test_arguments() {
    let key = |project: &str, command: &str| {
        ad_hoc_identity(project, command, CellCommandClass::CargoTest).map(|id| id.key)
    };
    let codec = key("cairn", "cargo test -p cairn-codec --lib -- a::b");
    assert!(codec.is_some());
    assert_eq!(
        codec,
        key("cairn", "cargo  test -p cairn-codec --lib -- c::d --exact")
    );
    assert_eq!(codec, key("cairn", "cargo test -p cairn-codec --lib"));
    assert_ne!(
        codec,
        key("cairn", "cargo test -p cairn-core --lib -- a::b")
    );
    assert_ne!(
        codec,
        key("other", "cargo test -p cairn-codec --lib -- a::b")
    );
    assert_ne!(
        key("cairn", "bun run test:rust -p cairn-codec -- a::b"),
        key("cairn", "bun run test:rust -p cairn-codec -- c::d"),
        "only a plain cargo invocation's `--` is known to start test arguments"
    );
    ad_hoc_identity("cairn", "cargo check -p x", CellCommandClass::CargoCheck)
        .expect("a compile is minted one");
    ad_hoc_identity("cairn", "bunx vitest run", CellCommandClass::Vitest)
        .expect("a classified command is minted one");
    assert_eq!(
        ad_hoc_identity("cairn", "ls -la", CellCommandClass::Other),
        None
    );
}

#[tokio::test]
async fn a_compound_shell_line_is_not_the_cargo_command_it_starts_with() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-compound.db").await);
    let fedora = context("fedora:fedora");
    let class = suite_key("cairn", None, CellCommandClass::CargoTest);
    observe_suite(
        db.clone(),
        class.as_deref(),
        CellCommandClass::CargoTest,
        &fedora,
        &completed(30 * GIB, 1),
        CompletionKind::Failed,
        MachineAdmission::default(),
        CompletedSource::default(),
    )
    .await;
    let mint = |command| ad_hoc_identity("cairn", command, CellCommandClass::CargoTest).unwrap();
    let resolve = |identity: CommandResourceIdentity| {
        let (db, class, fedora) = (db.clone(), class.clone(), fedora.clone());
        async move {
            resolve_process_demand(
                db,
                Some(&identity),
                class.as_deref(),
                CellCommandClass::CargoTest,
                None,
                &fedora,
            )
            .await
            .demand
            .unwrap()
        }
    };
    let observe = |identity: CommandResourceIdentity, peak| {
        let (db, fedora) = (db.clone(), fedora.clone());
        async move {
            observe_completed(
                db,
                Some(&identity),
                CellCommandClass::CargoTest,
                &fedora,
                &completed(peak, 2),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
    };

    let small = mint("cargo test -p cairn-codec --lib -- a");
    let compound = mint("cargo test -p cairn-codec --lib -- a && cargo test -p cairn-core --lib");
    observe(small.clone(), 2 * GIB / 5).await;
    let unmeasured = resolve(compound).await;
    assert_eq!(
        (unmeasured.peak_bytes, unmeasured.basis),
        (
            30 * GIB,
            ProcessDemandBasis::ClassPrior {
                platform: None,
                compiles: None
            }
        ),
        "the compound line stands on its class, not on the small command"
    );

    let compound = mint("cargo test -p cairn-db --lib -- b; cargo test -p cairn-core --lib");
    let small = mint("cargo test -p cairn-db --lib -- b");
    observe(compound, 28 * GIB).await;
    observe(small.clone(), GIB / 2).await;
    assert_eq!(
        resolve(small).await.peak_bytes,
        GIB / 2,
        "the small command keeps its own number"
    );
}

fn heavy() -> CommandResourceIdentity {
    CommandResourceIdentity {
        version: 1,
        key: "abc123".into(),
        suite: Some("rust-tests".into()),
    }
}

#[test]
fn a_run_teaches_the_class_its_runner_declared_not_the_one_it_was_placed_by() {
    let narrow = narrow_identity(&heavy());
    assert_eq!(narrow.key, "abc123:narrow");
    assert_eq!(narrow.suite.as_deref(), Some("rust-tests:narrow"));
    assert_eq!(narrow_identity(&narrow), narrow, "marking is idempotent");
    assert_eq!(heavy_identity(&narrow), heavy());

    for placed in [heavy(), narrow.clone()] {
        assert_eq!(
            learning_identity(&placed, Some(MemoryClass::Narrow)),
            narrow
        );
        assert_eq!(
            learning_identity(&placed, Some(MemoryClass::Heavy)),
            heavy()
        );
        assert_eq!(learning_identity(&placed, None), heavy());
    }

    let ad_hoc = CommandResourceIdentity {
        suite: None,
        ..heavy()
    };
    assert_eq!(
        learning_identity(&ad_hoc, Some(MemoryClass::Narrow)),
        ad_hoc
    );

    let output = "CAIRN_CHECK_RESULT_JSON={\"schemaVersion\":1,\"memoryClass\":\"narrow\"}";
    assert_eq!(
        learned_as(
            "p",
            Some(&heavy()),
            Some("p/rust-tests"),
            CellCommandClass::CargoTest,
            output
        ),
        (Some(narrow), Some("p/rust-tests:narrow".to_string()))
    );
}
