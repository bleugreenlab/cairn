use cairn_core::internal::orchestrator::conflict_session::*;
use cairn_core_base::jj::{
    ConflictCondition, ConflictDiagnostic, DroppedWork, IncomingClassification, IncomingCommit,
    PathAssessment, RestoreVerdict,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

fn assessment(verdicts: Vec<(&str, RestoreVerdict)>, truncated: usize) -> TipAssessment {
    TipAssessment {
        tip: "tip".to_string(),
        truncated,
        unresolved: Vec::new(),
        conflicting: verdicts.len() + truncated,
        recorded: RecordedConflict {
            ours: Some("c1".to_string()),
            theirs: "d1".to_string(),
            at: 0,
        },
        paths: verdicts
            .into_iter()
            .map(|(path, verdict)| PathAssessment {
                path: path.to_string(),
                verdict,
            })
            .collect(),
        deletions: BTreeMap::new(),
        uncovered_deletions: 0,
        additions: BTreeMap::new(),
        attested: BTreeMap::new(),
        newly_attested: Vec::new(),
    }
}

fn drops() -> RestoreVerdict {
    RestoreVerdict::Lossy(DroppedWork {
        candidate: "merged\n".to_string(),
        diff: "@@ -1 +1,2 @@\n ours\n+incoming".to_string(),
        added_lines: 1,
        hunks: 1,
    })
}

#[test]
fn a_fully_resolved_assessment_blocks_nothing() {
    let clean = assessment(
        vec![
            ("a.rs", RestoreVerdict::Lossless),
            ("b.rs", RestoreVerdict::Lossless),
        ],
        0,
    );
    assert!(clean.unproven().is_empty());
    assert!(clean.every_path_is_resolved());
}

#[test]
fn a_path_that_would_drop_incoming_work_is_unproven() {
    let lossy = assessment(
        vec![("a.rs", RestoreVerdict::Lossless), ("b.rs", drops())],
        0,
    );
    let unproven = lossy.unproven();
    assert_eq!(unproven.len(), 1);
    assert_eq!(unproven[0].0, "b.rs");
    assert!(matches!(unproven[0].1, Unproven::Drops(_)));
}

#[test]
fn a_path_the_merge_could_not_judge_is_unproven_rather_than_assumed_safe() {
    let binary = assessment(
        vec![(
            "logo.png",
            RestoreVerdict::NotAssessed("one side of this path is not UTF-8 text".to_string()),
        )],
        0,
    );
    let unproven = binary.unproven();
    assert_eq!(
        unproven.len(),
        1,
        "an unjudged path must block: {unproven:?}"
    );
    assert_eq!(unproven[0].0, "logo.png");
    assert!(
        matches!(unproven[0].1, Unproven::Unjudged(_)),
        "and it is reported as unjudged rather than as positive loss evidence — the remedies \
             differ, so the refusal lists them apart"
    );
}

#[test]
fn a_truncated_assessment_never_reads_as_resolved() {
    let truncated = assessment(
        vec![
            ("a.rs", RestoreVerdict::Lossless),
            ("b.rs", RestoreVerdict::Lossless),
        ],
        24,
    );
    assert!(
        truncated.unproven().is_empty(),
        "the paths it DID look at are genuinely clean"
    );
    assert!(
        !truncated.every_path_is_resolved(),
        "but an answer about 2 of 26 paths is not an answer about the session"
    );
}

#[test]
fn an_empty_assessment_is_not_a_resolution() {
    assert!(!assessment(Vec::new(), 0).every_path_is_resolved());
}

fn refusal(proof: &RestoreProof) -> String {
    match decide_replay(proof, None) {
        ReplayDecision::Refuse(refusal) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn a_proof_that_every_path_is_lossless_lets_the_replay_through() {
    let proved = RestoreProof::Assessed(Box::new(assessment(
        vec![
            ("a.rs", RestoreVerdict::Lossless),
            ("b.rs", RestoreVerdict::Lossless),
        ],
        0,
    )));
    assert_eq!(decide_replay(&proved, None), ReplayDecision::Proceed);
}

#[test]
fn base_drift_is_the_only_absence_that_proceeds() {
    assert_eq!(
        decide_replay(&RestoreProof::NothingToProve, None),
        ReplayDecision::Proceed
    );
}

#[test]
fn a_proof_that_could_not_be_built_refuses_rather_than_falling_through() {
    let unavailable = RestoreProof::Unavailable(
        "the branch bookmark `agent/x` did not resolve to a commit".to_string(),
    );
    let refusal = refusal(&unavailable);
    assert!(
        refusal.contains("did not resolve"),
        "the refusal carries why it could not check: {refusal}"
    );
}

#[test]
fn a_truncated_proof_refuses_because_it_answers_for_only_some_paths() {
    let truncated = RestoreProof::Assessed(Box::new(assessment(
        vec![("a.rs", RestoreVerdict::Lossless)],
        25,
    )));
    assert!(refusal(&truncated).contains("1 of 26"));
}

#[test]
fn a_refusal_for_dropped_work_names_the_file_and_the_merged_view() {
    let lossy = RestoreProof::Assessed(Box::new(assessment(vec![("b.rs", drops())], 0)));
    let refusal = refusal(&lossy);
    assert!(refusal.contains("`b.rs`"), "{refusal}");
    assert!(
        refusal.contains("view=merged&file=b.rs"),
        "the remedy is one read away: {refusal}"
    );
}

#[test]
fn a_tip_lacking_a_same_spot_incoming_insertion_is_refused_naming_the_line() {
    let sides = cairn_core_base::jj::MergeSides {
        base: cairn_core_base::jj::FileContent::Text("A\n".to_string()),
        ours: cairn_core_base::jj::FileContent::Text("X\nA\n".to_string()),
        theirs: cairn_core_base::jj::FileContent::Text("Y\nA\n".to_string()),
    };
    let verdict = cairn_core_base::jj::assess_whole_file_restore(&sides);
    let refusal = refusal(&RestoreProof::Assessed(Box::new(assessment(
        vec![("mod.rs", verdict)],
        0,
    ))));
    assert!(refusal.contains("`mod.rs`"), "{refusal}");
    assert!(
        refusal.contains("\n+Y\n"),
        "the dropped line is quoted: {refusal}"
    );
}

#[test]
fn a_long_dropped_diff_is_quoted_up_to_its_cap_and_says_how_much_more() {
    let diff = (0..40)
        .map(|n| format!("+line {n}"))
        .collect::<Vec<_>>()
        .join("\n");
    let excerpt = refusal_excerpt(&diff);
    assert!(
        excerpt.contains("+line 23") && !excerpt.contains("+line 24"),
        "{excerpt}"
    );
    assert_eq!(refusal_excerpt("+one\n+two"), "+one\n+two");
}

#[test]
fn a_refusal_for_an_unjudged_path_offers_no_merged_file_because_there_is_none() {
    let unjudged = RestoreProof::Assessed(Box::new(assessment(
        vec![(
            "logo.png",
            RestoreVerdict::NotAssessed("one side is not UTF-8 text".to_string()),
        )],
        0,
    )));
    let refusal = refusal(&unjudged);
    assert!(refusal.contains("could not judge"), "{refusal}");
    assert!(
        !refusal.contains("view=merged&file=logo.png"),
        "there is no merged file to offer for it: {refusal}"
    );
    assert!(refusal.contains("the decision is yours"), "{refusal}");
}

#[test]
fn a_stated_reason_carries_every_blocked_arm_through_with_a_caveat() {
    let blocked = [
        RestoreProof::Unavailable("the store would not answer".to_string()),
        RestoreProof::Assessed(Box::new(assessment(vec![("b.rs", drops())], 0))),
        RestoreProof::Assessed(Box::new(assessment(
            vec![("a.rs", RestoreVerdict::Lossless)],
            9,
        ))),
    ];
    for proof in &blocked {
        let ReplayDecision::ProceedOnStatedReason(caveat) =
            decide_replay(proof, Some("the incoming version is obsolete"))
        else {
            panic!("a stated reason must carry {proof:?} through");
        };
        assert!(
            caveat.contains("the incoming version is obsolete"),
            "the caveat repeats the stated reason: {caveat}"
        );
    }
}

fn session(ours: &str, theirs: &str, conflicting: &[&str]) -> ConflictSession {
    ConflictSession {
        intent_id: "intent".to_string(),
        bookmark: "agent/test".to_string(),
        project_id: "project".to_string(),
        store_path: "/store".to_string(),
        target_branch: "main".to_string(),
        destination_commit: theirs.to_string(),
        diagnostic_version: CONFLICT_DIAGNOSTIC_VERSION,
        condition: ConflictCondition::ContentConflict.as_str().to_string(),
        base: Some("fork".to_string()),
        ours: Some(ours.to_string()),
        theirs: Some(theirs.to_string()),
        conflicted_tip: None,
        incoming: IncomingIdentity::default(),
        marker_state: MarkerState::NotMaterialized,
        marker_diagnostic: None,
        resolution_state: Some("open".to_string()),
        updated_at: 0,
        replay_requested_at: None,
        files: conflicting
            .iter()
            .map(|path| SessionFile {
                path: path.to_string(),
                status: "M".to_string(),
                classification: IncomingClassification::Conflicting.as_str().to_string(),
                marker_disposition: None,
            })
            .collect(),
        resolution_basis: ResolutionBasis::new(),
        replay_requested_tip: None,
        replay_requested_destination: None,
        heal_refusal: None,
    }
}

fn side(theirs: &str) -> ResolvedSide {
    ResolvedSide {
        base: "fork".to_string(),
        theirs: theirs.to_string(),
        attested: None,
    }
}

fn attested(theirs: &str, reason: &str) -> ResolvedSide {
    ResolvedSide {
        attested: Some(reason.to_string()),
        ..side(theirs)
    }
}

#[test]
fn a_statement_attests_only_the_replays_deleted_paths_not_yet_covered_against_its_sides() {
    let mut open = session("c1", "d1", &["fence.rs", "list.txt", "moved.rs"]);
    open.resolution_basis
        .insert("auth.rs".to_string(), attested("d0", "split into auth/"));
    open.resolution_basis
        .insert("kept.rs".to_string(), attested("d1", "first statement"));
    open.resolution_basis
        .insert("moved.rs".to_string(), side("d1"));
    let deleted = changed(&["fence.rs", "auth.rs", "kept.rs", "moved.rs", "elsewhere.rs"]);

    let (basis, newly) = open.attest(
        open.resolution_basis.clone(),
        &deleted,
        "ported #4372",
        ReplayScope::Carry,
    );
    assert_eq!(newly, vec!["auth.rs", "fence.rs", "moved.rs"]);
    for path in ["auth.rs", "fence.rs", "moved.rs"] {
        assert_eq!(
            basis.get(path),
            Some(&attested("d1", "ported #4372")),
            "{path}"
        );
    }
    assert_eq!(
        basis.get("kept.rs"),
        Some(&attested("d1", "first statement")),
        "an attestation against these sides keeps its own statement"
    );
    assert_eq!(basis.get("list.txt"), None, "the tip still has it");
    assert_eq!(basis.get("elsewhere.rs"), None, "not a replay path");

    let mut drift = open.clone();
    drift.condition = ConflictCondition::BaseDrift.as_str().to_string();
    let (unchanged, none) = drift.attest(
        drift.resolution_basis.clone(),
        &deleted,
        "ported #4372",
        ReplayScope::Carry,
    );
    assert!(none.is_empty());
    assert_eq!(unchanged, drift.resolution_basis);
}

#[test]
fn a_content_change_to_an_attested_path_replaces_the_statement() {
    let mut open = session("c1", "d2", &["fence.rs"]);
    open.resolution_basis
        .insert("fence.rs".to_string(), attested("d1", "ported"));
    let basis = open.basis_after(&changed(&["fence.rs"]), &changed(&["fence.rs"]));
    assert_eq!(
        basis.get("fence.rs"),
        Some(&side("d2")),
        "a statement against an older side is not this session's to keep"
    );
}

#[test]
fn a_deletion_attested_during_the_session_keeps_its_statement_until_the_file_returns() {
    let mut open = session("c1", "d1", &["fence.rs"]);
    open.resolution_basis
        .insert("fence.rs".to_string(), attested("d1", "ported #4372"));
    let still_deleted = open.basis_after(&changed(&["fence.rs"]), &changed(&["fence.rs"]));
    assert_eq!(
        still_deleted.get("fence.rs"),
        Some(&attested("d1", "ported #4372"))
    );
    let returned = open.basis_after(&changed(&["fence.rs"]), &changed(&[]));
    assert_eq!(returned.get("fence.rs"), Some(&side("d1")));
}

#[test]
fn deletion_history_is_looked_up_only_for_the_paths_assessed() {
    let mut basis = ResolutionBasis::new();
    basis.insert("covered.rs".to_string(), attested("d1", "moot"));
    basis.insert("older.rs".to_string(), attested("d0", "ported"));
    let deleted = changed(&["covered.rs", "older.rs", "plain.rs", "hidden.rs"]);
    let assessed: Vec<String> = ["covered.rs", "kept.rs", "older.rs", "plain.rs"]
        .iter()
        .map(|path| path.to_string())
        .collect();
    let mut asked = Vec::new();
    let standings = deletion_standings(&assessed, &basis, &deleted, "fork", "d1", |from, path| {
        asked.push((from.to_string(), path.to_string()));
        Ok(Vec::new())
    });
    assert_eq!(
        asked,
        vec![
            ("d0".to_string(), "older.rs".to_string()),
            ("fork".to_string(), "plain.rs".to_string()),
        ],
        "not the covered deletion, not a path the tip has, not one past the cap"
    );
    assert_eq!(
        standings.get("covered.rs"),
        Some(&DeletionStanding::Attested)
    );
    assert!(!standings.contains_key("hidden.rs"));
    assert!(!standings.contains_key("kept.rs"));
}

#[test]
fn a_stored_attestation_round_trips_and_a_row_without_one_decodes_unattested() {
    let mut basis = ResolutionBasis::new();
    basis.insert("fence.rs".to_string(), attested("d1", "ported #4372"));
    basis.insert("list.txt".to_string(), side("d1"));
    let json = encode_basis(&basis).unwrap().unwrap();
    assert_eq!(decode_basis(Some(&json)), basis);
    assert_eq!(
        json.matches("attested").count(),
        1,
        "an unattested side writes no field: {json}"
    );
    let legacy = r#"[{"path":"list.txt","base":"fork","theirs":"d1"}]"#;
    assert_eq!(
        decode_basis(Some(legacy)).get("list.txt"),
        Some(&side("d1"))
    );
}

fn deleted_assessment(standing: DeletionStanding) -> TipAssessment {
    let mut tip = assessment(
        vec![(
            "fence.rs",
            RestoreVerdict::NotAssessed("your branch deletes this path".to_string()),
        )],
        0,
    );
    tip.deletions.insert("fence.rs".to_string(), standing);
    tip
}

fn outpaced(attested: Option<&str>) -> DeletionStanding {
    DeletionStanding::Outpaced(OutpacedDeletion {
        from: if attested.is_some() { "d1" } else { "fork" }.to_string(),
        attested: attested.map(str::to_string),
        to: "d2".to_string(),
        commits: Ok(vec![IncomingCommit {
            id: "f98e1e1d".to_string(),
            subject: "fence: refuse a stale grant (#4372)".to_string(),
        }]),
    })
}

#[test]
fn a_tip_whose_only_conflicts_are_attested_deletions_proceeds() {
    let covered = deleted_assessment(DeletionStanding::Attested);
    assert!(covered.unproven().is_empty());
    assert!(!covered.resolves_nothing());
    assert!(covered.every_path_is_resolved());
    assert_eq!(
        decide_replay(&RestoreProof::Assessed(Box::new(covered)), None),
        ReplayDecision::Proceed
    );
}

#[test]
fn an_uncovered_deletion_is_refused_naming_the_base_commits_that_edited_it() {
    let mut uncovered = deleted_assessment(outpaced(None));
    uncovered.uncovered_deletions = 1;
    assert!(!uncovered.resolves_nothing());
    assert!(!uncovered.every_path_is_resolved());
    assert!(matches!(
        uncovered.unproven()[..],
        [("fence.rs", Unproven::DeletionOutpaced(_))]
    ));
    let named = refusal(&RestoreProof::Assessed(Box::new(uncovered)));
    assert!(
        named.contains("`f98e1e1d` fence: refuse a stale grant (#4372)"),
        "{named}"
    );
    assert!(named.contains("between `fork` and `d2`"), "{named}");

    let older = refusal(&RestoreProof::Assessed(Box::new(deleted_assessment(
        outpaced(Some("ported into auth/")),
    ))));
    assert!(
        older.contains(
            "Your statement (\"ported into auth/\") covered the base's version of it at `d1`"
        ),
        "{older}"
    );
    assert!(older.contains("`f98e1e1d`"), "{older}");
}

#[test]
fn a_tip_resolving_nothing_also_names_its_uncovered_deletions() {
    let mut nothing = deleted_assessment(outpaced(None));
    nothing.paths.push(PathAssessment {
        path: "list.txt".to_string(),
        verdict: RestoreVerdict::Lossless,
    });
    nothing.conflicting = 2;
    nothing.unresolved = vec!["list.txt".to_string()];
    nothing.uncovered_deletions = 1;
    assert!(nothing.resolves_nothing());
    let both = refusal(&RestoreProof::Assessed(Box::new(nothing)));
    assert!(both.contains("resolves none"), "{both}");
    assert!(both.contains("- `list.txt`"), "{both}");
    assert!(both.contains("`f98e1e1d`"), "{both}");
}

#[test]
fn a_long_list_of_incoming_commits_is_capped_and_counted() {
    let deletion = OutpacedDeletion {
        from: "fork".to_string(),
        attested: None,
        to: "d2".to_string(),
        commits: Ok((0..13)
            .map(|n| IncomingCommit {
                id: format!("c{n:07}"),
                subject: format!("edit {n}"),
            })
            .collect()),
    };
    let described = describe_outpaced_deletion(&deletion);
    assert!(described.contains("`c0000009` edit 9"), "{described}");
    assert!(!described.contains("`c0000010`"), "{described}");
}

fn changed(paths: &[&str]) -> BTreeSet<String> {
    paths.iter().map(|path| path.to_string()).collect()
}

#[test]
fn only_a_path_whose_own_content_changed_takes_the_sessions_sides() {
    let open = session("c1", "d1", &["f.txt", "g.txt"]);
    let basis = open.basis_after(&changed(&["f.txt", "unrelated.txt"]), &changed(&[]));
    assert_eq!(basis.get("f.txt"), Some(&side("d1")));
    assert_eq!(basis.get("g.txt"), None, "g was not touched");
    assert_eq!(basis.get("unrelated.txt"), None, "not a conflicting path");
}

#[test]
fn a_commit_to_another_file_keeps_each_paths_earlier_basis() {
    let mut over_resolution = session("resolved", "d2", &["list.txt"]);
    over_resolution
        .resolution_basis
        .insert("list.txt".to_string(), side("d1"));
    let after_unrelated = over_resolution.basis_after(&changed(&["other.txt"]), &changed(&[]));
    assert_eq!(after_unrelated.get("list.txt"), Some(&side("d1")));
    let after_reresolving = over_resolution.basis_after(&changed(&["list.txt"]), &changed(&[]));
    assert_eq!(after_reresolving.get("list.txt"), Some(&side("d2")));
}

#[test]
fn the_replay_places_every_resolved_path_not_only_the_current_conflicts() {
    let mut retried = session("resolved", "d2", &["g.txt"]);
    retried
        .resolution_basis
        .insert("f.txt".to_string(), side("d1"));
    retried
        .resolution_basis
        .insert("g.txt".to_string(), side("d1"));
    assert_eq!(
        retried.replay_paths(&retried.resolution_basis, ReplayScope::Carry),
        vec!["f.txt".to_string(), "g.txt".to_string()]
    );
    assert_eq!(
        retried.replay_paths(&retried.resolution_basis, ReplayScope::CatchUpMerge),
        vec!["g.txt".to_string()]
    );
    let (_, attested) = retried.attest(
        retried.resolution_basis.clone(),
        &changed(&["f.txt"]),
        "moved",
        ReplayScope::CatchUpMerge,
    );
    assert!(attested.is_empty(), "{attested:?}");
}

#[test]
fn only_entries_whose_side_the_base_contains_are_superseded() {
    let mut basis = ResolutionBasis::new();
    basis.insert("config.yaml".to_string(), side("d0"));
    basis.insert("gone.rs".to_string(), attested("d0", "moved"));
    basis.insert("f.txt".to_string(), side("d1"));
    basis.insert("g.txt".to_string(), side("d2"));
    let kept = drop_superseded(basis, &changed(&["d0"]));
    assert_eq!(
        kept.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["f.txt", "g.txt"]
    );
}

#[test]
fn a_stored_basis_round_trips_and_an_unreadable_one_is_empty() {
    assert_eq!(encode_basis(&ResolutionBasis::new()).unwrap(), None);
    assert!(decode_basis(Some("not json")).is_empty());
}

#[test]
fn a_one_sided_tip_is_refused_by_name_even_with_a_stated_reason() {
    let mut one_sided = assessment(
        vec![
            ("list.txt", RestoreVerdict::Lossless),
            ("other.txt", RestoreVerdict::Lossless),
        ],
        0,
    );
    one_sided.unresolved = vec!["list.txt".to_string(), "other.txt".to_string()];
    assert!(one_sided.resolves_nothing());
    assert!(!one_sided.every_path_is_resolved());
    let proof = RestoreProof::Assessed(Box::new(one_sided));
    for reason in [None, Some("trust me")] {
        let ReplayDecision::Refuse(refusal) = decide_replay(&proof, reason) else {
            panic!("nothing resolved must refuse with {reason:?}");
        };
        assert!(refusal.contains("`d1`"), "{refusal}");
        for path in ["list.txt", "other.txt"] {
            assert!(refusal.contains(&format!("- `{path}`")), "{refusal}");
            assert!(
                refusal.contains(&format!("cairn:~/rebase?view=merged&file={path}")),
                "{refusal}"
            );
        }
        assert!(
            refusal.contains("changes it on top of `c1`"),
            "the refusal says which commit qualifies: {refusal}"
        );
    }
}

#[test]
fn a_partly_resolved_tip_is_judged_by_the_loss_invariant() {
    let mut partly = assessment(
        vec![
            ("list.txt", RestoreVerdict::Lossless),
            ("other.txt", RestoreVerdict::Lossless),
        ],
        0,
    );
    partly.unresolved = vec!["other.txt".to_string()];
    assert!(!partly.resolves_nothing());
    assert!(
        !partly.every_path_is_resolved(),
        "the page must not claim both sides while a file is one-sided"
    );
    assert_eq!(
        decide_replay(&RestoreProof::Assessed(Box::new(partly)), None),
        ReplayDecision::Proceed
    );
}

#[test]
fn a_stated_reason_on_a_clean_proof_is_still_a_plain_proceed() {
    let clean = RestoreProof::Assessed(Box::new(assessment(
        vec![("a.rs", RestoreVerdict::Lossless)],
        0,
    )));
    assert_eq!(
        decide_replay(&clean, Some("just in case")),
        ReplayDecision::Proceed
    );
}

mod pending_replay {
    use super::*;

    const STORE: &str = "/store";
    const BRANCH: &str = "agent/replay";

    async fn seeded(path: &Path) -> LocalDb {
        let db = LocalDb::open_migrated_for_test(path.to_path_buf())
            .await
            .unwrap();
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)
                 ON CONFLICT(id) DO NOTHING",
            (),
        )
        .await
        .unwrap();
        db
    }

    async fn fresh() -> LocalDb {
        let dir = tempfile::tempdir().unwrap().keep();
        seeded(&dir.join("pending-replay.db")).await
    }

    async fn queue(
        db: &LocalDb,
        destination: &str,
        take_committed_tip: bool,
    ) -> PendingReplayRequest {
        queue_replay_request(
            db,
            "proj-1",
            Path::new(STORE),
            "main",
            destination,
            BRANCH,
            Some("tip-1"),
            take_committed_tip,
            take_committed_tip.then_some("incoming change is obsolete"),
        )
        .await
        .unwrap()
    }

    async fn pending(db: &LocalDb) -> Option<PendingReplayRequest> {
        load_pending_replay_request(db, Path::new(STORE), BRANCH)
            .await
            .unwrap()
    }

    async fn item_state(db: &LocalDb, intent_id: &str) -> (String, i64, String) {
        let intent_id = intent_id.to_string();
        db.read(move |conn| {
            let intent_id = intent_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT i.status, i.notification_sent, n.status
                             FROM jj_reconcile_items i
                             JOIN jj_reconcile_intents n ON n.id = i.intent_id
                             WHERE i.intent_id = ?1 AND i.bookmark = ?2",
                        params![intent_id, BRANCH],
                    )
                    .await?;
                let row = rows.next().await?.expect("item exists");
                Ok((row.text(0)?, row.opt_i64(1)?.unwrap_or(0), row.text(2)?))
            })
        })
        .await
        .unwrap()
    }

    async fn serve(db: &LocalDb, request: &PendingReplayRequest, current: &str) -> bool {
        mark_replay_request_served(db, request, current)
            .await
            .unwrap()
    }

    async fn finish_pass(db: &LocalDb, intent_id: &str, outcome: &str, at: i64) {
        db.execute(
            "UPDATE jj_reconcile_items SET status = 'completed', outcome_kind = ?3,
                   last_diagnostic = ?3, updated_at = ?4
                 WHERE intent_id = ?1 AND bookmark = ?2",
            params![intent_id, BRANCH, outcome, at],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_queued_request_survives_reopening_the_database() {
        let path = tempfile::tempdir().unwrap().keep().join("reload.db");
        let db = seeded(&path).await;
        let withdrawal = cairn_core_base::jj::IntegrationWithdrawal {
            claims: vec![cairn_core_base::jj::IntegrationClaim {
                claim: "a".repeat(40),
                base: "b".repeat(40),
            }],
            expected_head: "c".repeat(40),
        };
        let queued = queue_replay_with_withdrawal(
            &db,
            "proj-1",
            Path::new(STORE),
            "main",
            "dest-a",
            BRANCH,
            Some(&withdrawal.expected_head),
            true,
            Some("incoming change is obsolete"),
            Some(&withdrawal),
        )
        .await
        .unwrap();
        assert_eq!(
            item_state(&db, &queued.intent_id).await,
            ("pending".to_string(), 0, "completed".to_string())
        );
        drop(db);

        let reopened = seeded(&path).await;
        let loaded = pending(&reopened).await.expect("request is pending");
        assert_eq!(loaded, queued);
        assert_eq!(loaded.withdrawal, Some(withdrawal));
        assert!(loaded.take_committed_tip);
        assert_eq!(
            loaded.drop_incoming_reason.as_deref(),
            Some("incoming change is obsolete")
        );
        assert_eq!(loaded.destination_commit, "dest-a");
    }

    #[tokio::test]
    async fn queueing_leaves_an_existing_intent_and_item_as_they_are() {
        let db = fresh().await;
        db.execute_script(format!(
            "INSERT INTO jj_reconcile_intents
                   (id, project_id, store_path, target_branch, destination_commit, status,
                    created_at, updated_at)
                 VALUES ('intent-run', 'proj-1', '{STORE}', 'main', 'dest-a', 'running', 1, 1);
                 INSERT INTO jj_reconcile_items
                   (intent_id, bookmark, status, notification_sent, updated_at)
                 VALUES ('intent-run', '{BRANCH}', 'graph_moved', 1, 5);"
        ))
        .await
        .unwrap();

        let queued = queue(&db, "dest-a", false).await;
        assert_eq!(queued.intent_id, "intent-run");
        assert_eq!(
            item_state(&db, "intent-run").await,
            ("graph_moved".to_string(), 1, "running".to_string())
        );
        assert_eq!(pending(&db).await, Some(queued));
    }

    #[tokio::test]
    async fn queueing_never_creates_or_reopens_a_claimable_intent() {
        let db = fresh().await;
        db.execute_script(format!(
            "INSERT INTO jj_reconcile_intents
                   (id, project_id, store_path, target_branch, destination_commit, status,
                    lease_owner, lease_expires_at, created_at, updated_at)
                 VALUES ('intent-done', 'proj-1', '{STORE}', 'main', 'dest-a', 'completed',
                         'old-owner', 50, 1, 1),
                        ('intent-held', 'proj-1', '{STORE}', 'main', 'dest-b', 'running',
                         'worker', 9999999999, 1, 1);"
        ))
        .await
        .unwrap();
        queue(&db, "dest-a", false).await;
        queue(&db, "dest-b", false).await;
        let created = queue(&db, "dest-c", false).await;

        let intents = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT id, status, lease_owner, lease_expires_at
                                 FROM jj_reconcile_intents ORDER BY destination_commit",
                            (),
                        )
                        .await?;
                    let mut intents = Vec::new();
                    while let Some(row) = rows.next().await? {
                        intents.push((
                            row.text(0)?,
                            row.text(1)?,
                            row.opt_text(2)?,
                            row.opt_i64(3)?,
                        ));
                    }
                    Ok(intents)
                })
            })
            .await
            .unwrap();
        assert_eq!(
            intents,
            vec![
                (
                    "intent-done".to_string(),
                    "completed".to_string(),
                    Some("old-owner".to_string()),
                    Some(50)
                ),
                (
                    "intent-held".to_string(),
                    "running".to_string(),
                    Some("worker".to_string()),
                    Some(9999999999)
                ),
                (created.intent_id, "completed".to_string(), None, None),
            ]
        );
    }

    #[tokio::test]
    async fn only_serving_the_exact_request_consumes_it() {
        let db = fresh().await;
        let queued = queue(&db, "dest-a", true).await;

        db.execute(
            "UPDATE jj_reconcile_items SET status = 'pending', observed_tip = 'tip-2',
                   last_diagnostic = 'deferred: ref lock held', attempt_count = attempt_count + 1,
                   updated_at = updated_at + 10
                 WHERE intent_id = ?1 AND bookmark = ?2",
            params![queued.intent_id.as_str(), BRANCH],
        )
        .await
        .unwrap();
        record_conflict_session(
            &db,
            &queued.intent_id,
            BRANCH,
            &ConflictDiagnostic {
                condition: ConflictCondition::ContentConflict,
                base: Some("base".to_string()),
                ours: Some("tip-2".to_string()),
                theirs: Some("dest-a".to_string()),
                conflicted_tip: None,
                incoming: Vec::new(),
                ..Default::default()
            },
            &IncomingIdentity::default(),
            &ResolutionBasis::new(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(pending(&db).await, Some(queued.clone()));

        assert!(
            mark_replay_request_served(&db, &queued, &queued.intent_id)
                .await
                .is_err(),
            "a deferred pass has no verdict to serve the request with"
        );
        assert_eq!(pending(&db).await, Some(queued.clone()));

        finish_pass(&db, &queued.intent_id, "published", 60).await;
        let mut stranger = queued.clone();
        stranger.id = "someone-else".to_string();
        assert!(!serve(&db, &stranger, &queued.intent_id).await);
        assert_eq!(pending(&db).await, Some(queued.clone()));
        assert_eq!(
            replay_request_state(&db, &queued).await.unwrap(),
            ReplayRequestState::Pending
        );

        assert!(serve(&db, &queued, &queued.intent_id).await);
        assert_eq!(pending(&db).await, None);
        assert!(!serve(&db, &queued, &queued.intent_id).await);
    }

    #[tokio::test]
    async fn a_missing_serving_row_consumes_nothing() {
        let db = fresh().await;
        let request = queue(&db, "dest-a", false).await;
        assert!(mark_replay_request_served(&db, &request, "intent-gone")
            .await
            .is_err());
        assert_eq!(pending(&db).await, Some(request.clone()));
        assert_eq!(
            replay_request_state(&db, &request).await.unwrap(),
            ReplayRequestState::Pending
        );
    }

    #[tokio::test]
    async fn a_rollback_failure_is_frozen_as_the_served_result() {
        let db = fresh().await;
        let request = queue(&db, "dest-a", true).await;
        let unsafe_diagnostic = "rollback failed: branch left at conflicted tip; not safe to retry";
        db.execute(
            "UPDATE jj_reconcile_items SET status = 'suppressed', failure_kind = 'rollback_failed',
                   last_diagnostic = ?3, updated_at = 70
                 WHERE intent_id = ?1 AND bookmark = ?2",
            params![request.intent_id.as_str(), BRANCH, unsafe_diagnostic],
        )
        .await
        .unwrap();
        assert!(serve(&db, &request, &request.intent_id).await);

        db.execute(
            "UPDATE jj_reconcile_items SET status = 'completed', failure_kind = NULL,
                   outcome_kind = 'rebased_clean', last_diagnostic = NULL, updated_at = 99
                 WHERE intent_id = ?1 AND bookmark = ?2",
            params![request.intent_id.as_str(), BRANCH],
        )
        .await
        .unwrap();
        let ReplayRequestState::Served { pass, destination } =
            replay_request_state(&db, &request).await.unwrap()
        else {
            panic!("request is served");
        };
        assert_eq!(destination, "dest-a");
        assert_eq!(pass.item_status.as_deref(), Some("suppressed"));
        assert_eq!(pass.failure_kind.as_deref(), Some("rollback_failed"));
        assert_eq!(pass.outcome_kind, None);
        assert_eq!(pass.diagnostic.as_deref(), Some(unsafe_diagnostic));
        assert_eq!(pass.updated_at, 70);
        assert_eq!(pending(&db).await, None);
    }

    #[tokio::test]
    async fn a_served_result_survives_later_passes_and_newer_requests() {
        let db = fresh().await;
        let first = queue(&db, "dest-a", false).await;
        let retargeted_intent = {
            let other = queue(&db, "dest-b", false).await;
            finish_pass(&db, &other.intent_id, "rebased_clean", 30).await;
            assert!(serve(&db, &other, &other.intent_id).await);
            other.intent_id
        };
        assert_eq!(
            replay_request_state(&db, &first).await.unwrap(),
            ReplayRequestState::Superseded
        );

        let request = queue(&db, "dest-a", true).await;
        finish_pass(&db, &retargeted_intent, "published", 40).await;
        assert!(serve(&db, &request, &retargeted_intent).await);
        let expected = ReplayRequestState::Served {
            pass: ReplayPass {
                item_status: Some("completed".to_string()),
                intent_status: Some("completed".to_string()),
                outcome_kind: Some("published".to_string()),
                failure_kind: None,
                diagnostic: Some("published".to_string()),
                updated_at: 40,
            },
            destination: "dest-b".to_string(),
        };
        assert_eq!(replay_request_state(&db, &request).await.unwrap(), expected);

        finish_pass(&db, &retargeted_intent, "conflicted", 90).await;
        finish_pass(&db, &request.intent_id, "conflicted", 90).await;
        assert!(!serve(&db, &request, &retargeted_intent).await);
        assert_eq!(replay_request_state(&db, &request).await.unwrap(), expected);

        let newer = queue(&db, "dest-b", false).await;
        assert_eq!(replay_request_state(&db, &request).await.unwrap(), expected);
        assert_eq!(
            replay_request_state(&db, &newer).await.unwrap(),
            ReplayRequestState::Pending
        );
        let renewed = queue(&db, "dest-a", false).await;
        assert_eq!(
            replay_request_state(&db, &request).await.unwrap(),
            ReplayRequestState::Superseded,
            "a newer request on the same row replaces the old one"
        );
        assert_eq!(pending(&db).await, Some(renewed));
    }

    #[tokio::test]
    async fn a_newer_request_survives_the_older_ones_consumption() {
        let db = fresh().await;
        let first = queue(&db, "dest-a", false).await;
        let same_item = queue(&db, "dest-a", true).await;
        assert_eq!(same_item.intent_id, first.intent_id);
        finish_pass(&db, &first.intent_id, "published", 40).await;
        assert!(!serve(&db, &first, &first.intent_id).await);
        assert_eq!(pending(&db).await, Some(same_item.clone()));

        let retargeted = queue(&db, "dest-b", false).await;
        assert_ne!(retargeted.intent_id, same_item.intent_id);
        finish_pass(&db, &retargeted.intent_id, "published", 50).await;
        assert!(!serve(&db, &same_item, &retargeted.intent_id).await);
        assert_eq!(pending(&db).await, Some(retargeted.clone()));

        assert!(serve(&db, &retargeted, &retargeted.intent_id).await);
        assert_eq!(pending(&db).await, None);
    }

    #[tokio::test]
    async fn another_store_or_branch_does_not_see_the_request() {
        let db = fresh().await;
        queue(&db, "dest-a", false).await;
        assert!(
            load_pending_replay_request(&db, Path::new("/other-store"), BRANCH)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            load_pending_replay_request(&db, Path::new(STORE), "agent/other")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_legacy_request_timestamp_is_not_authority() {
        let db = fresh().await;
        db.execute_script(format!(
            "INSERT INTO jj_reconcile_intents
                   (id, project_id, store_path, target_branch, destination_commit, status,
                    created_at, updated_at)
                 VALUES ('intent-old', 'proj-1', '{STORE}', 'main', 'dest-a', 'pending', 1, 1);
                 INSERT INTO jj_reconcile_items
                   (intent_id, bookmark, status, updated_at, replay_requested_at,
                    replay_requested_tip, replay_requested_destination)
                 VALUES ('intent-old', '{BRANCH}', 'pending', 5, 100, 'tip-1', 'dest-a');"
        ))
        .await
        .unwrap();
        assert_eq!(pending(&db).await, None);
        assert!(list_pending_replay_requests(&db).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn recovery_lists_the_newest_unserved_request_per_branch_whatever_the_intent() {
        let db = fresh().await;
        let older = queue(&db, "dest-a", false).await;
        let newest = queue(&db, "dest-b", true).await;
        db.execute(
            "UPDATE jj_reconcile_intents SET status = 'superseded' WHERE id = ?1",
            params![newest.intent_id.as_str()],
        )
        .await
        .unwrap();
        let other = queue_replay_request(
            &db,
            "proj-1",
            Path::new(STORE),
            "main",
            "dest-a",
            "agent/other",
            Some("tip-o"),
            false,
            None,
        )
        .await
        .unwrap();

        let listed = list_pending_replay_requests(&db).await.unwrap();
        let mut ids: Vec<_> = listed
            .into_iter()
            .map(|listed| (listed.id, listed.request.unwrap()))
            .collect();
        ids.sort_by(|a, b| a.1.bookmark.cmp(&b.1.bookmark));
        assert_eq!(
            ids,
            vec![
                (other.id.clone(), other.clone()),
                (newest.id.clone(), newest.clone())
            ]
        );
        assert_ne!(older.id, newest.id, "the older request was superseded");

        finish_pass(&db, &newest.intent_id, "rebased_clean", 70).await;
        assert!(serve(&db, &newest, &newest.intent_id).await);
        let remaining = list_pending_replay_requests(&db).await.unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, other.id);
    }

    #[tokio::test]
    async fn a_malformed_resolution_refuses_and_is_closed_by_id() {
        let db = fresh().await;
        let request = queue(&db, "dest-a", true).await;
        db.execute(
            "UPDATE jj_reconcile_items SET replay_resolution = 'whatever'
                 WHERE replay_request_id = ?1",
            params![request.id.as_str()],
        )
        .await
        .unwrap();
        assert!(load_pending_replay_request(&db, Path::new(STORE), BRANCH)
            .await
            .is_err());
        let listed = list_pending_replay_requests(&db).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, request.id);
        assert_eq!(listed[0].bookmark, BRANCH);
        let error = listed[0].request.clone().unwrap_err();
        assert!(error.contains("unknown resolution"), "{error}");

        assert!(
            close_replay_request(&db, &request.id, BRANCH, "malformed", &error)
                .await
                .unwrap()
        );
        assert!(
            !close_replay_request(&db, &request.id, BRANCH, "malformed", &error)
                .await
                .unwrap(),
            "closed once"
        );
        let ReplayRequestState::Served { pass, destination } =
            replay_request_state(&db, &request).await.unwrap()
        else {
            panic!("the closed request carries its reason");
        };
        assert_eq!(destination, "dest-a");
        assert_eq!(pass.failure_kind.as_deref(), Some("malformed"));
        assert_eq!(pass.diagnostic.as_deref(), Some(error.as_str()));
        assert!(list_pending_replay_requests(&db).await.unwrap().is_empty());
    }
}
