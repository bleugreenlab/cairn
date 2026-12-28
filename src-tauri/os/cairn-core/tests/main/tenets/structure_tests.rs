use super::answer_with;
use cairn_core_base::services::testing::CapturingEmitter;
use cairn_core_base::storage::LocalDb;
use cairn_tenets::testing::*;
use cairn_tenets::*;

const CHANNELS: &str = "t-channels";

fn channels() -> Proposer {
    proposer(CHANNELS, "channels")
}

fn placed(structure: Structure) -> Restructure {
    Restructure {
        structure,
        ..Restructure::default()
    }
}

fn under(parent: i64) -> Structure {
    Structure {
        parent: Some(Some(parent)),
        ..Structure::default()
    }
}

fn root() -> Structure {
    Structure {
        root: Some(true),
        ..Structure::default()
    }
}

async fn propose_as(
    db: &LocalDb,
    who: &Proposer,
    proposal: Proposal,
    structure: Structure,
) -> Result<TenetRow, String> {
    propose_structured(db, &CapturingEmitter::new(), 10, who, proposal, structure).await
}

async fn approved_as(db: &LocalDb, who: &Proposer, statement: &str, structure: Structure) -> i64 {
    let number = propose_as(db, who, proposal(statement), structure)
        .await
        .unwrap()
        .number;
    answer_with(db, number, by(Verdict::Yes, human()))
        .await
        .unwrap();
    number
}

async fn approved(db: &LocalDb, statement: &str, structure: Structure) -> i64 {
    approved_as(db, &design(), statement, structure).await
}

async fn place(db: &LocalDb, number: i64, change: Restructure) -> Result<Restructured, String> {
    restructure(
        db,
        &CapturingEmitter::new(),
        40,
        PROJECT,
        number,
        DESIGN,
        &design().principal,
        change,
    )
    .await
}

async fn place_ok(db: &LocalDb, number: i64, structure: Structure) {
    place(db, number, placed(structure)).await.unwrap();
}

async fn parent_of(db: &LocalDb, number: i64) -> Option<i64> {
    view(db, number).await.tree.place.parent_number
}

async fn review_cause(db: &LocalDb, number: i64) -> Option<i64> {
    view(db, number)
        .await
        .tree
        .place
        .needs_subtree_review
        .map(|review| review.cause_number)
}

async fn tree_numbers(db: &LocalDb, parent: TreeParent) -> Vec<i64> {
    tree(db, PROJECT, parent, 0, None)
        .await
        .unwrap()
        .nodes
        .iter()
        .map(|node| node.number)
        .collect()
}

async fn with_thread_sessions(name: &str) -> LocalDb {
    let db = fixture(name).await;
    db.execute_script(
        "INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment)
           VALUES ('j-channels', 't-channels', 'p', 'thread', 'thread', 'running', 1, 1, 'thread');
         INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
           VALUES ('r-design', 'j-design', 'p', 'live', 1, 1);
         INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
           VALUES ('r-channels', 'j-channels', 'p', 'live', 1, 1);",
    )
    .await
    .unwrap();
    db
}

#[tokio::test]
async fn existing_tenets_are_unfiled_and_only_approved_roots_count() {
    let db = fixture("tenet-tree-unfiled.db").await;
    let legacy = approved(&db, "Releases ship from main only.", Structure::default()).await;
    let place = view(&db, legacy).await.tree.place;
    assert_eq!(place.placement, Placement::Unfiled);
    assert!(!place.is_root);
    assert_eq!(place.parent_number, None);

    let pending_root = propose_as(&db, &design(), proposal("Agents organize."), root())
        .await
        .unwrap()
        .number;
    assert_eq!(
        view(&db, pending_root).await.tree.place.placement,
        Placement::Root,
        "a pending proposal carries its proposed placement"
    );
    let level = tree(&db, PROJECT, TreeParent::Root, 0, None).await.unwrap();
    assert!(level.nodes.is_empty(), "a pending Root is not in the tree");
    assert_eq!((level.root_count, level.unfiled_count), (0, 1));
    assert_eq!(tree_numbers(&db, TreeParent::Unfiled).await, vec![legacy]);

    answer_with(&db, pending_root, by(Verdict::Yes, human()))
        .await
        .unwrap();
    assert_eq!(
        tree_numbers(&db, TreeParent::Root).await,
        vec![pending_root]
    );
}

#[tokio::test]
async fn placement_refusals_name_what_is_wrong() {
    let both = serde_json::json!({"parent": 3, "root": true});
    assert!(parse_structure(&both, "prj", "payload.")
        .unwrap_err()
        .contains("not both"));
    let kind = serde_json::json!({"governs": [{"kind": "file", "target": "x"}]});
    assert!(parse_structure(&kind, "prj", "payload.")
        .unwrap_err()
        .contains("uri, path, crate or symbol, not `file`"));
    let foreign = serde_json::json!({"parent": "cairn://p/other/tenets/3"});
    assert!(parse_structure(&foreign, "prj", "payload.")
        .unwrap_err()
        .contains("a tenet of project other"));
    let own = serde_json::json!({"parent": "cairn://p/prj/tenets/3", "boundary_with": ["#4", {"tenet": 5, "note": " speed  vs  safety "}]});
    let parsed = parse_structure(&own, "prj", "payload.").unwrap();
    assert_eq!(parsed.parent, Some(Some(3)));
    assert_eq!(
        parsed.boundary_with.unwrap()[1].note.as_deref(),
        Some("speed vs safety")
    );

    let db = fixture("tenet-tree-refusals.db").await;
    let a = approved(&db, "A holds.", Structure::default()).await;
    let b = approved(&db, "B holds.", under(a)).await;
    assert!(place(&db, a, placed(under(b)))
        .await
        .unwrap_err()
        .contains(&format!("#{a} is an ancestor of #{b}")));
    assert!(place(&db, a, placed(under(a)))
        .await
        .unwrap_err()
        .contains("its own parent"));
    let pending = propose_as(&db, &design(), proposal("Pending."), Structure::default())
        .await
        .unwrap()
        .number;
    assert!(
        propose_as(&db, &design(), proposal("Under pending."), under(pending))
            .await
            .unwrap_err()
            .contains("only under an approved tenet")
    );
    let self_balance = Structure {
        boundary_with: Some(vec![Boundary {
            number: a,
            note: None,
        }]),
        ..Structure::default()
    };
    assert!(place(&db, a, placed(self_balance))
        .await
        .unwrap_err()
        .contains("does not balance itself"));
    let top = approved(&db, "Top.", root()).await;
    assert!(place(&db, top, placed(under(a)))
        .await
        .unwrap_err()
        .contains("Demoting a Root is the operator's"));
}

#[tokio::test]
async fn the_tree_rolls_up_each_subtree_and_loads_one_level_at_a_time() {
    let db = fixture("tenet-tree-rollup.db").await;
    let top = approved(&db, "Top.", root()).await;
    let axiom = approved(&db, "Axiom.", under(top)).await;
    let leaf = approved(&db, "Leaf.", under(axiom)).await;
    let other = approved(&db, "Other leaf.", under(axiom)).await;
    let loose = approved(&db, "Loose.", Structure::default()).await;
    judged(&db, leaf, "cairn://p/prj/91", "contradicts", 0.8).await;
    judged(&db, loose, "cairn://p/prj/92", "contradicts", 0.8).await;

    let leaf_place = view(&db, leaf).await.tree.place;
    assert_eq!(leaf_place.placement, Placement::Filed);
    assert_eq!(
        leaf_place
            .ancestors
            .iter()
            .map(|ancestor| ancestor.number)
            .collect::<Vec<_>>(),
        vec![top, axiom],
        "the breadcrumb runs from the Root down"
    );
    assert_eq!(
        leaf_place.parent_uri.as_deref(),
        Some(tenet_uri("prj", axiom).as_str())
    );

    let roots = tree(&db, PROJECT, TreeParent::Root, 0, None).await.unwrap();
    let node = &roots.nodes[0];
    assert_eq!(node.number, top);
    assert_eq!(node.child_count, 1);
    assert_eq!(node.place.descendant_count, 3);
    assert_eq!(node.place.contradicted_count, 1);
    assert_eq!(node.project_key, "prj");
    assert_eq!(
        (roots.unfiled_count, roots.unfiled_contradicted_count),
        (1, 1)
    );
    assert_eq!(
        serde_json::to_value(node).unwrap().get("rationale"),
        None,
        "a tree node carries no rationale"
    );
    assert_eq!(
        tree_numbers(&db, TreeParent::Tenet(axiom)).await,
        vec![leaf, other]
    );
    assert_eq!(
        view(&db, axiom)
            .await
            .tree
            .children
            .iter()
            .map(|child| child.number)
            .collect::<Vec<_>>(),
        vec![leaf, other]
    );

    let filtered = list(
        &db,
        PROJECT,
        &TenetFilter {
            parent: Some(TreeParent::Tenet(axiom)),
            ..TenetFilter::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(filtered.len(), 2);
}

#[tokio::test]
async fn superseding_a_parent_moves_its_children_to_the_successor_for_review() {
    let db = with_thread_sessions("tenet-tree-supersede.db").await;
    let top = approved(&db, "Top.", root()).await;
    let parent = approved(&db, "Parent.", under(top)).await;
    let first = approved(&db, "First child.", under(parent)).await;
    let second = approved_as(&db, &channels(), "Second child.", under(parent)).await;
    let third = approved(&db, "Third child.", under(parent)).await;

    let successor = propose_as(
        &db,
        &design(),
        Proposal {
            supersedes: vec![parent],
            ..proposal("Parent, sharper.")
        },
        under(top),
    )
    .await
    .unwrap()
    .number;
    let impact = view(&db, successor).await.tree.cascade_impact.unwrap();
    assert_eq!(impact.affected_children, vec![first, second, third]);
    assert_eq!(impact.folds, vec![parent]);

    let answered = answer_with(&db, successor, by(Verdict::Yes, human()))
        .await
        .unwrap();
    assert_eq!(
        answered.cascade_wakes.len(),
        2,
        "each proposing thread is woken once: {:?}",
        answered.cascade_wakes
    );
    for child in [first, second, third] {
        assert_eq!(parent_of(&db, child).await, Some(successor));
        assert_eq!(review_cause(&db, child).await, Some(parent));
    }
    assert_eq!(
        tree_numbers(&db, TreeParent::Tenet(successor)).await,
        vec![first, second, third],
        "no active child disappears with its superseded parent"
    );
    assert_eq!(view(&db, successor).await.tree.place.review_needed_count, 3);

    let later = approved(&db, "Later parent.", under(top)).await;
    let later_child = approved(&db, "Later child.", under(later)).await;
    let (_, wakes) = add_supersedes_waking(
        &db,
        std::sync::Arc::new(cairn_core::attention_host::CoreRecipients),
        &CapturingEmitter::new(),
        50,
        PROJECT,
        successor,
        &[later],
        &human(),
    )
    .await
    .unwrap();
    assert_eq!(
        wakes.len(),
        1,
        "a second supersession on the same successor wakes again"
    );
    assert_eq!(review_cause(&db, later_child).await, Some(later));
}

#[tokio::test]
async fn a_branch_fold_and_a_successor_inside_the_subtree_keep_the_tree_acyclic() {
    let db = fixture("tenet-tree-fold.db").await;
    let top = approved(&db, "Top.", root()).await;
    let left = approved(&db, "Left.", under(top)).await;
    let right = approved(&db, "Right.", under(top)).await;
    let left_leaf = approved(&db, "Left leaf.", under(left)).await;
    let right_leaf = approved(&db, "Right leaf.", under(right)).await;
    let fold = propose_as(
        &db,
        &design(),
        Proposal {
            supersedes: vec![left, right],
            ..proposal("One side.")
        },
        under(top),
    )
    .await
    .unwrap()
    .number;
    answer_with(&db, fold, by(Verdict::Yes, human()))
        .await
        .unwrap();
    assert_eq!(
        tree_numbers(&db, TreeParent::Tenet(fold)).await,
        vec![left_leaf, right_leaf]
    );

    let middle = approved(&db, "Middle.", under(left_leaf)).await;
    let inner = propose_as(
        &db,
        &design(),
        Proposal {
            supersedes: vec![left_leaf],
            ..proposal("Inner.")
        },
        under(middle),
    )
    .await
    .unwrap()
    .number;
    answer_with(&db, inner, by(Verdict::Yes, human()))
        .await
        .unwrap();
    assert_eq!(
        parent_of(&db, inner).await,
        Some(fold),
        "a successor inside its predecessor's subtree is lifted to the predecessor's parent"
    );
    assert_eq!(parent_of(&db, middle).await, Some(inner));

    let lone = approved(&db, "Lone Root.", root()).await;
    let step = approved(&db, "Step.", under(lone)).await;
    let replacement = propose_as(
        &db,
        &design(),
        Proposal {
            supersedes: vec![lone],
            ..proposal("Replacement.")
        },
        under(step),
    )
    .await
    .unwrap()
    .number;
    answer_with(&db, replacement, by(Verdict::Yes, human()))
        .await
        .unwrap();
    let lifted = view(&db, replacement).await;
    assert_eq!(lifted.tree.place.placement, Placement::Unfiled);
    assert_eq!(
        (
            lifted.row.structure.placed_at,
            lifted.row.structure.placed_by_thread_id
        ),
        (None, None),
        "lifted to no parent, it reads as never placed"
    );
}

#[tokio::test]
async fn an_approved_rewording_flags_children_but_a_root_change_alone_does_not() {
    let db = fixture("tenet-tree-reword.db").await;
    let parent = approved(&db, "Parent.", Structure::default()).await;
    let child = approved(&db, "Child.", under(parent)).await;

    let promoted = place(
        &db,
        parent,
        Restructure {
            structure: root(),
            reason: Some("the top of the release subtree".into()),
            ..Restructure::default()
        },
    )
    .await
    .unwrap();
    let (revision, true) = promoted.awaiting_root.unwrap() else {
        panic!("a Root promotion waits for the operator");
    };
    let pending = view(&db, parent).await;
    assert!(
        !pending.tree.place.is_root,
        "its place stands until the verdict"
    );
    assert_eq!(
        pending.rewording.as_ref().unwrap().proposed_root,
        Some(true)
    );
    assert_eq!(
        pending.tree.cascade_impact.unwrap().affected_children_count,
        0,
        "a Root change alone asks no child for review"
    );
    answer_with(&db, parent, at_revision(Verdict::Yes, human(), revision))
        .await
        .unwrap();
    assert!(view(&db, parent).await.tree.place.is_root);
    assert_eq!(review_cause(&db, child).await, None);

    let reworded = amend_as(
        &db,
        parent,
        DESIGN,
        reworded("Parent, reworded.", "sharper"),
    )
    .await
    .unwrap();
    assert_eq!(
        view(&db, parent)
            .await
            .tree
            .cascade_impact
            .unwrap()
            .affected_children,
        vec![child]
    );
    answer_with(
        &db,
        parent,
        at_revision(Verdict::Yes, human(), reworded.awaiting.unwrap()),
    )
    .await
    .unwrap();
    assert_eq!(review_cause(&db, child).await, Some(parent));
    assert_eq!(
        parent_of(&db, child).await,
        Some(parent),
        "a rewording moves no one"
    );

    let demoted = place(
        &db,
        parent,
        Restructure {
            structure: Structure {
                root: Some(false),
                ..Structure::default()
            },
            reason: Some("folded under another Root".into()),
            ..Restructure::default()
        },
    )
    .await
    .unwrap();
    let (revision, false) = demoted.awaiting_root.unwrap() else {
        panic!("a demotion waits for the operator");
    };
    answer_with(&db, parent, at_revision(Verdict::No, human(), revision))
        .await
        .unwrap();
    assert!(
        view(&db, parent).await.tree.place.is_root,
        "no leaves it a Root"
    );

    let other = approved(&db, "Other.", Structure::default()).await;
    place(
        &db,
        other,
        Restructure {
            structure: root(),
            reason: Some("maybe a Root".into()),
            ..Restructure::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(pending_count(&db, PROJECT).await.unwrap(), 1);
    place(
        &db,
        other,
        Restructure {
            structure: Structure {
                root: Some(false),
                ..Structure::default()
            },
            reason: Some("not a Root after all".into()),
            ..Restructure::default()
        },
    )
    .await
    .unwrap();
    assert!(
        view(&db, other).await.rewording.is_none(),
        "withdrawing a Root-only change closes its revision"
    );
    assert_eq!(pending_count(&db, PROJECT).await.unwrap(), 0);
}

#[tokio::test]
async fn deleting_a_thread_releases_what_it_left_on_other_threads_tenets() {
    let db = fixture("tenet-tree-thread-delete.db").await;
    let held = approved(&db, "Held.", Structure::default()).await;
    let filed = approved(&db, "Filed by another thread.", Structure::default()).await;
    as_channels(
        &db,
        held,
        Restructure {
            structure: root(),
            reason: Some("the top".into()),
            ..Restructure::default()
        },
    )
    .await;
    as_channels(&db, filed, placed(under(held))).await;
    let pending = propose_as(
        &db,
        &channels(),
        proposal("Pending."),
        Structure {
            parent: Some(Some(held)),
            governs: Some(vec![Governs {
                kind: GovernsKind::Crate,
                target: "cairn-core".into(),
            }]),
            boundary_with: Some(vec![Boundary {
                number: filed,
                note: None,
            }]),
            root: None,
        },
    )
    .await
    .unwrap()
    .number;

    db.write(|conn| {
        Box::pin(async move {
            release_deleted_thread_conn(conn, CHANNELS).await?;
            conn.execute(
                "DELETE FROM threads WHERE id = ?1",
                cairn_db::turso::params![CHANNELS],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

    let filed_view = view(&db, filed).await;
    assert_eq!(filed_view.tree.place.parent_number, Some(held));
    assert_eq!(filed_view.row.structure.placed_by_thread_id, None);
    assert_eq!(
        view(&db, held).await.rewording.unwrap().by_thread_id,
        None,
        "the Root change stays for the operator without its deleted author"
    );
    assert!(get(&db, PROJECT, pending).await.unwrap().is_none());
    for table in ["tenet_governs", "tenet_boundaries"] {
        let rows = db
            .query_one(format!("SELECT COUNT(*) FROM {table}"), (), |row| {
                cairn_core_base::storage::RowExt::i64(row, 0)
            })
            .await
            .unwrap();
        assert_eq!(rows, 0, "{table}");
    }
}

async fn as_channels(db: &LocalDb, number: i64, change: Restructure) {
    restructure(
        db,
        &CapturingEmitter::new(),
        40,
        PROJECT,
        number,
        CHANNELS,
        &channels().principal,
        change,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_review_mark_clears_on_review_amendment_or_refiling() {
    let db = fixture("tenet-tree-clear.db").await;
    let parent = approved(&db, "Parent.", Structure::default()).await;
    let other = approved(&db, "Other parent.", Structure::default()).await;
    let children = [
        approved(&db, "Reviewed.", under(parent)).await,
        approved(&db, "Amended.", under(parent)).await,
        approved(&db, "Refiled.", under(parent)).await,
        approved(&db, "Unfiled.", under(parent)).await,
    ];
    let reworded = amend_as(&db, parent, DESIGN, reworded("Parent, again.", "sharper"))
        .await
        .unwrap();
    answer_with(
        &db,
        parent,
        at_revision(Verdict::Yes, human(), reworded.awaiting.unwrap()),
    )
    .await
    .unwrap();
    let filter = TenetFilter {
        needs_review: true,
        ..TenetFilter::default()
    };
    assert_eq!(list(&db, PROJECT, &filter).await.unwrap().len(), 4);

    place(
        &db,
        children[0],
        Restructure {
            reviewed: true,
            ..Restructure::default()
        },
    )
    .await
    .unwrap();
    amend_as(&db, children[1], DESIGN, added("Still holds.", "reviewed"))
        .await
        .unwrap();
    place_ok(&db, children[2], under(other)).await;
    place_ok(
        &db,
        children[3],
        Structure {
            parent: Some(None),
            ..Structure::default()
        },
    )
    .await;
    for child in children {
        assert_eq!(review_cause(&db, child).await, None, "#{child}");
    }
    assert!(list(&db, PROJECT, &filter).await.unwrap().is_empty());
    assert!(place(
        &db,
        children[0],
        Restructure {
            reviewed: true,
            ..Restructure::default()
        },
    )
    .await
    .unwrap_err()
    .contains("does not need review"));
}

#[tokio::test]
async fn governs_answers_blast_radius_queries_and_boundaries_are_one_pair() {
    let db = fixture("tenet-tree-governs.db").await;
    let governed = |entries: serde_json::Value| {
        parse_structure(&serde_json::json!({ "governs": entries }), "prj", "").unwrap()
    };
    let by_path = approved(
        &db,
        "Fleet code is careful.",
        governed(serde_json::json!([{"kind": "path", "target": "./src-tauri/os/cairn-fleet/"}])),
    )
    .await;
    let by_crate = approved(
        &db,
        "The fleet crate is small.",
        governed(serde_json::json!([{"kind": "crate", "target": "cairn-fleet"}, {"kind": "uri", "target": "cairn://p/prj/7"}])),
    )
    .await;
    assert_eq!(
        governs_hits(&db, "path:src-tauri/os/cairn-fleet/src/lib.rs").await,
        vec![by_path]
    );
    assert_eq!(
        governs_hits(&db, "./src-tauri/os/cairn-fleet/src/lib.rs").await,
        vec![by_path],
        "an unprefixed query normalizes against each anchor's kind"
    );
    assert_eq!(governs_hits(&db, "cairn-fleet").await, vec![by_crate]);
    assert_eq!(
        governs_hits(&db, "uri:cairn://p/prj/7").await,
        vec![by_crate]
    );
    assert!(governs_hits(&db, "crate:cairn-core").await.is_empty());
    assert_eq!(
        view(&db, by_path).await.tree.place.governs[0].target,
        "src-tauri/os/cairn-fleet"
    );

    let balances = |numbers: &[i64]| Structure {
        boundary_with: Some(
            numbers
                .iter()
                .map(|number| Boundary {
                    number: *number,
                    note: None,
                })
                .collect(),
        ),
        ..Structure::default()
    };
    let third = approved(&db, "Third.", Structure::default()).await;
    place_ok(&db, by_path, balances(&[by_crate])).await;
    assert_eq!(
        partners(&db, by_crate).await,
        vec![by_path],
        "read from either side"
    );
    place_ok(&db, by_crate, balances(&[by_path, third])).await;
    assert_eq!(partners(&db, by_path).await, vec![by_crate]);
    assert_eq!(partners(&db, by_crate).await, vec![by_path, third]);
    place_ok(&db, by_crate, balances(&[])).await;
    assert!(
        partners(&db, by_path).await.is_empty(),
        "the other side's list clears the pair"
    );
    assert!(partners(&db, third).await.is_empty());
}

async fn governs_hits(db: &LocalDb, query: &str) -> Vec<i64> {
    list(
        db,
        PROJECT,
        &TenetFilter {
            governs: Some(query.to_string()),
            ..TenetFilter::default()
        },
    )
    .await
    .unwrap()
    .iter()
    .map(|view| view.row.number)
    .collect()
}

async fn partners(db: &LocalDb, number: i64) -> Vec<i64> {
    view(db, number)
        .await
        .tree
        .place
        .boundary_with
        .iter()
        .map(|link| link.number)
        .collect()
}
