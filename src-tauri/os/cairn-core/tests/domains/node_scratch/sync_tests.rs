use cairn_core::internal::fleet::ListenerFleetExt as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use cairn_common::executor_protocol::{
    ExecutorAdvertisement, ExecutorCapabilities, ExecutorIdentity, ExecutorMessage,
    HeldScratchFailure, NodeScratchReplica, ObjectChannelCredential, ScratchWriteBackOutcome,
    SCRATCH_STAGE_CREDENTIAL_REFUSED,
};
use cairn_exec::node_scratch::{self as replica, Replicas, ScratchTransport};

use super::test_sync_fixture::{applied, read, world, world_with_peers, Machine, World};
use cairn_common::executor_protocol::PeerProtocol;
use cairn_core::internal::node_scratch::owner;

fn parity_peers() -> [PeerProtocol; 2] {
    [
        PeerProtocol::accept(221).unwrap(),
        PeerProtocol::accept(222).unwrap(),
    ]
}

#[tokio::test]
async fn mixed_scratch_grants_use_the_selected_protocol_without_rebinding_exact_heads() {
    use cairn_common::executor_protocol::ScratchBlob;
    use cairn_core_base::node_scratch::{merge::Tree, store};

    let world = world(None).await;
    let old_peer = PeerProtocol::accept(221).unwrap();
    let repo = store::open(&world.orch.config_dir, "p", &world.scratch_id).unwrap();
    let oid = store::write_blob(&repo, b"original").unwrap();
    let old_head = store::commit(
        &repo,
        &Tree::from([(
            b"data".to_vec(),
            ScratchBlob {
                oid,
                size: 8,
                mode: 0o100644,
                private: false,
            },
        )]),
    )
    .unwrap();
    repo.set_head_ref(Some(&old_head)).unwrap();
    world.orch.db.local.execute(
        "UPDATE node_scratches SET head_commit=?2, head_seq=1, head_bytes=8, written_bytes=8 WHERE id=?1",
        (world.scratch_id.clone(), old_head.clone()),
    ).await.unwrap();

    let mut old = world.scratch().await.grant(1 << 20);
    assert_eq!(old.manifest_digest, None);
    old.require_exact_head = true;
    let old_accepted = old.clone();
    let mut modern = old.clone();
    cairn_core::internal::node_scratch::prepare_grant(
        &world.orch,
        &mut modern,
        PeerProtocol::CURRENT,
        false,
    )
    .await
    .unwrap();
    assert_eq!(modern.head_seq, old.head_seq);
    assert_eq!(modern.head_commit, None);
    let digest = modern.manifest_digest.as_deref().unwrap();
    assert_eq!(digest.len(), 64);
    let scratch = world.scratch().await;
    assert!(scratch.matches_head(Some(digest)));
    assert!(scratch.matches_head(Some(&old_head)));

    cairn_core::internal::node_scratch::prepare_grant(&world.orch, &mut old, old_peer, false)
        .await
        .unwrap();
    assert_eq!(old.head_commit.as_deref(), Some(old_head.as_str()));
    assert_eq!(old.manifest_digest, None);

    let written = world.a.prepare(&old).await;
    std::fs::write(written.tree.join("data"), b"new").unwrap();
    world.a.finish(written).await;
    for (mut stale, peer) in [(old_accepted, old_peer), (modern, PeerProtocol::CURRENT)] {
        assert_eq!(
            cairn_core::internal::node_scratch::prepare_grant(&world.orch, &mut stale, peer, false)
                .await
                .unwrap_err()
                .0,
            HeldScratchFailure::Changed,
        );
    }
}

#[tokio::test]
async fn held_scratch_checks_empty_cold_and_cached_heads_at_the_authority() {
    for peer in parity_peers() {
        let world = world_with_peers(None, peer, peer).await;
        let mut empty = world.grant().await;
        empty.require_exact_head = true;
        let a = world.a.prepare(&empty).await;
        assert!(std::fs::read_dir(&a.tree).unwrap().next().is_none());
        std::fs::write(a.tree.join("approved"), "original").unwrap();
        world.a.finish(a).await;

        let refusal = |result: Result<replica::Prepared, replica::PrepareError>| {
            result
                .err()
                .expect("strict preparation must refuse")
                .failure
        };
        let mut accepted = world.grant().await;
        accepted.require_exact_head = true;
        let batch = world.b.prepare(&world.grant().await).await;
        let error = replica::prepare(
            &world.b.replicas,
            Some(&world.b.transport),
            &accepted,
            "exact",
        )
        .await
        .err()
        .expect("ordinary batch holds the tree");
        assert_eq!(error.failure, HeldScratchFailure::InUse);
        assert!(error
            .to_string()
            .contains(&format!("wait for batch {}", world.b.writer)));
        let resident = batch.held_by_resident("terminal/vectors", world.b.writer);
        let error = replica::prepare(
            &world.b.replicas,
            Some(&world.b.transport),
            &accepted,
            "exact",
        )
        .await
        .err()
        .expect("resident holds the tree");
        assert_eq!(error.failure, HeldScratchFailure::InUse);
        assert!(error
            .to_string()
            .contains("stop or close terminal/REPL terminal/vectors"));
        assert_eq!(
            std::fs::read_to_string(resident.tree.join("approved")).unwrap(),
            "original"
        );
        world.b.finish(resident).await;

        let b = world.b.prepare(&accepted).await;
        assert_eq!(
            std::fs::read_to_string(b.tree.join("approved")).unwrap(),
            "original"
        );
        for grant in [&accepted, &empty] {
            let result =
                replica::prepare(&world.b.replicas, Some(&world.b.transport), grant, "second")
                    .await;
            assert_eq!(
                refusal(result),
                if grant.head_seq != 0 {
                    HeldScratchFailure::InUse
                } else {
                    HeldScratchFailure::Changed
                }
            );
        }
        let ordinary = world.grant().await;
        let error = replica::prepare(
            &world.b.replicas,
            Some(&world.b.transport),
            &ordinary,
            "would-be-resident",
        )
        .await
        .err()
        .expect("a resident cannot prepare while exact work holds scratch");
        assert_eq!(error.failure, HeldScratchFailure::InUse);
        world.b.finish(b).await;

        let path = world
            .b
            .replicas
            .tree(&accepted.scratch_id)
            .unwrap()
            .join("approved");
        std::fs::write(&path, "unapproved local edit").unwrap();
        let dirty = replica::prepare(
            &world.b.replicas,
            Some(&world.b.transport),
            &accepted,
            "exact",
        )
        .await;
        let dirty = dirty.err().expect("an unsynced edit refuses");
        assert_eq!(dirty.failure, HeldScratchFailure::Temporary);
        assert!(dirty.blockers[0].contains("`approved`"), "{dirty}");
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "unapproved local edit"
        );
        std::fs::write(&path, "original").unwrap();

        let a = world.a.prepare(&accepted).await;
        std::fs::write(a.tree.join("approved"), "changed").unwrap();
        world.a.finish(a).await;
        let b =
            replica::prepare(&world.b.replicas, Some(&world.b.transport), &accepted, "wb").await;
        assert_eq!(
            refusal(b),
            HeldScratchFailure::Changed,
            "a warm cache cannot bypass the authority"
        );

        world
            .orch
            .db
            .local
            .execute(
                "UPDATE node_scratches SET closed_at = 1 WHERE id = ?1",
                (world.scratch_id.clone(),),
            )
            .await
            .unwrap();
        let b =
            replica::prepare(&world.b.replicas, Some(&world.b.transport), &accepted, "wb").await;
        assert_eq!(refusal(b), HeldScratchFailure::Missing);
        let b = replica::prepare(&world.b.replicas, None, &accepted, "wb").await;
        assert_eq!(refusal(b), HeldScratchFailure::Temporary);
    }
}

async fn exact(
    machine: &Machine,
    grant: &cairn_common::executor_protocol::NodeScratchGrant,
) -> Result<replica::Prepared, replica::PrepareError> {
    replica::prepare(&machine.replicas, Some(&machine.transport), grant, "exact").await
}

fn plant_unsynced(tree: &std::path::Path) {
    std::fs::create_dir_all(tree.join("clone/.git")).unwrap();
    std::fs::write(tree.join("clone/README"), "theirs").unwrap();
    std::fs::create_dir_all(tree.join("app/node_modules/dep")).unwrap();
    std::fs::write(tree.join("app/node_modules/dep/index.js"), "x").unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn exact_work_runs_beside_unsynced_directories_and_reports_them() {
    for peer in parity_peers() {
        let world = world_with_peers(None, peer, peer).await;
        let seed = world.b.prepare(&world.grant().await).await;
        std::fs::write(seed.tree.join("approved"), "one").unwrap();
        plant_unsynced(&seed.tree);
        world.b.finish(seed).await;

        for round in ["already current", "brought current"] {
            if round == "brought current" {
                let on_a = world.a.prepare(&world.grant().await).await;
                std::fs::write(on_a.tree.join("approved"), "two").unwrap();
                world.a.finish(on_a).await;
            }
            let mut accepted = world.grant().await;
            accepted.require_exact_head = true;
            assert!(
                replica::scratch_filing_probe(&world.b.replicas, &world.scratch_id)
                    .await
                    .unwrap()
                    .blockers
                    .is_empty(),
                "{round}"
            );
            let prepared = exact(&world.b, &accepted).await.expect(round);
            assert_eq!(
                read(&prepared.tree, "approved").as_deref(),
                Some(if round == "already current" {
                    "one"
                } else {
                    "two"
                })
            );
            assert_eq!(
                read(&prepared.tree, "clone/README").as_deref(),
                Some("theirs")
            );
            let report = world.b.finish(prepared).await;
            assert_eq!(
                report.unsynced_at_start,
                ["app/node_modules/", "clone/"],
                "{round}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn exact_work_refuses_real_changes_by_name_until_a_batch_syncs_them() {
    for peer in parity_peers() {
        let world = world_with_peers(None, peer, peer).await;
        assert!(
            replica::scratch_filing_probe(&world.b.replicas, &world.scratch_id)
                .await
                .unwrap()
                .blockers
                .is_empty(),
            "a machine with no replica has nothing to clear"
        );
        assert!(!world
            .b
            .replicas
            .replica_root(&world.scratch_id)
            .unwrap()
            .exists());
        let seed = world.b.prepare(&world.grant().await).await;
        std::fs::write(seed.tree.join("approved"), "one").unwrap();
        plant_unsynced(&seed.tree);
        let tree = seed.tree.clone();
        world.b.finish(seed).await;
        let mut accepted = world.grant().await;
        accepted.require_exact_head = true;
        std::fs::write(tree.join("stray"), "unsynced").unwrap();

        let probed = replica::scratch_filing_probe(&world.b.replicas, &world.scratch_id)
            .await
            .unwrap();
        let refused = exact(&world.b, &accepted)
            .await
            .err()
            .expect("a real change");
        assert!(!probed.finite_holders_only);
        assert_eq!(refused.blockers, probed.blockers);
        assert!(
            probed.blockers[0].contains("`stray`") && !probed.blockers[0].contains("clone"),
            "{probed:?}"
        );
        assert_eq!(read(&tree, "stray").as_deref(), Some("unsynced"));

        let batch = world.b.prepare(&world.grant().await).await;
        world.b.finish(batch).await;
        let mut accepted = world.grant().await;
        accepted.require_exact_head = true;
        let prepared = exact(&world.b, &accepted).await.expect("synced now");
        world.b.finish(prepared).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_accepted_path_inside_a_local_unsynced_directory_is_refused_by_name() {
    for peer in parity_peers() {
        let world = world_with_peers(None, peer, peer).await;
        let seed = world.b.prepare(&world.grant().await).await;
        std::fs::create_dir_all(seed.tree.join("out")).unwrap();
        std::fs::write(seed.tree.join("out/CACHEDIR.TAG"), "Signature: x").unwrap();
        std::fs::write(seed.tree.join("out/rows"), "local").unwrap();
        let tree = seed.tree.clone();
        world.b.finish(seed).await;
        let on_a = world.a.prepare(&world.grant().await).await;
        std::fs::create_dir_all(on_a.tree.join("out")).unwrap();
        std::fs::write(on_a.tree.join("out/rows"), "accepted").unwrap();
        world.a.finish(on_a).await;

        let mut accepted = world.grant().await;
        accepted.require_exact_head = true;
        let refused = exact(&world.b, &accepted).await.err().expect("obstructed");
        assert_eq!(refused.blockers.len(), 1);
        assert!(
            refused.blockers[0].contains("move `out`")
                && refused.blockers[0].contains("`out/rows`"),
            "{refused}"
        );
        assert_eq!(read(&tree, "out/rows").as_deref(), Some("local"));
    }
}

impl World {
    fn attach(&self, executor_id: &str, generation: u64) -> ObjectChannelCredential {
        let (bearer_token, expires_at_unix_ms) = self
            .orch
            .object_plane
            .issue_credential(
                executor_id,
                &format!("{executor_id}-device"),
                "runner",
                generation,
                chrono::Utc::now().timestamp_millis() as u64,
            )
            .expect("an attach issues its generation");
        self.orch
            .object_plane
            .scratch
            .authorize(executor_id, generation, &self.scratch_id);
        ObjectChannelCredential {
            base_url: self.base_url.clone(),
            bearer_token,
            expires_at_unix_ms,
        }
    }

    fn restart_runner(&self, executor_id: &str, generation: u64) {
        self.orch.object_plane.revoke(executor_id, generation);
    }

    fn live_machine(&self, held: Arc<Mutex<ObjectChannelCredential>>) -> Machine {
        let peer = self.a.peer;
        Machine {
            replicas: Replicas::new(self._temp.path().join("c/node-scratch")),
            transport: ScratchTransport::live(cairn_tls::client().clone(), move || {
                Some(held.lock().unwrap().clone())
            })
            .with_protocol(Some(peer)),
            writer: "wc",
            token: String::new(),
            peer,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_written_on_one_machine_is_read_on_another() {
    for peer in parity_peers() {
        let world = world_with_peers(None, peer, peer).await;
        let on_a = world.a.prepare(&world.grant().await).await;
        std::fs::create_dir_all(on_a.tree.join("extract/pilot")).unwrap();
        std::fs::write(on_a.tree.join("extract/pilot/rows.csv"), "id,value\n1,2\n").unwrap();
        let report = world.a.finish(on_a).await;
        assert!(
            matches!(applied(&report), ScratchWriteBackOutcome::Applied { conflicts, .. } if conflicts.is_empty()),
            "{report:?}"
        );
        assert!(report.write_back.as_ref().unwrap().bytes > 0);
        assert!(!report.dirty);

        let scratch = world.scratch().await;
        assert!(scratch.matches_head(report.synced_commit.as_deref()));
        let synced = report.synced_commit;
        assert_eq!(scratch.head_executor_id.as_deref(), Some("machine-a"));
        assert_eq!(scratch.head_seq, 1);

        let on_b = world.b.prepare(&world.grant().await).await;
        assert_eq!(
            read(&on_b.tree, "extract/pilot/rows.csv").as_deref(),
            Some("id,value\n1,2\n"),
            "the second machine's first batch reads what the first machine wrote"
        );
        let report = world.b.finish(on_b).await;
        let materialized = report.materialize.expect("brought current");
        assert!(materialized.bytes > 0, "{materialized:?}");
        assert_eq!(materialized.to_commit, synced);
        assert!(materialized.deferred_reason.is_none());
        assert!(report.write_back.is_none(), "nothing changed on b");

        let again = world.a.prepare(&world.grant().await).await;
        let report = world.a.finish(again).await;
        assert!(report.materialize.is_none(), "{report:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_the_runner_puts_is_read_on_a_machine_beside_a_concurrent_batchs_writes() {
    for peer in parity_peers() {
        let world = world_with_peers(None, peer, peer).await;
        let on_a = world.a.prepare(&world.grant().await).await;
        std::fs::write(on_a.tree.join("notes.md"), "mine\n").unwrap();

        let vectors = b"{\"vectors\":[[0.25,0.5]]}".to_vec();
        cairn_core::internal::node_scratch::put::put(
            &world.orch,
            &world.scratch_id,
            vec![cairn_core::internal::node_scratch::put::PutFile {
                path: "embeddings/run.json".into(),
                bytes: vectors.clone(),
            }],
            "models-embed",
        )
        .await
        .unwrap();
        let scratch = world.scratch().await;
        assert_eq!(scratch.head_seq, 1);
        assert_eq!(scratch.head_executor_id.as_deref(), Some("models-embed"));
        assert_eq!(scratch.written_bytes, vectors.len() as u64);

        let report = world.a.finish(on_a).await;
        assert!(
            matches!(applied(&report), ScratchWriteBackOutcome::Applied { conflicts, .. } if conflicts.is_empty()),
            "{report:?}"
        );
        let on_b = world.b.prepare(&world.grant().await).await;
        assert_eq!(
            std::fs::read(on_b.tree.join("embeddings/run.json")).unwrap(),
            vectors
        );
        assert_eq!(read(&on_b.tree, "notes.md").as_deref(), Some("mine\n"));
        world.b.finish(on_b).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_put_past_the_ceiling_is_refused_by_name_and_moves_nothing() {
    let world = world(Some("scratch:\n  ceilingMiB: 1\n")).await;
    let refusal = cairn_core::internal::node_scratch::put::put(
        &world.orch,
        &world.scratch_id,
        vec![cairn_core::internal::node_scratch::put::PutFile {
            path: "embeddings/big.npy".into(),
            bytes: vec![0u8; 2 * 1024 * 1024],
        }],
        "models-embed",
    )
    .await
    .unwrap_err();
    assert!(refusal.contains("cairn://p/nsc/1/1/builder"), "{refusal}");
    assert!(refusal.contains("`embeddings/big.npy`"), "{refusal}");
    let scratch = world.scratch().await;
    assert_eq!((scratch.head_identity(), scratch.head_seq), (None, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_writers_to_one_path_both_survive_and_the_conflict_is_named() {
    let [legacy, current] = parity_peers();
    for (a, b) in [
        (legacy, legacy),
        (current, current),
        (current, PeerProtocol::accept(219).unwrap()),
        (PeerProtocol::accept(220).unwrap(), current),
    ] {
        concurrent_conflict(world_with_peers(None, a, b).await).await;
    }
}

async fn concurrent_conflict(world: World) {
    let seed = world.a.prepare(&world.grant().await).await;
    std::fs::write(seed.tree.join("report.md"), "draft\n").unwrap();
    world.a.finish(seed).await;

    let on_a = world.a.prepare(&world.grant_for(&world.a).await).await;
    let on_b = world.b.prepare(&world.grant_for(&world.b).await).await;
    std::fs::write(on_a.tree.join("report.md"), "from a\n").unwrap();
    std::fs::write(on_b.tree.join("report.md"), "from b\n").unwrap();
    std::fs::write(on_b.tree.join("only-b"), "b\n").unwrap();
    let first = world.a.finish(on_a).await;
    assert!(matches!(
        applied(&first),
        ScratchWriteBackOutcome::Applied { .. }
    ));
    let second = world.b.finish(on_b).await;
    let ScratchWriteBackOutcome::Applied { conflicts, .. } = applied(&second) else {
        panic!("the second writer folds in: {second:?}");
    };
    assert_eq!(conflicts.len(), 1, "{conflicts:?}");
    assert_eq!(conflicts[0].path.display(), "report.md");
    assert_eq!(conflicts[0].written_as.display(), "report.md~conflict-wb");
    assert!(!second.dirty, "b was brought to the merged head");

    for machine in [&world.a, &world.b] {
        let prepared = machine.prepare(&world.grant_for(machine).await).await;
        assert_eq!(
            read(&prepared.tree, "report.md").as_deref(),
            Some("from a\n")
        );
        assert_eq!(
            read(&prepared.tree, "report.md~conflict-wb").as_deref(),
            Some("from b\n")
        );
        assert_eq!(read(&prepared.tree, "only-b").as_deref(), Some("b\n"));
        machine.finish(prepared).await;
    }
}

#[cfg(unix)]
fn set_mode(path: &std::path::Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[cfg(unix)]
fn permissions_are_bypassed() -> bool {
    let probe = tempfile::NamedTempFile::new().unwrap();
    set_mode(probe.path(), 0o000);
    let bypassed = std::fs::File::open(probe.path()).is_ok();
    if bypassed {
        let test = cairn_common::skip_ledger::current_test_name();
        cairn_common::skip_ledger::record_skip(&test, "write-permission-bypassed");
    }
    bypassed
}

#[cfg(unix)]
async fn cas_world() -> World {
    let [_, current] = parity_peers();
    world_with_peers(None, current, current).await
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_path_is_neither_a_deletion_nor_a_reason_to_refuse_work() {
    if permissions_are_bypassed() {
        return;
    }
    for (locked, open) in [("kept/one", 0o644), ("kept", 0o755)] {
        let world = cas_world().await;
        let seed = world.a.prepare(&world.grant().await).await;
        std::fs::create_dir(seed.tree.join("kept")).unwrap();
        std::fs::write(seed.tree.join("kept/one"), "synced").unwrap();
        std::fs::write(seed.tree.join("plain"), "one").unwrap();
        world.a.finish(seed).await;

        let on_b = world.b.prepare(&world.grant().await).await;
        let tree = on_b.tree.clone();
        std::fs::write(tree.join("plain"), "two").unwrap();
        set_mode(&tree.join(locked), 0o000);
        let report = world.b.finish(on_b).await;
        assert!(
            matches!(applied(&report), ScratchWriteBackOutcome::Applied { .. }),
            "{report:?}"
        );
        assert_eq!(report.unreadable, [locked]);
        assert!(report.dirty);
        let reclaimable = || {
            !world
                .b
                .replicas
                .reclaimable(std::time::Duration::ZERO)
                .is_empty()
        };
        assert!(!reclaimable());

        let on_a = world.a.prepare(&world.grant().await).await;
        assert_eq!(read(&on_a.tree, "plain").as_deref(), Some("two"));
        assert_eq!(read(&on_a.tree, "kept/one").as_deref(), Some("synced"));
        world.a.finish(on_a).await;

        replica::retry_write_backs(&world.b.replicas, &world.b.transport, "retry").await;
        assert!(!reclaimable());

        let quiet = world.b.prepare(&world.grant().await).await;
        let report = world.b.finish(quiet).await;
        assert!(report.dirty && report.write_back.is_none(), "{report:?}");
        assert!(!reclaimable());

        let cleanup = world.b.prepare(&world.grant().await).await;
        set_mode(&tree.join(locked), open);
        std::fs::remove_file(tree.join("kept/one")).unwrap();
        let report = world.b.finish(cleanup).await;
        assert!(!report.dirty && report.unreadable.is_empty(), "{report:?}");
        assert!(reclaimable());
        let on_a = world.a.prepare(&world.grant().await).await;
        assert_eq!(read(&on_a.tree, "kept/one"), None);
        world.a.finish(on_a).await;
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_newer_version_of_an_unreadable_path_loses_neither_copy() {
    if permissions_are_bypassed() {
        return;
    }
    for (case, synced_before, local) in [
        ("deleted", true, None),
        ("unchanged", true, Some("draft")),
        ("different", true, Some("from b")),
        ("never synced", false, Some("from b")),
    ] {
        let world = cas_world().await;
        if synced_before {
            let seed = world.b.prepare(&world.grant().await).await;
            std::fs::write(seed.tree.join("report"), "draft").unwrap();
            world.b.finish(seed).await;
        }
        let on_b = world.b.prepare(&world.grant().await).await;
        let tree = on_b.tree.clone();
        let report_path = tree.join("report");
        std::fs::write(&report_path, local.unwrap_or("draft")).unwrap();
        set_mode(&report_path, 0o000);
        world.b.finish(on_b).await;

        let on_a = world.a.prepare(&world.grant().await).await;
        std::fs::write(on_a.tree.join("report"), "from a").unwrap();
        std::fs::write(on_a.tree.join("beside"), "new").unwrap();
        world.a.finish(on_a).await;

        for _ in 0..2 {
            let on_b = world.b.prepare(&world.grant().await).await;
            assert_eq!(read(&tree, "beside").as_deref(), Some("new"), "{case}");
            let report = world.b.finish(on_b).await;
            assert_eq!(report.withheld, ["report"], "{case}");
            assert!(report.dirty, "{case}");
        }

        let on_b = world.b.prepare(&world.grant().await).await;
        set_mode(&report_path, 0o644);
        assert_eq!(
            read(&tree, "report").as_deref(),
            Some(local.unwrap_or("draft")),
            "{case}"
        );
        if local.is_none() {
            std::fs::remove_file(&report_path).unwrap();
        }
        world.b.finish(on_b).await;

        for machine in [&world.b, &world.a] {
            let prepared = machine.prepare(&world.grant().await).await;
            assert_eq!(
                read(&prepared.tree, "report").as_deref(),
                Some("from a"),
                "{case}"
            );
            assert_eq!(
                read(&prepared.tree, "report~conflict-wb").as_deref(),
                local.filter(|local| *local != "draft"),
                "{case}"
            );
            let report = machine.finish(prepared).await;
            assert!(!report.dirty && report.withheld.is_empty(), "{report:?}");
        }
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_update_a_read_only_directory_refuses_blocks_filing_and_is_reported_as_missing() {
    if permissions_are_bypassed() {
        return;
    }
    let world = cas_world().await;
    let seed = world.b.prepare(&world.grant().await).await;
    let sealed = seed.tree.join("sealed");
    std::fs::create_dir(&sealed).unwrap();
    std::fs::write(sealed.join("leaf"), "old").unwrap();
    set_mode(&sealed, 0o555);
    world.b.finish(seed).await;
    let on_a = world.a.prepare(&world.grant().await).await;
    std::fs::write(on_a.tree.join("sealed/leaf"), "new").unwrap();
    std::fs::write(on_a.tree.join("beside"), "new").unwrap();
    world.a.finish(on_a).await;

    let on_b = world.b.prepare(&world.grant().await).await;
    assert_eq!(read(&on_b.tree, "sealed/leaf").as_deref(), Some("old"));
    assert_eq!(read(&on_b.tree, "beside").as_deref(), Some("new"));
    let report = world.b.finish(on_b).await;
    let started = report.materialize.as_ref().unwrap();
    assert_eq!(started.withheld, ["sealed/leaf"]);
    assert!(report.unreadable.is_empty());
    let told =
        cairn_core::internal::node_scratch::report::compose(&report, "b", None, Ok(0), &[], None)
            .unwrap();
    assert!(
        !told.contains("brought current") && told.contains("`sealed/leaf`"),
        "{told}"
    );

    let mut accepted = world.grant().await;
    accepted.require_exact_head = true;
    let probed = replica::scratch_filing_probe(&world.b.replicas, &world.scratch_id)
        .await
        .unwrap();
    let refused = exact(&world.b, &accepted).await.err().expect("withheld");
    assert_eq!(refused.blockers, probed.blockers);
    assert!(probed.blockers[0].contains("`sealed/leaf`"), "{probed:?}");

    set_mode(&sealed, 0o755);
    let on_b = world.b.prepare(&world.grant().await).await;
    world.b.finish(on_b).await;
    assert!(
        replica::scratch_filing_probe(&world.b.replicas, &world.scratch_id)
            .await
            .unwrap()
            .blockers
            .is_empty()
    );
    let prepared = exact(&world.b, &accepted).await.expect("applied");
    assert_eq!(read(&prepared.tree, "sealed/leaf").as_deref(), Some("new"));
    world.b.finish(prepared).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn exact_work_refuses_an_unreadable_path_by_name_until_it_is_cleared() {
    if permissions_are_bypassed() {
        return;
    }
    let world = cas_world().await;
    let seed = world.b.prepare(&world.grant().await).await;
    let fixture = seed.tree.join("fixture");
    std::fs::write(seed.tree.join("approved"), "one").unwrap();
    std::fs::write(&fixture, "secret").unwrap();
    set_mode(&fixture, 0o000);
    world.b.finish(seed).await;
    let mut accepted = world.grant().await;
    accepted.require_exact_head = true;

    let probed = replica::scratch_filing_probe(&world.b.replicas, &world.scratch_id)
        .await
        .unwrap();
    let refused = exact(&world.b, &accepted).await.err().expect("unreadable");
    assert_eq!(refused.blockers, probed.blockers);
    assert!(probed.blockers[0].contains("`fixture`"), "{probed:?}");

    std::fs::remove_file(&fixture).unwrap();
    let prepared = exact(&world.b, &accepted).await.expect("cleared");
    world.b.finish(prepared).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_private_file_stays_private_on_another_machine() {
    for peer in parity_peers() {
        use std::io::Write as _;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::{symlink, OpenOptionsExt, PermissionsExt};
        let mode = |path: std::path::PathBuf| {
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777
        };
        let world = world_with_peers(None, peer, peer).await;
        let on_a = world.a.prepare(&world.grant().await).await;
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(on_a.tree.join("lab.key"))
            .unwrap()
            .write_all(b"secret\n")
            .unwrap();
        std::fs::write(on_a.tree.join("unlock.sh"), "#!/bin/sh\n").unwrap();
        let filename = if cfg!(target_os = "macos") {
            std::ffi::OsStr::new("linked")
        } else {
            std::ffi::OsStr::from_bytes(b"raw-\xff")
        };
        std::fs::write(on_a.tree.join(filename), "link target").unwrap();
        symlink(filename, on_a.tree.join("link")).unwrap();
        std::fs::create_dir_all(on_a.tree.join("node_modules")).unwrap();
        std::fs::write(on_a.tree.join("node_modules/excluded"), "only here").unwrap();
        std::fs::create_dir_all(on_a.tree.join("cached")).unwrap();
        std::fs::write(
            on_a.tree.join("cached/CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n",
        )
        .unwrap();
        std::fs::write(on_a.tree.join("cached/excluded"), "only here").unwrap();
        std::fs::set_permissions(
            on_a.tree.join("unlock.sh"),
            std::fs::Permissions::from_mode(0o700),
        )
        .unwrap();
        let report = world.a.finish(on_a).await;
        assert!(
            matches!(applied(&report), ScratchWriteBackOutcome::Applied { .. }),
            "{report:?}"
        );

        let on_b = world.b.prepare(&world.grant().await).await;
        assert_eq!(read(&on_b.tree, "lab.key").as_deref(), Some("secret\n"));
        assert_eq!(mode(on_b.tree.join("lab.key")), 0o600);
        assert_eq!(mode(on_b.tree.join("unlock.sh")), 0o700);
        assert_eq!(
            std::fs::read(on_b.tree.join(filename)).unwrap(),
            b"link target"
        );
        assert_eq!(
            std::fs::read_link(on_b.tree.join("link"))
                .unwrap()
                .as_os_str(),
            filename
        );
        assert!(!on_b.tree.join("node_modules/excluded").exists());
        assert!(!on_b.tree.join("cached/excluded").exists());

        let report = world.b.finish(on_b).await;
        assert!(
            report.write_back.is_none(),
            "restoring the bits is not a change on b: {report:?}"
        );

        let on_a = world.a.prepare(&world.grant().await).await;
        std::fs::set_permissions(
            on_a.tree.join("lab.key"),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
        let report = world.a.finish(on_a).await;
        assert!(
            matches!(applied(&report), ScratchWriteBackOutcome::Applied { .. }),
            "{report:?}"
        );
        let on_b = world.b.prepare(&world.grant().await).await;
        assert_eq!(mode(on_b.tree.join("lab.key")), 0o644);
        world.b.finish(on_b).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_back_past_the_ceiling_is_refused_by_name_and_moves_nothing() {
    for peer in parity_peers() {
        let world = world_with_peers(Some("scratch:\n  ceilingMiB: 1\n"), peer, peer).await;
        let grant = world.grant().await;
        assert_eq!(grant.ceiling_bytes, 1024 * 1024);
        let seed = world.a.prepare(&grant).await;
        std::fs::write(seed.tree.join("small"), "kept\n").unwrap();
        world.a.finish(seed).await;
        let before = world.scratch().await;

        let on_a = world.a.prepare(&world.grant().await).await;
        let big = vec![7u8; 2 * 1024 * 1024];
        std::fs::write(on_a.tree.join("export.bin"), &big).unwrap();
        let tree = on_a.tree.clone();
        let report = world.a.finish(on_a).await;
        let ScratchWriteBackOutcome::Refused(refusal) = applied(&report) else {
            panic!("past the ceiling must be refused: {report:?}");
        };
        assert_eq!(refusal.owner_uri, "cairn://p/nsc/1/1/builder");
        assert_eq!(refusal.ceiling_bytes, 1024 * 1024);
        assert_eq!(refusal.merged_bytes, big.len() as u64 + 5);
        assert_eq!(refusal.largest[0].path, "export.bin");
        assert!(report.dirty);
        assert_eq!(
            std::fs::read(tree.join("export.bin")).unwrap(),
            big,
            "a refusal leaves the files exactly where they were"
        );
        let after = world.scratch().await;
        assert_eq!(
            (after.head_identity(), after.head_seq),
            (before.head_identity(), before.head_seq),
            "nothing moved"
        );
        let replicas = owner::replicas(&world.orch.db.local, &world.scratch_id)
            .await
            .unwrap();
        let a = replicas
            .iter()
            .find(|replica| replica.executor_id == "machine-a")
            .unwrap();
        assert!(a.dirty);
        assert_eq!(a.refused_bytes, Some(big.len() as u64 + 5));

        let on_b = world.b.prepare(&world.grant().await).await;
        assert!(!on_b.tree.join("export.bin").exists());
        assert_eq!(read(&on_b.tree, "small").as_deref(), Some("kept\n"));
        world.b.finish(on_b).await;

        let again = world.a.prepare(&world.grant().await).await;
        assert!(again.tree.join("export.bin").exists());
        let report = world.a.finish(again).await;
        assert!(matches!(
            applied(&report),
            ScratchWriteBackOutcome::Refused(_)
        ));
        let shrunk = world.a.prepare(&world.grant().await).await;
        std::fs::remove_file(shrunk.tree.join("export.bin")).unwrap();
        std::fs::write(shrunk.tree.join("summary"), "2 MiB of sevens\n").unwrap();
        let report = world.a.finish(shrunk).await;
        assert!(
            matches!(applied(&report), ScratchWriteBackOutcome::Applied { .. }),
            "{report:?}"
        );
        assert!(!report.dirty);
        let on_b = world.b.prepare(&world.grant().await).await;
        assert_eq!(
            read(&on_b.tree, "summary").as_deref(),
            Some("2 MiB of sevens\n")
        );
        world.b.finish(on_b).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replica_is_never_moved_back_to_an_older_head() {
    for peer in parity_peers() {
        let world = world_with_peers(None, peer, peer).await;
        let first = world.a.prepare(&world.grant().await).await;
        std::fs::write(first.tree.join("state"), "one\n").unwrap();
        world.a.finish(first).await;
        let stale = world.grant().await;
        let second = world.a.prepare(&stale).await;
        std::fs::write(second.tree.join("state"), "two\n").unwrap();
        world.a.finish(second).await;
        let late = world.a.prepare(&stale).await;
        assert_eq!(read(&late.tree, "state").as_deref(), Some("two\n"));
        let report = world.a.finish(late).await;
        assert!(report.materialize.is_none(), "{report:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cold_cas_prepare_does_not_start_without_the_granted_head() {
    let peer = PeerProtocol::accept(222).unwrap();
    let world = world_with_peers(None, peer, peer).await;
    let prepared = world.a.prepare(&world.grant().await).await;
    std::fs::write(prepared.tree.join("input"), "needed").unwrap();
    let report = world.a.finish(prepared).await;
    assert!(matches!(
        applied(&report),
        ScratchWriteBackOutcome::Applied { .. }
    ));
    let grant = world.grant().await;
    assert!(grant.manifest_digest.is_some());

    let credential = Arc::new(Mutex::new(world.attach("machine-c", 1)));
    let cold = world.live_machine(credential.clone());
    world.restart_runner("machine-c", 1);
    let result = replica::prepare(&cold.replicas, Some(&cold.transport), &grant, cold.writer).await;
    assert_eq!(
        result
            .err()
            .expect("the granted input is unavailable")
            .failure,
        HeldScratchFailure::Temporary
    );

    *credential.lock().unwrap() = world.attach("machine-c", 2);
    let retry = cold.prepare(&grant).await;
    assert_eq!(read(&retry.tree, "input").as_deref(), Some("needed"));
    cold.finish(retry).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_back_after_a_runner_restart_presents_the_credential_the_reattach_issued() {
    for peer in parity_peers() {
        let world = world_with_peers(None, peer, peer).await;
        let held = Arc::new(Mutex::new(world.attach("machine-c", 1)));
        let c = world.live_machine(held.clone());
        let on_c = c.prepare(&world.grant().await).await;
        std::fs::write(on_c.tree.join("result.txt"), "kept\n").unwrap();

        world.restart_runner("machine-c", 1);
        *held.lock().unwrap() = world.attach("machine-c", 2);

        let report = c.finish(on_c).await;
        assert!(
            matches!(applied(&report), ScratchWriteBackOutcome::Applied { .. }),
            "{report:?}"
        );
        assert!(!report.dirty);
        let on_a = world.a.prepare(&world.grant().await).await;
        assert_eq!(read(&on_a.tree, "result.txt").as_deref(), Some("kept\n"));
        world.a.finish(on_a).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_credential_is_named_and_the_first_retry_after_reattach_lands() {
    for peer in parity_peers() {
        let world = world_with_peers(None, peer, peer).await;
        let held = Arc::new(Mutex::new(world.attach("machine-c", 1)));
        let c = world.live_machine(held.clone());
        let on_c = c.prepare(&world.grant().await).await;
        std::fs::write(on_c.tree.join("result.txt"), "owed\n").unwrap();

        world.restart_runner("machine-c", 1);
        let report = c.finish(on_c).await;
        let ScratchWriteBackOutcome::Failed { stage, detail } = applied(&report) else {
            panic!("a refused credential fails the write-back: {report:?}");
        };
        assert_eq!(stage, SCRATCH_STAGE_CREDENTIAL_REFUSED, "{detail}");
        assert!(report.dirty, "the writes stay owed on this machine");
        assert_eq!(
            world.scratch().await.head_identity(),
            None,
            "nothing landed"
        );

        *held.lock().unwrap() = world.attach("machine-c", 2);
        assert_eq!(
            replica::retry_write_backs(&c.replicas, &c.transport, "resync").await,
            1
        );
        let scratch = world.scratch().await;
        assert_eq!(scratch.head_executor_id.as_deref(), Some("machine-c"));
        let on_a = world.a.prepare(&world.grant().await).await;
        assert_eq!(read(&on_a.tree, "result.txt").as_deref(), Some("owed\n"));
        world.a.finish(on_a).await;
        assert_eq!(
            replica::retry_write_backs(&c.replicas, &c.transport, "resync").await,
            0,
            "nothing is owed once it lands"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_refused_while_a_newer_credential_arrived_is_sent_once_more() {
    for peer in parity_peers() {
        let world = world_with_peers(None, peer, peer).await;
        let stale = world.attach("machine-c", 1);
        world.restart_runner("machine-c", 1);
        let fresh = world.attach("machine-c", 2);
        let reads = Arc::new(AtomicUsize::new(0));
        let c = Machine {
            replicas: Replicas::new(world._temp.path().join("c/node-scratch")),
            transport: ScratchTransport::live(cairn_tls::client().clone(), {
                let reads = reads.clone();
                move || {
                    Some(if reads.fetch_add(1, Ordering::SeqCst) == 0 {
                        stale.clone()
                    } else {
                        fresh.clone()
                    })
                }
            })
            .with_protocol(Some(peer)),
            writer: "wc",
            token: String::new(),
            peer,
        };
        let on_c = c.prepare(&world.grant().await).await;
        std::fs::write(on_c.tree.join("result.txt"), "renewed\n").unwrap();
        let report = c.finish(on_c).await;
        assert!(
            matches!(applied(&report), ScratchWriteBackOutcome::Applied { .. }),
            "{report:?}"
        );
    }
}

fn advertisement(scratch_id: &str) -> ExecutorAdvertisement {
    let identity = ExecutorIdentity {
        device_id: "machine-d-device".into(),
        executor_id: "machine-d".into(),
        display_name: "machine-d".into(),
    };
    ExecutorAdvertisement {
        identity,
        capabilities: ExecutorCapabilities {
            cross_linux_targets: Vec::new(),
            os: "linux".into(),
            arch: "x86_64".into(),
            logical_cores: 4,
            concurrency_capacity: None,
            toolchains: Vec::new(),
            projects_served: Vec::new(),
            disk_budget_bytes: None,
            memory_budget_bytes: None,
            sandbox: None,
            toolchain_detection: None,
            build_prerequisites: None,
            containment: None,
            page_call_programs: None,
            github_credential: None,
            publish_isolation: None,
            windows_isolation: None,
            machine_services: Vec::new(),
            credential_floor_service_residents: false,
            resident_output_end: false,
            terminal_command_hold: false,
            service_recovery: false,
            service_bounds: None,
            command_cgroups: None,
            fence_unavailable: None,
            isolated_bucket_projections: false,
            memory_limited_cargo_jobs: false,
            external_program_residents: false,
            node: None,
        },
        current_load: 0,
        observed_at_unix_ms: 0,
        liveness_observed_at_unix_ms: Some(0),
        facts_stale_refresh_blocked: None,
        last_refresh: None,
        node_scratches: vec![NodeScratchReplica {
            scratch_id: scratch_id.to_owned(),
            synced_commit: None,
            bytes: 5,
            dirty: true,
            in_use: false,
        }],
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attach_grants_the_scratches_it_advertises_before_it_returns() {
    let world = world(None).await;
    cairn_core::internal::node_scratch::lifecycle::ensure_subscribed(&world.orch);
    let advertisement = advertisement(&world.scratch_id);
    let (sender, _frames) = tokio::sync::mpsc::unbounded_channel();
    let generation = world
        .orch
        .fleet
        .attach_advertised_executor(
            cairn_core::internal::fleet::ExecutorHello::current(advertisement),
            sender,
            true,
        )
        .unwrap();
    assert!(world
        .orch
        .object_plane
        .scratch
        .authorizes("machine-d", generation, &world.scratch_id));
}

#[tokio::test(flavor = "multi_thread")]
async fn advertised_unknown_scratch_is_retained_but_known_closed_scratch_is_deleted() {
    let world = world(None).await;
    world
        .orch
        .db
        .local
        .execute(
            "UPDATE node_scratches SET closed_at = 1 WHERE id = ?1",
            (world.scratch_id.clone(),),
        )
        .await
        .unwrap();
    let mut advertisement = advertisement(&world.scratch_id);
    let mut unknown = advertisement.node_scratches[0].clone();
    unknown.scratch_id = "unknown-to-this-authority".into();
    // WHY: The closed replica's deletion is a receipt for processing the preceding unknown advertisement.
    advertisement.node_scratches.insert(0, unknown);
    cairn_core::internal::node_scratch::lifecycle::ensure_subscribed(&world.orch);
    let (sender, mut frames) = tokio::sync::mpsc::unbounded_channel();
    world
        .orch
        .fleet
        .attach_advertised_executor(
            cairn_core::internal::fleet::ExecutorHello::current(advertisement),
            sender,
            true,
        )
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let ExecutorMessage::DeleteNodeScratch { scratch_id } = frames.recv().await.unwrap()
            {
                assert_eq!(scratch_id, world.scratch_id);
                break;
            }
        }
    })
    .await
    .expect("known closed scratch receives a deletion request");
    while let Ok(frame) = frames.try_recv() {
        assert!(!matches!(frame, ExecutorMessage::DeleteNodeScratch { .. }));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unacknowledged_close_is_asked_again_on_every_maintenance_pass() {
    let world = world(None).await;
    cairn_core::internal::node_scratch::lifecycle::ensure_subscribed(&world.orch);
    let (sender, mut frames) = tokio::sync::mpsc::unbounded_channel();
    world
        .orch
        .fleet
        .attach_advertised_executor(
            cairn_core::internal::fleet::ExecutorHello::current(advertisement(&world.scratch_id)),
            sender,
            true,
        )
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let holders = cairn_core::internal::node_scratch::owner::replicas(
                &world.orch.db.local,
                &world.scratch_id,
            )
            .await
            .unwrap();
            if holders
                .iter()
                .any(|replica| replica.executor_id == "machine-d")
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the advertisement records machine-d as a holder");
    world
        .orch
        .db
        .local
        .execute(
            "UPDATE node_scratches SET closed_at = 1 WHERE id = ?1",
            (world.scratch_id.clone(),),
        )
        .await
        .unwrap();
    while frames.try_recv().is_ok() {}
    for _ in 0..2 {
        assert_eq!(
            cairn_core::internal::node_scratch::lifecycle::retry_closed(&world.orch).await,
            1
        );
        let asked = std::iter::from_fn(|| frames.try_recv().ok()).any(|frame| {
            matches!(frame, ExecutorMessage::DeleteNodeScratch { scratch_id } if scratch_id == world.scratch_id)
        });
        assert!(asked, "each pass sends the owed delete again");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cas_sync_batches_small_objects_and_streams_large_objects() {
    use cairn_common::executor_protocol::{
        ScratchCasFetchBatch, ScratchCasManifest, ScratchCasManifestRequest,
        SCRATCH_CAS_BATCH_BYTES, SCRATCH_CAS_FETCH_BATCH, SCRATCH_CAS_MANIFEST,
        SCRATCH_CAS_SMALL_BLOB,
    };
    use std::sync::atomic::Ordering;

    let peer = PeerProtocol::accept(222).unwrap();
    let world = world_with_peers(None, peer, peer).await;
    let writer = world.a.prepare(&world.grant().await).await;
    let count = 2_000;
    for index in 0..count {
        std::fs::write(
            writer.tree.join(format!("small-{index}")),
            format!("blob-{index:06}"),
        )
        .unwrap();
    }
    let large = vec![b'x'; SCRATCH_CAS_SMALL_BLOB + 1];
    std::fs::write(writer.tree.join("large"), &large).unwrap();
    let report = world.a.finish(writer).await;
    assert!(
        matches!(applied(&report), ScratchWriteBackOutcome::Applied { .. }),
        "{report:?}"
    );
    let reader = world.b.prepare(&world.grant_for(&world.b).await).await;
    for index in 0..count {
        assert_eq!(
            read(&reader.tree, &format!("small-{index}")),
            Some(format!("blob-{index:06}"))
        );
    }
    assert_eq!(std::fs::read(reader.tree.join("large")).unwrap(), large);
    assert_eq!(world.batch_puts.load(Ordering::Relaxed), 4);
    assert_eq!(world.batch_fetches.load(Ordering::Relaxed), 4);
    assert_eq!(world.single_puts.load(Ordering::Relaxed), 1);
    assert_eq!(world.single_fetches.load(Ordering::Relaxed), 1);
    world.b.finish(reader).await;

    let writer = world.a.prepare(&world.grant().await).await;
    let mut medium = Vec::new();
    let over_limit_count = SCRATCH_CAS_BATCH_BYTES / SCRATCH_CAS_SMALL_BLOB + 1;
    for index in 0..=over_limit_count {
        let mut bytes = vec![b'm'; SCRATCH_CAS_SMALL_BLOB];
        bytes[..4].copy_from_slice(&(index as u32).to_be_bytes());
        let path = format!("medium-{index}");
        std::fs::write(writer.tree.join(&path), &bytes).unwrap();
        medium.push((path, bytes));
    }
    std::fs::write(writer.tree.join("another-tiny"), b"mixed sizes").unwrap();
    let report = world.a.finish(writer).await;
    assert!(
        matches!(applied(&report), ScratchWriteBackOutcome::Applied { .. }),
        "{report:?}"
    );
    let reader = world.b.prepare(&world.grant_for(&world.b).await).await;
    for (path, bytes) in &medium {
        assert_eq!(&std::fs::read(reader.tree.join(path)).unwrap(), bytes);
    }
    assert_eq!(
        read(&reader.tree, "another-tiny").as_deref(),
        Some("mixed sizes")
    );
    assert_eq!(world.batch_puts.load(Ordering::Relaxed), 6);
    assert_eq!(world.batch_fetches.load(Ordering::Relaxed), 6);
    assert_eq!(world.single_puts.load(Ordering::Relaxed), 1);
    assert_eq!(world.single_fetches.load(Ordering::Relaxed), 1);

    let post = |route| {
        cairn_tls::client()
            .post(format!("{}{route}", world.base_url))
            .bearer_auth(&world.b.token)
    };
    let manifest: ScratchCasManifest = post(SCRATCH_CAS_MANIFEST)
        .json(&ScratchCasManifestRequest {
            scratch_id: world.scratch_id.clone(),
            have_digest: None,
            accepted_snapshot: None,
            probe_current_head: false,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let response = post(SCRATCH_CAS_FETCH_BATCH)
        .json(&ScratchCasFetchBatch {
            scratch_id: world.scratch_id.clone(),
            snapshot_id: manifest.snapshot_id,
            digests: medium
                .iter()
                .take(over_limit_count)
                .map(|(_, bytes)| cairn_core::internal::node_scratch::cas::digest(bytes))
                .collect(),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test(flavor = "multi_thread")]
async fn cas_http_requires_proof_of_unscoped_digests_and_scopes_snapshot_reads() {
    use cairn_common::executor_protocol::{
        PeerProtocol, ScratchBlob, ScratchCasFetch, ScratchCasManifest, ScratchCasManifestRequest,
        ScratchCasWriteBegin, ScratchChange, ScratchHeadCheck, ScratchPath, ScratchUploadComplete,
        ScratchUploadPlan, ScratchUploadResult, SCRATCH_CAS_BEGIN, SCRATCH_CAS_COMPLETE,
        SCRATCH_CAS_FETCH, SCRATCH_CAS_MANIFEST, SCRATCH_CAS_UPLOAD, SCRATCH_SHA256_HEADER,
        SCRATCH_UPLOAD_HEADER,
    };
    use cairn_common::executor_protocol::{
        ScratchCasFetchBatch, SCRATCH_CAS_FETCH_BATCH, SCRATCH_CAS_UPLOAD_BATCH,
    };
    use reqwest::StatusCode;

    let world = world(None).await;
    let (sender, _frames) = tokio::sync::mpsc::unbounded_channel();
    let generation = world
        .orch
        .fleet
        .attach_advertised_executor(
            cairn_core::internal::fleet::ExecutorHello::current(advertisement(&world.scratch_id)),
            sender,
            true,
        )
        .unwrap();
    let credential = world.attach("machine-d", generation);
    let client = cairn_tls::client();
    let post = |route: &str| {
        client
            .post(format!("{}{route}", world.base_url))
            .bearer_auth(&credential.bearer_token)
    };
    assert_eq!(
        post("/scratch/check-head")
            .json(&ScratchHeadCheck {
                scratch_id: world.scratch_id.clone(),
                head_commit: None,
                head_seq: 0
            })
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN,
    );
    let manifest = ScratchCasManifestRequest {
        scratch_id: world.scratch_id.clone(),
        have_digest: None,
        accepted_snapshot: None,
        probe_current_head: false,
    };
    for probe_current_head in [false, true] {
        assert_eq!(
            post(SCRATCH_CAS_MANIFEST)
                .json(&ScratchCasManifestRequest {
                    probe_current_head,
                    accepted_snapshot: Some(
                        cairn_common::executor_protocol::ScratchAcceptedSnapshotSelector {
                            attempt_id: "ungranted-attempt".into(),
                            claim_id: "ungranted-claim".into(),
                        }
                    ),
                    ..manifest.clone()
                })
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN,
        );
    }
    let initial: ScratchCasManifest = post(SCRATCH_CAS_MANIFEST)
        .json(&manifest)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();

    let bytes = axum::body::Bytes::from_static(b"bucket-only");
    let digest = cairn_core::internal::node_scratch::cas::digest(&bytes);
    cairn_core::internal::node_scratch::cas::put_bytes(&world.orch, &digest, bytes.clone())
        .await
        .unwrap();
    let change = ScratchChange {
        path: ScratchPath(b"proof".to_vec()),
        base: None,
        new: Some(ScratchBlob {
            oid: digest.clone(),
            mode: 0o100644,
            size: bytes.len() as u64,
            private: false,
        }),
    };
    let begin = ScratchCasWriteBegin {
        scratch_id: world.scratch_id.clone(),
        base_digest: Some("0".repeat(64)),
        changes: vec![change],
        writer: "wa".into(),
    };
    let ScratchUploadPlan::Proceed { upload_id, missing } = post(SCRATCH_CAS_BEGIN)
        .json(&begin)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
    else {
        panic!("expected a write-back plan");
    };
    assert_eq!(missing, vec![digest.clone()]);
    let complete = ScratchUploadComplete {
        upload_id: upload_id.clone(),
    };
    let result: ScratchUploadResult = post(SCRATCH_CAS_COMPLETE)
        .json(&complete)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        result,
        ScratchUploadResult::Missing {
            missing: vec![digest.clone()]
        }
    );

    let put = |body: axum::body::Bytes| {
        client
            .put(format!("{}{SCRATCH_CAS_UPLOAD}", world.base_url))
            .bearer_auth(&credential.bearer_token)
            .header(SCRATCH_UPLOAD_HEADER, &upload_id)
            .header(SCRATCH_SHA256_HEADER, &digest)
            .body(body)
    };
    assert_eq!(
        put(axum::body::Bytes::from(vec![b'x'; bytes.len()]))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNPROCESSABLE_ENTITY,
    );
    let put_batch = |sha: &str, content: &[u8]| {
        let mut frame = sha.as_bytes().to_vec();
        frame.extend_from_slice(&(content.len() as u32).to_be_bytes());
        frame.extend_from_slice(content);
        client
            .put(format!("{}{SCRATCH_CAS_UPLOAD_BATCH}", world.base_url))
            .bearer_auth(&credential.bearer_token)
            .header(SCRATCH_UPLOAD_HEADER, &upload_id)
            .body(frame)
    };
    assert_eq!(
        put_batch(&digest, &vec![b'x'; bytes.len()])
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNPROCESSABLE_ENTITY,
    );
    assert_eq!(
        put_batch(
            &cairn_core::internal::node_scratch::cas::digest(b"unrequested"),
            b"unrequested"
        )
        .send()
        .await
        .unwrap()
        .status(),
        StatusCode::FORBIDDEN,
    );
    assert_eq!(
        put_batch(&digest, &bytes).send().await.unwrap().status(),
        StatusCode::NO_CONTENT,
    );
    let result: ScratchUploadResult = post(SCRATCH_CAS_COMPLETE)
        .json(&complete)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let ScratchUploadResult::Applied { head, head_seq, .. } = result else {
        panic!("verified upload must apply");
    };
    let current: ScratchCasManifest = post(SCRATCH_CAS_MANIFEST)
        .json(&ScratchCasManifestRequest {
            have_digest: Some(head.clone()),
            ..manifest
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(current.manifest_digest, head);
    assert_eq!(current.head_seq, head_seq);
    assert_eq!(current.entries, None);
    let mut fetch = ScratchCasFetch {
        scratch_id: world.scratch_id.clone(),
        snapshot_id: initial.snapshot_id,
        sha256: digest,
    };
    assert_eq!(
        post(SCRATCH_CAS_FETCH)
            .json(&fetch)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let mut batch_fetch = ScratchCasFetchBatch {
        scratch_id: fetch.scratch_id.clone(),
        snapshot_id: fetch.snapshot_id.clone(),
        digests: vec![fetch.sha256.clone()],
    };
    assert_eq!(
        post(SCRATCH_CAS_FETCH_BATCH)
            .json(&batch_fetch)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN,
    );
    fetch.snapshot_id = current.snapshot_id.clone();
    batch_fetch.snapshot_id = fetch.snapshot_id.clone();
    assert_eq!(
        client
            .post(format!("{}{SCRATCH_CAS_FETCH_BATCH}", world.base_url))
            .bearer_auth(&world.b.token)
            .json(&batch_fetch)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN,
    );
    batch_fetch.digests.push("1".repeat(64));
    assert_eq!(
        post(SCRATCH_CAS_FETCH_BATCH)
            .json(&batch_fetch)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN,
    );
    assert_eq!(
        client
            .post(format!("{}{SCRATCH_CAS_FETCH}", world.base_url))
            .bearer_auth(&world.b.token)
            .json(&fetch)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN,
    );
    assert_eq!(
        post(SCRATCH_CAS_FETCH)
            .json(&fetch)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        bytes,
    );

    let manifest_for = async |token: &str| -> ScratchCasManifest {
        client
            .post(format!("{}{SCRATCH_CAS_MANIFEST}", world.base_url))
            .bearer_auth(token)
            .json(&ScratchCasManifestRequest {
                scratch_id: world.scratch_id.clone(),
                have_digest: None,
                accepted_snapshot: None,
                probe_current_head: false,
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    };
    assert_eq!(
        manifest_for(&credential.bearer_token).await.snapshot_id,
        current.snapshot_id,
    );
    let other = manifest_for(&world.b.token).await;
    let mut previous = None;
    for replacement in [b"second", b"latest"] {
        cairn_core::internal::node_scratch::put::put(
            &world.orch,
            &world.scratch_id,
            vec![cairn_core::internal::node_scratch::put::PutFile {
                path: "proof".into(),
                bytes: replacement.to_vec(),
            }],
            "runner",
        )
        .await
        .unwrap();
        let issued = manifest_for(&credential.bearer_token).await;
        assert_ne!(issued.snapshot_id, current.snapshot_id);
        let response = post(SCRATCH_CAS_FETCH).json(&fetch).send().await.unwrap();
        if previous.replace(issued).is_none() {
            assert_eq!(response.bytes().await.unwrap(), bytes);
        } else {
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
    }
    let count = world
        .orch
        .db
        .local
        .query_opt_i64(
            "SELECT count(*) FROM node_scratch_blob_pins WHERE scratch_id=?1 AND pin_id NOT LIKE 'stream:%'",
            (world.scratch_id.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(
        count,
        Some(2),
        "one replaced digest for a snapshot here and one on the other connection"
    );
    assert_eq!(
        client
            .post(format!("{}{SCRATCH_CAS_FETCH}", world.base_url))
            .bearer_auth(&world.b.token)
            .json(&ScratchCasFetch {
                snapshot_id: other.snapshot_id,
                ..fetch
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        bytes,
    );

    let (sender, _legacy_frames) = tokio::sync::mpsc::unbounded_channel();
    let generation = world
        .orch
        .fleet
        .attach_advertised_executor(
            cairn_core::internal::fleet::ExecutorHello::remote(
                advertisement(&world.scratch_id),
                Default::default(),
                None,
                None,
                PeerProtocol::accept(221).unwrap(),
            ),
            sender,
            true,
        )
        .unwrap();
    let legacy = world.attach("machine-d", generation);
    assert_eq!(
        client
            .post(format!("{}{SCRATCH_CAS_MANIFEST}", world.base_url))
            .bearer_auth(legacy.bearer_token)
            .json(&ScratchCasManifestRequest {
                scratch_id: world.scratch_id.clone(),
                have_digest: None,
                accepted_snapshot: None,
                probe_current_head: false,
            })
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN,
    );
}

#[tokio::test]
async fn cas_abandoned_begins_stay_bounded_per_scratch_grant() {
    use cairn_common::executor_protocol::{
        ScratchBlob, ScratchCasWriteBegin, ScratchChange, ScratchPath, ScratchUploadComplete,
        ScratchUploadPlan, ScratchUploadResult, SCRATCH_CAS_BEGIN, SCRATCH_CAS_COMPLETE,
        SCRATCH_CAS_UPLOAD, SCRATCH_CAS_UPLOAD_BATCH, SCRATCH_SHA256_HEADER, SCRATCH_UPLOAD_HEADER,
    };
    use reqwest::StatusCode;

    let world = world(None).await;
    let (sender, _frames) = tokio::sync::mpsc::unbounded_channel();
    let generation = world
        .orch
        .fleet
        .attach_advertised_executor(
            cairn_core::internal::fleet::ExecutorHello::current(advertisement(&world.scratch_id)),
            sender,
            true,
        )
        .unwrap();
    let credential = world.attach("machine-d", generation);
    let other = cairn_core::internal::node_scratch::owner::open_for_owner(
        &world.orch.db.local,
        &cairn_core::internal::node_scratch::owner::ScratchOwner {
            job_id: "other-job".into(),
            uri: "cairn://p/nsc/2/1/builder".into(),
            project_id: "p".into(),
            thread_id: None,
            issue_id: Some("other-issue".into()),
        },
    )
    .await
    .unwrap();
    assert_ne!(other.id, world.scratch_id);
    world
        .orch
        .object_plane
        .scratch
        .authorize("machine-d", generation, &other.id);

    let post = |route: &str| {
        cairn_tls::client()
            .post(format!("{}{route}", world.base_url))
            .bearer_auth(&credential.bearer_token)
    };
    let put = |route: &str| {
        cairn_tls::client()
            .put(format!("{}{route}", world.base_url))
            .bearer_auth(&credential.bearer_token)
    };
    let change = |path: &str, bytes: &[u8]| ScratchChange {
        path: ScratchPath(path.as_bytes().to_vec()),
        base: None,
        new: Some(ScratchBlob {
            oid: cairn_core::internal::node_scratch::cas::digest(bytes),
            mode: 0o100644,
            size: bytes.len() as u64,
            private: false,
        }),
    };
    let begin = async |scratch_id: &str, changes: Vec<ScratchChange>| {
        let ScratchUploadPlan::Proceed { upload_id, missing } = post(SCRATCH_CAS_BEGIN)
            .json(&ScratchCasWriteBegin {
                scratch_id: scratch_id.to_owned(),
                base_digest: None,
                changes,
                writer: "wa".into(),
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
        else {
            panic!("expected a write-back plan");
        };
        (upload_id, missing)
    };
    let complete = |id: &str| {
        post(SCRATCH_CAS_COMPLETE).json(&ScratchUploadComplete {
            upload_id: id.to_owned(),
        })
    };
    let pins = async |scratch_id: &str| {
        world
            .orch
            .db
            .local
            .query_opt_i64(
                "SELECT count(*) FROM node_scratch_blob_pins WHERE scratch_id=?1",
                (scratch_id.to_owned(),),
            )
            .await
            .unwrap()
    };

    cairn_core::internal::node_scratch::put::put(
        &world.orch,
        &world.scratch_id,
        vec![cairn_core::internal::node_scratch::put::PutFile {
            path: "seed".into(),
            bytes: b"retained".to_vec(),
        }],
        "runner",
    )
    .await
    .unwrap();
    let copy = change("copy", b"retained");
    let mut ids = Vec::new();
    for attempt in 0..129 {
        let bytes = format!("attempt {attempt}").into_bytes();
        let digest = cairn_core::internal::node_scratch::cas::digest(&bytes);
        let (id, missing) = begin(
            &world.scratch_id,
            vec![copy.clone(), change("pending", &bytes)],
        )
        .await;
        assert_eq!(missing, [digest.as_str()]);
        if attempt == 0 {
            let mut frame = digest.as_bytes().to_vec();
            frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            frame.extend_from_slice(&bytes);
            assert_eq!(
                put(SCRATCH_CAS_UPLOAD_BATCH)
                    .header(SCRATCH_UPLOAD_HEADER, &id)
                    .body(frame)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::NO_CONTENT
            );
            assert_eq!(pins(&world.scratch_id).await, Some(2));
        }
        assert!(!ids.contains(&id));
        ids.push(id);
    }

    let bytes = b"unrelated".to_vec();
    let digest = cairn_core::internal::node_scratch::cas::digest(&bytes);
    let (id, missing) = begin(&other.id, vec![change("result", &bytes)]).await;
    assert_eq!(missing, [digest.as_str()]);
    assert_eq!(
        put(SCRATCH_CAS_UPLOAD)
            .header(SCRATCH_UPLOAD_HEADER, &id)
            .header(SCRATCH_SHA256_HEADER, &digest)
            .body(bytes)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let result: ScratchUploadResult = complete(&id)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(matches!(
        result,
        ScratchUploadResult::Applied { head_seq: 1, .. }
    ));
    let other_upload_pins = world
        .orch
        .db
        .local
        .query_opt_i64(
            "SELECT count(*) FROM node_scratch_blob_pins WHERE scratch_id=?1 AND pin_id=?2",
            (other.id, id),
        )
        .await
        .unwrap();
    assert_eq!(other_upload_pins, Some(0));
    assert_eq!(
        pins(&world.scratch_id).await,
        Some(1),
        "only the latest begin retains a pin"
    );
    let latest: ScratchUploadResult = complete(ids.last().unwrap())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(matches!(latest, ScratchUploadResult::Missing { .. }));

    let first = &ids[0];
    assert_eq!(
        complete(first).send().await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
    for route in [SCRATCH_CAS_UPLOAD, SCRATCH_CAS_UPLOAD_BATCH] {
        assert_eq!(
            put(route)
                .header(SCRATCH_UPLOAD_HEADER, first)
                .header(
                    SCRATCH_SHA256_HEADER,
                    cairn_core::internal::node_scratch::cas::digest(b"attempt 0")
                )
                .body("attempt 0")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
    }

    let (replacement, missing) = begin(&world.scratch_id, vec![copy]).await;
    assert!(missing.is_empty());
    let result: ScratchUploadResult = complete(&replacement)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(matches!(
        result,
        ScratchUploadResult::Applied { head_seq: 2, .. }
    ));
    assert_eq!(pins(&world.scratch_id).await, Some(0));
}

#[cfg(unix)]
#[tokio::test]
async fn a_legacy_upload_survives_manifest_cutover_and_merges_with_a_runner_put() {
    use cairn_codec::scratch_tree::SYMLINK_MODE;
    use cairn_common::executor_protocol::{
        ScratchBlob, ScratchChange, ScratchPath, ScratchUploadBegin, ScratchUploadComplete,
        ScratchUploadPlan, ScratchUploadResult,
    };
    use cairn_core_base::node_scratch::{merge::Tree, store};

    let world = world(None).await;
    let scratch = world.scratch().await;
    let repo = store::open(&world.orch.config_dir, &scratch.project_id, &scratch.id).unwrap();
    let secret = ScratchBlob {
        oid: store::write_blob(&repo, b"private executable").unwrap(),
        mode: 0o100755,
        size: 18,
        private: true,
    };
    let link = ScratchBlob {
        oid: store::write_blob(&repo, b"target").unwrap(),
        mode: SYMLINK_MODE,
        size: 6,
        private: false,
    };
    let raw = b"raw-\xff".to_vec();
    let tree = Tree::from([(raw.clone(), secret.clone()), (b"link".to_vec(), link)]);
    let commit = store::commit(&repo, &tree).unwrap();
    world.orch.db.local.execute(
        "UPDATE node_scratches SET head_commit=?2, head_seq=7, head_bytes=24, written_bytes=24 WHERE id=?1",
        (scratch.id.as_str(), commit.as_str()),
    ).await.unwrap();

    let db = &world.orch.db.local;
    db.execute(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
         VALUES('issue','p',1,'Migration','active',1,1)",
        (),
    )
    .await
    .unwrap();
    let addressed = owner::ScratchOwner {
        job_id: "job".into(),
        uri: scratch.owner_uri.clone(),
        project_id: scratch.project_id.clone(),
        issue_id: scratch.issue_id.clone(),
        thread_id: None,
    };
    assert_eq!(
        cairn_core::internal::node_scratch::snapshot::preview_file_size(
            &world.orch,
            db,
            &addressed,
            &raw,
            true
        )
        .await
        .unwrap(),
        18,
    );
    assert!(world.scratch().await.manifest_digest.is_none());
    assert!(store::store_path(&world.orch.config_dir, &scratch.project_id, &scratch.id).exists());

    let client = cairn_tls::client();
    let post = |route: &str| {
        client
            .post(format!("{}{route}", world.base_url))
            .bearer_auth(&world.a.token)
    };
    let request = ScratchUploadBegin {
        scratch_id: world.scratch_id.clone(),
        base_commit: Some(commit.clone()),
        changes: vec![ScratchChange {
            path: ScratchPath::from("copy"),
            base: None,
            new: Some(secret),
        }],
        writer: "wa".into(),
    };
    let begin: ScratchUploadPlan = post("/scratch/upload/begin")
        .json(&request)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let ScratchUploadPlan::Proceed { upload_id, missing } = begin else {
        panic!("expected legacy upload");
    };
    assert!(missing.is_empty());
    let migrated = world.scratch().await;
    assert_eq!(migrated.head_seq, 7);
    assert_eq!(migrated.head_commit.as_deref(), Some(commit.as_str()));
    assert!(migrated.manifest_digest.is_some());
    assert!(!store::store_path(&world.orch.config_dir, &scratch.project_id, &scratch.id).exists());
    let imported = cairn_core::internal::node_scratch::cas::load(&world.orch, &migrated)
        .await
        .unwrap();
    let private = imported.get(&raw).unwrap();
    assert!(private.private);
    assert_eq!(private.mode, 0o100755);
    assert_eq!(
        private.oid,
        cairn_core::internal::node_scratch::cas::digest(b"private executable")
    );
    let symlink = imported.get(b"link".as_slice()).unwrap();
    assert_eq!(symlink.mode, SYMLINK_MODE);
    assert_eq!(
        cairn_core::internal::node_scratch::cas::get_bytes(&world.orch, &symlink.oid, symlink.size)
            .await
            .unwrap()
            .as_ref(),
        b"target"
    );

    cairn_core::internal::node_scratch::put::put(
        &world.orch,
        &scratch.id,
        vec![cairn_core::internal::node_scratch::put::PutFile {
            path: "from-runner".into(),
            bytes: b"later".to_vec(),
        }],
        "runner",
    )
    .await
    .unwrap();
    let result: ScratchUploadResult = post("/scratch/upload/complete")
        .json(&ScratchUploadComplete { upload_id })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        matches!(result, ScratchUploadResult::Applied { head_seq: 9, .. }),
        "{result:?}"
    );
    let final_head = world.scratch().await;
    let final_tree = cairn_core::internal::node_scratch::cas::load(&world.orch, &final_head)
        .await
        .unwrap();
    assert_eq!(final_tree.get(b"copy".as_slice()), final_tree.get(&raw));
    assert!(final_tree.contains_key(b"from-runner".as_slice()));
}
