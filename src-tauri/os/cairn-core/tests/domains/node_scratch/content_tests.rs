use std::sync::Arc;
use std::time::Duration;

use cairn_common::executor_protocol::{
    scratch_manifest_digest, ScratchCasFetch, ScratchCasManifest, ScratchCasManifestRequest,
    SCRATCH_CAS_FETCH, SCRATCH_CAS_MANIFEST,
};
use cairn_core_base::node_scratch::plane::UPLOAD_TTL_MS;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::RowExt;

use super::test_sync_fixture::{world, World};
use cairn_core::buckets::gc;
use cairn_core::internal::node_scratch::cas;
use cairn_core::internal::node_scratch::put::{put, PutFile};
use cairn_core::internal::orchestrator::Orchestrator;

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

impl World {
    async fn put(&self, files: &[(&str, &[u8])]) {
        let files = files
            .iter()
            .map(|(path, bytes)| PutFile {
                path: (*path).into(),
                bytes: bytes.to_vec(),
            })
            .collect();
        put(&self.orch, &self.scratch_id, files, "runner")
            .await
            .unwrap();
    }

    async fn manifest(&self, token: &str, have_digest: Option<String>) -> ScratchCasManifest {
        cairn_tls::client()
            .post(format!("{}{SCRATCH_CAS_MANIFEST}", self.base_url))
            .bearer_auth(token)
            .json(&ScratchCasManifestRequest {
                scratch_id: self.scratch_id.clone(),
                have_digest,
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
    }

    async fn fetch(&self, token: &str, snapshot_id: &str, bytes: &[u8]) -> reqwest::Response {
        cairn_tls::client()
            .post(format!("{}{SCRATCH_CAS_FETCH}", self.base_url))
            .bearer_auth(token)
            .json(&ScratchCasFetch {
                scratch_id: self.scratch_id.clone(),
                snapshot_id: snapshot_id.into(),
                sha256: cas::digest(bytes),
            })
            .send()
            .await
            .unwrap()
    }

    async fn pins(&self) -> Vec<(String, String, i64)> {
        self.orch
            .db
            .local
            .query_all(
                "SELECT pin_id, sha256, expires_at FROM node_scratch_blob_pins
                  WHERE pin_id NOT LIKE 'stream:%' ORDER BY pin_id, sha256",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap()
    }

    async fn texts(&self, sql: &str) -> Vec<String> {
        self.orch
            .db
            .local
            .query_all(sql.to_owned(), (), |row| row.text(0))
            .await
            .unwrap()
    }

    async fn manifest_blob(&self) -> String {
        self.texts("SELECT manifest_blob_sha256 FROM node_scratches")
            .await
            .remove(0)
    }

    async fn collect(&self, at: i64) {
        let report = gc::pass(
            &self.orch.db.local,
            self.orch.buckets().unwrap().store(),
            &mut gc::GcState::default(),
            at,
        )
        .await;
        assert!(report.errors.is_empty(), "{report:?}");
    }

    async fn stored(&self, sha: &str) -> bool {
        let store = self.orch.buckets().unwrap().store().clone();
        let key = store.blob_key(sha).unwrap();
        let bytes = store.backend().get_bytes(&key).await.unwrap().is_some();
        let row = self
            .texts("SELECT sha256 FROM bucket_blobs")
            .await
            .iter()
            .any(|held| held == sha);
        assert_eq!(bytes, row, "inventory and bytes agree on {sha}");
        bytes
    }

    fn restarted(&self) -> Orchestrator {
        let orch = Orchestrator::builder(
            self.orch.db.clone(),
            Arc::new(TestServicesBuilder::new().build()),
            self.orch.config_dir.clone(),
            cairn_core::surface_testing::surface_ports(),
        )
        .bucket_store(self.orch.bucket_store.clone())
        .build();
        crate::common::unit_test_defaults(&orch);
        orch
    }
}

#[tokio::test]
async fn an_unchanged_head_is_leased_without_pin_rows() {
    let world = world(None).await;
    world.put(&[("a", b"one"), ("b", b"two")]).await;
    let first = world.manifest(&world.a.token, None).await;
    for token in [&world.a.token, &world.b.token] {
        for have in [None, Some(first.manifest_digest.clone())] {
            let again = world.manifest(token, have.clone()).await;
            assert_eq!(again.entries.is_none(), have.is_some());
        }
    }
    assert!(world.pins().await.is_empty());
    let response = world
        .fetch(&world.a.token, &first.snapshot_id, b"one")
        .await;
    assert_eq!(response.bytes().await.unwrap().as_ref(), b"one");
}

#[tokio::test]
async fn advancing_one_file_pins_only_its_old_digest_until_the_snapshot_ends() {
    for expire in [false, true] {
        let world = world(None).await;
        let names: Vec<String> = (0..20).map(|n| format!("file-{n}")).collect();
        let files: Vec<_> = names
            .iter()
            .map(|name| (name.as_str(), name.as_bytes()))
            .collect();
        world.put(&files).await;
        let held = world.manifest(&world.b.token, None).await;
        let old = cas::digest(b"file-0");

        world.put(&[("file-0", b"changed")]).await;
        let pins = world.pins().await;
        assert_eq!(pins.len(), 1, "{pins:?}");
        assert_eq!((&pins[0].0, &pins[0].1), (&held.snapshot_id, &old));
        let mut expected: Vec<String> = names[1..]
            .iter()
            .map(|name| cas::digest(name.as_bytes()))
            .chain([cas::digest(b"changed")])
            .collect();
        expected.sort();
        assert_eq!(
            world
                .texts("SELECT sha256 FROM node_scratch_blob_refs ORDER BY sha256")
                .await,
            expected
        );

        world.collect(now()).await;
        assert!(world.stored(&old).await);
        for bytes in [b"file-0".as_slice(), b"file-1"] {
            let response = world
                .fetch(&world.b.token, &held.snapshot_id, bytes)
                .await
                .error_for_status()
                .unwrap();
            assert_eq!(response.bytes().await.unwrap().as_ref(), bytes);
        }
        wait_for_streams(&world).await;

        let at = if expire {
            now() + UPLOAD_TTL_MS + 1
        } else {
            world.manifest(&world.b.token, None).await;
            world.put(&[("file-0", b"changed again")]).await;
            world.manifest(&world.b.token, None).await;
            assert!(world.pins().await.iter().all(|(_, sha, _)| *sha != old));
            now()
        };
        world.collect(at).await;
        assert!(!world.stored(&old).await, "expire={expire}");
        assert!(world.stored(&cas::digest(b"file-1")).await);
    }
}

#[tokio::test]
async fn a_snapshot_renewed_after_its_head_returns_outlives_its_first_lease() {
    let world = world(None).await;
    world.put(&[("a", b"one")]).await;
    let held = world.manifest(&world.b.token, None).await;
    world.put(&[("a", b"two")]).await;
    let first = world.pins().await;
    world.put(&[("a", b"one")]).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let renewed = world.manifest(&world.b.token, None).await;
    assert_eq!(renewed.snapshot_id, held.snapshot_id);
    world.put(&[("a", b"three")]).await;

    let second = world.pins().await;
    assert_eq!((first.len(), second.len()), (1, 1));
    assert_eq!(second[0].0, held.snapshot_id);
    assert!(second[0].2 > first[0].2);
    world.collect(first[0].2 + 1).await;
    assert!(world.stored(&cas::digest(b"one")).await);
}

#[tokio::test]
async fn a_publication_that_loses_the_head_changes_no_protection() {
    let world = world(None).await;
    world.put(&[("a", b"one"), ("b", b"two")]).await;
    world.manifest(&world.b.token, None).await;
    let refs = "SELECT sha256 FROM node_scratch_blob_refs ORDER BY sha256";
    let blobs = "SELECT sha256 FROM bucket_blobs ORDER BY sha256";
    world.collect(now()).await;
    let before = (world.texts(refs).await, world.texts(blobs).await);

    let mut stale = world.scratch().await;
    let head = cas::load(&world.orch, &stale).await.unwrap();
    let mut next = head.as_ref().clone();
    next.remove(b"a".as_slice());
    stale.head_seq += 1;
    let error = cas::publish(&world.orch, &stale, &head, Arc::new(next), "runner", 0)
        .await
        .unwrap_err();
    assert!(error.contains("scratch head moved"), "{error}");
    assert!(world.pins().await.is_empty());
    world.collect(now()).await;
    assert_eq!(before, (world.texts(refs).await, world.texts(blobs).await));
}

#[tokio::test]
async fn manifests_live_in_the_blob_store_and_replace_inline_rows() {
    let world = world(None).await;
    let inline = "SELECT entries_json FROM node_scratch_manifests";
    world.put(&[("a", b"one"), ("b", b"two")]).await;
    let first = world.manifest_blob().await;
    assert!(world.texts(inline).await.is_empty());
    let scratch = world.scratch().await;
    let tree = cas::load(&world.orch, &scratch).await.unwrap();
    let entries = cas::entries(&tree);
    assert_eq!(
        scratch.manifest_digest,
        Some(scratch_manifest_digest(&entries).unwrap())
    );
    assert_eq!(cas::load(&world.restarted(), &scratch).await.unwrap(), tree);

    world
        .orch
        .db
        .local
        .execute(
            "INSERT INTO node_scratch_manifests(scratch_id,entries_json) VALUES(?1,?2)",
            (
                world.scratch_id.as_str(),
                serde_json::to_string(&entries).unwrap(),
            ),
        )
        .await
        .unwrap();
    world
        .orch
        .db
        .local
        .execute("UPDATE node_scratches SET manifest_blob_sha256=NULL", ())
        .await
        .unwrap();
    assert_eq!(cas::load(&world.restarted(), &scratch).await.unwrap(), tree);

    world.put(&[("a", b"changed")]).await;
    assert!(world.texts(inline).await.is_empty());
    let second = world.manifest_blob().await;
    world.collect(now()).await;
    assert!(!world.stored(&first).await, "superseded");
    assert!(world.stored(&second).await, "live");

    let scratch = world.scratch().await;
    cairn_core::internal::node_scratch::lifecycle::close_scratch(&world.orch, &scratch).await;
    world.collect(now()).await;
    assert!(!world.stored(&second).await, "closed");
}

#[tokio::test]
async fn a_warm_head_needs_no_backend_read() {
    let world = world(None).await;
    world.put(&[("a", b"one")]).await;
    let scratch = world.scratch().await;
    let store = world.orch.buckets().unwrap().store().clone();
    let key = store.blob_key(&world.manifest_blob().await).unwrap();
    store.backend().delete(&key).await.unwrap();
    assert_eq!(cas::load(&world.orch, &scratch).await.unwrap().len(), 1);
    assert!(cas::load(&world.restarted(), &scratch).await.is_err());
}

#[tokio::test]
async fn a_stream_admitted_before_close_finishes_and_then_releases_its_blob() {
    let world = world(None).await;
    let bytes = vec![7u8; 32 * 1024 * 1024];
    world.put(&[("large", &bytes)]).await;
    let held = world.manifest(&world.b.token, None).await;
    let response = world
        .fetch(&world.b.token, &held.snapshot_id, &bytes)
        .await
        .error_for_status()
        .unwrap();

    let scratch = world.scratch().await;
    cairn_core::internal::node_scratch::lifecycle::close_scratch(&world.orch, &scratch).await;
    world.collect(now()).await;
    assert!(world.stored(&cas::digest(&bytes)).await);
    assert!(response.bytes().await.unwrap() == bytes);

    wait_for_streams(&world).await;
    world.collect(now()).await;
    assert!(!world.stored(&cas::digest(&bytes)).await);
}

async fn wait_for_streams(world: &World) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !world
            .texts("SELECT pin_id FROM node_scratch_blob_pins WHERE pin_id LIKE 'stream:%'")
            .await
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a finished stream releases its pin");
}
