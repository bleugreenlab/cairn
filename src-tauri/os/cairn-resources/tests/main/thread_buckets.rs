use std::collections::HashMap;
use std::sync::Arc;

use cairn_buckets::BucketBlobStore;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::issues::status::{update_status, ResolutionActor};
use cairn_core::models::{
    AgentSnapshot, ExecutionSnapshot, Fence, RecipeSnapshot, RecipeTrigger, TriggerContext,
    TriggerType,
};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use serde_json::{json, Value};
use sha2::Digest;

use crate::callback_fixtures::{change_resource_as_run, read_resource, read_resource_as_run};
use crate::common;

const PROJECT: &str = "bkt";
const OWNER: &str = "bucket-owner";
const STRANGER: &str = "bucket-stranger";
const CHILD: &str = "run-child";

const SEED: &str = "
    INSERT INTO buckets(id, project_id, thread_id, name, max_bytes, retention_policy_json, sensitivity,
        created_by_principal_json, created_by_appearance_json, approved_request_id, created_at)
      VALUES ('b-data', 'project-bkt', 'thread-bucket-owner', 'data', 1000000,
              '{\"supersededBlobRetentionDays\":1}', 'internal', '{}', '{}', 'request', 1),
             ('b-mirror', 'project-bkt', 'thread-bucket-owner', 'mirror', 1000000,
              '{\"supersededBlobRetentionDays\":1}', 'internal', '{}', '{}', 'request', 1);
    INSERT INTO issues(id, project_id, number, title, status, attention, parent_thread_id, created_at, updated_at)
      VALUES ('i-1', 'project-bkt', 1, 'Child', 'active', 'none', 'thread-bucket-owner', 1, 1);
    INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
      VALUES ('exec-1', 'build', 'i-1', 'project-bkt', 'running', 1, 1);
    INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, uri_segment, created_at, updated_at)
      VALUES ('job-child', 'exec-1', 'i-1', 'project-bkt', 'builder', 'running', 'builder', 1, 1);
    INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
      VALUES ('run-child', 'i-1', 'project-bkt', 'job-child', 'live', 1, 1);
    INSERT INTO executions(id, recipe_id, project_id, status, started_at, seq)
      SELECT 'exec-' || id, 'thread', project_id, 'running', 1, 2 FROM jobs WHERE execution_id IS NULL;
    UPDATE jobs SET agent_config_id = 'agent-1', execution_id = COALESCE(execution_id, 'exec-' || id);
    UPDATE jobs SET agent_config_id = 'agent-deny' WHERE id = 'job-bucket-stranger';
";

fn snapshot() -> String {
    let agent = AgentSnapshot {
        read_only: None,
        edited_keys: Default::default(),
        id: "agent-1".to_string(),
        name: "Agent".to_string(),
        description: String::new(),
        prompt: String::new(),
        models: Vec::new(),
        selection: None,
        provider_account: None,
        model: None,
        skills: None,
        fence: None,
        network: None,
        allowed_mcp_servers: None,
        sandbox: None,
        on_escape: None,
        resolved_backend: None,
        extras: None,
        seed_budget_tokens: None,
        seed_eras: None,
    };
    let deny = AgentSnapshot {
        read_only: None,
        id: "agent-deny".to_string(),
        fence: Some(Fence::Deny),
        network: None,
        allowed_mcp_servers: None,
        ..agent.clone()
    };
    ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "recipe".to_string(),
            name: "Buckets".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: Vec::new(),
            edges: Vec::new(),
        },
        HashMap::from([
            ("agent-1".to_string(), agent),
            ("agent-deny".to_string(), deny),
        ]),
        HashMap::new(),
        TriggerContext {
            issue_id: None,
            project_id: "project-bkt".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap()
}

struct Fixture {
    _temp: tempfile::TempDir,
    db: Arc<LocalDb>,
    orch: Orchestrator,
}

async fn fixture() -> Fixture {
    fixture_over(None).await
}

async fn fixture_over(s3: Option<&url::Url>) -> Fixture {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let project_id = common::insert_project_with_repo(&db, PROJECT, &repo).await;
    common::seed_authenticated_thread_run(&db, &project_id, "devops", OWNER).await;
    common::seed_authenticated_thread_run(&db, &project_id, "other", STRANGER).await;
    db.execute_script(SEED).await.unwrap();
    db.execute(
        "UPDATE executions SET snapshot = ?1",
        vec![cairn_db::turso::Value::Text(snapshot())],
    )
    .await
    .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let store = match s3 {
        Some(endpoint) => cairn_core::bucket_testing::s3_store(&db, endpoint).await,
        None => BucketBlobStore::local(&temp.path().join("home")),
    };
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        temp.path().join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .bucket_store(Some(Arc::new(store)))
    .boot_at(0)
    .build();
    Fixture {
        _temp: temp,
        db,
        orch,
    }
}

fn bucket(path: &str) -> String {
    format!("cairn://p/{PROJECT}/t/devops/buckets/{path}")
}

async fn write(fixture: &Fixture, run: &str, target: &str, mode: &str, payload: Value) -> Value {
    let rendered = change_resource_as_run(
        &fixture.orch,
        json!([{ "target": target, "mode": mode, "payload": payload }]),
        Some(run),
    )
    .await;
    serde_json::from_str(&rendered)
        .unwrap_or_else(|error| panic!("{run} {mode} {target}: {error}: {rendered}"))
}

fn applied(report: &Value) -> &Value {
    let item = &report["applied"][0];
    assert!(item.is_object(), "not applied: {report}");
    item
}

fn refused(report: &Value) -> String {
    report["failures"][0]["error"]
        .as_str()
        .unwrap_or_else(|| panic!("not refused: {report}"))
        .to_string()
}

async fn bindings(fixture: &Fixture, path: &str) -> i64 {
    fixture
        .db
        .query_opt_i64(
            "SELECT count(*) FROM bucket_objects WHERE path = ?1 AND kind = 'binding'",
            vec![cairn_db::turso::Value::Text(path.to_string())],
        )
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn scratch_promotion_binds_authorized_bytes_without_backend_transfer() {
    use cairn_buckets::testing::MockS3;
    use cairn_common::executor_protocol::{scratch_manifest_digest, ScratchCasEntry, ScratchPath};
    use cairn_common::identity::{Address, AppearanceSnapshot, AppearanceTransport, PrincipalRef};
    use cairn_core::bucket_testing::supply_s3_slot;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core_base::jj;

    const ACCESS: &str = "AKIDPROMOTIONFIXTURE";
    const SECRET: &str = "scratch-promotion-fixture-key";
    let s3 = MockS3::start_with_secret(SECRET).await;
    let fixture = fixture_over(Some(s3.endpoint())).await;
    supply_s3_slot(
        &fixture.orch,
        &McpCallbackRequest {
            run_id: Some(OWNER.into()),
            ..Default::default()
        },
        s3.endpoint(),
        ACCESS,
        SECRET,
    )
    .await;

    let repo = fixture._temp.path().join("repo");
    let config = fixture._temp.path().join("config");
    let commit = crate::node_scratch_acceptance_fixtures::init_repo(&repo, None);
    let store = jj::project_store_dir(&config, &repo);
    let env = jj::environment_with_binary(common::pinned_jj_bin().to_string_lossy(), &config);
    jj::ensure_project_store(&env, &store, &repo).unwrap();
    fixture
        .db
        .execute(
            "UPDATE jobs SET branch = ?1 WHERE id = 'job-child'",
            (commit.clone(),),
        )
        .await
        .unwrap();

    let target = bucket("mirror/runs/result.txt");
    let source = "cairn:~/scratch/result.txt";
    let explicit_source = format!("cairn://p/{PROJECT}/1/1/builder/scratch/result.txt");
    let bytes = "scratch result";
    let digest = format!("{:x}", sha2::Sha256::digest(bytes));
    applied(&write(&fixture, CHILD, source, "create", json!({"content": bytes})).await);
    applied(
        &write(
            &fixture,
            OWNER,
            &format!("cairn://p/{PROJECT}/1"),
            "patch",
            json!({"buckets": [{"uri": bucket("mirror/runs"), "mode": "append"}]}),
        )
        .await,
    );

    let owner = format!("cairn://p/{PROJECT}/1/1/builder");
    let scratch_id = fixture
        .db
        .query_opt_text(
            "SELECT id FROM node_scratches WHERE owner_uri = ?1",
            (owner.clone(),),
        )
        .await
        .unwrap()
        .unwrap();
    let public = ScratchCasEntry {
        path: ScratchPath(b"result.txt".to_vec()),
        sha256: digest.clone(),
        size: bytes.len() as u64,
        mode: 0o100644,
        private: false,
        is_symlink: false,
    };
    let entries = [
        public.clone(),
        ScratchCasEntry {
            path: ScratchPath(b"private.txt".to_vec()),
            private: true,
            ..public.clone()
        },
        ScratchCasEntry {
            path: ScratchPath(b"link.txt".to_vec()),
            mode: 0o120000,
            is_symlink: true,
            ..public
        },
    ];
    let manifest = serde_json::to_string(&entries).unwrap();
    let manifest_digest = scratch_manifest_digest(&entries).unwrap();
    fixture
        .db
        .execute(
            "INSERT INTO node_scratch_manifests(entries_json, scratch_id) VALUES(?1, ?2)",
            (manifest, scratch_id.clone()),
        )
        .await
        .unwrap();
    fixture.db.execute(
        "UPDATE node_scratches SET manifest_digest = ?1, manifest_blob_sha256 = NULL, head_bytes = 3 * head_bytes WHERE id = ?2",
        (manifest_digest, scratch_id),
    ).await.unwrap();

    s3.clear_requests();
    for (path, reason) in [
        ("private.txt", "private (0600)"),
        ("link.txt", "symlink"),
        ("missing.txt", "existing scratch file"),
    ] {
        let report = write(
            &fixture,
            OWNER,
            &target,
            "create",
            json!({"from": format!("{owner}/scratch/{path}")}),
        )
        .await;
        assert!(refused(&report).contains(reason), "{report}");
        assert_eq!(bindings(&fixture, "runs/result.txt").await, 0);
    }
    let preview = cairn_mcp::handlers::write::handle_write(
        &fixture.orch,
        &McpCallbackRequest {
            run_id: Some(CHILD.into()),
            tool: "write".into(),
            payload: json!({"preview": true, "changes": [
                {"target": target, "mode": "create", "payload": {"from": source}}
            ]}),
            ..Default::default()
        },
    )
    .await;
    assert!(preview.contains("Would promote"), "{preview}");
    assert_eq!(bindings(&fixture, "runs/result.txt").await, 0);
    assert!(s3.requests().is_empty(), "{:?}", s3.requests());

    for extra in [
        json!({"from": source, "content": bytes}),
        json!({"from": source, "upload": {"sha256": digest, "size": bytes.len()}}),
        json!({"from": source, "encoding": "utf8"}),
    ] {
        assert!(refused(&write(&fixture, CHILD, &target, "create", extra).await).contains("from"));
    }
    let stranger = write(
        &fixture,
        STRANGER,
        &target,
        "create",
        json!({"from": explicit_source}),
    )
    .await;
    assert!(!stranger.to_string().contains("objectId"), "{stranger}");
    assert_eq!(bindings(&fixture, "runs/result.txt").await, 0);

    fixture
        .db
        .execute("UPDATE buckets SET max_bytes = 1 WHERE id = 'b-mirror'", ())
        .await
        .unwrap();
    let over_quota =
        refused(&write(&fixture, CHILD, &target, "create", json!({"from": source})).await);
    assert!(
        over_quota.contains("binding") && over_quota.contains("bytes"),
        "{over_quota}"
    );
    assert_eq!(bindings(&fixture, "runs/result.txt").await, 0);
    fixture
        .db
        .execute(
            "UPDATE buckets SET max_bytes = ?1 WHERE id = 'b-mirror'",
            (bytes.len() as i64,),
        )
        .await
        .unwrap();

    let result = write(
        &fixture,
        CHILD,
        &target,
        "create",
        json!({"from": "cairn:~/scratch/private.txt", "contentType": "text/plain"}),
    )
    .await;
    let data = &applied(&result)["data"];
    assert_eq!(data["path"], "runs/result.txt");
    assert_eq!(data["size"], bytes.len());
    assert_eq!(data["sha256"], digest);
    let object_id = data["objectId"].as_str().unwrap();
    let (run, issue, sha, principal, appearance, media_type, upload_mode) = fixture.db.query_opt(
        "SELECT run_id, issue_uri, commit_sha, creator_principal_json, creator_appearance_json,
                bucket_objects.content_type, upload_mode FROM bucket_objects JOIN bucket_uploads ON upload_id = bucket_uploads.id
         WHERE bucket_objects.id = ?1",
        (object_id.to_owned(),),
        |row| {
            use cairn_core_base::storage::RowExt;
            Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?, row.text(4)?, row.text(5)?, row.text(6)?))
        },
    ).await.unwrap().unwrap();
    assert_eq!(run, CHILD);
    assert_eq!(issue, format!("cairn://p/{PROJECT}/1"));
    assert_eq!(sha, commit);
    let principal: PrincipalRef = serde_json::from_str(&principal).unwrap();
    let appearance: AppearanceSnapshot = serde_json::from_str(&appearance).unwrap();
    assert_eq!(
        principal,
        PrincipalRef::Agent {
            node: owner.clone(),
            run_id: Some(CHILD.into()),
        }
    );
    assert_eq!(appearance.principal(), &principal);
    assert_eq!(
        appearance.evidence().transport,
        AppearanceTransport::ResourcePatch
    );
    assert_eq!(
        appearance.evidence().address,
        Address::Resource { node: owner }
    );
    assert_eq!(media_type, "text/plain");
    assert_eq!(upload_mode, "already_present");

    let replace = write(
        &fixture,
        OWNER,
        &target,
        "replace",
        json!({"from": explicit_source}),
    )
    .await;
    assert_ne!(applied(&replace)["data"]["objectId"], object_id);
    assert_eq!(bindings(&fixture, "runs/result.txt").await, 2);
    let requests = s3.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert!(
        requests
            .iter()
            .all(|(method, key)| method == "HEAD" && key.ends_with(&digest)),
        "{requests:?}"
    );
    let body = read_resource_as_run(&fixture.orch, &target, Some(OWNER)).await;
    assert!(body.starts_with(bytes), "{body}");

    fixture
        .db
        .execute("UPDATE issues SET status = 'closed' WHERE id = 'i-1'", ())
        .await
        .unwrap();
    let closed = write(
        &fixture,
        OWNER,
        &target,
        "replace",
        json!({"from": explicit_source}),
    )
    .await;
    assert!(refused(&closed).contains("closed"), "{closed}");
    assert_eq!(bindings(&fixture, "runs/result.txt").await, 2);
}

async fn read_batch(
    fixture: &Fixture,
    run: &str,
    paths: &[String],
) -> (cairn_common::read::ReadBatchEnvelope, Vec<Option<String>>) {
    let envelope = cairn_mcp::handlers::read::batch::testing::read_batch_envelope_for_run(
        &fixture.orch,
        json!(paths),
        Some(run),
    )
    .await;
    let lifted = cairn_session::runs::read_tokens::read_segment_tokens(
        &envelope.text,
        paths,
        &cairn_session::token_meters::CLAUDE_TOKEN_METER,
    )
    .into_iter()
    .map(|segment| segment.image_uri)
    .collect();
    (envelope, lifted)
}

fn base64_payload(bytes: &[u8]) -> Value {
    use base64::Engine as _;
    json!({
        "content": base64::engine::general_purpose::STANDARD.encode(bytes),
        "encoding": "base64",
    })
}

async fn stored_attachments(fixture: &Fixture) -> i64 {
    fixture
        .db
        .query_opt_i64("SELECT count(*) FROM attachments", ())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn image_reads_become_durable_references_in_the_readers_scope() {
    let fixture = fixture().await;
    let formats: [(&str, &[u8]); 4] = [
        ("a.png", b"\x89PNG\r\n\x1a\nfixture"),
        ("b.jpg", b"\xff\xd8\xfffixture"),
        (
            "c.gif",
            b"GIF89a\x01\0\x01\0\x80\0\0\0\0\0\xff\xff\xff,\0\0\0\0\x01\0\x01\0\0\x02\x02D\x01\0;",
        ),
        ("d.webp", b"RIFF\x00\x00\x00\x00WEBPfixture"),
    ];
    let in_bucket = bucket("data/plot");
    applied(
        &write(
            &fixture,
            OWNER,
            &in_bucket,
            "create",
            base64_payload(formats[0].1),
        )
        .await,
    );
    applied(
        &write(
            &fixture,
            OWNER,
            &format!("cairn://p/{PROJECT}/1"),
            "patch",
            json!({ "buckets": [{ "uri": bucket("data"), "mode": "ro" }] }),
        )
        .await,
    );

    for (run, scope) in [(CHILD, "1"), (OWNER, "t/devops")] {
        let mut paths = Vec::new();
        for (name, bytes) in formats {
            let path = format!("cairn:~/scratch/{name}");
            applied(&write(&fixture, run, &path, "create", base64_payload(bytes)).await);
            paths.push(path);
        }
        paths.push(in_bucket.clone());

        let prefix = format!("cairn://p/{PROJECT}/{scope}/images/");
        let (_, single) = read_batch(&fixture, run, &paths[..1]).await;
        assert_eq!(single, [Some(format!("{prefix}1"))]);

        let (envelope, lifted) = read_batch(&fixture, run, &paths).await;
        let expected: Vec<_> = (2..=6).map(|n| Some(format!("{prefix}{n}"))).collect();
        assert_eq!(lifted, expected, "{}", envelope.text);
        let blocks: Vec<_> = envelope
            .images
            .iter()
            .map(|image| image.uri.clone())
            .collect();
        assert_eq!(blocks, expected);
        assert!(envelope.images.iter().all(|image| !image.data.is_empty()));

        let stored = stored_attachments(&fixture).await;
        let image = format!("{prefix}1");
        let attachment = format!("cairn://p/{PROJECT}/{scope}/attachments/1");
        let (_, again) = read_batch(&fixture, run, &[attachment, image.clone()]).await;
        assert_eq!(again, [Some(image.clone()), Some(image)]);
        assert_eq!(stored_attachments(&fixture).await, stored);
    }
}

#[tokio::test]
async fn a_bucket_object_is_an_image_only_when_its_bytes_are() {
    let fixture = fixture().await;
    fixture
        .db
        .execute("UPDATE buckets SET max_bytes = 100000000", ())
        .await
        .unwrap();
    let png = b"\x89PNG\r\n\x1a\nfixture";
    let mut oversized = png.to_vec();
    oversized.resize((4 << 20) + 1, 0);
    let objects: [(&str, &[u8], Option<&str>); 7] = [
        ("unlabelled", png, None),
        ("labelled", png, Some("image/png")),
        ("octets", png, Some("application/octet-stream")),
        ("mislabelled", b"\0\xff", Some("image/png")),
        ("oversized", &oversized, Some("image/png")),
        ("notes", b"zebra\nneedle\nyak\n", None),
        ("signature", b"GIF89a zebra\nneedle\n", None),
    ];
    for (name, bytes, content_type) in objects {
        let mut payload = base64_payload(bytes);
        if let Some(content_type) = content_type {
            payload["contentType"] = json!(content_type);
        }
        let target = bucket(&format!("data/{name}"));
        applied(&write(&fixture, OWNER, &target, "create", payload).await);
    }
    let read = |path: &str| {
        let paths = [bucket(&format!("data/{path}"))];
        let fixture = &fixture;
        async move { read_batch(fixture, OWNER, &paths).await }
    };

    for name in ["unlabelled", "labelled", "octets"] {
        let (envelope, lifted) = read(name).await;
        assert_eq!(envelope.images.len(), 1, "{name}: {}", envelope.text);
        assert!(lifted[0].is_some(), "{name}: {}", envelope.text);
    }
    for name in ["mislabelled", "oversized"] {
        let (envelope, _) = read(name).await;
        assert!(envelope.images.is_empty(), "{name}");
        assert!(
            envelope.text.contains("cairn bucket get"),
            "{name}: {}",
            envelope.text
        );
    }
    let (history, _) = read("unlabelled?history").await;
    assert!(history.images.is_empty() && history.text.contains("History of"));
    let (refused, _) = read("unlabelled?grep=x").await;
    assert!(refused.images.is_empty() && refused.text.contains("bucket image"));
    let (signature, _) = read("signature").await;
    assert!(signature.images.is_empty() && signature.text.contains("GIF89a zebra"));
    for query in [
        "notes?grep=needle",
        "notes?offset=1&limit=1",
        "signature?grep=needle",
    ] {
        let (notes, _) = read(query).await;
        assert!(
            notes.text.contains("needle") && !notes.text.contains("zebra"),
            "{query}: {}",
            notes.text
        );
    }
}

const COLOURED_LOG: &str =
    "\u{1b}[32mzebra\u{1b}[0m\n\u{1b}[31mFA\u{1b}[1mIL\u{1b}[0m needle\nyak\n";

fn utf16le(text: &str) -> Vec<u8> {
    std::iter::once(0xFEFF)
        .chain(text.encode_utf16())
        .flat_map(u16::to_le_bytes)
        .collect()
}

async fn assert_text_files_read_as_text(fixture: &Fixture, run: &str, root: &str) {
    let read = |path: &str| {
        let paths = [format!("{root}/{path}")];
        async move { read_batch(fixture, run, &paths).await.0.text }
    };
    for log in ["full.log", "octets.log", "wide.log"] {
        let whole = read(log).await;
        assert!(
            whole.contains("zebra") && whole.contains("FAIL needle") && whole.contains("yak"),
            "{log}: {whole}"
        );
        for query in ["grep=FAIL", "offset=1&limit=1"] {
            let shown = read(&format!("{log}?{query}")).await;
            assert!(
                shown.contains("FAIL needle") && !shown.contains("zebra") && !shown.contains("yak"),
                "{log}?{query}: {shown}"
            );
            assert!(
                shown.contains("stored bytes differ"),
                "{log}?{query}: {shown}"
            );
            assert!(!shown.contains('\u{1b}'), "{log}?{query}: {shown:?}");
        }
        assert!(whole.contains("stored bytes differ"), "{log}: {whole}");
        assert!(!whole.contains('\u{1b}'), "{log}: {whole:?}");
    }
    let plain = read("plain.log").await;
    assert!(
        plain.contains("FAIL needle") && !plain.contains("stored bytes differ"),
        "{plain}"
    );
    for (path, reason) in [
        ("zero.log", "zero byte"),
        ("latin1.log", "not UTF-8: first invalid byte at offset 3"),
    ] {
        let described = read(path).await;
        assert!(described.contains(reason), "{path}: {described}");
        assert!(!described.contains("needle"), "{path}: {described}");
    }
}

fn text_files() -> Vec<(&'static str, Vec<u8>, Option<&'static str>)> {
    vec![
        ("full.log", COLOURED_LOG.into(), None),
        (
            "octets.log",
            COLOURED_LOG.into(),
            Some("application/octet-stream"),
        ),
        ("wide.log", utf16le(COLOURED_LOG), None),
        ("plain.log", b"zebra\nFAIL needle\n".to_vec(), None),
        ("zero.log", b"needle\0\n".to_vec(), Some("text/plain")),
        (
            "latin1.log",
            b"caf\xe9 needle\n".to_vec(),
            Some("text/plain"),
        ),
    ]
}

#[tokio::test]
async fn a_bucket_log_with_colour_codes_reads_as_text() {
    let fixture = fixture().await;
    for (name, bytes, content_type) in text_files() {
        let mut payload = base64_payload(&bytes);
        if let Some(content_type) = content_type {
            payload["contentType"] = json!(content_type);
        }
        applied(
            &write(
                &fixture,
                OWNER,
                &bucket(&format!("data/{name}")),
                "create",
                payload,
            )
            .await,
        );
    }
    assert_text_files_read_as_text(&fixture, OWNER, &bucket("data")).await;
}

#[tokio::test]
async fn a_scratch_log_with_colour_codes_reads_as_text_and_keeps_its_bytes() {
    let fixture = fixture().await;
    let root = format!("cairn://p/{PROJECT}/1/1/builder/scratch");
    for (name, bytes, _) in text_files() {
        applied(
            &write(
                &fixture,
                CHILD,
                &format!("{root}/{name}"),
                "create",
                base64_payload(&bytes),
            )
            .await,
        );
    }
    let head = || async {
        fixture
            .db
            .query_opt_text("SELECT manifest_digest FROM node_scratches", ())
            .await
            .unwrap()
            .unwrap()
    };
    let stored = head().await;
    assert_text_files_read_as_text(&fixture, CHILD, &root).await;

    let log = format!("{root}/full.log");
    let copied = json!({"old_string": "FAIL needle", "new_string": "ok"});
    refused(&write(&fixture, CHILD, &log, "patch", copied).await);
    assert_eq!(head().await, stored);

    let exact = json!({"old_string": COLOURED_LOG, "new_string": "ok"});
    applied(&write(&fixture, CHILD, &log, "patch", exact).await);
    assert_ne!(head().await, stored);
}

#[tokio::test]
async fn a_thread_hands_its_child_issue_exactly_what_it_attached() {
    let fixture = fixture().await;
    let train = bucket("data/train.jsonl");

    let wrote = applied(
        &write(
            &fixture,
            OWNER,
            &train,
            "create",
            json!({ "content": "row-1\n" }),
        )
        .await,
    )["summary"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        wrote.starts_with(&format!("Wrote {train}: 6 bytes")),
        "{wrote}"
    );
    let owned = read_resource_as_run(&fixture.orch, &train, Some(OWNER)).await;
    assert!(owned.starts_with("row-1\n"), "{owned}");
    let listing = read_resource_as_run(&fixture.orch, bucket("data"), Some(OWNER)).await;
    assert!(listing.contains("`train.jsonl`"), "{listing}");

    let before = read_resource_as_run(&fixture.orch, &train, Some(CHILD)).await;
    assert!(!before.contains("row-1"), "{before}");
    assert!(before.contains("attach it to your issue"), "{before}");

    applied(
        &write(
            &fixture,
            OWNER,
            &format!("cairn://p/{PROJECT}/1"),
            "patch",
            json!({ "buckets": [
                { "uri": bucket("data"), "mode": "ro" },
                { "uri": bucket("mirror/runs"), "mode": "append" },
            ] }),
        )
        .await,
    );
    let issue = read_resource(&fixture.orch, format!("cairn://p/{PROJECT}/1")).await;
    let section = &issue[issue
        .find("## Attached buckets")
        .unwrap_or_else(|| panic!("no attached buckets: {issue}"))..];
    assert!(
        section.contains(&format!("`{}`: ro", bucket("data"))),
        "{section}"
    );
    assert!(
        section.contains(&format!("`{}`: append", bucket("mirror/runs"))),
        "{section}"
    );

    let attached = read_resource_as_run(&fixture.orch, &train, Some(CHILD)).await;
    assert!(attached.starts_with("row-1\n"), "{attached}");
    let result = bucket("mirror/runs/r1.json");
    applied(
        &write(
            &fixture,
            CHILD,
            &result,
            "create",
            json!({ "content": "{}" }),
        )
        .await,
    );
    let runs = read_resource_as_run(&fixture.orch, bucket("mirror/runs"), Some(OWNER)).await;
    assert!(
        runs.contains(&format!("cairn://p/{PROJECT}/1")),
        "bound by the child's issue: {runs}"
    );
    let unread = read_resource_as_run(&fixture.orch, bucket("mirror/runs"), Some(CHILD)).await;
    assert!(unread.contains("attach it to your issue"), "{unread}");
    let beside = read_resource_as_run(&fixture.orch, bucket("mirror"), Some(CHILD)).await;
    assert!(beside.contains("attach it to your issue"), "{beside}");

    let bytes = b"0123456789";
    let lease = write(
        &fixture,
        CHILD,
        &bucket("mirror/runs/big.bin"),
        "create",
        json!({ "upload": {
            "sha256": format!("{:x}", sha2::Sha256::digest(bytes)),
            "size": bytes.len(),
        } }),
    )
    .await;
    let descriptor = &applied(&lease)["data"];
    assert_eq!(descriptor["transfer"]["kind"], "local", "{lease}");
    assert_eq!(descriptor["transfer"]["method"], "PUT", "{lease}");
    let upload_id = descriptor["uploadId"].as_str().unwrap().to_string();
    let token = descriptor["transfer"]["headers"]["authorization"]
        .as_str()
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_else(|| panic!("no bearer ticket: {lease}"))
        .to_string();
    let service = fixture.orch.buckets().unwrap();
    assert!(service.redeem_ticket(&token, &upload_id, "PUT").is_some());
    assert!(service.redeem_ticket(&token, &upload_id, "PUT").is_none());
    let commit = refused(
        &write(
            &fixture,
            CHILD,
            &bucket("mirror/runs/big.bin"),
            "patch",
            json!({ "commit": upload_id }),
        )
        .await,
    );
    assert!(!commit.is_empty());
    assert_eq!(bindings(&fixture, "runs/big.bin").await, 0);

    let stranger = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        change_resource_as_run(
            &fixture.orch,
            json!([{ "target": bucket("data/x"), "mode": "create", "payload": { "content": "x" } }]),
            Some(STRANGER),
        ),
    )
    .await
    .expect("a stranger's write answers rather than waiting");
    assert!(!stranger.contains("Wrote "), "{stranger}");
    assert_eq!(bindings(&fixture, "x").await, 0);

    update_status(&fixture.orch, "i-1", "closed", ResolutionActor::User)
        .await
        .unwrap_or_else(|error| panic!("{error:?}"));
    let after = read_resource_as_run(&fixture.orch, &train, Some(CHILD)).await;
    assert!(!after.contains("row-1"), "{after}");
}

fn redemption(
    run: Option<&str>,
    origin: Option<cairn_common::protocol::DispatchOrigin>,
    stamp: Option<&str>,
    ticket: &str,
) -> cairn_core::internal::callback::types::McpCallbackRequest {
    let mut payload = json!({"ticket": ticket, "grantId": "u-1", "method": "PUT"});
    if let Some(stamp) = stamp {
        cairn_common::protocol::stamp_callback_origin(&mut payload, stamp);
    }
    cairn_core::internal::callback::types::McpCallbackRequest {
        run_id: run.map(str::to_string),
        tool: cairn_common::protocol::REDEEM_TRANSFER_TICKET_TOOL.to_string(),
        payload,
        origin,
        ..Default::default()
    }
}

async fn minted(orch: &Orchestrator, run: &str) -> String {
    let actor = cairn_buckets::BucketActor::from_request(
        orch,
        &cairn_core::internal::callback::types::McpCallbackRequest {
            run_id: Some(run.to_string()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    orch.buckets()
        .unwrap()
        .transfer_ticket(
            &actor,
            "u-1",
            cairn_buckets::TicketTarget::Upload {
                upload_id: "u-1".into(),
            },
            cairn_buckets::testing::presigned("PUT", "staging/u-1"),
            &bucket("data/a.bin"),
        )
        .await
        .unwrap()
        .token
}

async fn redeemed(
    orch: &Orchestrator,
    request: cairn_core::internal::callback::types::McpCallbackRequest,
) -> cairn_core::internal::callback::dispatch_types::DispatchOutput {
    cairn_mcp::dispatch::dispatch_tool(orch, &request)
        .await
        .into_inner()
}

#[tokio::test]
async fn a_presigned_ticket_is_redeemed_only_by_the_cli_of_the_run_that_minted_it() {
    use cairn_common::protocol::DispatchOrigin;
    let fixture = fixture().await;
    let orch = &fixture.orch;
    let _access_key = cairn_common::security::registry()
        .register(
            cairn_common::security::SecretId::new("bucket-ticket-dispatch-access-key"),
            cairn_common::security::SecretCategory::ProviderToken,
            "bucket ticket dispatch test",
            cairn_common::security::SecretMaterial::from_string(
                cairn_buckets::testing::ACCESS_KEY_ID.to_string(),
            ),
        )
        .unwrap();

    let ticket = minted(orch, OWNER).await;
    for (case, request) in [
        (
            "model-facing",
            redemption(Some(OWNER), None, Some("model"), &ticket),
        ),
        ("unstamped", redemption(Some(OWNER), None, None, &ticket)),
        (
            "a page",
            redemption(Some(OWNER), None, Some("page"), &ticket),
        ),
    ] {
        let output = redeemed(orch, request).await;
        assert!(output.refusal.is_some(), "{case}: {}", output.content);
        assert!(
            output.content.contains("no tool call redeems one"),
            "{case}: {}",
            output.content
        );
    }

    let output = redeemed(orch, redemption(Some(OWNER), None, Some("cli"), &ticket)).await;
    assert!(output.refusal.is_none(), "{}", output.content);
    let answer: Value = serde_json::from_str(&output.content).unwrap();
    assert_eq!(answer["method"], "PUT");
    let url = answer["url"].as_str().unwrap();
    assert!(url.contains("X-Amz-Signature="), "{url}");
    assert!(url.contains(cairn_buckets::testing::ACCESS_KEY_ID), "{url}");
    assert!(url.contains("/cairn/staging/u-1?"), "{url}");

    let replay = redeemed(orch, redemption(Some(OWNER), None, Some("cli"), &ticket)).await;
    assert!(replay.refusal.is_some());
    assert!(
        replay.content.contains("not this caller's"),
        "{}",
        replay.content
    );

    let ticket = minted(orch, OWNER).await;
    let stranger = redeemed(orch, redemption(Some(STRANGER), None, Some("cli"), &ticket)).await;
    assert!(stranger.refusal.is_some());
    assert_eq!(stranger.content, replay.content);
    let spent = redeemed(orch, redemption(Some(OWNER), None, Some("cli"), &ticket)).await;
    assert_eq!(spent.content, replay.content, "spent by the stranger");

    let ticket = minted(orch, OWNER).await;
    let runless = redeemed(
        orch,
        redemption(
            None,
            Some(DispatchOrigin::UnverifiedLocal),
            Some("cli"),
            &ticket,
        ),
    )
    .await;
    assert!(runless.refusal.is_some(), "{}", runless.content);
    assert!(!runless.content.contains("X-Amz"), "{}", runless.content);
}

async fn delivered_url(orch: &Orchestrator, ticket: &str, grant: &str, method: &str) -> String {
    let mut payload = json!({"ticket": ticket, "grantId": grant, "method": method});
    cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
    let output = redeemed(
        orch,
        cairn_core::internal::callback::types::McpCallbackRequest {
            run_id: Some(OWNER.to_string()),
            tool: cairn_common::protocol::REDEEM_TRANSFER_TICKET_TOOL.to_string(),
            payload,
            ..Default::default()
        },
    )
    .await;
    assert!(output.refusal.is_none(), "{}", output.content);
    let answer: Value = serde_json::from_str(&output.content).unwrap();
    assert_eq!(answer["method"], method);
    answer["url"].as_str().unwrap().to_string()
}

async fn http(method: &str, url: &str, body: &[u8]) -> (u16, Vec<u8>) {
    let (status, _, bytes) = http_with_headers(method, url, body).await;
    (status, bytes)
}

async fn http_with_headers(method: &str, url: &str, body: &[u8]) -> (u16, String, Vec<u8>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let url = url::Url::parse(url).unwrap();
    let host = format!("{}:{}", url.host_str().unwrap(), url.port().unwrap());
    let mut stream = tokio::net::TcpStream::connect(&host).await.unwrap();
    let target = &url[url::Position::BeforePath..];
    stream
        .write_all(
            format!(
                "{method} {target} HTTP/1.1\r\nhost: {host}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    stream.write_all(body).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap();
    let head = String::from_utf8_lossy(&response[..split]).to_string();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, head, response[split + 4..].to_vec())
}

fn first_json(text: &str) -> Value {
    let start = text.find('{').unwrap_or_else(|| panic!("no JSON: {text}"));
    serde_json::Deserializer::from_str(&text[start..])
        .into_iter::<Value>()
        .next()
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn a_presigned_upload_and_download_reach_s3_only_through_a_redeemed_ticket() {
    use cairn_buckets::testing::MockS3;
    use cairn_core::bucket_testing::supply_s3_slot;
    const ACCESS: &str = "AKIDBUCKETMOCKS3TEST";
    const SECRET: &str = "bucket-mock-s3-secret-Zr41Wq";
    let s3 = MockS3::start_with_secret(SECRET).await;
    let fixture = fixture_over(Some(s3.endpoint())).await;
    let orch = &fixture.orch;
    supply_s3_slot(
        orch,
        &cairn_core::internal::callback::types::McpCallbackRequest {
            run_id: Some(OWNER.to_string()),
            ..Default::default()
        },
        s3.endpoint(),
        ACCESS,
        SECRET,
    )
    .await;

    let bytes = b"bytes through a presigned PUT";
    let target = bucket("data/presigned.bin");
    let lease = write(
        &fixture,
        OWNER,
        &target,
        "create",
        json!({ "upload": {
            "sha256": format!("{:x}", sha2::Sha256::digest(bytes)),
            "size": bytes.len(),
        } }),
    )
    .await;
    let raw = lease.to_string();
    for leak in ["X-Amz-", ACCESS, "http://"] {
        assert!(!raw.contains(leak), "{leak} in {raw}");
    }
    let descriptor = &applied(&lease)["data"];
    assert_eq!(descriptor["transfer"]["kind"], "presigned", "{lease}");
    assert!(descriptor["transfer"].get("url").is_none(), "{lease}");
    let upload_id = descriptor["uploadId"].as_str().unwrap().to_string();
    let ticket = descriptor["transfer"]["ticket"]
        .as_str()
        .unwrap()
        .to_string();

    let url = delivered_url(orch, &ticket, &upload_id, "PUT").await;
    assert!(url.contains(ACCESS), "the delivered URL is whole: {url}");
    let (status, _) = http("PUT", &url, bytes).await;
    assert_eq!(status, 200);
    applied(
        &write(
            &fixture,
            OWNER,
            &target,
            "patch",
            json!({ "commit": upload_id }),
        )
        .await,
    );

    let read = read_resource_as_run(orch, format!("{target}?transfer=get"), Some(OWNER)).await;
    for leak in ["X-Amz-", ACCESS, "http://"] {
        assert!(!read.contains(leak), "{leak} in {read}");
    }
    let descriptor = first_json(&read);
    assert_eq!(descriptor["transfer"]["kind"], "presigned", "{read}");
    let url = delivered_url(
        orch,
        descriptor["transfer"]["ticket"].as_str().unwrap(),
        descriptor["downloadId"].as_str().unwrap(),
        "GET",
    )
    .await;
    let (status, body) = http("GET", &url, &[]).await;
    assert_eq!(status, 200);
    assert_eq!(body, bytes);
}

async fn bucket_cli_write(orch: &Orchestrator, target: &str, mode: &str, body: Value) -> Value {
    bucket_cli_write_as(orch, OWNER, target, mode, body).await
}

async fn bucket_cli_write_as(
    orch: &Orchestrator,
    run: &str,
    target: &str,
    mode: &str,
    body: Value,
) -> Value {
    let mut payload = json!({"changes":[{"target":target,"mode":mode,"payload":body}]});
    cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
    let result = redeemed(
        orch,
        cairn_core::internal::callback::types::McpCallbackRequest {
            run_id: Some(run.into()),
            tool: "write".into(),
            payload,
            ..Default::default()
        },
    )
    .await;
    serde_json::from_str(&result.content).expect("CLI write report")
}

#[tokio::test]
async fn multipart_parts_promote_once_and_repeat_commit_returns_the_binding() {
    use cairn_buckets::testing::MockS3;
    use cairn_core::bucket_testing::supply_s3_slot;
    use cairn_core::internal::callback::types::McpCallbackRequest;

    const ACCESS: &str = "AKIDMULTIPARTBUCKETTEST";
    const SECRET: &str = "multipart-bucket-mock-secret";
    let s3 = MockS3::start_with_secret(SECRET).await;
    let fixture = fixture_over(Some(s3.endpoint())).await;
    fixture
        .db
        .execute(
            "UPDATE buckets SET max_bytes = 16777216 WHERE name = 'data'",
            (),
        )
        .await
        .unwrap();
    let orch = &fixture.orch;
    let caller = McpCallbackRequest {
        run_id: Some(OWNER.into()),
        ..Default::default()
    };
    supply_s3_slot(orch, &caller, s3.endpoint(), ACCESS, SECRET).await;
    let part_size = 5 * 1024 * 1024;
    let mut bytes = vec![1; part_size];
    bytes.push(2);
    let sha = format!("{:x}", sha2::Sha256::digest(&bytes));
    let target = bucket("data/multipart.bin");
    let staged = bucket_cli_write(orch, &target, "create", json!({
        "upload": {"sha256":sha,"size":bytes.len(),"capability":cairn_common::protocol::BUCKET_MULTIPART_CAPABILITY}
    })).await;
    let descriptor = &applied(&staged)["data"];
    assert_eq!(descriptor["transfer"]["kind"], "multipart");
    assert!(descriptor["transfer"].get("url").is_none());
    let id = descriptor["uploadId"].as_str().unwrap();
    let mut ticket = descriptor["transfer"]["ticket"]
        .as_str()
        .unwrap()
        .to_owned();
    let non_cli = McpCallbackRequest {
        tool: cairn_common::protocol::REDEEM_TRANSFER_TICKET_TOOL.into(),
        payload: json!({"ticket":ticket,"grantId":id,"method":"PUT","partNumber":1}),
        ..caller.clone()
    };
    assert!(redeemed(orch, non_cli).await.refusal.is_some());
    let mut parts = Vec::new();
    for (number, data) in [
        (2, &bytes[part_size..]),
        (1, &bytes[..part_size]),
        (1, &bytes[..part_size]),
    ] {
        let mut payload = json!({"ticket":ticket,"grantId":id,"method":"PUT","partNumber":number});
        cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
        let request = McpCallbackRequest {
            tool: cairn_common::protocol::REDEEM_TRANSFER_TICKET_TOOL.into(),
            payload,
            ..caller.clone()
        };
        let output = redeemed(orch, request.clone()).await;
        assert!(output.refusal.is_none(), "part redemption refused");
        assert!(redeemed(orch, request).await.refusal.is_some());
        let answer: Value = serde_json::from_str(&output.content).unwrap();
        ticket = answer["nextTicket"].as_str().unwrap().to_owned();
        let (status, headers, _) =
            http_with_headers("PUT", answer["url"].as_str().unwrap(), data).await;
        assert_eq!(status, 200);
        let tag = headers
            .lines()
            .find_map(|line| line.strip_prefix("etag: "))
            .unwrap();
        if parts.len() < 2 {
            parts.push(json!({"partNumber":number,"etag":tag}));
        }
    }

    for attempt in 3..=5 {
        let mut payload = json!({"ticket":ticket,"grantId":id,"method":"PUT","partNumber":1});
        cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
        let request = McpCallbackRequest {
            tool: cairn_common::protocol::REDEEM_TRANSFER_TICKET_TOOL.into(),
            payload,
            ..caller.clone()
        };
        let output = redeemed(orch, request).await;
        if attempt == 5 {
            assert!(output.refusal.is_some());
            assert!(output.content.contains("exhausted its grant attempts"));
        } else {
            assert!(output.refusal.is_none());
            let answer: Value = serde_json::from_str(&output.content).unwrap();
            ticket = answer["nextTicket"].as_str().unwrap().to_owned();
        }
    }

    let commit = json!({"commit":id,"parts":parts});
    s3.lose_next_multipart_complete_answer();
    let pending = bucket_cli_write(orch, &target, "patch", commit.clone()).await;
    assert_eq!(applied(&pending)["data"]["status"], "pending");
    assert_eq!(bindings(&fixture, "multipart.bin").await, 0);
    assert_eq!(s3.open_uploads(), 0);
    use cairn_core::internal::callback::delivery::{serve_delivery, Delivery, DropAction};
    use cairn_mcp::dispatch::{dispatch_tool, finish_delivery, race_answer, Raced};

    let (started, release) = s3.pause_next_snapshot_get();
    let mut payload = json!({"changes":[{"target":target,"mode":"patch","payload":commit}]});
    cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
    let request = McpCallbackRequest {
        run_id: Some(OWNER.into()),
        tool: "write".into(),
        callback_id: Some("multipart-commit-deadline".into()),
        answer_bound_ms: Some(1_000),
        payload,
        ..Default::default()
    };
    let delivery = Delivery::new();
    let mut work = {
        let (orch, request, served) = (orch.clone(), request.clone(), delivery.clone());
        cairn_common::task::spawn(serve_delivery(delivery.clone(), async move {
            let output = dispatch_tool(&orch, &request).await;
            finish_delivery(&orch, &request, &served, &output).await;
        }))
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), started.notified())
        .await
        .expect("commit reached snapshot verification");
    let Raced::AtDeadline(answer) = race_answer(&request, &delivery, &mut work).await else {
        panic!("the host should answer before verification finishes");
    };
    assert_eq!(answer.action, DropAction::Finish);
    let deadline: Value = serde_json::from_str(&answer.output.content).unwrap();
    assert_eq!(deadline["unsettled"][0]["state"], "running");
    let in_flight = bucket_cli_write(orch, &target, "patch", commit.clone()).await;
    assert_eq!(applied(&in_flight)["data"]["status"], "pending");
    use cairn_buckets::{BucketActor, TicketTarget, Transfer};
    let service = orch.buckets().unwrap();
    let actor = BucketActor::from_request(orch, &caller).await.unwrap();
    let busy = service
        .transfer_ticket(
            &actor,
            id,
            TicketTarget::Upload {
                upload_id: id.to_owned(),
            },
            Transfer::Multipart {
                geometry: serde_json::from_value(descriptor["transfer"]["geometry"].clone())
                    .unwrap(),
                expires_at: i64::MAX,
            },
            &target,
        )
        .await
        .unwrap();
    let mut payload = json!({"ticket":busy.token,"grantId":id,"method":"PUT","partNumber":2});
    cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
    let retry_part = McpCallbackRequest {
        tool: cairn_common::protocol::REDEEM_TRANSFER_TICKET_TOOL.into(),
        payload,
        ..caller.clone()
    };
    let retry = redeemed(orch, retry_part.clone()).await;
    assert!(retry.refusal.is_none());
    let retry: Value = serde_json::from_str(&retry.content).unwrap();
    assert_eq!(retry["status"], "retry");
    assert!(retry.get("url").is_none());
    assert!(retry["nextTicket"]
        .as_str()
        .is_some_and(|next| next != busy.token));
    assert!(redeemed(orch, retry_part).await.refusal.is_some());
    release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(10), work)
        .await
        .expect("the detached commit should finish")
        .unwrap();

    let first = bucket_cli_write(orch, &target, "patch", commit.clone()).await;
    let repeated = bucket_cli_write(orch, &target, "patch", commit).await;
    assert_eq!(applied(&first)["data"], applied(&repeated)["data"]);
    assert_eq!(applied(&first)["data"]["sha256"], sha);
    assert_eq!(bindings(&fixture, "multipart.bin").await, 1);
    assert_eq!(
        s3.copy_ranges(),
        [
            "bytes=0-5242879",
            "bytes=5242880-5242880",
            "bytes=0-5242879",
            "bytes=5242880-5242880"
        ],
        "staging-to-snapshot and snapshot-to-blob each copy exactly once",
    );
    let read = read_resource_as_run(orch, format!("{target}?transfer=get"), Some(OWNER)).await;
    let journal = fixture.db.query_all(
        "SELECT coalesce(scope_json, '') || coalesce(reason, '') FROM object_grant_events WHERE grant_id = ?1",
        [id.to_owned()],
        |row| cairn_core_base::storage::RowExt::text(row, 0),
    ).await.unwrap().join("\n");
    assert!(journal.contains("multipart_part_1_attempt_4"));
    assert!(journal.contains("multipart_assembled"));
    for visible in [
        staged.to_string(),
        first.to_string(),
        repeated.to_string(),
        read.clone(),
        journal,
    ] {
        assert!(![
            "X-Amz-Signature",
            "X-Amz-Credential",
            "X-Amz-Security-Token",
            ACCESS,
            SECRET
        ]
        .iter()
        .any(|sentinel| visible.contains(sentinel)));
    }
    let descriptor = first_json(&read);
    let url = delivered_url(
        orch,
        descriptor["transfer"]["ticket"].as_str().unwrap(),
        descriptor["downloadId"].as_str().unwrap(),
        "GET",
    )
    .await;
    let (status, body) = http("GET", &url, &[]).await;
    assert_eq!(status, 200);
    assert_eq!(format!("{:x}", sha2::Sha256::digest(body)), sha);
    assert_eq!(s3.open_uploads(), 0);

    let abandoned = bucket_cli_write(orch, &bucket("data/abandoned.bin"), "create", json!({
        "upload": {"sha256":"a".repeat(64),"size":part_size + 1,"capability":cairn_common::protocol::BUCKET_MULTIPART_CAPABILITY}
    })).await;
    let descriptor = &applied(&abandoned)["data"];
    let abandoned_id = descriptor["uploadId"].as_str().unwrap().to_owned();
    let mut payload = json!({"ticket":descriptor["transfer"]["ticket"],"grantId":abandoned_id,"method":"PUT","partNumber":1});
    cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
    let own = McpCallbackRequest {
        tool: cairn_common::protocol::REDEEM_TRANSFER_TICKET_TOOL.into(),
        payload,
        ..caller.clone()
    };
    assert!(redeemed(
        orch,
        McpCallbackRequest {
            run_id: Some(STRANGER.into()),
            ..own.clone()
        }
    )
    .await
    .refusal
    .is_some());
    assert!(redeemed(orch, own)
        .await
        .content
        .contains("not this caller's"));
    fixture
        .db
        .execute(
            "UPDATE bucket_uploads SET expires_at = 1 WHERE id = ?1",
            [abandoned_id.clone()],
        )
        .await
        .unwrap();
    let store = orch.buckets().unwrap().store().clone();
    let mut gc = cairn_buckets::gc::GcState::default();
    s3.refuse_multipart_aborts(true);
    let first_gc = cairn_buckets::gc::pass(&fixture.db, &store, &mut gc, 10_000).await;
    assert_eq!(first_gc.leases_expired, 1);
    assert!(!first_gc.errors.is_empty());
    assert_eq!(s3.open_uploads(), 1);
    s3.refuse_multipart_aborts(false);
    let retry_gc = cairn_buckets::gc::pass(&fixture.db, &store, &mut gc, 10_001).await;
    assert!(retry_gc.errors.is_empty());
    assert_eq!(s3.open_uploads(), 0);

    fixture
        .db
        .execute(
            "UPDATE buckets SET max_bytes = 10737418240 WHERE name = 'data'",
            (),
        )
        .await
        .unwrap();
    let legacy = bucket_cli_write(
        orch,
        &bucket("data/legacy-too-large.bin"),
        "create",
        json!({
            "upload":{
                "sha256":"b".repeat(64),
                "size":cairn_common::protocol::BUCKET_SINGLE_PUT_MAX + 1,
            }
        }),
    )
    .await;
    assert!(refused(&legacy).contains("multipart-capable bucket CLI is required"));
    assert_eq!(s3.open_uploads(), 0);

    fixture
        .db
        .execute(
            "UPDATE buckets SET max_bytes = 16777216 WHERE name = 'mirror'",
            (),
        )
        .await
        .unwrap();
    applied(
        &write(
            &fixture,
            OWNER,
            &format!("cairn://p/{PROJECT}/1"),
            "patch",
            json!({
                "buckets":[{"uri":bucket("mirror/runs"),"mode":"append"}]
            }),
        )
        .await,
    );
    let target = bucket("mirror/runs/revoked.bin");
    let granted = bucket_cli_write_as(
        orch,
        CHILD,
        &target,
        "create",
        json!({
            "upload":{
                "sha256":"c".repeat(64),
                "size":part_size + 1,
                "capability":cairn_common::protocol::BUCKET_MULTIPART_CAPABILITY,
            }
        }),
    )
    .await;
    let descriptor = &applied(&granted)["data"];
    assert_eq!(descriptor["transfer"]["kind"], "multipart");
    let revoked = fixture
        .db
        .execute(
            "UPDATE authority_grants SET revoked_at = 2
          WHERE id = (SELECT authorized_grant_id FROM bucket_uploads WHERE id = ?1)",
            [descriptor["uploadId"].as_str().unwrap().to_owned()],
        )
        .await
        .unwrap();
    assert_eq!(revoked, 1);
    let mut payload = json!({
        "ticket":descriptor["transfer"]["ticket"], "grantId":descriptor["uploadId"],
        "method":"PUT","partNumber":1,
    });
    cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
    let output = redeemed(
        orch,
        McpCallbackRequest {
            run_id: Some(CHILD.into()),
            tool: cairn_common::protocol::REDEEM_TRANSFER_TICKET_TOOL.into(),
            payload,
            ..Default::default()
        },
    )
    .await;
    assert!(output.refusal.is_some());
    assert!(output.content.contains("original upload grant"));
    assert_eq!(s3.open_uploads(), 0);

    for (name, digest, bad_etag, message) in [
        (
            "wrong-etag",
            "d".repeat(64),
            true,
            "manifest does not match",
        ),
        ("wrong-hash", "e".repeat(64), false, "hashing to"),
        (
            "wrong-size",
            "f".repeat(64),
            false,
            "manifest does not match",
        ),
    ] {
        let path = format!("{name}.bin");
        let target = bucket(&format!("data/{path}"));
        let staged = bucket_cli_write(
            orch,
            &target,
            "create",
            json!({
                "upload": {
                    "sha256":digest,"size":bytes.len(),
                    "capability":cairn_common::protocol::BUCKET_MULTIPART_CAPABILITY,
                }
            }),
        )
        .await;
        let descriptor = &applied(&staged)["data"];
        let id = descriptor["uploadId"].as_str().unwrap();
        let mut ticket = descriptor["transfer"]["ticket"]
            .as_str()
            .unwrap()
            .to_owned();
        let mut parts = Vec::new();
        for (number, data) in [(1, &bytes[..part_size]), (2, &bytes[part_size..])] {
            let mut payload =
                json!({"ticket":ticket,"grantId":id,"method":"PUT","partNumber":number});
            cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
            let output = redeemed(
                orch,
                McpCallbackRequest {
                    tool: cairn_common::protocol::REDEEM_TRANSFER_TICKET_TOOL.into(),
                    payload,
                    ..caller.clone()
                },
            )
            .await;
            assert!(output.refusal.is_none());
            let grant: Value = serde_json::from_str(&output.content).unwrap();
            ticket = grant["nextTicket"].as_str().unwrap().to_owned();
            let (status, headers, _) =
                http_with_headers("PUT", grant["url"].as_str().unwrap(), data).await;
            assert_eq!(status, 200);
            let tag = headers
                .lines()
                .find_map(|line| line.strip_prefix("etag: "))
                .unwrap();
            let etag = if bad_etag && number == 1 {
                "wrong"
            } else {
                tag
            };
            parts.push(json!({"partNumber":number,"etag":etag}));
        }
        s3.misreport_part_sizes(name == "wrong-size");
        let result =
            bucket_cli_write(orch, &target, "patch", json!({"commit":id,"parts":parts})).await;
        assert!(refused(&result).contains(message));
        assert_eq!(bindings(&fixture, &path).await, 0);
        assert_eq!(s3.open_uploads(), 0);
    }
}
