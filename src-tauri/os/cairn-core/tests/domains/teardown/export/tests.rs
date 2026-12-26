use cairn_common::workspace_teardown::{ExportError, ExportSpec};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::teardown::export::layout::MAIN_DB;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalRef,
    VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use rusqlite::{Connection, OpenFlags};
use sha2::{Digest, Sha256};

use cairn_core::teardown::export::*;

#[tokio::test]
async fn exports_each_format_and_refuses_an_unclassified_schema_before_publication() {
    let state = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(state.path().join("cairn.db"))
            .await
            .unwrap(),
    );
    let search = Arc::new(SearchIndex::open_or_create(state.path().join("search")).unwrap());
    let db_state = DbState::new(db.clone(), search)
        .with_booted_storage(Ok(cairn_config::storage::StorageSettings::default()));
    let orch = Orchestrator::builder(
        Arc::new(db_state),
        Arc::new(TestServicesBuilder::new().build()),
        state.path().canonicalize().unwrap(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);

    let live_only = "cobalt orchard 5Q fern 72";
    assert!(scrub::ExportScrubSeed::default()
        .finish()
        .unwrap()
        .is_unchanged(live_only));
    let live_digest = format!("{:x}", Sha256::digest(live_only));
    let anon_jwt = "moonlit fixture stencil q8";
    let account_jwt = "paper fixture note k39";
    let encrypt = cairn_core_base::account::jwt::encrypt_jwt_for_storage;
    db.execute(
        "INSERT INTO anon_device (device_id, jwt_encrypted, jwt_expires_at, created_at, updated_at)
         VALUES ('anon-export', ?1, 1, 1, 1)",
        (encrypt(anon_jwt).unwrap(),),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO account (user_id, email, name, device_id, jwt_encrypted, jwt_expires_at, connected_at, updated_at)
         VALUES ('account-export', 'fixture@example.test', 'Fixture', 'account-device', ?1, 1, 1, 1)",
        (encrypt(account_jwt).unwrap(),),
    )
    .await
    .unwrap();
    let mut credentials = cairn_core::credentials::CredentialStore {
        user_id: "export-fixture".into(),
        accounts: Vec::new(),
        git_identities: Vec::new(),
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
        config_dir: state.path().to_path_buf(),
    };
    credentials.add_account(
        cairn_core::credentials::ApiProvider::OpenAI,
        "Live provider fixture".into(),
        cairn_core::credentials::ProviderAuth::ApiKey {
            value: live_only.into(),
        },
        None,
        1,
    );
    cairn_core::credentials::store::save_credential_store(state.path(), &credentials).unwrap();
    assert!(orch.get_credential_store().is_none());

    let secret = "test-export-secret-seed-q9nM8kVQ02";
    let digest = format!("{:x}", Sha256::digest(secret));
    db.execute(
        "INSERT INTO github_app (private_key) VALUES (?1)",
        (secret,),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, context, remote_url, created_at, updated_at)
         VALUES ('project-export', 'default', 'Export fixture', 'export-fixture', '', ?1,
                 'https://x-access-token:abc123def@github.com/o/r.git', 1, 1)",
        (format!("ordinary text {secret} and {digest}"),),
    )
    .await
    .unwrap();

    let author = PrincipalRef::Human {
        issuer: "https://issuer.example".into(),
        subject: "9a98e9d3fe9dd59c5bf40b844434a3db".into(),
        organization: None,
    };
    let verification = VerificationRecord::new(
        VerificationMethod::NodeSession,
        VerificationStatus::Verified,
        None,
        None,
        Some("session-1".into()),
        None,
        VerificationStrength::new("session-bound").unwrap(),
        1,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::ResourcePatch,
        Address::Resource {
            node: "cairn://p/export-fixture/1/1/builder".into(),
        },
        verification,
        1,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(author.clone(), evidence, Vec::new(), None).unwrap();
    db.execute(
        "INSERT INTO issues (id, project_id, number, title, description, author_principal_json, appearance_snapshot_json, created_at, updated_at)
         VALUES ('issue-export', 'project-export', 1, 'Ordinary issue title', ?1, ?2, ?3, 1, 1)",
        (
            format!("Ordinary issue body {secret} and {digest}"),
            serde_json::to_string(&author).unwrap(),
            serde_json::to_string(&appearance).unwrap(),
        ),
    )
    .await
    .unwrap();

    db.execute(
        "INSERT INTO messages (id, channel_type, channel_id, sender_name, content, created_at)
         VALUES ('message-live-export', 'issue', 'issue-export', 'system', ?1, 1)",
        (format!(
            "Live fixture message {live_only} and {live_digest}; {anon_jwt}; {account_jwt}"
        ),),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO runs (id, session_id, status, created_at, updated_at)
         VALUES ('run-live-export', 'session-live-export', 'running', 1, 1)",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO events (id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
         VALUES ('event-live-export', 'run-live-export', 'session-live-export', 1, 1, 'assistant', ?1, 1)",
        (serde_json::json!({
            "eventType": "assistant",
            "content": format!("Live fixture transcript {live_only} and {live_digest}; {anon_jwt}; {account_jwt}"),
            "isError": false
        }).to_string(),),
    )
    .await
    .unwrap();

    seed_public_proof_history(&db).await;
    db.execute_script(
        "INSERT INTO discord_surface(id, guild_id, surface_kind, project_key, updated_at)
           VALUES (101, '1', 'project_category', 'export-fixture', 1);
         INSERT INTO discord_surface(id, guild_id, surface_kind, project_key, target_uri, parent_surface_id, updated_at)
           VALUES (102, '1', 'thread_channel', 'export-fixture', 'cairn://p/export-fixture/general', 101, 1);
         INSERT INTO channel_state_card(provider, conversation, subject_uri, target_uri, project_key, job_id, created_at, updated_at)
           VALUES ('discord', 'discord:1/102', 'cairn://p/export-fixture/general', 'cairn://p/export-fixture/general', 'export-fixture', 'historical-job', 1, 1);
         INSERT INTO channel_conversation_binding(provider, conversation, target_uri, binding_kind, message_classes, bound_at)
           VALUES ('discord', 'discord:1/102', 'cairn://p/export-fixture/general', 'structural', 7, 1);",
    )
    .await
    .unwrap();

    let stores = cairn_common::paths::thread_db_dir_in(state.path());
    let store = cairn_core_base::threads::store::stage_store_for_test;
    for (id, marker) in [
        ("store-a", "Imported legacy journal"),
        ("store-b", "Unowned legacy journal"),
    ] {
        let thread = store(&stores.join(format!("{id}.db")), "0008").await;
        thread
            .execute(
                "INSERT INTO journal(kind, note) VALUES ('event', ?1)",
                (marker,),
            )
            .await
            .unwrap();
    }

    db.execute(
        "INSERT INTO threads (id, project_id, name, created_at, updated_at)
         VALUES ('store-a', 'project-export', 'legacy', 1, 1)",
        (),
    )
    .await
    .unwrap();
    let import = cairn_core::threads::store_import::import_stores(&db, &stores, |_, _| {})
        .await
        .unwrap();
    assert!(import.held.is_empty(), "{:?}", import.held);
    assert!(import
        .imported
        .iter()
        .any(|item| item.thread_id == "store-a"));
    assert_eq!(import.unowned, ["store-b"]);
    assert!(!stores.join("store-a.db").exists());
    assert!(stores.join("store-a.db.imported").is_file());
    assert!(stores.join("store-a.db.db-log").is_file());
    assert!(stores.join("store-b.db").is_file());
    assert!(stores.join("store-b.db-log").is_file());

    db.execute(
        "INSERT INTO threads (id, project_id, name, created_at, updated_at)
         VALUES ('thread-export', 'project-export', 'recorded', 1, 1)",
        (),
    )
    .await
    .unwrap();
    cairn_core::threads::testing::seed_record(&db, "thread-export")
        .await
        .execute_script(format!(
            "INSERT INTO journal(kind, note) VALUES ('event', 'ordinary entry {secret}');
             CREATE TABLE board(id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT);
             INSERT INTO board(body) VALUES ('ordinary card {digest}');"
        ))
        .await
        .unwrap();

    let empty = ExportSpec {
        destination: state.path().join("unsafe"),
        sqlite: false,
        json_markdown: false,
    };
    assert_eq!(
        preflight_workspace_export(&orch, &empty, &[]).await,
        Err(ExportError::NoFormats)
    );

    let gui_identity = "sentinel remote gui identity key 4Fz9";
    let gui_tls = state.path().join("external-gui-tls");
    fs::create_dir_all(&gui_tls).unwrap();
    fs::write(gui_tls.join("identity-1.pem"), gui_identity).unwrap();

    for (index, (sqlite, json_markdown)) in [(true, false), (false, true), (true, true)]
        .into_iter()
        .enumerate()
    {
        let mut spec = ExportSpec {
            destination: parent.path().join(format!("export-{index}")),
            sqlite,
            json_markdown,
        };
        spec.destination = preflight_workspace_export(&orch, &spec, &[]).await.unwrap();
        assert!(!spec.destination.exists());
        let report = export_workspace_data(&orch, &spec, &[], &NoExportProgress)
            .await
            .unwrap();
        assert_eq!(report.canonical_folder, spec.destination);
        for path in artifact_files(&spec.destination) {
            let bytes = fs::read(&path).unwrap();
            for forbidden in [
                secret,
                digest.as_str(),
                live_only,
                live_digest.as_str(),
                anon_jwt,
                account_jwt,
                "abc123def",
                "x-access-token",
                gui_identity,
                "external-gui-tls",
            ] {
                assert!(!bytes
                    .windows(forbidden.len())
                    .any(|window| window == forbidden.as_bytes()));
            }
            let name = path.file_name().unwrap().to_str().unwrap();
            assert!(!["-wal", "-shm", "-log", "-journal"]
                .iter()
                .any(|s| name.ends_with(s)));
            if path.extension().is_some_and(|ext| ext == "db") {
                let db =
                    Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
                let integrity: String = db
                    .query_row("PRAGMA integrity_check", [], |row| row.get(0))
                    .unwrap();
                let journal: String = db
                    .query_row("PRAGMA journal_mode", [], |row| row.get(0))
                    .unwrap();
                assert_eq!((integrity.as_str(), journal.as_str()), ("ok", "delete"));
            }
        }
        if sqlite {
            let paths: Vec<_> = report
                .sqlite_paths
                .iter()
                .map(|relative| spec.destination.join(relative))
                .collect();
            let mut reader = std::process::Command::new("bun");
            reader.env(
                "CAIRN_TEST_EXPORTED_SQLITE",
                serde_json::to_string(&paths).unwrap(),
            );
            reader.args([
                "-e",
                r#"import { Database } from "bun:sqlite";
for (const path of JSON.parse(process.env.CAIRN_TEST_EXPORTED_SQLITE)) {
    const db = new Database(path, { readonly: true });
    if (db.query("PRAGMA integrity_check").get().integrity_check !== "ok" ||
        db.query("PRAGMA journal_mode").get().journal_mode !== "delete") process.exit(1);
    db.close();
}"#,
            ]);
            assert!(reader.status().unwrap().success());
        }
        assert_eq!(spec.destination.join(MAIN_DB).is_file(), sqlite);
        assert_eq!(report.sqlite_paths.len(), if sqlite { 4 } else { 0 });
        assert_eq!(report.counts.get("threadStores"), Some(&3));
        assert!(spec.destination.join(report.manifest_json).is_file());
        let readable_issues = spec.destination.join("readable/issues");
        assert_eq!(readable_issues.is_dir(), json_markdown);
        if json_markdown {
            let journals = artifact_files(&spec.destination.join("readable/thread-journal"));
            for marker in ["Imported legacy journal", "Unowned legacy journal"] {
                for extension in ["json", "md"] {
                    assert_eq!(
                        journals
                            .iter()
                            .filter(|path| path.extension().is_some_and(|ext| ext == extension))
                            .filter(|path| fs::read_to_string(path).unwrap().contains(marker))
                            .count(),
                        1,
                        "{marker} in {extension}"
                    );
                }
            }
            for (family, marker) in [
                ("messages", "Live fixture message"),
                ("transcripts", "Live fixture transcript"),
            ] {
                for extension in ["json", "md"] {
                    let rendered = fs::read_to_string(
                        spec.destination
                            .join(format!("readable/{family}/workspace-000000.{extension}")),
                    )
                    .unwrap();
                    assert!(rendered.contains(marker));
                }
            }
            let records: serde_json::Value = serde_json::from_slice(
                &fs::read(readable_issues.join("workspace-000000.json")).unwrap(),
            )
            .unwrap();
            let issue = &records["records"][0];
            assert_eq!(issue["title"], "Ordinary issue title");
            assert_eq!(
                serde_json::from_str::<cairn_common::identity::PrincipalRef>(
                    issue["author_principal_json"].as_str().unwrap()
                )
                .unwrap(),
                author
            );
            let body = issue["description"].as_str().unwrap();
            assert!(body.contains("Ordinary issue body"));
            assert!(!body.contains(secret));
            assert!(!body.contains(&digest));
            assert!(readable_issues.join("workspace-000000.md").is_file());
        }
        if sqlite {
            for (path, marker) in [
                (
                    "sqlite/threads/export-fixture/store-a.db",
                    "Imported legacy journal",
                ),
                (
                    "sqlite/unmatched-threads/by-id/store-b.db",
                    "Unowned legacy journal",
                ),
            ] {
                let projected = Connection::open_with_flags(
                    spec.destination.join(path),
                    OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .unwrap();
                let note: String = projected
                    .query_row(
                        "SELECT note FROM journal WHERE note = ?1",
                        [marker],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(note, marker);
            }
            let recorded: Vec<(String, String)> = report
                .sqlite_paths
                .iter()
                .filter_map(|relative| {
                    let db = Connection::open_with_flags(
                        spec.destination.join(relative),
                        OpenFlags::SQLITE_OPEN_READ_ONLY,
                    )
                    .unwrap();
                    db.query_row(
                        "SELECT j.note, b.body FROM journal j JOIN board b ON b.id = j.id",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .ok()
                })
                .collect();
            let [(note, body)] = recorded.as_slice() else {
                panic!("one exported file holds the thread's record: {recorded:?}");
            };
            assert!(note.contains("ordinary entry") && body.contains("ordinary card"));
            let projected = Connection::open_with_flags(
                spec.destination.join(MAIN_DB),
                OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            for (sql, marker) in [
                (
                    "SELECT content FROM messages WHERE id = 'message-live-export'",
                    "Live fixture message",
                ),
                (
                    "SELECT data FROM events WHERE id = 'event-live-export'",
                    "Live fixture transcript",
                ),
            ] {
                let projected_text: String =
                    projected.query_row(sql, [], |row| row.get(0)).unwrap();
                assert!(projected_text.contains(marker));
            }
            for table in [
                "discord_surface",
                "channel_state_card",
                "channel_conversation_binding",
            ] {
                let count: i64 = projected
                    .query_row(
                        "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table' AND name = ?1",
                        [table],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(count, 0, "historical table {table} must be omitted");
            }
            let copied: i64 = projected
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE name = 'thread_journal' OR name LIKE 'thread_obj_%'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                copied, 0,
                "a thread's rows are exported once, in its own file"
            );
            let context: String = projected
                .query_row(
                    "SELECT context FROM projects WHERE id = 'project-export'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let exported_author: String = projected
                .query_row(
                    "SELECT author_principal_json FROM issues WHERE id = 'issue-export'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                serde_json::from_str::<cairn_common::identity::PrincipalRef>(&exported_author)
                    .unwrap(),
                author
            );
            let remote: String = projected
                .query_row(
                    "SELECT remote_url FROM projects WHERE id = 'project-export'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(remote, "https://github.com/o/r.git");
            assert!(context.contains("ordinary text"));
            assert!(!context.contains(secret));
            assert!(!context.contains(&digest));
        }
    }

    let canonical_parent = parent.path().canonicalize().unwrap();
    let orphan = stores.join("private-fixture-thread.db.db-log");
    fs::write(&orphan, []).unwrap();
    let spec = ExportSpec {
        destination: canonical_parent.join("orphan-sidecar"),
        sqlite: true,
        json_markdown: true,
    };
    let trace = ExportWarnings::default();
    {
        let _subscriber = tracing::subscriber::set_default(trace.clone());
        assert_eq!(
            export_workspace_data(&orch, &spec, &[], &NoExportProgress).await,
            Err(ExportError::Capture)
        );
    }
    assert!(!spec.destination.exists());
    let warnings = trace.0.lock().unwrap().clone();
    assert!(warnings.contains("discover_thread_stores"));
    assert!(warnings.contains("InvalidData"));
    for private in [
        "private-fixture-thread",
        state.path().to_str().unwrap(),
        secret,
        anon_jwt,
        account_jwt,
    ] {
        assert!(!warnings.contains(private));
    }
    fs::remove_file(orphan).unwrap();

    for (case, add, undo) in [
        (
            "unknown-table",
            "CREATE TABLE undecided (data TEXT)",
            "DROP TABLE undecided",
        ),
        (
            "unknown-retained-column",
            "ALTER TABLE issues ADD COLUMN undecided TEXT",
            "ALTER TABLE issues DROP COLUMN undecided",
        ),
        (
            "unknown-omitted-column",
            "ALTER TABLE github_app ADD COLUMN undecided TEXT",
            "ALTER TABLE github_app DROP COLUMN undecided",
        ),
    ] {
        db.execute(add, ()).await.unwrap();
        let spec = ExportSpec {
            destination: canonical_parent.join(case),
            sqlite: true,
            json_markdown: true,
        };
        assert_eq!(
            export_workspace_data(&orch, &spec, &[], &NoExportProgress).await,
            Err(ExportError::UnsupportedSchema),
            "{case}"
        );
        assert!(!spec.destination.exists(), "{case}");
        db.execute(undo, ()).await.unwrap();
    }
    let stored: String = db
        .query_one("SELECT private_key FROM github_app", (), |row| {
            cairn_core_base::storage::RowExt::text(row, 0)
        })
        .await
        .unwrap();
    assert_eq!(stored, secret);

    let short_key = "Q8mr7D";
    let short_digest = format!("{:x}", Sha256::digest(short_key));
    db.execute(
        "UPDATE messages SET content = ?1 WHERE id = 'message-live-export'",
        (format!(
            "A copied credential {short_key} and its digest {short_digest}"
        ),),
    )
    .await
    .unwrap();
    let auth = cairn_core::credentials::ProviderAuth::custom_endpoint(
        "https://fixture.example.test/v1",
        cairn_core::credentials::CustomProtocol::OpenAiChatCompletions,
        Some(short_key),
        &[],
        cairn_core::credentials::CustomModelPolicy::Discover,
        Default::default(),
        1024,
    )
    .unwrap();
    credentials.add_account(
        cairn_core::credentials::ApiProvider::Custom,
        "Short custom key".into(),
        auth,
        None,
        1,
    );
    cairn_core::credentials::store::save_credential_store(state.path(), &credentials).unwrap();
    let spec = ExportSpec {
        destination: canonical_parent.join("unmatchable-credential"),
        sqlite: true,
        json_markdown: true,
    };
    assert_eq!(
        export_workspace_data(&orch, &spec, &[], &NoExportProgress).await,
        Err(ExportError::Scrub {
            locator: Some(
                cairn_common::workspace_teardown::SecretLocator::ProviderAccount {
                    label: "Short custom key".into()
                }
            )
        })
    );
    assert!(!spec.destination.exists());
    assert!(collect_teardown_scrub(&orch, true).await.is_err());
    assert!(collect_teardown_scrub(&orch, false).await.is_ok());
}

#[derive(Clone, Default)]
struct ExportWarnings(Arc<std::sync::Mutex<String>>);

impl tracing::field::Visit for ExportWarnings {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        writeln!(self.0.lock().unwrap(), "{}={value:?}", field.name()).unwrap();
    }
}

impl tracing::Subscriber for ExportWarnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.is_event()
            && *metadata.level() == tracing::Level::WARN
            && metadata
                .target()
                .starts_with("cairn_core::teardown::export")
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
        unreachable!()
    }

    fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}
    fn enter(&self, _: &tracing::Id) {}
    fn exit(&self, _: &tracing::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut self.clone());
    }
}

async fn seed_public_proof_history(db: &LocalDb) {
    db.execute(
        "WITH RECURSIVE history(n) AS (
             SELECT 1 UNION ALL SELECT n + 1 FROM history WHERE n < 4200
         )
         INSERT INTO security_key_ceremonies
           (id, installation_id, credential_scope, purpose, signer, key_id, client_data_hash,
            context_json, state, created_at_ms, expires_at_ms, settled_at_ms)
         SELECT printf('skc_%032x', n), 'test-installation', 'workspace', 'operator_request',
                'mac_key', 'test-key', randomblob(32), printf('{\"sequence\":%d}', n),
                'consumed', 1, 2, 2 FROM history",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO security_key_proofs
           (ceremony_id, attempt_id, authorization_event_id, key_id, algorithm, protocol,
            user_verified, sign_count, coverage_json, client_data_hash, authenticator_data,
            signature, pq_signature, verified_at_ms)
         SELECT id, id, id, 'test-key', 'p256_mldsa65', 'mac_enclave', 1, 0, '{}',
                client_data_hash, X'', randomblob(64), randomblob(3309), 2
         FROM security_key_ceremonies",
        (),
    )
    .await
    .unwrap();
}

fn artifact_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut directories = vec![root.to_path_buf()];
    while let Some(dir) = directories.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                directories.push(entry.path());
            } else {
                assert!(kind.is_file());
                files.push(entry.path());
            }
        }
    }
    files
}
