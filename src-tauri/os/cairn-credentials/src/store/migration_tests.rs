use super::*;
use tempfile::TempDir;

fn legacy_v2(dir: &Path, token: &str) -> Vec<u8> {
    let encrypted = encrypt_credential(token, &get_machine_id()).unwrap();
    let yaml = format!(
        r#"version: 2
userId: local-stable
gitIdentities:
  - id: gi-stable
    label: Work
    name: Author
    email: author@example.com
    sortOrder: 2
accounts:
  - id: account-stable
    label: Work
    apiProvider: openai
    source: configured
    auth:
      type: oauth_token
      encrypted: {encrypted}
    projectId: project-stable
    sortOrder: 3
    createdAt: 100
projectOverrides:
  project-stable:
    openaiAccountId: account-stable
"#
    );
    std::fs::write(dir.join(LEGACY_FILENAME), &yaml).unwrap();
    yaml.into_bytes()
}

#[test]
fn migrates_existing_accounts_and_attribution_without_rekeying_or_reidentifying() {
    let dir = TempDir::new().unwrap();
    legacy_v2(dir.path(), "rotating-oauth-secret");
    let store = load_credential_store(dir.path()).unwrap().unwrap();
    assert_eq!(store.user_id, "local-stable");
    assert_eq!(store.git_identities[0].email, "author@example.com");
    assert_eq!(store.accounts[0].id, "account-stable");
    assert_eq!(
        store.accounts[0].project_id.as_deref(),
        Some("project-stable")
    );
    assert_eq!(
        store.project_overrides["project-stable"]
            .openai_account_id
            .as_deref(),
        Some("account-stable")
    );
    assert_eq!(
        store.accounts[0].auth.credential_value(),
        Some("rotating-oauth-secret")
    );
    assert!(!dir.path().join(LEGACY_FILENAME).exists());
    let bytes = std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
    assert!(!bytes.contains("rotating-oauth-secret"));
    let reloaded = load_credential_store(dir.path()).unwrap().unwrap();
    assert_eq!(reloaded.accounts[0].id, "account-stable");
    assert_eq!(
        reloaded.accounts[0].auth.credential_value(),
        Some("rotating-oauth-secret")
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(dir.path().join(CREDENTIALS_FILENAME))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
}

#[test]
fn migrates_v1_filename_and_format_together() {
    let dir = TempDir::new().unwrap();
    let encrypted = encrypt_credential("legacy-openai-key", &get_machine_id()).unwrap();
    std::fs::write(
        dir.path().join(LEGACY_FILENAME),
        format!(
            r#"userId: v1-user
name: Original Author
email: original@example.com
codexAuth:
  type: api_key
  encrypted: {encrypted}
"#
        ),
    )
    .unwrap();
    let store = load_credential_store(dir.path()).unwrap().unwrap();
    assert_eq!(store.user_id, "v1-user");
    assert_eq!(store.git_identities[0].name, "Original Author");
    assert_eq!(
        store.resolve_auth(None, None).codex_auth.unwrap().value(),
        "legacy-openai-key"
    );
    assert!(!dir.path().join(LEGACY_FILENAME).exists());
    let yaml: serde_yaml::Value = serde_yaml::from_str(
        &std::fs::read_to_string(dir.path().join(CREDENTIALS_FILENAME)).unwrap(),
    )
    .unwrap();
    assert_eq!(yaml["version"].as_u64(), Some(2));
}

#[test]
fn sealed_metadata_is_readable_only_after_the_refusal_marker() {
    let dir = TempDir::new().unwrap();
    let slot =
        cairn_secret_store::SecretRef::parse("secret-store/sl_11111111111111111111111111111111")
            .unwrap();
    let metadata = super::super::ProviderMetadata::from(CredentialStore {
        user_id: "synthetic".into(),
        accounts: vec![ProviderAccount {
            id: "acc_example".into(),
            label: "Synthetic account".into(),
            api_provider: ApiProvider::Anthropic,
            source: AccountSource::Configured,
            auth: ProviderAuth::ClaudeProfile {
                oauth: Some(slot.clone()),
            },
            project_id: None,
            sort_order: 0,
            created_at: 0,
            last_used_at: None,
            email: None,
            plan: None,
            plan_choice: None,
            health: None,
        }],
        git_identities: Vec::new(),
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
        config_dir: Default::default(),
    });
    assert!(read_provider_metadata(dir.path()).unwrap().is_none());
    let record = dir.path().join(PROVIDER_MIGRATION_FILE);
    std::fs::write(&record, "sourceSha256: synthetic\n").unwrap();
    write_provider_metadata(dir.path(), metadata).unwrap();
    assert!(read_provider_metadata(dir.path()).is_err());
    assert!(!restore_provider_marker(dir.path()).unwrap());
    write_provider_refusal_marker(dir.path()).unwrap();
    std::fs::remove_file(record).unwrap();
    update_provider_metadata(
        dir.path(),
        || panic!("the existing metadata must be read, not initialized"),
        |metadata| {
            assert!(metadata.accounts[0].is_routed_subscription());
            metadata.accounts[0].plan = Some("synthetic-plan".into());
            Ok(((), true))
        },
    )
    .unwrap();

    let loaded = read_provider_metadata(dir.path()).unwrap().unwrap();
    assert_eq!(loaded.accounts[0].plan.as_deref(), Some("synthetic-plan"));
    assert!(!dir
        .path()
        .join(cairn_secret_store::SECRET_STORE_FILE)
        .exists());
    assert_eq!(loaded.config_dir, dir.path());
    assert!(matches!(
        &loaded.accounts[0].auth,
        ProviderAuth::ClaudeProfile { oauth: Some(found) } if found == &slot
    ));
    assert!(load_credential_store(dir.path()).is_err());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for name in [CREDENTIALS_FILENAME, PROVIDER_METADATA_FILENAME] {
            let mode = std::fs::metadata(dir.path().join(name))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }
}

#[test]
fn a_legacy_save_cannot_overwrite_the_v3_marker() {
    let dir = TempDir::new().unwrap();
    let original = b"version: 3\n";
    std::fs::write(dir.path().join(CREDENTIALS_FILENAME), original).unwrap();
    let store = CredentialStore {
        config_dir: dir.path().to_path_buf(),
        user_id: "synthetic".into(),
        accounts: Vec::new(),
        git_identities: Vec::new(),
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
    };
    assert!(save_credential_store(dir.path(), &store).is_err());
    assert_eq!(
        std::fs::read(dir.path().join(CREDENTIALS_FILENAME)).unwrap(),
        original
    );
}

#[test]
fn invalid_canonical_store_does_not_resurrect_legacy_credentials() {
    let dir = TempDir::new().unwrap();
    let original = legacy_v2(dir.path(), "spent-token");
    std::fs::write(dir.path().join(CREDENTIALS_FILENAME), "version: 999\n").unwrap();
    assert!(load_credential_store(dir.path()).is_err());
    assert_eq!(
        std::fs::read(dir.path().join(LEGACY_FILENAME)).unwrap(),
        original
    );
}

#[test]
fn invalid_legacy_store_is_left_intact() {
    let dir = TempDir::new().unwrap();
    let original = b"version: 999\n";
    std::fs::write(dir.path().join(LEGACY_FILENAME), original).unwrap();
    assert!(load_credential_store(dir.path()).is_err());
    assert_eq!(
        std::fs::read(dir.path().join(LEGACY_FILENAME)).unwrap(),
        original
    );
    assert!(!dir.path().join(CREDENTIALS_FILENAME).exists());
}

#[test]
fn migration_and_updates_share_one_store_lease() {
    let dir = TempDir::new().unwrap();
    legacy_v2(dir.path(), "before-refresh");
    let mut threads = Vec::new();
    for index in 0..8 {
        let path = dir.path().to_path_buf();
        threads.push(std::thread::spawn(move || {
            update_credential_store(&path, None, |store| -> Result<(), String> {
                store
                    .project_overrides
                    .insert(format!("project-{index}"), AccountOverrides::default());
                Ok(())
            })
            .unwrap();
        }));
    }
    for thread in threads {
        thread.join().unwrap();
    }
    let store = load_credential_store(dir.path()).unwrap().unwrap();
    assert_eq!(store.project_overrides.len(), 9);
    assert!(!dir.path().join(LEGACY_FILENAME).exists());
    assert_eq!(
        store.accounts[0].auth.credential_value(),
        Some("before-refresh")
    );
}

#[test]
fn failed_mutation_does_not_replace_the_published_token() {
    let dir = TempDir::new().unwrap();
    legacy_v2(dir.path(), "current-token");
    load_credential_store(dir.path()).unwrap();
    let before = std::fs::read(dir.path().join(CREDENTIALS_FILENAME)).unwrap();
    let result: Result<((), CredentialStore), String> =
        update_credential_store(dir.path(), None, |store| {
            store.accounts.clear();
            Err("reject mutation".into())
        });
    assert!(result.is_err());
    assert_eq!(
        std::fs::read(dir.path().join(CREDENTIALS_FILENAME)).unwrap(),
        before
    );
}
#[test]
fn reading_provider_metadata_does_not_run_migration() {
    let dir = TempDir::new().unwrap();
    let before = legacy_v2(dir.path(), "current-token");
    assert!(read_provider_metadata(dir.path()).is_err());
    assert_eq!(
        std::fs::read(dir.path().join(LEGACY_FILENAME)).unwrap(),
        before
    );
    assert!(!dir.path().join(CREDENTIALS_FILENAME).exists());
}

#[test]
fn legacy_reader_leaves_a_pinned_source_untouched() {
    let dir = TempDir::new().unwrap();
    let bytes = legacy_v2(dir.path(), "synthetic-token");
    std::fs::write(dir.path().join(PROVIDER_MIGRATION_FILE), b"pinned").unwrap();

    assert!(load_credential_store(dir.path()).is_err());
    assert_eq!(
        std::fs::read(dir.path().join(LEGACY_FILENAME)).unwrap(),
        bytes
    );
    assert!(!dir.path().join(CREDENTIALS_FILENAME).exists());
}

#[cfg(unix)]
#[test]
fn dangling_canonical_entry_does_not_fall_back_to_a_legacy_token() {
    let dir = TempDir::new().unwrap();
    let before = legacy_v2(dir.path(), "spent-token");
    std::os::unix::fs::symlink("missing-store", dir.path().join(CREDENTIALS_FILENAME)).unwrap();
    assert!(load_credential_store(dir.path()).is_err());
    assert_eq!(
        std::fs::read(dir.path().join(LEGACY_FILENAME)).unwrap(),
        before
    );
}
