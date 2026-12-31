use super::*;
use serde_json::Value;

const V1: &str = include_str!("../../tests/fixtures/provider-migration/v1-identity.yaml");
const V1_RETIRED: &str =
    include_str!("../../tests/fixtures/provider-migration/v1-retired-claude-identity.yaml");
const V2: &str = include_str!("../../tests/fixtures/provider-migration/v2-credentials.yaml");
const EXPECTED: &str = include_str!("../../tests/fixtures/provider-migration/expected.json");

fn expected() -> Value {
    serde_json::from_str(EXPECTED).unwrap()
}

fn fixture_machine() -> String {
    expected()["machineId"].as_str().unwrap().to_string()
}

fn v1_file(content: &str) -> IdentityFileV1 {
    serde_yaml::from_str(content).unwrap()
}

fn decode_v1(content: &str) -> CredentialStore {
    migrate_v1_to_store(v1_file(content), &fixture_machine()).unwrap()
}

fn ids(store: &CredentialStore) -> Vec<String> {
    store
        .accounts
        .iter()
        .map(|account| account.id.clone())
        .chain(store.git_identities.iter().map(|git| git.id.clone()))
        .collect()
}

fn differing_paths(actual: &Value, expected: &Value, path: &str, found: &mut Vec<String>) {
    match (actual, expected) {
        (Value::Object(left), Value::Object(right)) => {
            let keys: std::collections::BTreeSet<_> = left.keys().chain(right.keys()).collect();
            for key in keys {
                let path = format!("{path}.{key}");
                match (left.get(key), right.get(key)) {
                    (Some(left), Some(right)) => differing_paths(left, right, &path, found),
                    _ => found.push(path),
                }
            }
        }
        (Value::Array(left), Value::Array(right)) if left.len() == right.len() => {
            for (index, (left, right)) in left.iter().zip(right).enumerate() {
                differing_paths(left, right, &format!("{path}[{index}]"), found);
            }
        }
        _ if actual == expected => {}
        _ => found.push(path.to_string()),
    }
}

fn assert_matches_snapshot(store: &CredentialStore, snapshot: Value) {
    let snapshot: CredentialStore = serde_json::from_value(snapshot)
        .unwrap_or_else(|_| panic!("the snapshot is not a credential store"));
    let mut found = Vec::new();
    differing_paths(
        &serde_json::to_value(store).unwrap(),
        &serde_json::to_value(&snapshot).unwrap(),
        "store",
        &mut found,
    );
    assert!(
        found.is_empty(),
        "decoded store differs at {}",
        found.join(", ")
    );
}

fn v1_snapshot(case: &str, store: &CredentialStore) -> Value {
    let mut snapshot = expected()["cases"][case].take();
    let fill = |rows: &mut Value, key: &str, values: Vec<Value>| {
        let rows = rows.as_array_mut().unwrap();
        assert_eq!(rows.len(), values.len(), "{case}: {key} count");
        for (row, value) in rows.iter_mut().zip(values) {
            assert!(row.get(key).is_none(), "{case}: {key} is generated");
            row[key] = value;
        }
    };
    let accounts = &store.accounts;
    fill(
        &mut snapshot["accounts"],
        "id",
        accounts.iter().map(|a| a.id.clone().into()).collect(),
    );
    fill(
        &mut snapshot["accounts"],
        "createdAt",
        accounts.iter().map(|a| a.created_at.into()).collect(),
    );
    fill(
        &mut snapshot["gitIdentities"],
        "id",
        store
            .git_identities
            .iter()
            .map(|g| g.id.clone().into())
            .collect(),
    );
    fill(
        &mut snapshot["retiredLogins"],
        "retiredAt",
        store
            .retired_logins
            .iter()
            .map(|r| r.retired_at.into())
            .collect(),
    );
    snapshot
}

#[test]
fn v1_fixtures_decode_to_their_snapshots() {
    for (case, content) in [
        ("v1-identity.yaml", V1),
        ("v1-retired-claude-identity.yaml", V1_RETIRED),
    ] {
        let before = chrono::Utc::now().timestamp();
        let store = decode_v1(content);
        let after = chrono::Utc::now().timestamp();
        assert_matches_snapshot(&store, v1_snapshot(case, &store));
        assert!(store
            .accounts
            .iter()
            .map(|account| account.created_at)
            .chain(store.retired_logins.iter().map(|login| login.retired_at))
            .all(|at| (before..=after).contains(&at)));
    }
}

#[test]
fn the_v2_fixture_decodes_to_its_snapshot_with_its_own_ids() {
    let (store, migrated) =
        store_from_v2_file(serde_yaml::from_str(V2).unwrap(), &fixture_machine()).unwrap();
    assert!(!migrated);
    assert_matches_snapshot(&store, expected()["cases"]["v2-credentials.yaml"].take());
}

#[test]
fn fixture_credentials_open_only_with_their_source_machine() {
    for content in [V1, V1_RETIRED] {
        assert!(migrate_v1_to_store(v1_file(content), "another-machine").is_err());
    }
    assert!(store_from_v2_file(serde_yaml::from_str(V2).unwrap(), "another-machine").is_err());
}

#[test]
fn legacy_lock_discovery_does_not_decrypt_ciphertext() {
    let mut file = v1_file(V1);
    file.codex_auth = Some(CodexAuthFile::OAuthToken {
        encrypted: "not a sealed value".into(),
    });
    let yaml = serde_yaml::to_string(&file).unwrap();
    let scopes = legacy_account_scopes(&yaml).unwrap();
    let id = v1_record_id("acc", "openai", &file.user_id);
    assert!(scopes.contains(&crate::account_lease_scope(ApiProvider::OpenAI, &id)));
    assert!(migrate_v1_to_store(file, &fixture_machine()).is_err());
}

#[test]
fn v1_record_ids_are_fixed_across_builds() {
    assert_eq!(
        ids(&decode_v1(V1)),
        [
            "acc_442fc1c6-8062-8e8c-85a9-1831b8f56be7",
            "acc_975dbe99-2d8f-8561-9b3a-7eabe014b7e0",
            "acc_30193522-39aa-86d7-acbb-db730a4e4865",
            "gi_2c3b01da-f389-8e8f-8e30-bbe4f40956b3",
        ]
    );
}

#[test]
fn v1_record_ids_survive_changed_credentials_and_attribution() {
    let machine = fixture_machine();
    let original = ids(&decode_v1(V1));
    let mut file = v1_file(V1);
    file.name = "Renamed".into();
    file.email = "renamed@example.invalid".into();
    file.claude_auth = Some(ClaudeAuthFile::ApiKey {
        encrypted: encrypt_credential("rotated-claude", &machine).unwrap(),
    });
    file.codex_auth = Some(CodexAuthFile::ApiKey {
        encrypted: encrypt_credential("rotated-codex", &machine).unwrap(),
    });
    file.github_token = Some(encrypt_credential("rotated-github", &machine).unwrap());
    assert_eq!(ids(&migrate_v1_to_store(file, &machine).unwrap()), original);

    let retired = decode_v1(V1_RETIRED);
    assert_eq!(
        ids(&retired),
        [original[1].clone(), original[3].clone()],
        "a missing Claude account does not shift the other IDs"
    );
}

#[test]
fn v1_record_ids_are_distinct_per_role_and_user_and_keep_the_id_format() {
    let original = ids(&decode_v1(V1));
    let mut file = v1_file(V1);
    file.user_id = "another-user".into();
    let other = ids(&migrate_v1_to_store(file, &fixture_machine()).unwrap());
    let all: std::collections::HashSet<_> = original.iter().chain(&other).collect();
    assert_eq!(all.len(), 8);
    for id in all {
        let encoded = id
            .strip_prefix("acc_")
            .or_else(|| id.strip_prefix("gi_"))
            .unwrap();
        assert_eq!(uuid::Uuid::parse_str(encoded).unwrap().to_string(), encoded);
    }
}
