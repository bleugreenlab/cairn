use cairn_backup::teardown::export::scrub::{
    render_receipt_markdown, scrub_receipt, LeftoverReason, ReceiptLeftover, ReceiptProjection,
};
use cairn_common::identity::PrincipalRef;
use cairn_common::workspace_teardown::export::{ExportError, SecretLocator};
use cairn_common::workspace_teardown::{ProviderCliLogin, TeardownMode, UntouchedRemoteStore};
use cairn_core::security::export_scrub::testing::{add_credential, checked_json, lenient_seed};
use cairn_core::security::export_scrub::ExportScrubSeed;
use serde_json::Value;

use sha2::{Digest, Sha256};

#[test]
fn historical_secret_and_digest_are_scrubbed_without_removing_provenance() {
    let secret = "fixture-ç\\n-secret-2049";
    let digest = format!("{:x}", Sha256::digest(secret));
    let mut seed = ExportScrubSeed::default();
    seed.add_sensitive(secret.as_bytes()).unwrap();
    let scrub = seed.finish().unwrap();
    let value = serde_json::json!({
        (secret): digest.to_ascii_uppercase(),
        (digest.as_str()): "second",
        "principal": { "id": "9a98e9d3fe9dd59c5bf40b844434a3db" }
    });
    let safe = checked_json(&scrub, value).unwrap();
    let decoded: Value = serde_json::from_str(&safe).unwrap();
    let a = &decoded["[REDACTED]"];
    let b = &decoded["[REDACTED] (2)"];
    assert!((a == "second" && b == "[REDACTED]") || (b == "second" && a == "[REDACTED]"));
    assert_eq!(
        decoded["principal"]["id"],
        "9a98e9d3fe9dd59c5bf40b844434a3db"
    );
    assert!(!safe.contains(&digest));
}

fn projection(leftover: &str, remote_locator: &str) -> ReceiptProjection {
    ReceiptProjection {
        principal: PrincipalRef::Machine {
            device_id: "owner-device".into(),
        },
        method: cairn_common::identity::VerificationMethod::DeviceOwnerAuthentication,
        verified_at: 42,
        mode: TeardownMode::FullUninstall,
        export_folder: None,
        revocations: Vec::new(),
        leftovers: vec![ReceiptLeftover {
            locator: leftover.into(),
            reason: LeftoverReason::TokensRemainValidAtProvider,
        }],
        remote_executors: Vec::new(),
        fleet_issues: Vec::new(),
        remote_clients_revoked: Vec::new(),
        revoked_not_in_preview: Vec::new(),
        remote_clients_left: Vec::new(),
        paired_phones: Vec::new(),
        untouched_remote_stores: vec![UntouchedRemoteStore {
            kind: cairn_common::workspace_teardown::RemoteStoreKind::BackupS3,
            locator: remote_locator.into(),
            rotate_credentials: true,
        }],
        escrow: None,
        external_mcp_entries: Vec::new(),
        untouched_provider_clis: ProviderCliLogin::ALL.to_vec(),
        planned_local_removals: Vec::new(),
        shared_kept: Vec::new(),
        keychain_planned: None,
        deletion_halted: false,
    }
}

#[test]
fn receipt_scrubbing_removes_tokens_keys_and_their_digests_from_json_and_markdown() {
    let token = "fixture-session-token-2049-abcdef";
    let key_hex = hex::encode(Sha256::digest(b"fixture 32-byte key material"));
    let token_digest = format!("{:x}", Sha256::digest(token));
    let mut seed = ExportScrubSeed::default();
    seed.add_sensitive(token.as_bytes()).unwrap();
    seed.add_sensitive(key_hex.as_bytes()).unwrap();
    let scrub = seed.finish().unwrap();
    let receipt = scrub_receipt(
        &projection(
            &format!("{token} {token_digest}"),
            &format!("s3://bucket/{key_hex}"),
        ),
        &scrub,
    )
    .unwrap();
    let decoded: Value = serde_json::from_str(&receipt).unwrap();
    assert_eq!(decoded["verifiedAt"], 42);
    assert!(receipt.contains("owner-device"));
    let markdown = render_receipt_markdown(&receipt, &scrub).unwrap();
    for rendered in [&receipt, &markdown] {
        assert!(!rendered.contains(token));
        assert!(!rendered.contains(&token_digest));
        assert!(!rendered.contains(&key_hex));
    }
    assert!(markdown.contains("owner-device"));
}

#[test]
fn a_short_credential_blocks_only_strict_seeding_and_names_its_locator() {
    let locator = SecretLocator::SecretStoreSlot {
        slot: "s3.cairn/secret".into(),
    };
    let mut strict = ExportScrubSeed::default();
    assert_eq!(
        add_credential(&mut strict, &locator, b"short"),
        Err(ExportError::Scrub {
            locator: Some(locator.clone())
        })
    );
    let mut lenient = lenient_seed();
    assert_eq!(add_credential(&mut lenient, &locator, b"short"), Ok(()));
    let error = serde_json::to_string(&ExportError::Scrub {
        locator: Some(locator),
    })
    .unwrap();
    assert!(!error.contains("short"));
}
