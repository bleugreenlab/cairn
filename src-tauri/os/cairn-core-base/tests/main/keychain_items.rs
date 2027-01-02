use cairn_core_base::keychain_items::{belongs_to_env, wipe, ItemId, KeychainItems};

use std::sync::Mutex;

#[derive(Default)]
struct FakeKeychain(Mutex<Vec<ItemId>>);

impl KeychainItems for FakeKeychain {
    fn list(&self) -> Result<Vec<ItemId>, String> {
        Ok(self.0.lock().unwrap().clone())
    }

    fn delete(&self, id: &ItemId) -> Result<(), String> {
        self.0.lock().unwrap().retain(|item| item != id);
        Ok(())
    }
}

fn item(service: &str, account: &str) -> ItemId {
    ItemId {
        service: service.into(),
        account: account.into(),
    }
}

fn seeded() -> FakeKeychain {
    let mut items = Vec::new();
    for env in ["prod", "dev"] {
        for family in [
            "secret-store",
            "mcp",
            "mcp-witness",
            "mcp-oauth",
            "ingress-endpoint",
            "inference-deployment",
        ] {
            items.push(item(&format!("computer.cairn.{family}.{env}"), "key"));
        }
    }
    items.extend([
        item("computer.cairn.mcp.prod2", "key"),
        item("cairn-peer-runner", "peer"),
        item("Claude Code-credentials", "me"),
        item("Claude Code-credentials-ab12", "me"),
        item("git:https://github.com", "me"),
        item("SSH", "id_ed25519"),
        item("Codex Auth", "me"),
    ]);
    FakeKeychain(Mutex::new(items))
}

#[test]
fn a_wipe_removes_only_the_active_env_items_and_is_idempotent() {
    for (env, other) in [("dev", "prod"), ("prod", "dev")] {
        let keychain = seeded();
        let before = keychain.list().unwrap();
        let (deleted, failed) = wipe(&keychain, env).unwrap();
        assert_eq!((deleted, failed), (6, 0), "{env}");
        let after = keychain.list().unwrap();
        assert!(after.iter().all(|id| !belongs_to_env(&id.service, env)));
        assert_eq!(after.len(), before.len() - 6);
        assert!(after
            .iter()
            .any(|id| id.service == format!("computer.cairn.mcp.{other}")));
        for foreign in [
            "computer.cairn.mcp.prod2",
            "cairn-peer-runner",
            "Claude Code-credentials",
            "Claude Code-credentials-ab12",
            "git:https://github.com",
            "SSH",
            "Codex Auth",
        ] {
            assert!(after.iter().any(|id| id.service == foreign), "{foreign}");
        }
        assert_eq!(wipe(&keychain, env).unwrap(), (0, 0));
    }
}

#[test]
fn the_env_match_is_exact_on_the_last_segment() {
    assert!(belongs_to_env("computer.cairn.mcp.prod", "prod"));
    assert!(!belongs_to_env("computer.cairn.mcp.prod2", "prod"));
    assert!(!belongs_to_env("computer.cairn.mcp.dev", "prod"));
    assert!(!belongs_to_env("other.cairn.mcp.prod", "prod"));
    assert!(!belongs_to_env("computer.cairn.mcp.prod", ""));
}
