use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ItemId {
    pub service: String,
    pub account: String,
}

pub trait KeychainItems: Send + Sync {
    fn list(&self) -> Result<Vec<ItemId>, String>;
    fn delete(&self, id: &ItemId) -> Result<(), String>;
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct WipePlan {
    pub delete: Vec<ItemId>,
    pub kept: Vec<ItemId>,
}

impl WipePlan {
    pub fn services(&self) -> Vec<String> {
        let mut services: Vec<_> = self.delete.iter().map(|id| id.service.clone()).collect();
        services.sort();
        services.dedup();
        services
    }

    pub fn spared_cairn_services(&self) -> Vec<String> {
        let mut services: Vec<_> = self
            .kept
            .iter()
            .filter(|id| id.service.starts_with(CAIRN_SERVICE_PREFIX))
            .map(|id| id.service.clone())
            .collect();
        services.sort();
        services.dedup();
        services
    }
}

const CAIRN_SERVICE_PREFIX: &str = "computer.cairn.";

pub fn belongs_to_env(service: &str, env: &str) -> bool {
    service.starts_with(CAIRN_SERVICE_PREFIX)
        && !env.is_empty()
        && service
            .rsplit_once('.')
            .is_some_and(|(_, last)| last == env)
}

pub fn plan_keychain_wipe(items: Vec<ItemId>, env: &str) -> WipePlan {
    let (mut delete, mut kept): (Vec<_>, Vec<_>) = items
        .into_iter()
        .partition(|id| belongs_to_env(&id.service, env));
    delete.sort();
    delete.dedup();
    kept.sort();
    kept.dedup();
    WipePlan { delete, kept }
}

pub fn wipe(items: &dyn KeychainItems, env: &str) -> Result<(u64, u64), String> {
    let plan = plan_keychain_wipe(items.list()?, env);
    let mut deleted = 0;
    let mut failed = 0;
    for id in &plan.delete {
        match items.delete(id) {
            Ok(()) => deleted += 1,
            Err(_) => failed += 1,
        }
    }
    Ok((deleted, failed))
}

pub fn secret_store_key_file(user_home: &Path, env: &str) -> PathBuf {
    user_home
        .join(".config")
        .join("cairn")
        .join(format!("secret-store-{env}.key"))
}

#[cfg(target_os = "macos")]
pub struct SystemKeychain;

#[cfg(target_os = "macos")]
impl KeychainItems for SystemKeychain {
    fn list(&self) -> Result<Vec<ItemId>, String> {
        use security_framework::item::{ItemClass, ItemSearchOptions, Limit};

        const NOT_FOUND: i32 = -25300;
        let results = match ItemSearchOptions::new()
            .class(ItemClass::generic_password())
            .load_attributes(true)
            .limit(Limit::All)
            .search()
        {
            Ok(results) => results,
            Err(error) if error.code() == NOT_FOUND => return Ok(Vec::new()),
            Err(error) => return Err(error.to_string()),
        };
        Ok(results
            .iter()
            .filter_map(|result| result.simplify_dict())
            .filter_map(|attributes| {
                Some(ItemId {
                    service: attributes.get("svce")?.clone(),
                    account: attributes.get("acct").cloned().unwrap_or_default(),
                })
            })
            .collect())
    }

    fn delete(&self, id: &ItemId) -> Result<(), String> {
        const NOT_FOUND: i32 = -25300;
        match security_framework::passwords::delete_generic_password(&id.service, &id.account) {
            Ok(()) => Ok(()),
            Err(error) if error.code() == NOT_FOUND => Ok(()),
            Err(error) => Err(error.to_string()),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    pub(crate) struct FakeKeychain(pub Mutex<Vec<ItemId>>);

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
}
