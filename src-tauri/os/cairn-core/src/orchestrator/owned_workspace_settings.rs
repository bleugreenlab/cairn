use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::LazyLock;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use jsonwebtoken::{Algorithm, EncodingKey};

use cairn_config::build_services::BuildServiceConfig;
use cairn_core_base::identity::GitIdentity;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::Orchestrator;
use crate::credentials::CredentialStore;

pub struct WorkspacePreview {
    pub from_digest: String,
    pub before: Value,
    pub after: Value,
    pub consequences: Vec<String>,
    pub requires_luv: bool,
}

const STALE: &str = "Settings changed; read this section and propose again";

fn check_digest(expected: Option<&str>, actual: &str) -> Result<(), String> {
    if expected.is_some_and(|expected| expected != actual) {
        return Err(STALE.into());
    }
    Ok(())
}

fn safe(value: &Value) -> Result<(), String> {
    fn unsafe_text(s: &str) -> bool {
        s.chars().any(|c| c.is_control() || matches!(c,
            '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
    }
    fn unsafe_strings(value: &Value, sanitizer: &mut crate::security::Sanitizer<'_>) -> bool {
        match value {
            Value::String(s) => unsafe_text(s),
            Value::Object(map) => map.iter().any(|(key, v)| {
                unsafe_text(key)
                    || sanitizer.text(key) != key.as_str()
                    || unsafe_strings(v, sanitizer)
            }),
            Value::Array(items) => items.iter().any(|v| unsafe_strings(v, sanitizer)),
            _ => false,
        }
    }
    let mut scrubbed = value.clone();
    let policy = crate::security::RedactionPolicy::default();
    let mut sanitizer = crate::security::Sanitizer::structural(&policy);
    sanitizer.json(&mut scrubbed);
    if &scrubbed != value || unsafe_strings(value, &mut sanitizer) {
        return Err("Settings drafts cannot include credentials or control characters".into());
    }
    Ok(())
}

fn digest(value: &Value) -> String {
    let mut canonical = value.clone();
    canonical.sort_all_objects();
    format!("{:x}", Sha256::digest(canonical.to_string()))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GitAdd {
    label: String,
    name: String,
    email: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GitUpdate {
    id: String,
    label: Option<String>,
    name: Option<String>,
    email: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct GitIntent {
    add: Vec<GitAdd>,
    update: Vec<GitUpdate>,
    remove: Vec<String>,
    order: Option<Vec<String>>,
}

fn git_projection(identities: &[GitIdentity]) -> Value {
    let mut ordered: Vec<_> = identities.iter().collect();
    ordered.sort_by_key(|identity| identity.sort_order);
    let fields: BTreeMap<_, _> = ordered
        .iter()
        .map(|g| {
            (
                &g.id,
                json!({"label": g.label, "name": g.name, "email": g.email}),
            )
        })
        .collect();
    let precedence: Vec<_> = ordered.iter().map(|g| &g.id).collect();
    json!({"identities": fields, "precedence": precedence})
}

fn git_references(store: &CredentialStore) -> BTreeMap<&str, &str> {
    store
        .project_overrides
        .iter()
        .filter_map(|(project, o)| {
            let inline = matches!((&o.git_name, &o.git_email), (Some(name), Some(email))
            if !name.trim().is_empty() && !email.trim().is_empty());
            if inline {
                None
            } else {
                o.git_identity_id
                    .as_deref()
                    .map(|id| (project.as_str(), id))
            }
        })
        .collect()
}

fn git_baseline(store: &CredentialStore) -> Result<(Value, String), String> {
    let projection = git_projection(&store.git_identities);
    let dependency = json!([projection, git_references(store)]);
    safe(&dependency)?;
    Ok((projection, digest(&dependency)))
}

fn read_git_store(orch: &Orchestrator) -> Result<CredentialStore, String> {
    crate::credentials::store::read_credential_snapshot(&orch.config_dir)
        .map_err(|_| "Cannot read workspace Git identities".to_string())?
        .or_else(|| orch.get_credential_store())
        .map_or_else(|| Ok(empty_git_store(orch)), Ok)
}

fn empty_git_store(orch: &Orchestrator) -> CredentialStore {
    CredentialStore {
        user_id: format!("local-{}", uuid::Uuid::new_v4()),
        accounts: Vec::new(),
        git_identities: Vec::new(),
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
        config_dir: orch.config_dir.clone(),
    }
}

pub fn git_snapshot(orch: &Orchestrator) -> Result<(Value, String), String> {
    git_baseline(&read_git_store(orch)?)
}

fn git_candidate(
    store: &CredentialStore,
    value: &Value,
    expected: Option<&str>,
) -> Result<(WorkspacePreview, Vec<GitIdentity>), String> {
    fn contains_signing_field(value: &Value) -> bool {
        match value {
            Value::Object(map) => map.iter().any(|(key, child)| {
                let key = key.to_ascii_lowercase().replace(['_', '-'], "");
                key.contains("signing")
                    || key.contains("gpg")
                    || key.contains("ssh")
                    || matches!(
                        key.as_str(),
                        "key" | "keyref" | "keyid" | "publickey" | "privatekey" | "fingerprint"
                    )
                    || contains_signing_field(child)
            }),
            Value::Array(items) => items.iter().any(contains_signing_field),
            _ => false,
        }
    }
    if contains_signing_field(value) {
        return Err("Git identities carry no signing key; signing isn't configurable here.".into());
    }
    safe(value)?;
    let intent: GitIntent = serde_json::from_value(value.clone())
        .map_err(|_| "Expected Git identity add, update, remove or order operations; signing keys are not workspace identity fields".to_string())?;
    let (before, from_digest) = git_baseline(store)?;
    check_digest(expected, &from_digest)?;
    let mut next = store.git_identities.clone();
    next.sort_by_key(|g| g.sort_order);
    let old_default = store
        .git_identities
        .iter()
        .min_by_key(|g| g.sort_order)
        .map(|g| (&g.id, &g.name, &g.email));
    let mut requires_luv = !intent.add.is_empty();
    let mut touched = BTreeSet::new();
    for edit in intent.update {
        if !touched.insert(edit.id.clone()) {
            return Err("A Git identity may be edited only once per draft".into());
        }
        let g = next
            .iter_mut()
            .find(|g| g.id == edit.id)
            .ok_or("Unknown Git identity in update")?;
        if let Some(label) = edit.label {
            require_nonblank(&label)?;
            g.label = label;
        }
        if let Some(name) = edit.name {
            require_nonblank(&name)?;
            requires_luv |= g.name != name;
            g.name = name;
        }
        if let Some(email) = edit.email {
            require_nonblank(&email)?;
            requires_luv |= g.email != email;
            g.email = email;
        }
    }
    for id in intent.remove {
        if !touched.insert(id.clone()) || !next.iter().any(|g| g.id == id) {
            return Err("Unknown or repeated Git identity in removal".into());
        }
        next.retain(|g| g.id != id);
    }
    let mut added_refs = BTreeMap::new();
    for (index, entry) in intent.add.into_iter().enumerate() {
        require_nonblank(&entry.label)?;
        require_nonblank(&entry.name)?;
        require_nonblank(&entry.email)?;
        let id = format!("gi_{}", &digest(&json!([from_digest, index]))[..32]);
        if next.iter().any(|g| g.id == id) {
            return Err("Generated Git identity ID conflicts with an existing identity".into());
        }
        added_refs.insert(format!("new:{}", index + 1), id.clone());
        next.push(GitIdentity {
            id,
            label: entry.label,
            name: entry.name,
            email: entry.email,
            sort_order: 0,
        });
    }
    if let Some(order) = intent.order {
        let order: Vec<_> = order
            .into_iter()
            .map(|reference| added_refs.get(&reference).cloned().unwrap_or(reference))
            .collect();
        let ordered_ids: BTreeSet<_> = order.iter().collect();
        if order.len() != next.len()
            || ordered_ids.len() != next.len()
            || !next.iter().all(|g| ordered_ids.contains(&g.id))
        {
            return Err("Order must list every final Git identity exactly once; refer to additions as new:1, new:2, and so on.".into());
        }
        let mut by_id: BTreeMap<_, _> = next.into_iter().map(|g| (g.id.clone(), g)).collect();
        next = order
            .into_iter()
            .filter_map(|id| by_id.remove(&id))
            .collect();
    }
    for (index, g) in next.iter_mut().enumerate() {
        g.sort_order = i32::try_from(index).map_err(|_| "Too many Git identities")?;
    }
    let mut consequences = Vec::new();
    let new_default = next.first().map(|g| (&g.id, &g.name, &g.email));
    if old_default != new_default {
        requires_luv = true;
        consequences.push(match new_default {
            Some((_, name, email)) => {
                format!("Workspace default commit identity becomes {name} <{email}>.")
            }
            None => "There will be no configured workspace default commit identity.".into(),
        });
    }
    let affected_projects = git_references(store)
        .values()
        .filter(|id| {
            store.git_identities.iter().any(|g| g.id == **id) && !next.iter().any(|g| g.id == **id)
        })
        .count();
    if affected_projects != 0 {
        requires_luv = true;
        consequences.push(format!("{affected_projects} project identity selection(s) will fall back to the workspace default."));
    }
    let after = git_projection(&next);
    Ok((
        WorkspacePreview {
            from_digest,
            before,
            after,
            consequences,
            requires_luv,
        },
        next,
    ))
}

pub fn preview_git(
    orch: &Orchestrator,
    value: &Value,
    expected: Option<&str>,
) -> Result<WorkspacePreview, String> {
    git_candidate(&read_git_store(orch)?, value, expected).map(|(preview, _)| preview)
}

pub fn apply_git(
    orch: &Orchestrator,
    value: &Value,
    expected: &str,
    attribution: Value,
) -> Result<(), String> {
    let changed = orch.credential_store_handle().update_if_changed(
        || empty_git_store(orch),
        |store| {
            let (preview, next) = git_candidate(store, value, Some(expected))?;
            let changed = preview.before != preview.after;
            if changed {
                store.git_identities = next;
            }
            Ok((changed, changed))
        },
    )?;
    if changed {
        let _ = orch.services.emitter.emit(
            "config-changed",
            json!({
                "entity_type": "identity", "attribution": attribution,
            }),
        );
    }
    Ok(())
}

fn require_nonblank(value: &str) -> Result<(), String> {
    if value.trim().is_empty() {
        Err("Settings fields must not be blank".into())
    } else {
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", deny_unknown_fields)]
enum BuildIntent {
    Upsert {
        name: String,
        config: Box<BuildServiceConfig>,
    },
    Enable {
        name: String,
        enabled: bool,
    },
    Delete {
        name: String,
    },
}

fn validate_build_credentials(config: &BuildServiceConfig) -> Result<(), String> {
    let ready = config.ready.iter();
    let argv = config.start.iter().chain(
        ready
            .clone()
            .flat_map(|probe| probe.command.iter().chain(&probe.round_trip).flatten()),
    );
    if config
        .env
        .keys()
        .chain(config.launch_env.keys())
        .any(|key| credential_key(key))
        || argv.clone().any(|arg| {
            arg.split_ascii_whitespace().any(|word| {
                word.split_once('=')
                    .is_some_and(|(key, _)| credential_key(key))
                    || (word.starts_with('-') && credential_key(word))
            })
        })
        || argv
            .map(String::as_str)
            .chain(
                config
                    .env
                    .values()
                    .chain(config.launch_env.values())
                    .map(String::as_str),
            )
            .chain(
                config
                    .state_dir
                    .iter()
                    .chain(&config.write)
                    .map(String::as_str),
            )
            .chain(ready.filter_map(|probe| probe.tcp.as_deref()))
            .any(has_url_userinfo)
    {
        return Err("Build service drafts cannot include inline credentials".into());
    }
    Ok(())
}

fn has_url_userinfo(text: &str) -> bool {
    text.match_indices("//").any(|(index, _)| {
        text[index + 2..]
            .split(|c: char| matches!(c, '/' | '\\' | '?' | '#') || c.is_whitespace())
            .next()
            .is_some_and(|authority| authority.contains('@'))
    })
}

fn saved_build_projection(services: &BuildServices) -> Value {
    fn withheld_argv(argv: &[String]) -> Option<&'static str> {
        (!argv.is_empty()).then_some("Command withheld")
    }

    fn env_names(env: &HashMap<String, String>) -> Option<Value> {
        (!env.is_empty()).then(|| {
            Value::Object(
                env.keys()
                    .filter(|key| safe(&json!(key)).is_ok() && !has_url_userinfo(key))
                    .map(|key| (key.clone(), Value::Null))
                    .collect(),
            )
        })
    }

    fn display_text(text: &str) -> &str {
        if has_url_userinfo(text) || safe(&json!(text)).is_err() {
            "Value withheld"
        } else {
            text
        }
    }

    Value::Object(
        services
            .iter()
            .map(|(name, config)| {
                let mut value = json!({"enabled": config.enabled});
                if let Some(start) = withheld_argv(&config.start) {
                    value["start"] = json!(start);
                }
                if let Some(ready) = &config.ready {
                    let mut probe = json!({});
                    if let Some(command) = &ready.command {
                        probe["command"] = json!(withheld_argv(command));
                    }
                    if let Some(round_trip) = &ready.round_trip {
                        probe["roundTrip"] = json!(withheld_argv(round_trip));
                    }
                    if let Some(tcp) = &ready.tcp {
                        probe["tcp"] = json!(display_text(tcp));
                    }
                    value["ready"] = probe;
                }
                if let Some(state_dir) = &config.state_dir {
                    value["stateDir"] = json!(display_text(state_dir));
                }
                if !config.write.is_empty() {
                    value["write"] = json!(config
                        .write
                        .iter()
                        .map(|path| display_text(path))
                        .collect::<Vec<_>>());
                }
                if let Some(env) = env_names(&config.env) {
                    value["env"] = env;
                }
                if let Some(env) = env_names(&config.launch_env) {
                    value["launchEnv"] = env;
                }
                (name.clone(), value)
            })
            .collect(),
    )
}

fn credential_key(key: &str) -> bool {
    let normalized = key.to_ascii_lowercase().replace(['-', '_'], "");
    [
        "password",
        "passwd",
        "token",
        "apikey",
        "accesskey",
        "accesskeyid",
        "privatekey",
        "secret",
        "authorization",
    ]
    .iter()
    .any(|suffix| normalized.ends_with(suffix))
}

type BuildServices = HashMap<String, BuildServiceConfig>;

fn build_baseline(
    services: &BuildServices,
    unsupported: Option<&str>,
) -> Result<(Value, String), String> {
    // WHY: a public revision must detect changes to withheld values without
    // making them guessable offline. After daemon restart, old drafts go stale.
    static REVISION_KEY: LazyLock<EncodingKey> =
        LazyLock::new(|| EncodingKey::from_secret(&rand::random::<[u8; 32]>()));
    let mut canonical =
        serde_json::to_value(services).map_err(|_| "Cannot compare build services")?;
    canonical.sort_all_objects();
    let revision = jsonwebtoken::crypto::sign(
        json!([canonical, unsupported]).to_string().as_bytes(),
        &REVISION_KEY,
        Algorithm::HS256,
    )
    .map_err(|_| "Cannot compare build services")?;
    let revision = URL_SAFE_NO_PAD
        .decode(revision)
        .map_err(|_| "Cannot compare build services")?;
    Ok((saved_build_projection(services), hex::encode(revision)))
}

pub fn build_snapshot(orch: &Orchestrator) -> Result<(Value, String), String> {
    build_baseline(
        &cairn_config::settings::load_build_services_checked(&orch.config_dir)?,
        super::build_services::service_sandbox_unsupported(),
    )
}

fn build_candidate(
    services: &BuildServices,
    value: &Value,
    expected: Option<&str>,
    unsupported: Option<&str>,
) -> Result<(WorkspacePreview, BuildServices), String> {
    safe(value)?;
    if let Some(config) = value.get("config").and_then(Value::as_object) {
        if config.keys().any(|key| {
            ![
                "enabled",
                "start",
                "ready",
                "stateDir",
                "write",
                "env",
                "launchEnv",
            ]
            .contains(&key.as_str())
        }) || config
            .get("ready")
            .and_then(Value::as_object)
            .is_some_and(|ready| {
                ready
                    .keys()
                    .any(|key| !["tcp", "command", "roundTrip"].contains(&key.as_str()))
            })
        {
            return Err("Unknown build service configuration field".into());
        }
    }
    let intent: BuildIntent = serde_json::from_value(value.clone())
        .map_err(|_| "Expected a build service upsert, enable or delete operation".to_string())?;
    let (before, from_digest) = build_baseline(services, unsupported)?;
    check_digest(expected, &from_digest)?;
    let mut next = services.clone();
    let upsert = matches!(&intent, BuildIntent::Upsert { .. });
    let name = match intent {
        BuildIntent::Upsert { name, config } => {
            validate_build_credentials(&config)?;
            validate_build_config(&config)?;
            if name.contains(['/', '\\', ':']) || matches!(name.as_str(), "." | "..") {
                return Err("Build service names cannot contain path separators".into());
            }
            require_nonblank(&name)?;
            next.insert(name.clone(), *config);
            name
        }
        BuildIntent::Enable { name, enabled } => {
            require_nonblank(&name)?;
            let config = next.get_mut(&name).ok_or("Unknown build service")?;
            config.enabled = enabled;
            if enabled {
                validate_build_config(config)?;
            }
            name
        }
        BuildIntent::Delete { name } => {
            require_nonblank(&name)?;
            next.remove(&name);
            name
        }
    };
    let old = services.get(&name);
    let new = next.get(&name);
    let mut after = saved_build_projection(&next);
    let mut consequences = Vec::new();
    if old != new {
        if let Some(config) = new.filter(|_| upsert) {
            after[&name] =
                serde_json::to_value(config).map_err(|_| "Cannot project build service draft")?;
        }
        if let Some(reason) = unsupported.filter(|_| new.is_some_and(|config| config.enabled)) {
            consequences.push(format!(
                "The service stays disabled and does not launch: {reason}."
            ));
        } else if new.is_some_and(|config| config.enabled) {
            consequences
                .push("The runner will reconcile enabled build services after saving.".into());
        } else if old.is_some_and(|config| config.enabled) || (old.is_some() && new.is_none()) {
            consequences.push("An already-running daemon is not stopped by this change; use Restart build services to stop it.".into());
        }
    }
    let requires_luv = new.is_some_and(|new| {
        old.is_none_or(|old| {
            old.start != new.start
                || old.env != new.env
                || old.launch_env != new.launch_env
                || old.write != new.write
                || old.state_dir != new.state_dir
                || old.ready != new.ready
                || (!old.enabled && new.enabled)
        })
    });
    Ok((
        WorkspacePreview {
            from_digest,
            before,
            after,
            consequences,
            requires_luv,
        },
        next,
    ))
}

fn validate_build_config(config: &BuildServiceConfig) -> Result<(), String> {
    if config.enabled || !config.start.is_empty() {
        validate_command(&config.start)?;
    }
    if let Some(ready) = &config.ready {
        for command in ready.command.iter().chain(&ready.round_trip) {
            validate_command(command)?;
        }
        if let Some(tcp) = &ready.tcp {
            require_nonblank(tcp)?;
        }
    }
    for path in config.state_dir.iter().chain(&config.write) {
        require_nonblank(path)?;
    }
    for key in config.env.keys().chain(config.launch_env.keys()) {
        require_nonblank(key)?;
        if key.contains('=') {
            return Err("Build service environment names cannot contain '='".into());
        }
    }
    Ok(())
}

fn validate_command(command: &[String]) -> Result<(), String> {
    require_nonblank(
        command
            .first()
            .ok_or("A build service command needs an executable")?,
    )
}

pub fn preview_build(
    orch: &Orchestrator,
    value: &Value,
    expected: Option<&str>,
) -> Result<WorkspacePreview, String> {
    let services = cairn_config::settings::load_build_services_checked(&orch.config_dir)?;
    build_candidate(
        &services,
        value,
        expected,
        super::build_services::service_sandbox_unsupported(),
    )
    .map(|(preview, _)| preview)
}

pub async fn apply_build(orch: &Orchestrator, value: &Value, expected: &str) -> Result<(), String> {
    let orch = orch.clone();
    let value = value.clone();
    let expected = expected.to_owned();
    tokio::task::spawn_blocking(move || {
        let changed =
            cairn_config::settings::mutate_build_services(&orch.config_dir, |services| {
                let (_, next) = build_candidate(
                    services,
                    &value,
                    Some(&expected),
                    super::build_services::service_sandbox_unsupported(),
                )?;
                let changed = *services != next;
                if changed {
                    *services = next;
                }
                Ok(changed)
            })?;
        if changed {
            orch.ensure_build_services_ready();
        }
        Ok(())
    })
    .await
    .map_err(|_| {
        "Build service mutation or reconciliation did not finish; read settings before retrying"
            .to_string()
    })?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn git_order_must_match_final_identities_and_updates_the_default() {
        let store = CredentialStore {
            user_id: "test".into(),
            accounts: vec![],
            git_identities: ["a", "b"]
                .into_iter()
                .enumerate()
                .map(|(i, id)| GitIdentity {
                    id: id.into(),
                    label: id.into(),
                    name: id.into(),
                    email: format!("{id}@example.test"),
                    sort_order: i as i32,
                })
                .collect(),
            project_overrides: Default::default(),
            retired_logins: vec![],
            config_dir: Default::default(),
        };
        let (_, baseline) = git_baseline(&store).unwrap();
        let (preview, next) =
            git_candidate(&store, &json!({"order": ["b", "a"]}), Some(&baseline)).unwrap();
        assert!(preview.requires_luv);
        assert_eq!(preview.after["precedence"], json!(["b", "a"]));
        assert_eq!(next[0].sort_order, 0);
        let mut additions = json!({
            "add": [{"label": "Work", "name": "Work Name", "email": "work@example.test"}],
            "order": ["new:1", "a", "b"]
        });
        let (preview, next) = git_candidate(&store, &additions, Some(&baseline)).unwrap();
        assert!(preview.requires_luv);
        assert_eq!(next[0].email, "work@example.test");
        assert_eq!(preview.after["precedence"], json!([next[0].id, "a", "b"]));
        additions["order"] = json!(["new:2", "a", "b"]);
        assert!(git_candidate(&store, &additions, Some(&baseline)).is_err());
        assert!(git_candidate(
            &store,
            &json!({"remove":["a"],"order":["a","b"]}),
            Some(&baseline)
        )
        .is_err());
        assert!(git_candidate(&store, &json!({}), Some("old baseline")).is_err());
        let signing = json!({"update": [{"id": "a", "signingKeyRef": "sentinel"}]});
        let error = git_candidate(&store, &signing, Some(&baseline))
            .err()
            .unwrap();
        assert_eq!(
            error,
            "Git identities carry no signing key; signing isn't configurable here."
        );
        assert!(!error.contains("sentinel"));
        assert_eq!(git_baseline(&store).unwrap().1, baseline);
    }

    #[test]
    fn build_draft_preserves_argv_and_binds_launch_support() {
        let services = HashMap::new();
        let value = json!({"op":"upsert","name":"cache","config":{
            "enabled":true, "start":["cache", "--option=two words", ""]}});
        let (preview, next) = build_candidate(&services, &value, None, Some("no sandbox")).unwrap();
        assert_eq!(preview.after["cache"]["start"], value["config"]["start"]);
        assert!(preview.requires_luv);
        assert!(preview.consequences[0].contains("does not launch"));
        assert!(build_candidate(&services, &value, Some(&preview.from_digest), None).is_err());
        let (preview, _) = build_candidate(
            &next,
            &json!({"op":"enable","name":"cache","enabled":false}),
            None,
            None,
        )
        .unwrap();
        assert!(!preview.requires_luv);
        assert!(preview.consequences[0].contains("not stopped"));
        for config in [
            json!({"start":["cache", "--token", "sentinel"]}),
            json!({"env":{"API_KEY":"sentinel"}}),
            json!({"env":{"AWS_SECRET_ACCESS_KEY":"sentinel"}}),
            json!({"launchEnv":{"AWS_ACCESS_KEY_ID":"sentinel"}}),
            json!({"launchEnv":{"CACHE_URL":"redis://:sentinel@host"}}),
            json!({"start":["cache", "--endpoint=redis://user:sentinel@host"]}),
            json!({"ready":{"command":["cache", "redis://sentinel@host"]}}),
            json!({"ready":{"roundTrip":["cache", "--secret-access-key=sentinel"]}}),
            json!({"start":["cache", "\u{202e}"]}),
            json!({"launchEnv":{"PASSWORD":"sentinel"}}),
        ] {
            let err = build_candidate(
                &services,
                &json!({"op":"upsert","name":"cache","config":config}),
                None,
                None,
            )
            .err()
            .unwrap();
            assert!(!err.contains("sentinel"));
        }
    }
}
