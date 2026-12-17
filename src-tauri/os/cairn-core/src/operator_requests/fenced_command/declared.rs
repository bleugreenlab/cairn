//! Project-declared approved commands (`approvedCommands` in
//! `.cairn/config.yaml`), as `fenced_command` resolves, freezes, rechecks and
//! lands them.
//!
//! A declaration is executable text, so it is read only from the project's
//! governing config: for an in-tree project the default branch's tip, so
//! changing it means landing a change on that branch under the project's own
//! landing path; for a workspace-held project the config store's current HEAD,
//! never a tree. The act binds the default branch's tip and the digest of the
//! declaration, and every recheck reads the declaration again. A declaration
//! that changed since the card was shown is a different act and is refused.
//!
//! A `lands` act runs at the tip standing when it is claimed (a card may wait
//! for hours while the branch moves), so what it binds is the declaration and
//! each param's resolution (for a release version, `sm` from `0.13.8` to
//! `0.13.9`), never one commit's bytes. Its sealed commit carries
//! `Cairn-Request-Act: <sha256 of the encoded act>`, and that trailer on the
//! default branch is how every later path adopts the commit instead of running
//! the command a second time.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_common::executor_protocol::ExecutorInspection;
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::{
    DeclaredAct, DeclaredCommandTarget, DeclaredLands, DeclaredParam, DeclaredPublish,
    DeclaredThen, DeclaredVersionRead, FencedCommandAct, ThenList,
};
use cairn_common::run_contract::RUN_BATCH_CEILING_MS;
use cairn_db::turso::params;

use super::ExecutorFloor;
use crate::config::project_settings::{
    parse_project_settings, ApprovedCommandAction, ApprovedCommandParam, ApprovedCommandPublish,
    ApprovedCommandSpec, ApprovedCommandThen, REHEARSE_MAIN,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

use crate::config::project_source::{resolve as resolve_project_config, Revision, CONFIG_REL_PATH};
use crate::config::project_source_context::ProjectSourceContext;
use crate::config::tree_readers::JjStoreTree;

/// The trailer naming the act a declared command's sealed commit performs.
pub(crate) const REQUEST_ACT_TRAILER: &str = "Cairn-Request-Act";

pub(crate) const DECLARATION_CHANGED: &str = "the declaration changed since this card was shown; nothing ran. The card is current; accept again to run what main declares now";

/// Refuses a declared command that lands a commit on a project whose
/// `human_base_merge_policy` is anything but `disabled`: a desktop acceptance
/// cannot supply the provably-human base-merge approval that policy demands.
pub(crate) async fn landing_policy(
    orch: &Orchestrator,
    project_id: &str,
    command_name: &str,
) -> Result<(), String> {
    if project_id.trim().is_empty() {
        return Err(format!("Declared command '{command_name}' is unavailable: the canonical target project's human_base_merge_policy cannot be identified"));
    }
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let policy =
        crate::projects::human_base_merge_policy::read_policy(&db, None, project_id).await?;
    if policy.state != "disabled" {
        return Err(format!("Declared command '{command_name}' refuses human_base_merge_policy={}: desktop acceptance cannot supply provably-human base-merge approval. Use the project's approved human landing path, or wait for a stronger approval adapter; this request cannot bypass that policy.", policy.state));
    }
    Ok(())
}

/// Plain release versions only: a parameter cannot smuggle prerelease or build
/// metadata into the command it is substituted into.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ReleaseVersion(pub u64, pub u64, pub u64);

impl ReleaseVersion {
    pub(crate) fn parse(value: &str) -> Result<Self, String> {
        let invalid = || {
            format!("Invalid release version '{value}': use sm, md, lg or plain X.Y.Z (no prerelease/build metadata)")
        };
        let parts: Vec<_> = value.split('.').collect();
        if parts.len() != 3 {
            return Err(invalid());
        }
        let mut numbers = [0; 3];
        for (index, part) in parts.iter().enumerate() {
            if part.is_empty()
                || !part.bytes().all(|byte| byte.is_ascii_digit())
                || (part.len() > 1 && part.starts_with('0'))
            {
                return Err(invalid());
            }
            numbers[index] = part.parse().map_err(|_| invalid())?;
        }
        Ok(Self(numbers[0], numbers[1], numbers[2]))
    }

    /// Resolves `sm`, `md` or `lg` against `self` as the current version, or
    /// accepts a plain `X.Y.Z` strictly greater than it.
    pub(crate) fn resolve(self, requested: &str) -> Result<Self, String> {
        let overflow = || "release version component overflows".to_string();
        match requested {
            "sm" => Ok(Self(
                self.0,
                self.1,
                self.2.checked_add(1).ok_or_else(overflow)?,
            )),
            "md" => Ok(Self(self.0, self.1.checked_add(1).ok_or_else(overflow)?, 0)),
            "lg" => Ok(Self(self.0.checked_add(1).ok_or_else(overflow)?, 0, 0)),
            explicit => {
                let target = Self::parse(explicit)?;
                if target <= self {
                    return Err(format!(
                        "release version {target} must be greater than current version {self}"
                    ));
                }
                Ok(target)
            }
        }
    }

    /// Accepts a plain `X.Y.Z` no greater than `self`: a version that a bump
    /// already set, which is all a publish `action` can release or rehearse
    /// (its commit is that version's tag or accepted bump). The `sm`, `md` and
    /// `lg` tiers only ever name a version not bumped yet, so they are refused.
    pub(crate) fn resolve_existing(self, requested: &str) -> Result<Self, String> {
        if matches!(requested, "sm" | "md" | "lg") {
            return Err(format!(
                "`{requested}` names a version not bumped yet; a publish action takes the X.Y.Z it releases, at most current version {self}"
            ));
        }
        let target = Self::parse(requested)?;
        if target > self {
            return Err(format!(
                "release version {target} is newer than current version {self}: bump it first"
            ));
        }
        Ok(target)
    }
}

impl std::fmt::Display for ReleaseVersion {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}.{}.{}", self.0, self.1, self.2)
    }
}

fn short(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

/// A project's default branch as its store holds it.
#[derive(Debug, Clone)]
pub(crate) struct DefaultTip {
    pub(crate) store: PathBuf,
    pub(crate) branch: String,
    pub(crate) tip: String,
}

pub(crate) async fn default_tip(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<DefaultTip, String> {
    let config = config_source(orch, project_id).await?;
    default_tip_in(orch, &config).await
}

/// [`default_tip`] under an already selected config source, so a caller that
/// also reads a declaration sees the one snapshot that chose the branch.
async fn default_tip_in(
    orch: &Orchestrator,
    config: &ProjectSourceContext,
) -> Result<DefaultTip, String> {
    let project_id = config.project_id.as_str();
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    let stored_default = db
        .query_opt(
            "SELECT default_branch FROM projects WHERE id = ?1",
            params![project_id],
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| format!("the project is unreadable: {error}"))?
        .ok_or_else(|| format!("project {project_id} is gone"))?;
    // Declarations are executable text: an untrusted in-tree project declares
    // none in force; a Workspace store's are trusted by construction.
    let source = config.source();
    if let Some(checkout) = crate::config::project_settings::untrusted_checkout(&source) {
        return Err(crate::config::library::untrusted_config_reason(
            checkout,
            "Its approved commands",
        ));
    }
    let branch = crate::config::project_settings::effective_default_branch(
        Some(&config.source()),
        stored_default.as_deref(),
    );
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &config.checkout);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let tip = cairn_core_base::jj::bookmark_commit_checked(&jj, &store, &branch)?
        .ok_or_else(|| format!("the default branch `{branch}` is not in the project's store"))?;
    Ok(DefaultTip { store, branch, tip })
}

/// The project's selected config source. One that cannot be selected is an
/// error, never a read of the default branch's tree in its place.
async fn config_source(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<ProjectSourceContext, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| format!("the project's database is unavailable: {error}"))?;
    ProjectSourceContext::load_in(&db, &orch.config_dir, project_id)
        .await
        .map_err(|error| {
            format!("the project's config source, which declares approvedCommands, could not be selected: {error}")
        })
}

/// The declaration `name` that `config` governs at the default branch's
/// `commit`: that commit's tree for an in-tree project, the config store's
/// pinned HEAD for a workspace-held one.
fn declaration_at(
    config: &ProjectSourceContext,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    commit: &str,
    name: &str,
) -> Result<ApprovedCommandSpec, String> {
    let declared_at = match &config.workspace {
        Some(snapshot) => format!("the project's config store at {}", short(snapshot.sha())),
        None => format!("main@{}", short(commit)),
    };
    let absent = || {
        format!("{declared_at} declares no approved command `{name}` (approvedCommands in {CONFIG_REL_PATH})")
    };
    let text = resolve_project_config(
        &config.source(),
        Revision::At {
            commit,
            reader: &JjStoreTree { jj, store },
        },
    )
    .map_err(|error| error.to_string())
    .and_then(|resolved| {
        resolved
            .bytes
            .map(String::from_utf8)
            .transpose()
            .map_err(|error| error.to_string())
    })?
    .ok_or_else(absent)?;
    let (settings, _) = parse_project_settings(&text)
        .map_err(|error| format!("{declared_at}'s project config: {error}"))?;
    settings
        .approved_commands
        .and_then(|mut commands| commands.remove(name))
        .ok_or_else(absent)
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    format!("{:x}", sha2::Sha256::digest(bytes))
}

/// SHA-256 of the declaration's canonical JSON encoding.
pub(crate) fn declaration_digest(spec: &ApprovedCommandSpec) -> Result<String, String> {
    let encoded = serde_json::to_string(spec)
        .map_err(|error| format!("the declaration is unencodable: {error}"))?;
    Ok(sha256_hex(encoded.as_bytes()))
}

/// The string at top-level `key` of the JSON file `path` at `commit`.
fn json_key_at(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    commit: &str,
    path: &str,
    key: &str,
) -> Result<String, String> {
    let text = cairn_core_base::jj::text_at_revision(jj, store, commit, path)?
        .ok_or_else(|| format!("{path} does not exist at {}", short(commit)))?;
    let value: serde_json::Value = serde_json::from_str(&text)
        .map_err(|error| format!("{path} at {} is not JSON: {error}", short(commit)))?;
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| format!("{path} at {} has no string `{key}`", short(commit)))
}

/// A declaration resolved against what one filing asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    pub command: String,
    pub timeout_ms: u64,
    pub declaration: DeclaredAct,
}

fn expand(text: &str, values: &BTreeMap<&str, String>) -> String {
    // Every placeholder is closed and declared (config validation), and every
    // value is a validated literal with no braces, so one pass per name is
    // exact.
    values.iter().fold(text.to_string(), |text, (name, value)| {
        text.replace(&format!("{{{name}}}"), value)
    })
}

/// Resolve declaration `name` against the params a filing supplied. Pure:
/// `read_current(path, jsonKey)` reads a release version's current value at
/// `defined_by_commit`. Only validated literals reach the command (a release
/// version's digits and dots, or a declared choice), so no shell syntax does.
pub fn resolve(
    name: &str,
    spec: &ApprovedCommandSpec,
    requested: &BTreeMap<String, String>,
    defined_by_commit: &str,
    read_current: &dyn Fn(&str, &str) -> Result<String, String>,
) -> Result<Resolved, String> {
    if let Some(extra) = requested.keys().find(|key| !spec.params.contains_key(*key)) {
        return Err(format!(
            "`{name}` declares no param `{extra}`; it takes [{}]",
            spec.params.keys().cloned().collect::<Vec<_>>().join(", ")
        ));
    }
    let mut values = BTreeMap::new();
    let mut params = Vec::new();
    for (param, declared) in &spec.params {
        let asked = requested
            .get(param)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| format!("`{name}` requires param `{param}`"))?;
        let (resolved, current) = match declared {
            ApprovedCommandParam::ReleaseVersion { current } => {
                let value = read_current(&current.path, &current.json_key)?;
                let current_version = ReleaseVersion::parse(&value)
                    .map_err(|error| format!("the current version in {}: {error}", current.path))?;
                // A command proposes the next version; a publish action
                // names one a bump already set.
                let resolved = if spec.action.is_some() {
                    current_version.resolve_existing(asked)
                } else {
                    current_version.resolve(asked)
                }
                .map_err(|error| format!("param `{param}`: {error}"))?;
                (
                    resolved.to_string(),
                    Some(DeclaredVersionRead {
                        path: current.path.clone(),
                        json_key: current.json_key.clone(),
                        value,
                    }),
                )
            }
            ApprovedCommandParam::Choice { values } => {
                if !values.iter().any(|value| value == asked) {
                    return Err(format!(
                        "param `{param}` takes one of [{}], not `{asked}`",
                        values.join(", ")
                    ));
                }
                (asked.to_string(), None)
            }
        };
        values.insert(param.as_str(), resolved.clone());
        params.push(DeclaredParam {
            name: param.clone(),
            requested: asked.to_string(),
            resolved,
            current,
        });
    }
    let timeout_ms = spec
        .timeout
        .map_or(u64::from(RUN_BATCH_CEILING_MS), |seconds| {
            seconds.saturating_mul(1_000)
        });
    let publish = |field: &str, declared: &ApprovedCommandPublish| {
        // A rehearsal of main, and a dev release, keep `main`: the version is
        // derived from the approved snapshot when the action starts.
        let dev = declared.channel.as_deref() == Some("dev");
        if field == "action" && (declared.rehearsal || dev) && declared.version == REHEARSE_MAIN {
            return Ok(DeclaredPublish {
                kind: declared.kind.clone(),
                version: REHEARSE_MAIN.to_string(),
                rehearsal: declared.rehearsal,
                channel: declared.channel.clone(),
                release_version: None,
            });
        }
        let version = expand(&declared.version, &values);
        ReleaseVersion::parse(&version).map_err(|_| {
            format!("`{name}`'s {field} version resolves to `{version}`, not X.Y.Z")
        })?;
        Ok::<_, String>(DeclaredPublish {
            kind: declared.kind.clone(),
            version,
            rehearsal: declared.rehearsal,
            channel: declared.channel.clone(),
            release_version: None,
        })
    };
    let then = spec
        .then
        .as_ref()
        .map(|then| {
            then.0
                .iter()
                .map(|next| match next {
                    ApprovedCommandThen::Rebuild => Ok(DeclaredThen::Rebuild),
                    ApprovedCommandThen::Publish(declared) => {
                        publish("then", declared).map(DeclaredThen::Publish)
                    }
                })
                .collect::<Result<Vec<_>, String>>()
                .map(ThenList)
        })
        .transpose()?;
    let action = spec
        .action
        .as_ref()
        .map(|ApprovedCommandAction::Publish(declared)| publish("action", declared))
        .transpose()?;
    Ok(Resolved {
        command: expand(&spec.command, &values),
        timeout_ms,
        declaration: DeclaredAct {
            name: name.to_string(),
            label: spec.label.clone(),
            consequence: expand(&spec.consequence, &values),
            params,
            defined_by_commit: defined_by_commit.to_string(),
            declaration_digest: declaration_digest(spec)?,
            lands: spec.lands.as_ref().map(|lands| DeclaredLands {
                paths: lands.paths.clone(),
                message: expand(&lands.message, &values),
            }),
            then,
            action,
        },
    })
}

/// Every release version still reads, through `read_now`, the value the act
/// resolved from. The installed app is built from the default branch, so this
/// is at least as strong as comparing with the running version.
pub(crate) fn current_unchanged(
    declared: &DeclaredAct,
    read_now: &dyn Fn(&str, &str) -> Result<String, String>,
) -> Result<(), String> {
    for param in &declared.params {
        if let Some(current) = &param.current {
            let now = read_now(&current.path, &current.json_key)?;
            if now != current.value {
                return Err(format!(
                    "target {} is stale against main's {now}; no implicit extra bump is authorized",
                    param.resolved
                ));
            }
        }
    }
    Ok(())
}

/// The one executor a declared act runs on: the named one, or else the only
/// online executor whose credential floor is measured refused and which
/// advertises every required toolchain.
fn choose_executor(
    orch: &Orchestrator,
    name: &str,
    named: Option<&str>,
    toolchains: &[String],
) -> Result<ExecutorFloor, String> {
    let inspections = orch.fleet.inspect_executors(crate::fleet::unix_time_ms());
    let fits = |inspection: &ExecutorInspection| -> Result<ExecutorFloor, String> {
        let floor = super::floor_of(inspection)?;
        let advertised = &inspection.health.advertisement.capabilities.toolchains;
        let missing: Vec<&str> = toolchains
            .iter()
            .filter(|toolchain| !advertised.contains(toolchain))
            .map(String::as_str)
            .collect();
        if !missing.is_empty() {
            return Err(format!(
                "{} cannot run `{name}`: it does not advertise {}",
                floor.name,
                missing.join(", ")
            ));
        }
        Ok(floor)
    };
    if let Some(reference) = named {
        let executor_id = crate::fleet::management::resolve_executor_reference(orch, reference)?;
        let inspection = inspections
            .iter()
            .find(|inspection| inspection.health.identity.executor_id == executor_id)
            .ok_or_else(|| {
                format!("fenced_command is unavailable: executor {reference} is not connected, so its credential floor has no current measurement")
            })?;
        return fits(inspection);
    }
    let candidates: Vec<ExecutorFloor> = inspections
        .iter()
        .filter_map(|inspection| fits(inspection).ok())
        .filter(|floor| floor.online)
        .collect();
    match candidates.as_slice() {
        [one] => Ok(one.clone()),
        [] => Err(format!(
            "no online executor can run `{name}`: it needs a credential floor measured refused{}. Name one with `executor`",
            if toolchains.is_empty() { String::new() } else { format!(" and the toolchains {}", toolchains.join(", ")) }
        )),
        several => Err(format!(
            "several executors can run `{name}` ({}); name one with `executor`",
            several
                .iter()
                .map(|floor| floor.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// Freeze a declared filing: the declaration and the versions it reads are
/// taken at the default branch's tip, never the filer's branch, and a `lands`
/// act is refused here first when the project's base-merge policy forbids it.
pub(crate) async fn freeze(
    orch: &Orchestrator,
    request: &CallbackRequest,
    target: DeclaredCommandTarget,
) -> Result<FencedCommandAct, String> {
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
    let project_id = crate::runs::branch::resolve_current_for_read(orch, request)
        .await?
        .project_id;
    let config = config_source(orch, &project_id).await?;
    let tip = default_tip_in(orch, &config).await?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let spec = declaration_at(&config, &jj, &tip.store, &tip.tip, &target.declared)?;
    let mut resolved = resolve(
        &target.declared,
        &spec,
        &target.params,
        &tip.tip,
        &|path, key| json_key_at(&jj, &tip.store, &tip.tip, path, key),
    )?;
    // A dev release's version is derived from the snapshot; freeze it into the
    // act so the card the operator accepts names the release it starts.
    if let Some(action) = resolved
        .declaration
        .action
        .as_mut()
        .filter(|action| publishes_dev(action))
    {
        let store = tip.store.clone();
        let commit = tip.tip.clone();
        action.release_version = Some(
            tokio::task::spawn_blocking(move || dev_version_in(&store, &commit))
                .await
                .map_err(|error| format!("deriving the dev version panicked: {error}"))??,
        );
    }
    // An action runs no cell, so no machine is chosen for it: the act binds
    // the operator's own desktop, whose floor the card and acceptance carry
    // as every fenced_command's does.
    let floor = if resolved.declaration.action.is_some() {
        if target.executor.is_some() {
            return Err(format!(
                "`{}` starts a project action and runs on no executor; file it without `executor`",
                target.declared
            ));
        }
        super::executor_floor(orch, crate::fleet::desktop_executor())?
    } else {
        let toolchains = spec
            .executor
            .as_ref()
            .map(|executor| executor.required_toolchains.clone())
            .unwrap_or_default();
        choose_executor(
            orch,
            &target.declared,
            target.executor.as_deref(),
            &toolchains,
        )?
    };
    if resolved.declaration.lands.is_some() {
        landing_policy(orch, &project_id, &target.declared).await?;
    }
    Ok(FencedCommandAct {
        executor_id: floor.executor_id,
        device_id: floor.device_id,
        project_id,
        branch: tip.branch,
        commit: tip.tip,
        cwd: String::new(),
        command: resolved.command,
        timeout_ms: resolved.timeout_ms,
        node: agent.home,
        sandbox: None,
        declaration: Some(resolved.declaration),
    })
}

/// Whether a declared action rehearses the approved main snapshot rather than
/// a released version.
pub(crate) fn rehearses_main(action: &DeclaredPublish) -> bool {
    action.rehearsal && action.version == REHEARSE_MAIN
}

/// Whether a declared action publishes the approved main snapshot to the
/// desktop dev channel, at the dev version that snapshot derives.
pub(crate) fn publishes_dev(action: &DeclaredPublish) -> bool {
    action.channel.as_deref() == Some("dev") && action.version == REHEARSE_MAIN
}

/// What the declared act's card says it does, beside the command.
///
/// This sentence uses only the frozen act/declaration and the executor's
/// display name. That is why materiality can treat it as Printed: the signed
/// projection already covers every non-label input. Adding live confinement
/// or floor inputs here requires revisiting that ruling and the projection.
pub(crate) fn card_consequence(
    act: &FencedCommandAct,
    declared: &DeclaredAct,
    executor: &str,
) -> String {
    if let Some(action) = &declared.action {
        if publishes_dev(action) {
            let snapshot = format!("{}@{}", act.branch, short(&declared.defined_by_commit));
            let (what, effect) = if action.rehearsal {
                (
                    "a rehearsal of ",
                    "It builds on Cairn's publisher machines in shadow mode and publishes nothing",
                )
            } else {
                ("", "It publishes only to the dev channel's rolling prerelease and never touches the public latest release")
            };
            let release = match &action.release_version {
                Some(version) => format!("dev release {version}"),
                None => "a dev release".to_string(),
            };
            return format!(
                "{} Starts {what}{release} of {}'s {} at {snapshot} when you accept, as {}'s `{}` declares at {snapshot}. {effect}; no shell command runs on acceptance.",
                declared.consequence, act.project_id, action.kind, act.branch, declared.name,
            );
        }
        if rehearses_main(action) {
            let snapshot = format!("{}@{}", act.branch, short(&declared.defined_by_commit));
            return format!(
                "{} Starts a rehearsal of {}'s {} at {snapshot}, at the version that commit's package.json names, when you accept, as {}'s `{}` declares at {snapshot}. It builds on Cairn's publisher machines in shadow mode and publishes nothing; no shell command runs on acceptance.",
                declared.consequence, act.project_id, action.kind, act.branch, declared.name,
            );
        }
        let (what, effect) = if action.rehearsal {
            (
                "a rehearsal of ",
                "It builds on Cairn's publisher machines in shadow mode and publishes nothing",
            )
        } else {
            ("", "The release builds on Cairn's publisher machines")
        };
        return format!(
            "{} Starts {what}{}'s {} {} when you accept, as {}'s `{}` declares at {}@{}. {effect}; no shell command runs on acceptance.",
            declared.consequence,
            act.project_id,
            action.kind,
            action.version,
            act.branch,
            declared.name,
            act.branch,
            short(&declared.defined_by_commit)
        );
    }
    let at = if declared.lands.is_some() {
        format!(
            "at {}'s tip when it is claimed (declared at {}@{})",
            act.branch,
            act.branch,
            short(&declared.defined_by_commit)
        )
    } else {
        format!("at {}@{}", act.branch, short(&act.commit))
    };
    format!(
        "{} Runs {}'s own `{}` once on {executor} {at}, with your account's access except Cairn's credentials. Network is not restricted.",
        declared.consequence, act.branch, declared.name
    )
}

/// SHA-256 of the act's canonical encoding: what its sealed commit's
/// `Cairn-Request-Act` trailer names.
pub fn act_sha(act: &FencedCommandAct) -> Result<String, String> {
    Ok(sha256_hex(super::encode_act(act)?.as_bytes()))
}

fn act_trailer(act_sha: &str) -> String {
    format!("{REQUEST_ACT_TRAILER}: {act_sha}")
}

/// The sealed commit's message: the declared subject, then the act's and the
/// attempt's trailers.
pub(crate) fn sealed_message(subject: &str, act_sha: &str, attempt_id: &str) -> String {
    format!(
        "{subject}\n\n{}\n{}\n",
        act_trailer(act_sha),
        cairn_core_base::jj::request_attempt_trailer(attempt_id)
    )
}

fn store_git(store: &Path, args: &[&str]) -> Result<std::process::Output, String> {
    let git_dir = cairn_core_base::jj::store_git_dir(store)
        .ok_or_else(|| format!("resolve the backing repository of {}", store.display()))?;
    crate::env::git()
        .arg(format!("--git-dir={}", git_dir.display()))
        .args(args)
        .output()
        .map_err(|error| format!("git {}: {error}", args.join(" ")))
}

fn store_git_text(store: &Path, args: &[&str]) -> Result<String, String> {
    let output = store_git(store, args)?;
    if !output.status.success() {
        return Err(format!(
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Why `commit` is not the commit this act lands, or `None` when it is: one
/// parent, authored by Cairn's managed identity, carrying the act's trailer
/// as a line of its own, and changing only paths inside `lands.paths`.
fn not_the_landing(
    store: &Path,
    commit: &str,
    act_sha: &str,
    lands: &DeclaredLands,
) -> Result<Option<String>, String> {
    let trailer = act_trailer(act_sha);
    let message = store_git_text(store, &["show", "-s", "--format=%B", commit])?;
    if !message.lines().any(|line| line.trim() == trailer) {
        return Ok(Some(format!("{commit} does not carry `{trailer}`")));
    }
    let parents = store_git_text(store, &["rev-list", "--parents", "-n", "1", commit])?;
    if parents.split_whitespace().count() != 2 {
        return Ok(Some(format!("{commit} is not a single-parent commit")));
    }
    let author = store_git_text(store, &["show", "-s", "--format=%an", commit])?;
    if author.trim() != cairn_vcs::MANAGED_IDENTITY_NAME {
        return Ok(Some(format!(
            "{commit} was authored by {}, not Cairn",
            author.trim()
        )));
    }
    let changed = store_git_text(
        store,
        &[
            "diff-tree",
            "--no-commit-id",
            "-r",
            "--name-only",
            "-z",
            commit,
        ],
    )?;
    let changed: Vec<&str> = changed
        .split('\0')
        .filter(|path| !path.is_empty())
        .collect();
    if changed.is_empty() {
        return Ok(Some(format!("{commit} changes nothing")));
    }
    if let Some(outside) = changed
        .iter()
        .find(|path| !crate::orchestrator::landing::path_matches(&lands.paths, path))
    {
        return Ok(Some(format!(
            "{commit} changes {outside}, outside the declared lands.paths"
        )));
    }
    Ok(None)
}

/// The commit on the default branch's first-parent line after
/// `defined_by_commit` that is this act's landing, if one is.
pub(crate) fn adopted_commit(
    store: &Path,
    defined_by_commit: &str,
    tip: &str,
    act_sha: &str,
    lands: &DeclaredLands,
) -> Result<Option<String>, String> {
    let candidates = store_git_text(
        store,
        &[
            "log",
            "--first-parent",
            "--fixed-strings",
            &format!("--grep={}", act_trailer(act_sha)),
            "--format=%H",
            &format!("{defined_by_commit}..{tip}"),
        ],
    )?;
    for commit in candidates
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        if not_the_landing(store, commit, act_sha, lands)?.is_none() {
            return Ok(Some(commit.to_string()));
        }
    }
    Ok(None)
}

/// The sealed tree reads, for every release version, the value the card
/// resolved: the command did what the operator accepted.
pub(crate) fn sealed_reads_resolved(
    orch: &Orchestrator,
    store: &Path,
    sealed: &str,
    declared: &DeclaredAct,
) -> Result<(), String> {
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    for param in &declared.params {
        if let Some(current) = &param.current {
            let now = json_key_at(&jj, store, sealed, &current.path, &current.json_key)?;
            if now != param.resolved {
                return Err(format!(
                    "the sealed commit sets {} `{}` to {now}, not the {} the card shows; nothing lands",
                    current.path, current.json_key, param.resolved
                ));
            }
        }
    }
    Ok(())
}

/// A reported landed commit is on the default branch and is this act's
/// landing.
pub async fn verify_landed(
    orch: &Orchestrator,
    act: &FencedCommandAct,
    commit: &str,
) -> Result<(), String> {
    let lands = act
        .declaration
        .as_ref()
        .and_then(|declared| declared.lands.as_ref())
        .ok_or("only a declared `lands` act reports a landed commit")?;
    let tip = default_tip(orch, &act.project_id).await?;
    let on_tip = store_git(
        &tip.store,
        &["merge-base", "--is-ancestor", commit, &tip.tip],
    )?;
    if !on_tip.status.success() {
        return Err(format!("{commit} is not on {}", tip.branch));
    }
    match not_the_landing(&tip.store, commit, &act_sha(act)?, lands)? {
        None => Ok(()),
        Some(why) => Err(why),
    }
}

/// Where a declared act stands at a recheck.
#[derive(Debug, Clone)]
pub(crate) enum Standing {
    /// A `lands` act's commit is already on the default branch.
    Adopted(String),
    /// Nothing landed, and the act may run at this tip.
    Current(DefaultTip),
}

/// The declared half of every recheck (acceptance, before the claim, at the
/// claim, and before each run): an act that already landed is adopted;
/// otherwise the declaration at the tip must be the one bound, and for a
/// `lands` act every version it resolved from must still be the tip's and the
/// base-merge policy must still allow the landing.
pub(crate) async fn recheck(
    orch: &Orchestrator,
    act: &FencedCommandAct,
    declared: &DeclaredAct,
) -> Result<Standing, String> {
    let config = config_source(orch, &act.project_id).await?;
    let tip = default_tip_in(orch, &config).await?;
    if let Some(lands) = &declared.lands {
        if let Some(commit) = adopted_commit(
            &tip.store,
            &declared.defined_by_commit,
            &tip.tip,
            &act_sha(act)?,
            lands,
        )? {
            return Ok(Standing::Adopted(commit));
        }
    }
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    digest_unchanged(&config, &jj, &tip, declared)?;
    if declared.lands.is_some() {
        current_unchanged(declared, &|path, key| {
            json_key_at(&jj, &tip.store, &tip.tip, path, key)
        })?;
        landing_policy(orch, &act.project_id, &declared.name).await?;
    }
    Ok(Standing::Current(tip))
}

/// The declaration at `tip` is still the one `declared` bound.
fn digest_unchanged(
    config: &ProjectSourceContext,
    jj: &cairn_core_base::jj::JjEnv,
    tip: &DefaultTip,
    declared: &DeclaredAct,
) -> Result<(), String> {
    let spec = declaration_at(config, jj, &tip.store, &tip.tip, &declared.name)
        .map_err(|error| format!("{DECLARATION_CHANGED}: {error}"))?;
    if declaration_digest(&spec)? != declared.declaration_digest {
        return Err(DECLARATION_CHANGED.to_string());
    }
    Ok(())
}

/// The declaration half of a chain's recheck: what follows a landing acts
/// under the declaration the operator accepted, so a declaration changed on
/// the default branch since then refuses the chain. Unlike [`recheck`], a
/// landed act is not adopted here: its landing is the chain's premise.
pub(crate) async fn declaration_unchanged(
    orch: &Orchestrator,
    act: &FencedCommandAct,
    declared: &DeclaredAct,
) -> Result<(), String> {
    let config = config_source(orch, &act.project_id).await?;
    let tip = default_tip_in(orch, &config).await?;
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    digest_unchanged(&config, &jj, &tip, declared)
}

/// The subject of the commit a declared `bump` lands for `version`.
pub(crate) fn bump_subject(version: &str) -> String {
    format!("Bump version to {version}")
}

/// What resolving a release's commit reads of the project's history.
pub(crate) trait ReleaseHistory {
    /// The commit tag `tag` names, if the tag exists.
    fn tag_commit(&self, tag: &str) -> Result<Option<String>, String>;
    /// Whether `commit` is on the default branch.
    fn on_default(&self, commit: &str) -> Result<bool, String>;
    /// The default branch's first-parent commits whose subject is `subject`,
    /// newest first, each with its whole message.
    fn landed_with_subject(&self, subject: &str) -> Result<Vec<(String, String)>, String>;
}

/// The commit a declared `release` of `version` publishes: the tag
/// `v{version}` when it exists and is on the default branch, else the one
/// default-branch commit an accepted `bump` landed for that version (its
/// subject is the bump's and it carries the act trailer). Anything else is
/// refused: a release never publishes a commit no acceptance landed.
pub(crate) fn release_commit(
    history: &dyn ReleaseHistory,
    version: &str,
) -> Result<String, String> {
    ReleaseVersion::parse(version)?;
    let tag = format!("v{version}");
    if let Some(commit) = history.tag_commit(&tag)? {
        if history.on_default(&commit)? {
            return Ok(commit);
        }
        return Err(format!(
            "tag {tag} names {}, which is not on the default branch; nothing was started",
            short(&commit)
        ));
    }
    let subject = bump_subject(version);
    let trailer = format!("{REQUEST_ACT_TRAILER}: ");
    let landed: Vec<String> = history
        .landed_with_subject(&subject)?
        .into_iter()
        .filter(|(_, message)| {
            message.lines().next().map(str::trim) == Some(subject.as_str())
                && message
                    .lines()
                    .any(|line| line.trim().starts_with(&trailer))
        })
        .map(|(commit, _)| commit)
        .collect();
    match landed.as_slice() {
        [one] => Ok(one.clone()),
        [] => Err(format!(
            "there is no tag {tag} and no `{subject}` an accepted request landed on the default branch; accept the bump first"
        )),
        several => Err(format!(
            "{} commits on the default branch landed `{subject}` ({}); tag the one to release as {tag}",
            several.len(),
            several.iter().map(|commit| short(commit)).collect::<Vec<_>>().join(", ")
        )),
    }
}

/// [`ReleaseHistory`] over the project's store at the default branch's tip.
struct StoreHistory<'a> {
    tip: &'a DefaultTip,
}

impl ReleaseHistory for StoreHistory<'_> {
    fn tag_commit(&self, tag: &str) -> Result<Option<String>, String> {
        let output = store_git(
            &self.tip.store,
            &[
                "rev-parse",
                "--verify",
                "--quiet",
                &format!("refs/tags/{tag}^{{commit}}"),
            ],
        )?;
        Ok(output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
            .filter(|commit| !commit.is_empty()))
    }

    fn on_default(&self, commit: &str) -> Result<bool, String> {
        Ok(store_git(
            &self.tip.store,
            &["merge-base", "--is-ancestor", commit, &self.tip.tip],
        )?
        .status
        .success())
    }

    fn landed_with_subject(&self, subject: &str) -> Result<Vec<(String, String)>, String> {
        let log = store_git_text(
            &self.tip.store,
            &[
                "log",
                "--first-parent",
                "--fixed-strings",
                &format!("--grep={subject}"),
                "--format=%H%x00%B%x1e",
                &self.tip.tip,
            ],
        )?;
        Ok(log
            .split('\x1e')
            .filter_map(|entry| {
                let (commit, message) = entry.trim_start().split_once('\0')?;
                Some((commit.trim().to_string(), message.to_string()))
            })
            .filter(|(commit, _)| !commit.is_empty())
            .collect())
    }
}

/// `package.json`'s `version` at `commit` in the project's store.
fn manifest_version_at(store: &Path, commit: &str) -> Result<String, String> {
    let manifest = store_git_text(store, &["show", &format!("{commit}:package.json")])?;
    serde_json::from_str::<serde_json::Value>(&manifest)
        .map_err(|error| format!("package.json at {}: {error}", short(commit)))?["version"]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| format!("package.json at {} names no version", short(commit)))
}

/// The release version `package.json` names at `commit`: what a rehearsal of
/// the approved main snapshot rehearses.
pub(crate) async fn version_at(
    orch: &Orchestrator,
    project_id: &str,
    commit: &str,
) -> Result<String, String> {
    let tip = default_tip(orch, project_id).await?;
    let commit = commit.to_string();
    tokio::task::spawn_blocking(move || {
        let version = manifest_version_at(&tip.store, &commit)?;
        ReleaseVersion::parse(&version).map_err(|error| {
            format!(
                "package.json at {} names `{version}`: {error}",
                short(&commit)
            )
        })?;
        Ok(version)
    })
    .await
    .map_err(|error| format!("reading the snapshot's version panicked: {error}"))?
}

/// The dev channel's version of `commit`: the next patch above the X.Y.Z its
/// `package.json` names, numbered by its first-parent commit count
/// (`publications::dev_version`).
pub(crate) async fn dev_version_at(
    orch: &Orchestrator,
    project_id: &str,
    commit: &str,
) -> Result<String, String> {
    let tip = default_tip(orch, project_id).await?;
    let commit = commit.to_string();
    tokio::task::spawn_blocking(move || dev_version_in(&tip.store, &commit))
        .await
        .map_err(|error| format!("reading the snapshot's dev version panicked: {error}"))?
}

/// [`dev_version_at`] over a project store already resolved.
fn dev_version_in(store: &Path, commit: &str) -> Result<String, String> {
    let base = manifest_version_at(store, commit)?;
    let count = store_git_text(store, &["rev-list", "--count", "--first-parent", commit])?;
    let count: u64 = count
        .trim()
        .parse()
        .map_err(|error| format!("git rev-list --count at {}: {error}", short(commit)))?;
    crate::publications::dev_version(&base, count)
        .map_err(|error| format!("package.json at {}: {error}", short(commit)))
}

/// The default branch's version (`package.json`'s `version` at its tip) and,
/// once a commit for it landed (its tag, else the accepted bump
/// [`release_commit`] finds), that commit's time in Unix milliseconds.
pub(crate) async fn default_version_landed(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<(String, Option<i64>), String> {
    let tip = default_tip(orch, project_id).await?;
    tokio::task::spawn_blocking(move || {
        let version = manifest_version_at(&tip.store, &tip.tip)?;
        let Ok(commit) = release_commit(&StoreHistory { tip: &tip }, &version) else {
            return Ok((version, None));
        };
        let seconds = store_git_text(&tip.store, &["show", "-s", "--format=%ct", &commit])?
            .trim()
            .parse::<i64>()
            .map_err(|error| format!("the time of {commit}: {error}"))?;
        Ok((version, Some(seconds * 1000)))
    })
    .await
    .map_err(|error| format!("reading the default branch's version panicked: {error}"))?
}

/// [`release_commit`] for `project_id`'s default branch as its store holds it.
pub(crate) async fn resolve_release_commit(
    orch: &Orchestrator,
    project_id: &str,
    version: &str,
) -> Result<String, String> {
    let tip = default_tip(orch, project_id).await?;
    release_commit(&StoreHistory { tip: &tip }, version)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tiers_resolve_against_the_current_version() {
        let current = ReleaseVersion::parse("1.2.3").unwrap();
        assert_eq!(current.resolve("sm").unwrap().to_string(), "1.2.4");
        assert_eq!(current.resolve("md").unwrap().to_string(), "1.3.0");
        assert_eq!(current.resolve("lg").unwrap().to_string(), "2.0.0");
    }

    #[test]
    fn a_plain_version_must_be_strictly_greater_than_the_current_one() {
        let current = ReleaseVersion::parse("1.2.3").unwrap();
        for newer in ["1.2.4", "1.3.0", "2.1.0", "1.2.10"] {
            assert_eq!(current.resolve(newer).unwrap().to_string(), newer);
        }
        for not_newer in ["1.2.3", "1.2.2", "0.9.0"] {
            assert!(
                current
                    .resolve(not_newer)
                    .unwrap_err()
                    .contains("must be greater"),
                "{not_newer}"
            );
        }
    }

    #[test]
    fn an_existing_version_is_the_current_one_or_older_and_never_a_tier() {
        let current = ReleaseVersion::parse("1.2.3").unwrap();
        for existing in ["1.2.3", "1.2.2", "0.9.0"] {
            assert_eq!(
                current.resolve_existing(existing).unwrap().to_string(),
                existing
            );
        }
        assert!(current
            .resolve_existing("1.2.4")
            .unwrap_err()
            .contains("bump it first"));
        for tier in ["sm", "md", "lg"] {
            assert!(current
                .resolve_existing(tier)
                .unwrap_err()
                .contains("not bumped yet"));
        }
        assert!(current.resolve_existing("v1.2.3").is_err());
    }

    #[test]
    fn only_plain_release_versions_parse() {
        let current = ReleaseVersion(1, 2, 3);
        for bad in [
            "1.2",
            "1.2.3.4",
            "01.2.3",
            "1.2.3-alpha",
            "1.2.4+build",
            "+1.2.4",
            " 1.2.4",
            "v1.2.4",
            "",
            "patch",
        ] {
            assert!(current.resolve(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn versions_order_numerically_not_lexically() {
        assert!(ReleaseVersion(1, 2, 10) > ReleaseVersion(1, 2, 9));
        assert!(ReleaseVersion(2, 0, 0) > ReleaseVersion(1, 99, 99));
    }

    #[test]
    fn tier_overflow_is_refused_instead_of_wrapping() {
        for (current, tier) in [
            (ReleaseVersion(1, 2, u64::MAX), "sm"),
            (ReleaseVersion(1, u64::MAX, 2), "md"),
            (ReleaseVersion(u64::MAX, 1, 2), "lg"),
        ] {
            assert!(current.resolve(tier).unwrap_err().contains("overflow"));
        }
    }

    /// One of Cairn's own declarations, as the repository's config holds it.
    fn cairn_declared(name: &str) -> ApprovedCommandSpec {
        let config = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../.cairn/config.yaml"),
        )
        .unwrap();
        let (settings, _) = parse_project_settings(&config).unwrap();
        settings.approved_commands.unwrap().remove(name).unwrap()
    }

    fn cairn_bump() -> ApprovedCommandSpec {
        cairn_declared("bump")
    }

    /// Cairn's `release` and `rehearse-release` file for the version main is
    /// at (the retry after a bump) and for an older one, and refuse a version
    /// no bump has set; `bump` still refuses the current one.
    #[test]
    fn cairns_publish_acts_file_for_the_version_a_bump_already_set() {
        for (name, rehearsal) in [("release", false), ("rehearse-release", true)] {
            let spec = cairn_declared(name);
            for version in ["0.14.2", "0.14.1"] {
                let declared = resolve(name, &spec, &asked(version), "c", &at("0.14.2"))
                    .unwrap_or_else(|error| panic!("{name} {version}: {error}"))
                    .declaration;
                assert_eq!(
                    declared.action,
                    Some(DeclaredPublish {
                        kind: "desktopRelease".into(),
                        version: version.into(),
                        rehearsal,
                        channel: None,
                        release_version: None,
                    }),
                    "{name}"
                );
                assert!(declared.consequence.contains(version), "{name}");
            }
            for (version, refusal) in [("0.14.3", "bump it first"), ("sm", "not bumped yet")] {
                let error = resolve(name, &spec, &asked(version), "c", &at("0.14.2")).unwrap_err();
                assert!(error.contains(refusal), "{name} {version}: {error}");
            }
        }
        let error =
            resolve("bump", &cairn_bump(), &asked("0.14.2"), "c", &at("0.14.2")).unwrap_err();
        assert!(error.contains("must be greater"), "{error}");
    }

    fn at(version: &str) -> impl Fn(&str, &str) -> Result<String, String> + '_ {
        move |path, key| {
            assert_eq!((path, key), ("package.json", "version"));
            Ok(version.to_string())
        }
    }

    fn asked(version: &str) -> BTreeMap<String, String> {
        BTreeMap::from([("version".to_string(), version.to_string())])
    }

    #[test]
    fn cairns_bump_expands_to_the_files_only_bumper_against_a_fixture_at_0_13_8() {
        let spec = cairn_bump();
        for (tier, expected) in [
            ("sm", "0.13.9"),
            ("md", "0.14.0"),
            ("lg", "1.0.0"),
            ("0.13.12", "0.13.12"),
        ] {
            let resolved =
                resolve("bump", &spec, &asked(tier), &"a".repeat(40), &at("0.13.8")).unwrap();
            assert_eq!(
                resolved.command,
                format!("bun run bumpver --files-only {expected}")
            );
            let declared = &resolved.declaration;
            assert_eq!(declared.params[0].requested, tier);
            assert_eq!(declared.params[0].resolved, expected);
            assert_eq!(declared.params[0].current.as_ref().unwrap().value, "0.13.8");
            assert!(
                declared.consequence.contains(expected),
                "{}",
                declared.consequence
            );
            assert!(!declared.consequence.contains("{version}"));
            let lands = declared.lands.as_ref().unwrap();
            assert_eq!(lands.message, format!("Bump version to {expected}"));
            assert!(declared
                .then
                .as_ref()
                .is_some_and(|then| then.0.contains(&DeclaredThen::Rebuild)));
            assert_eq!(
                declared.declaration_digest,
                declaration_digest(&spec).unwrap()
            );
        }
        assert_eq!(
            resolve("bump", &spec, &asked("sm"), "c", &at("0.13.8"))
                .unwrap()
                .timeout_ms,
            spec.timeout.unwrap() * 1_000
        );
    }

    #[test]
    fn a_filing_supplies_exactly_the_declared_params_with_values_they_accept() {
        let spec = cairn_bump();
        let commit = "a".repeat(40);
        for (params, refusal) in [
            (BTreeMap::new(), "requires param `version`"),
            (asked(" "), "requires param `version`"),
            (asked("0.13.8"), "must be greater"),
            (asked("0.13.9; rm -rf ~"), "Invalid release version"),
            (
                BTreeMap::from([
                    ("version".to_string(), "sm".to_string()),
                    ("tag".to_string(), "yes".to_string()),
                ]),
                "declares no param `tag`",
            ),
        ] {
            let error = resolve("bump", &spec, &params, &commit, &at("0.13.8")).unwrap_err();
            assert!(error.contains(refusal), "{error}");
        }
        let unreadable = resolve("bump", &spec, &asked("sm"), &commit, &at("next")).unwrap_err();
        assert!(
            unreadable.contains("current version in package.json"),
            "{unreadable}"
        );

        let mut choice = spec.clone();
        choice.then = None;
        choice.params = BTreeMap::from([(
            "version".to_string(),
            ApprovedCommandParam::Choice {
                values: vec!["beta".into(), "stable".into()],
            },
        )]);
        let none =
            |_: &str, _: &str| -> Result<String, String> { unreachable!("a choice reads nothing") };
        assert_eq!(
            resolve("bump", &choice, &asked("stable"), &commit, &none)
                .unwrap()
                .command,
            "bun run bumpver --files-only stable"
        );
        assert!(resolve("bump", &choice, &asked("nightly"), &commit, &none)
            .unwrap_err()
            .contains("one of [beta, stable]"));
    }

    #[test]
    fn a_lands_act_is_stale_once_the_tip_reads_another_starting_version() {
        let declared = resolve("bump", &cairn_bump(), &asked("sm"), "c", &at("0.13.8"))
            .unwrap()
            .declaration;
        current_unchanged(&declared, &at("0.13.8")).unwrap();
        let stale = current_unchanged(&declared, &at("0.13.9")).unwrap_err();
        assert!(
            stale.contains("stale against main's 0.13.9")
                && stale.contains("no implicit extra bump is authorized"),
            "{stale}"
        );
    }

    fn publish(version: &str) -> ApprovedCommandPublish {
        ApprovedCommandPublish {
            kind: "desktopRelease".into(),
            version: version.into(),
            rehearsal: false,
            channel: None,
        }
    }

    #[test]
    fn a_then_list_and_an_action_resolve_their_version_from_the_params() {
        let mut spec = cairn_bump();
        spec.then = Some(ThenList(vec![
            ApprovedCommandThen::Rebuild,
            ApprovedCommandThen::Publish(publish("{version}")),
        ]));
        let declared = resolve("bump", &spec, &asked("sm"), "c", &at("0.13.8"))
            .unwrap()
            .declaration;
        assert_eq!(
            declared.then,
            Some(ThenList(vec![
                DeclaredThen::Rebuild,
                DeclaredThen::Publish(DeclaredPublish {
                    kind: "desktopRelease".into(),
                    version: "0.13.9".into(),
                    rehearsal: false,
                    channel: None,
                    release_version: None,
                }),
            ]))
        );
        // A list changes the declaration, so its digest differs from the
        // single rebuild's.
        let mut rebuild_only = cairn_bump();
        rebuild_only.then = None;
        assert_ne!(
            declared.declaration_digest,
            declaration_digest(&rebuild_only).unwrap()
        );

        let release = ApprovedCommandSpec {
            label: "Publish the release".into(),
            consequence: "Publishes {version}.".into(),
            params: BTreeMap::from([(
                "version".to_string(),
                ApprovedCommandParam::Choice {
                    values: vec!["0.14.1".into(), "latest".into()],
                },
            )]),
            command: String::new(),
            executor: None,
            timeout: None,
            lands: None,
            then: None,
            action: Some(ApprovedCommandAction::Publish(publish("{version}"))),
        };
        let none = |_: &str, _: &str| -> Result<String, String> { unreachable!() };
        let resolved = resolve("release", &release, &asked("0.14.1"), "c", &none).unwrap();
        assert_eq!(resolved.command, "");
        assert_eq!(
            resolved.declaration.action,
            Some(DeclaredPublish {
                kind: "desktopRelease".into(),
                version: "0.14.1".into(),
                rehearsal: false,
                channel: None,
                release_version: None,
            })
        );
        let error = resolve("release", &release, &asked("latest"), "c", &none).unwrap_err();
        assert!(error.contains("resolves to `latest`, not X.Y.Z"), "{error}");

        // A rehearsal is carried into the act it binds, and is part of the
        // declaration's digest only when it is set.
        let mut rehearsal = release.clone();
        rehearsal.action = Some(ApprovedCommandAction::Publish(ApprovedCommandPublish {
            rehearsal: true,
            ..publish("{version}")
        }));
        let rehearsed = resolve("release", &rehearsal, &asked("0.14.1"), "c", &none).unwrap();
        assert!(rehearsed.declaration.action.unwrap().rehearsal);
        assert_ne!(
            rehearsed.declaration.declaration_digest,
            resolved.declaration.declaration_digest
        );

        // A rehearsal of main keeps `main`, never parsing it as X.Y.Z; the
        // version is the snapshot's, read when the action starts.
        let mut main = rehearsal.clone();
        main.params = BTreeMap::new();
        main.consequence = "Rehearses main.".into();
        main.action = Some(ApprovedCommandAction::Publish(ApprovedCommandPublish {
            rehearsal: true,
            ..publish(REHEARSE_MAIN)
        }));
        let action = resolve("rehearse", &main, &BTreeMap::new(), "c", &none)
            .unwrap()
            .declaration
            .action
            .unwrap();
        assert_eq!(action.version, REHEARSE_MAIN);
        assert!(rehearses_main(&action));
        // A live release of `main` is still refused.
        main.action = Some(ApprovedCommandAction::Publish(publish(REHEARSE_MAIN)));
        let error = resolve("rehearse", &main, &BTreeMap::new(), "c", &none).unwrap_err();
        assert!(error.contains("resolves to `main`, not X.Y.Z"), "{error}");
    }

    fn git(repo: &Path, args: &[&str]) -> String {
        let output = crate::env::git()
            .args(args)
            .current_dir(repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "git {args:?}: {output:?}");
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    }

    /// A rehearsal of main reads the version at the approved snapshot, never
    /// at the tip that moved on since, through the project's real store.
    #[test]
    fn the_snapshot_version_is_read_at_the_given_commit_not_the_tip() {
        let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
            return;
        };
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let repo = project.path();
        git(repo, &["init", "-q", "-b", "main"]);
        git(repo, &["config", "user.email", "p@e.com"]);
        git(repo, &["config", "user.name", "P"]);
        let commit_version = |version: &str| {
            std::fs::write(
                repo.join("package.json"),
                format!("{{\"name\": \"cairn\", \"version\": \"{version}\"}}\n"),
            )
            .unwrap();
            git(repo, &["add", "-A"]);
            git(repo, &["commit", "-q", "-m", version]);
            git(repo, &["rev-parse", "HEAD"])
        };
        let snapshot = commit_version("0.14.0");
        let tip = commit_version("0.14.1");

        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let store = cairn_core_base::jj::project_store_dir(home.path(), repo);
        cairn_core_base::jj::ensure_project_store(&jj, &store, repo).unwrap();

        assert_eq!(manifest_version_at(&store, &snapshot).unwrap(), "0.14.0");
        assert_eq!(manifest_version_at(&store, &tip).unwrap(), "0.14.1");
        let missing = manifest_version_at(&store, &"f".repeat(40)).unwrap_err();
        assert!(missing.contains("package.json"), "{missing}");
    }

    #[derive(Default)]
    struct FakeHistory {
        tags: BTreeMap<String, String>,
        on_default: Vec<String>,
        landed: Vec<(String, String)>,
    }

    impl ReleaseHistory for FakeHistory {
        fn tag_commit(&self, tag: &str) -> Result<Option<String>, String> {
            Ok(self.tags.get(tag).cloned())
        }
        fn on_default(&self, commit: &str) -> Result<bool, String> {
            Ok(self.on_default.iter().any(|c| c == commit))
        }
        fn landed_with_subject(&self, subject: &str) -> Result<Vec<(String, String)>, String> {
            Ok(self
                .landed
                .iter()
                .filter(|(_, message)| message.contains(subject))
                .cloned()
                .collect())
        }
    }

    fn bump_commit(commit: &str, version: &str, trailer: bool) -> (String, String) {
        let message = if trailer {
            sealed_message(&bump_subject(version), "abc", "att-1")
        } else {
            format!("{}\n", bump_subject(version))
        };
        (commit.to_string(), message)
    }

    #[test]
    fn a_release_publishes_its_tag_on_main_or_else_the_accepted_bump_and_nothing_else() {
        let tagged = FakeHistory {
            tags: BTreeMap::from([("v0.14.1".into(), "t".repeat(40))]),
            on_default: vec!["t".repeat(40)],
            landed: vec![bump_commit(&"b".repeat(40), "0.14.1", true)],
        };
        assert_eq!(release_commit(&tagged, "0.14.1").unwrap(), "t".repeat(40));

        let off_main = FakeHistory {
            on_default: vec![],
            ..tagged
        };
        let error = release_commit(&off_main, "0.14.1").unwrap_err();
        assert!(error.contains("not on the default branch"), "{error}");

        let bumped = FakeHistory {
            landed: vec![
                bump_commit(&"b".repeat(40), "0.14.1", true),
                bump_commit(&"h".repeat(40), "0.14.1", false),
                (
                    "r".repeat(40),
                    format!(
                        "Revert \"{}\"\n\nCairn-Request-Act: x\n",
                        bump_subject("0.14.1")
                    ),
                ),
            ],
            ..FakeHistory::default()
        };
        assert_eq!(release_commit(&bumped, "0.14.1").unwrap(), "b".repeat(40));

        for (history, version, refusal) in [
            (FakeHistory::default(), "0.14.1", "accept the bump first"),
            (
                FakeHistory {
                    landed: vec![bump_commit(&"h".repeat(40), "0.14.1", false)],
                    ..FakeHistory::default()
                },
                "0.14.1",
                "accept the bump first",
            ),
            (
                FakeHistory {
                    landed: vec![
                        bump_commit(&"b".repeat(40), "0.14.1", true),
                        bump_commit(&"c".repeat(40), "0.14.1", true),
                    ],
                    ..FakeHistory::default()
                },
                "0.14.1",
                "tag the one to release",
            ),
            (FakeHistory::default(), "v0.14.1", "Invalid release version"),
        ] {
            let error = release_commit(&history, version).unwrap_err();
            assert!(error.contains(refusal), "{version}: {error}");
        }
    }

    #[test]
    fn the_sealed_message_carries_the_act_and_attempt_trailers_on_lines_of_their_own() {
        let message = sealed_message("Bump version to 0.13.9", "abc", "att-1");
        assert_eq!(
            message,
            "Bump version to 0.13.9\n\nCairn-Request-Act: abc\nCairn-Request-Attempt: att-1\n"
        );
    }
}
