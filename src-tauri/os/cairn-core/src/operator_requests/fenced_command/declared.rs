use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::{
    DeclaredAct, DeclaredCommandTarget, DeclaredLands, DeclaredParam, DeclaredPublish,
    DeclaredThen, DeclaredVersionRead, FencedCommandAct, ThenList,
};
use cairn_common::run_contract::RUN_BATCH_CEILING_MS;
use cairn_db::turso::params;
use cairn_fleet::connection::AttachedMachine;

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

pub(crate) const REQUEST_ACT_TRAILER: &str = "Cairn-Request-Act";

#[doc(hidden)]
pub const DECLARATION_CHANGED: &str = "the declaration changed since this card was shown; nothing ran. The card is current; accept again to run what main declares now";

#[doc(hidden)]
pub async fn landing_policy(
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[doc(hidden)]
pub struct ReleaseVersion(pub u64, pub u64, pub u64);

impl ReleaseVersion {
    pub fn parse(value: &str) -> Result<Self, String> {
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

    #[doc(hidden)]
    pub fn resolve(self, requested: &str) -> Result<Self, String> {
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

    #[doc(hidden)]
    pub fn resolve_existing(self, requested: &str) -> Result<Self, String> {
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
    let tip = cairn_core_base::jj::default_base_commit(&jj, &store, &branch)?
        .ok_or_else(|| format!("the default branch `{branch}` is not in the project's store"))?;
    Ok(DefaultTip { store, branch, tip })
}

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

#[doc(hidden)]
pub fn declaration_digest(spec: &ApprovedCommandSpec) -> Result<String, String> {
    let encoded = serde_json::to_string(spec)
        .map_err(|error| format!("the declaration is unencodable: {error}"))?;
    Ok(sha256_hex(encoded.as_bytes()))
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    pub command: String,
    pub timeout_ms: u64,
    pub declaration: DeclaredAct,
}

fn expand(text: &str, values: &BTreeMap<&str, String>) -> String {
    values.iter().fold(text.to_string(), |text, (name, value)| {
        text.replace(&format!("{{{name}}}"), value)
    })
}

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

#[doc(hidden)]
pub fn current_unchanged(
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

fn choose_executor(
    orch: &Orchestrator,
    name: &str,
    named: Option<&str>,
    toolchains: &[String],
) -> Result<ExecutorFloor, String> {
    let machines = orch.fleet.attached_machines(cairn_fleet::unix_time_ms());
    let fits = |machine: &AttachedMachine| -> Result<ExecutorFloor, String> {
        let floor = super::floor_of(machine)?;
        let advertised = &machine.advertisement.capabilities.toolchains;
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
        let machine = machines
            .iter()
            .find(|machine| machine.identity.executor_id == executor_id)
            .ok_or_else(|| {
                format!("fenced_command is unavailable: executor {reference} is not connected, so its credential floor has no current measurement")
            })?;
        return fits(machine);
    }
    let candidates: Vec<ExecutorFloor> = machines
        .iter()
        .filter_map(|machine| fits(machine).ok())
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
    let floor = if resolved.declaration.action.is_some() {
        if target.executor.is_some() {
            return Err(format!(
                "`{}` starts a project action and runs on no executor; file it without `executor`",
                target.declared
            ));
        }
        super::executor_floor(orch, &crate::fleet::default_operator_executor(&orch.fleet)?)?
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

#[doc(hidden)]
pub fn rehearses_main(action: &DeclaredPublish) -> bool {
    action.rehearsal && action.version == REHEARSE_MAIN
}

pub(crate) fn publishes_dev(action: &DeclaredPublish) -> bool {
    action.channel.as_deref() == Some("dev") && action.version == REHEARSE_MAIN
}

// WHY: The consequence is printed-only because all non-label inputs are already signed. Revisit the material projection before adding a live input.
#[doc(hidden)]
pub fn card_consequence(act: &FencedCommandAct, declared: &DeclaredAct, executor: &str) -> String {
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

pub fn act_sha(act: &FencedCommandAct) -> Result<String, String> {
    Ok(sha256_hex(super::encode_act(act)?.as_bytes()))
}

fn act_trailer(act_sha: &str) -> String {
    format!("{REQUEST_ACT_TRAILER}: {act_sha}")
}

#[doc(hidden)]
pub fn sealed_message(subject: &str, act_sha: &str, attempt_id: &str) -> String {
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

#[derive(Debug, Clone)]
pub(crate) enum Standing {
    Adopted(String),
    Current(DefaultTip),
}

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

#[doc(hidden)]
pub fn bump_subject(version: &str) -> String {
    format!("Bump version to {version}")
}

#[doc(hidden)]
pub trait ReleaseHistory {
    fn tag_commit(&self, tag: &str) -> Result<Option<String>, String>;
    fn on_default(&self, commit: &str) -> Result<bool, String>;
    fn landed_with_subject(&self, subject: &str) -> Result<Vec<(String, String)>, String>;
}

#[doc(hidden)]
pub fn release_commit(history: &dyn ReleaseHistory, version: &str) -> Result<String, String> {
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

#[doc(hidden)]
pub fn manifest_version_at(store: &Path, commit: &str) -> Result<String, String> {
    let manifest = store_git_text(store, &["show", &format!("{commit}:package.json")])?;
    serde_json::from_str::<serde_json::Value>(&manifest)
        .map_err(|error| format!("package.json at {}: {error}", short(commit)))?["version"]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| format!("package.json at {} names no version", short(commit)))
}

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

pub(crate) async fn resolve_release_commit(
    orch: &Orchestrator,
    project_id: &str,
    version: &str,
) -> Result<String, String> {
    let tip = default_tip(orch, project_id).await?;
    release_commit(&StoreHistory { tip: &tip }, version)
}
