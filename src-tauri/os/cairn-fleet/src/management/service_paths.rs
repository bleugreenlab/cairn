use super::*;
use cairn_db::storage::RowExt;

pub async fn agent_writable_override_refusal(
    orch: &dyn ManagementHost,
    plan: &MachineServicePlan,
) -> Option<String> {
    let projects = project_checkouts(orch).await;
    plan.changes.iter().find_map(|(key, change)| {
        let MachineServiceChange::SelectOverride { command } = change else {
            return None;
        };
        let place = agent_writable_place(orch, plan, command, &projects)?;
        Some(format!(
            "Refused: {command} is inside {place}, which agents can write. An approval binds a path, not the bytes found there, so Cairn will not run {key} from it on {}. Put the binary somewhere only the operator writes (such as /Applications or /usr/local/bin) and name that path; nothing changed",
            plan.machine
        ))
    })
}

pub(super) async fn project_checkouts(orch: &dyn ManagementHost) -> Vec<std::path::PathBuf> {
    let mut roots = Vec::new();
    for db in orch.databases().all_dbs().await {
        let paths = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn.query("SELECT repo_path FROM projects", ()).await?;
                    let mut paths = Vec::new();
                    while let Some(row) = rows.next().await? {
                        paths.push(row.text(0)?);
                    }
                    Ok(paths)
                })
            })
            .await
            .unwrap_or_default();
        roots.extend(
            paths
                .into_iter()
                .filter(|path| !path.trim().is_empty())
                .map(std::path::PathBuf::from),
        );
    }
    roots
}

const TEMP_ROOTS: &[&str] = &[
    "/tmp",
    "/private/tmp",
    "/var/tmp",
    "/private/var/tmp",
    "/var/folders",
    "/private/var/folders",
    "/dev/shm",
];

pub(super) fn agent_writable_place(
    orch: &dyn ManagementHost,
    plan: &MachineServicePlan,
    command: &str,
    projects: &[std::path::PathBuf],
) -> Option<String> {
    let local = plan.executor_id == cairn_config::fleet::COLOCATED_EXECUTOR_ID;
    let windows = target_os(plan.target) == Some("windows")
        || cairn_config::fleet::is_absolute_command_path(command) && !command.starts_with('/');
    let mut spellings = vec![command.to_string()];
    if local {
        let resolved = resolve_existing(std::path::Path::new(command));
        spellings.push(resolved.to_string_lossy().into_owned());
    }
    let mut roots: Vec<(String, String)> = TEMP_ROOTS
        .iter()
        .map(|root| (root.to_string(), "a temp directory ($TMPDIR)".to_string()))
        .collect();
    if local {
        let temp = std::env::temp_dir();
        roots.push((
            temp.to_string_lossy().into_owned(),
            "a temp directory ($TMPDIR)".to_string(),
        ));
        match cairn_sandbox::OperatorCredentialFloor::for_this_machine().known_homes() {
            Ok(homes) => roots.extend(
                homes
                    .into_iter()
                    .map(|home| (home.to_string_lossy().into_owned(), String::new())),
            ),
            Err(error) => {
                return Some(format!(
                    "no Cairn home Cairn can rule out: it could not list this machine's Cairn homes ({error})"
                ));
            }
        }
        roots.push((
            cairn_common::paths::cairn_home()
                .to_string_lossy()
                .into_owned(),
            String::new(),
        ));
        if let Some(build_root) =
            cairn_config::settings::load_fleet(orch.config_dir()).colocated_build_root
        {
            roots.push((
                build_root.path.to_string_lossy().into_owned(),
                "this machine's build root".to_string(),
            ));
        }
        for project in projects {
            roots.push((
                project.to_string_lossy().into_owned(),
                "a project checkout".to_string(),
            ));
        }
        if let Some(home) = cairn_common::paths::os_home_dir() {
            for cache in cairn_sandbox::toolchain_writable_dirs_in(&home)
                .into_iter()
                .chain(cairn_common::executor_paths::shared_cache_dirs(&home))
            {
                roots.push((
                    cache.to_string_lossy().into_owned(),
                    "a fence-writable cache".to_string(),
                ));
            }
        }
    } else if let Some(config) = cairn_config::settings::load_fleet(orch.config_dir())
        .remote_executors
        .get(&plan.executor_id)
    {
        match &config.cairn_home {
            Some(home) => roots.push((home.clone(), String::new())),
            None => roots.extend(
                ["/home", "/var/home", "/var/lib"]
                    .map(|root| (root.to_string(), "where accounts keep files".to_string())),
            ),
        }
    }
    place_holding(&spellings, roots, local, windows)
}

#[doc(hidden)]
pub fn place_holding(
    spellings: &[String],
    mut roots: Vec<(String, String)>,
    local: bool,
    windows: bool,
) -> Option<String> {
    let mut found: Option<(usize, String)> = None;
    if local {
        let resolved: Vec<(String, String)> = roots
            .iter()
            .map(|(root, place)| {
                (
                    resolve_existing(std::path::Path::new(root))
                        .to_string_lossy()
                        .into_owned(),
                    place.clone(),
                )
            })
            .filter(|resolved| !roots.contains(resolved))
            .collect();
        roots.extend(resolved);
    }
    for spelling in spellings {
        let path = components(spelling, windows);
        let mut candidates: Vec<(usize, String)> = roots
            .iter()
            .filter_map(|(root, place)| {
                let root = components(root, windows);
                (!root.is_empty() && path.len() > root.len() && path.starts_with(&root)).then(
                    || {
                        let named = if place.is_empty() {
                            cairn_home_place(&path[root.len()..])
                        } else {
                            place.clone()
                        };
                        (root.len(), named)
                    },
                )
            })
            .collect();
        if let Some(at) = cairn_home_by_shape(&path) {
            candidates.push((at + 1, cairn_home_place(&path[at + 1..])));
        }
        for candidate in candidates {
            if found.as_ref().is_none_or(|(depth, _)| candidate.0 > *depth) {
                found = Some(candidate);
            }
        }
    }
    found.map(|(_, place)| place)
}

pub(super) fn resolve_existing(path: &std::path::Path) -> std::path::PathBuf {
    let mut rest = Vec::new();
    let mut current = path;
    loop {
        if let Ok(resolved) = current.canonicalize() {
            return rest
                .iter()
                .rev()
                .fold(resolved, |acc: std::path::PathBuf, part| acc.join(part));
        }
        match (current.parent(), current.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name.to_os_string());
                current = parent;
            }
            _ => return path.to_path_buf(),
        }
    }
}

pub(super) fn components(path: &str, windows: bool) -> Vec<String> {
    path.split(['/', '\\'])
        .filter(|part| !part.is_empty() && *part != ".")
        .map(|part| {
            if windows {
                part.to_lowercase()
            } else {
                part.to_string()
            }
        })
        .collect()
}

pub(super) fn cairn_home_by_shape(path: &[String]) -> Option<usize> {
    path.iter().enumerate().find_map(|(at, part)| {
        let is_home = part == ".cairn" || part.starts_with(".cairn-");
        let in_user_home = match &path[..at] {
            [base, name] => {
                base.eq_ignore_ascii_case("users")
                    || base == "home"
                    || (base == "var" && name == "root")
            }
            [drive, base, _] => drive.ends_with(':') && base.eq_ignore_ascii_case("users"),
            [root] => root == "root",
            _ => false,
        };
        (is_home && in_user_home).then_some(at)
    })
}

pub(super) fn cairn_home_place(rest: &[String]) -> String {
    match rest {
        [first, ..] if first == cairn_common::runtime::BUILD_SLOTS_DIR => "a build cell",
        [first, second, ..]
            if first == cairn_common::executor_paths::SCRATCH_TREES_DIR
                && second.starts_with('c') =>
        {
            "a build cell's scratch"
        }
        [first, ..] if first == cairn_common::executor_paths::SCRATCH_TREES_DIR => {
            "a node scratch or residence"
        }
        [first, ..] if first == "scratch" => "a node scratch",
        [first, ..] if first == "worktrees" => "a worktree",
        _ => "the Cairn home",
    }
    .to_string()
}
