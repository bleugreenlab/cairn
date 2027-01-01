use std::ffi::OsStr;
use std::path::{Component, Path, PathBuf};

use cairn_common::agent_start::AGENT_START_DIR;
use cairn_common::auth::{
    BOX_SETUP_CUSTODY_FILE, MCP_SECRET_FILE, OPERATOR_SECRET_FILE, SECRET_STORE_FILE,
};
use cairn_common::auth::{CREDENTIAL_FILES, HOME_FAMILY_PREFIX};
use cairn_common::private_file::staged_prefix;

#[cfg(test)]
use crate::disk_names::case_insensitive_platform;
use crate::disk_names::{has_prefix_spelling, same_spelling};
use crate::SandboxPolicy;

pub(crate) use cairn_common::auth::ENROLLED_CLIENT_DIR;
const DEV_INSTANCE_HOME_PREFIX: &str = ".cairn-dev-";
const REBUILD_STATE_DIR: &str = "rebuilds";
const START_STATE_DIR: &str = "state";
const AGY_STATE_DIRS: [&str; 3] = [
    cairn_common::paths::AGY_SESSIONS_DIR,
    cairn_common::paths::AGY_HOME_DIR,
    cairn_common::paths::AGY_PROFILES_DIR,
];

// WHY: Seatbelt regexes have no lookahead, so the dev-instance exclusion is spelled out.
#[cfg(any(test, target_os = "macos"))]
fn machine_secret_family_regex(base: &str) -> String {
    let file = regex_literal(MCP_SECRET_FILE);
    format!(
        r"^{base}/\.cairn([^-/][^/]*|-|-d|-de|-dev|-[^d/][^/]*|-d[^e/][^/]*|-de[^v/][^/]*|-dev[^-/][^/]*)?/{file}$"
    )
}

// WHY: these files are written under a staged name beside them and renamed into place, so whoever could reach the staged file could read what the real one will hold, or choose it.
fn names_file_or_staged(name: &OsStr, file: &str) -> bool {
    same_name(name, file) || name_has_prefix(name, &staged_prefix(file))
}

// WHY: a reset or restore keeps the store it replaces beside the new one, as `secrets.sealed.orphaned-<time>` or `secrets.sealed.replaced-<time>`.
fn sealed_prefixes() -> [String; 3] {
    [
        staged_prefix(SECRET_STORE_FILE),
        staged_prefix(BOX_SETUP_CUSTODY_FILE),
        format!("{SECRET_STORE_FILE}."),
    ]
}

#[cfg(any(test, target_os = "macos"))]
fn prefix_sbpl_filter(dir: &str, prefix: &str) -> String {
    let prefix = regex_literal(prefix);
    format!("(regex #\"^{dir}/{prefix}[^/]*$\")")
}

pub const OPERATOR_CREDENTIAL_REFUSAL: &str = concat!(
    "Denied by the operator credential boundary. A Cairn home's `operator_auth_secret` ",
    "(in ~/.cairn, a dev-instance home such as ~/.cairn-dev-<branch>, or any other Cairn home) ",
    "and a runner's own `mcp_auth_secret` are the credentials of the person at the desktop and of ",
    "the runner itself, so a process holding one could approve its own escalation or act outside ",
    "its run; `secrets.sealed` holds every stored credential, sealed, and `clients/` holds ",
    "enrolled client keys. No agent process may read, copy, link, rename, or write them or the file-backed key that unlocks the store. ",
    "On macOS, Seatbelt also enforces this boundary below the tool layer. ",
    "This is not a file permission or a containment crossing: no fence answer, ",
    "`allowAll`, or permission response changes it. A run calls back with the credential Cairn ",
    "gave it, and authority requests are answered by the operator in the desktop app."
);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorCredentialFloor {
    os_home: Option<PathBuf>,
    homes: Vec<PathBuf>,
    named: Vec<PathBuf>,
    secret_store_keys: Vec<PathBuf>,
    private_roots: Vec<PathBuf>,
}

impl OperatorCredentialFloor {
    pub fn for_this_machine() -> Self {
        Self::discovered(
            cairn_common::paths::os_home_dir(),
            [cairn_common::paths::cairn_home()],
        )
        .with_secret_store_keys(cairn_common::auth::secret_store_key_paths())
        .with_private_roots(crate::held_executor_private_roots().iter().cloned())
    }

    pub(crate) fn for_project_cache_population(root: &Path) -> Self {
        let mut floor = Self::for_this_machine();
        let staging_paths = crate::executor_private::spellings([root.to_path_buf()]);
        floor
            .private_roots
            .retain(|path| !staging_paths.contains(path));
        floor
    }

    pub fn with_private_root(self, root: impl AsRef<Path>) -> Self {
        self.with_private_roots([root.as_ref().to_path_buf()])
    }

    fn with_private_roots(mut self, roots: impl IntoIterator<Item = PathBuf>) -> Self {
        for spelling in crate::executor_private::spellings(roots) {
            if !self.private_roots.contains(&spelling) {
                self.private_roots.push(spelling);
            }
        }
        self
    }

    pub fn private_roots(&self) -> &[PathBuf] {
        &self.private_roots
    }

    pub fn names_private_root(&self, path: &Path) -> bool {
        [resolve(path), lexically_normalize(path)]
            .iter()
            .any(|candidate| {
                self.private_roots.iter().any(|root| {
                    candidate
                        .ancestors()
                        .any(|ancestor| same_path(ancestor, root))
                })
            })
    }

    pub fn private_root_reached_by(&self, path: &Path) -> Option<PathBuf> {
        [resolve(path), lexically_normalize(path)]
            .iter()
            .find_map(|candidate| {
                self.private_roots
                    .iter()
                    .find(|root| {
                        candidate
                            .ancestors()
                            .any(|ancestor| same_path(ancestor, root))
                            || root
                                .ancestors()
                                .any(|ancestor| same_path(ancestor, candidate))
                    })
                    .cloned()
            })
    }

    pub fn private_root_named_by_denial(
        &self,
        output: &str,
        cwd: Option<&Path>,
        granted: &[PathBuf],
    ) -> Option<PathBuf> {
        output
            .lines()
            .filter(|line| crate::line_has_denial_signature(line))
            .flat_map(path_tokens)
            .map(|token| match cwd {
                Some(cwd) if Path::new(token).is_relative() => cwd.join(token),
                _ => PathBuf::from(token),
            })
            .find(|path| self.names_private_root_outside(path, granted))
    }

    fn names_private_root_outside(&self, path: &Path, granted: &[PathBuf]) -> bool {
        self.names_private_root(path)
            && ![resolve(path), lexically_normalize(path)]
                .iter()
                .any(|candidate| {
                    granted.iter().any(|projection| {
                        candidate
                            .ancestors()
                            .any(|ancestor| same_path(ancestor, projection))
                    })
                })
    }

    pub fn discovered(os_home: Option<PathBuf>, homes: impl IntoIterator<Item = PathBuf>) -> Self {
        let mut floor = Self::new(os_home, homes);
        for target in floor.relocated_family_homes() {
            floor = floor.with_home(target);
        }
        floor
    }

    #[cfg(target_os = "macos")]
    pub(crate) fn os_home(&self) -> Option<&Path> {
        self.os_home.as_deref()
    }

    pub(crate) fn every_home(&self) -> Vec<PathBuf> {
        let mut homes = self.family_members().unwrap_or_default();
        homes.extend(self.homes.iter().cloned());
        homes.extend(self.named.iter().cloned());
        homes
    }

    fn family_members(&self) -> std::io::Result<Vec<PathBuf>> {
        let Some(os_home) = &self.os_home else {
            return Ok(Vec::new());
        };
        Ok(std::fs::read_dir(os_home)?
            .flatten()
            .filter(|entry| name_has_prefix(&entry.file_name(), HOME_FAMILY_PREFIX))
            .map(|entry| os_home.join(entry.file_name()))
            .collect())
    }

    fn relocated_family_homes(&self) -> Vec<PathBuf> {
        self.family_members()
            .unwrap_or_default()
            .into_iter()
            .filter_map(|member| {
                let target = member.canonicalize().ok()?;
                (target != member && target.is_dir()).then_some(target)
            })
            .collect()
    }

    pub(crate) fn family_is_listable(&self) -> bool {
        self.family_members().is_ok()
    }

    pub fn known_homes(&self) -> std::io::Result<Vec<PathBuf>> {
        let mut homes: Vec<PathBuf> = self
            .family_members()?
            .into_iter()
            .map(|member| resolve(&member))
            .collect();
        for home in self.homes.iter().chain(self.named.iter()) {
            if !homes.contains(home) {
                homes.push(home.clone());
            }
        }
        Ok(homes)
    }

    pub fn holds_a_credential(&self) -> bool {
        self.held_credentials().trips_the_floor()
    }

    pub fn held_credentials(&self) -> HeldCredentials {
        let mut held = HeldCredentials::default();
        for home in &self.named {
            held.record_home(home);
        }
        match self.family_members() {
            Ok(members) => {
                for home in members.iter().chain(self.homes.iter()) {
                    held.record_home(home);
                }
            }
            Err(_) => held.unlistable_family = self.os_home.clone(),
        }
        held
    }

    pub fn credential_named_by_denial(&self, output: &str, cwd: Option<&Path>) -> Option<PathBuf> {
        output
            .lines()
            .filter(|line| crate::line_has_denial_signature(line))
            .flat_map(path_tokens)
            .map(|token| match cwd {
                Some(cwd) if Path::new(token).is_relative() => cwd.join(token),
                _ => PathBuf::from(token),
            })
            .find(|path| self.names_credential(path))
    }

    pub fn new(os_home: Option<PathBuf>, homes: impl IntoIterator<Item = PathBuf>) -> Self {
        let floor = Self {
            os_home: os_home.map(|home| resolve(&home)),
            homes: Vec::new(),
            named: Vec::new(),
            secret_store_keys: Vec::new(),
            private_roots: Vec::new(),
        };
        homes.into_iter().fold(floor, Self::with_home)
    }

    pub fn with_secret_store_keys(mut self, paths: impl IntoIterator<Item = PathBuf>) -> Self {
        self.secret_store_keys = paths.into_iter().map(|path| resolve(&path)).collect();
        self
    }

    // WHY: on a case-sensitive volume two spellings are two homes, so a home is dropped or left to
    // the family rules only on its exact path.
    pub fn with_home(mut self, home: impl AsRef<Path>) -> Self {
        let home = resolve(home.as_ref());
        if !self.named.contains(&home) {
            self.named.push(home.clone());
        }
        if !self.family_rules_name(&home) && !self.homes.contains(&home) {
            self.homes.push(home);
        }
        self
    }

    fn family_rules_name(&self, home: &Path) -> bool {
        self.os_home.is_some()
            && home.parent() == self.os_home.as_deref()
            && home
                .file_name()
                .and_then(OsStr::to_str)
                .is_some_and(|name| name.starts_with(HOME_FAMILY_PREFIX))
    }

    pub fn names_credential(&self, path: &Path) -> bool {
        let relocated_clients = self.relocated_client_dirs();
        [resolve(path), lexically_normalize(path)]
            .iter()
            .any(|candidate| self.names_candidate(candidate, &relocated_clients))
    }

    pub(crate) fn relocated_client_dirs(&self) -> Vec<PathBuf> {
        self.relocated_subtree_roots(ENROLLED_CLIENT_DIR)
    }

    pub(crate) fn names_candidate(&self, candidate: &Path, relocated_clients: &[PathBuf]) -> bool {
        self.names_resolved_credential(candidate)
            || self.in_home_subtree(candidate, ENROLLED_CLIENT_DIR, relocated_clients)
    }

    pub fn credential_locations(&self) -> Vec<PathBuf> {
        let relocated_clients = self.relocated_client_dirs();
        let mut locations = self.secret_store_keys.clone();
        for home in self.every_home() {
            let resolved = resolve(&home);
            for name in CREDENTIAL_FILES.into_iter().chain([ENROLLED_CLIENT_DIR]) {
                let location = resolved.join(name);
                if [&location, &home.join(name)]
                    .iter()
                    .any(|path| self.names_candidate(path, &relocated_clients))
                {
                    locations.push(location);
                }
            }
        }
        locations.sort();
        locations.dedup();
        locations
    }

    fn names_resolved_credential(&self, path: &Path) -> bool {
        let (Some(name), Some(dir)) = (path.file_name(), path.parent()) else {
            return false;
        };
        if self.secret_store_keys.iter().any(|key| {
            same_path(key, path)
                || key.parent().is_some_and(|keys| same_path(keys, dir))
                    && key
                        .file_name()
                        .is_some_and(|key| names_file_or_staged(name, &key.to_string_lossy()))
        }) {
            return true;
        }
        if !(self.in_home_family(dir) || self.homes.iter().any(|home| same_path(home, dir))) {
            return false;
        }
        CREDENTIAL_FILES.into_iter().any(|file| {
            same_name(name, file)
                && (file != MCP_SECRET_FILE || !self.is_another_installs_dev_home(dir))
        }) || sealed_prefixes()
            .iter()
            .any(|prefix| name_has_prefix(name, prefix))
    }

    fn is_another_installs_dev_home(&self, dir: &Path) -> bool {
        self.in_home_family(dir)
            && dir
                .file_name()
                .is_some_and(|name| name_has_prefix(name, DEV_INSTANCE_HOME_PREFIX))
            && !self.named.iter().any(|home| same_path(home, dir))
    }

    fn in_home_family(&self, dir: &Path) -> bool {
        let (Some(os_home), Some(parent), Some(name)) =
            (self.os_home.as_deref(), dir.parent(), dir.file_name())
        else {
            return false;
        };
        same_path(parent, os_home) && name_has_prefix(name, HOME_FAMILY_PREFIX)
    }

    pub fn names_rebuild_state(&self, path: &Path) -> bool {
        self.names_home_subtree(path, REBUILD_STATE_DIR)
    }

    pub fn names_start_state(&self, path: &Path) -> bool {
        self.names_home_subtree(path, START_STATE_DIR)
    }

    pub fn names_agy_state(&self, path: &Path) -> bool {
        AGY_STATE_DIRS
            .iter()
            .any(|subtree| self.names_home_subtree(path, subtree))
    }

    pub fn names_agent_start(&self, path: &Path) -> bool {
        self.names_home_subtree(path, AGENT_START_DIR)
    }

    fn names_home_subtree(&self, path: &Path, subtree: &str) -> bool {
        let relocated = self.relocated_subtree_roots(subtree);
        [resolve(path), lexically_normalize(path)]
            .iter()
            .any(|candidate| self.in_home_subtree(candidate, subtree, &relocated))
    }

    fn in_home_subtree(&self, candidate: &Path, subtree: &str, relocated: &[PathBuf]) -> bool {
        candidate.ancestors().any(|ancestor| {
            self.is_home_subtree_root(ancestor, subtree)
                || relocated.iter().any(|root| same_path(ancestor, root))
        })
    }

    fn is_home_subtree_root(&self, path: &Path, subtree: &str) -> bool {
        path.file_name()
            .is_some_and(|name| same_name(name, subtree))
            && path.parent().is_some_and(|home| {
                self.in_home_family(home)
                    || self
                        .homes
                        .iter()
                        .chain(self.named.iter())
                        .any(|known| same_path(known, home))
            })
    }

    fn relocated_subtree_roots(&self, subtree: &str) -> Vec<PathBuf> {
        self.every_home()
            .iter()
            .map(|home| resolve(&home.join(subtree)))
            .filter(|root| !self.is_home_subtree_root(root, subtree))
            .collect()
    }

    #[cfg(any(test, target_os = "macos"))]
    fn home_subtree_sbpl_filters(&self, subtree: &str) -> (Vec<String>, Vec<String>) {
        let mut roots = Vec::new();
        // WHY: renaming an ancestor of a home or rebuild root would carry it out of the rule that
        // names it.
        let mut ancestors = Vec::new();
        if let Some(os_home) = &self.os_home {
            let base = regex_literal(&os_home.to_string_lossy());
            let name = regex_literal(subtree);
            roots.push(format!(r#"(regex #"^{base}/\.cairn[^/]*/{name}(/|$)")"#));
            ancestors.extend(
                os_home
                    .ancestors()
                    .filter(|path| path.parent().is_some())
                    .map(literal_rule),
            );
        }
        for home in self.every_home() {
            let root = resolve(&home.join(subtree));
            if self.family_regex_covers_subtree(&root, subtree) {
                continue;
            }
            ancestors.extend(
                root.ancestors()
                    .filter(|path| path.parent().is_some())
                    .map(literal_rule),
            );
            roots.push(format!(
                "(subpath \"{}\")",
                crate::escape_sbpl(&root.to_string_lossy())
            ));
        }
        roots.sort();
        roots.dedup();
        ancestors.sort();
        ancestors.dedup();
        (roots, ancestors)
    }

    #[cfg(any(test, target_os = "macos"))]
    fn unwritable_subtree_sbpl_rules(&self) -> String {
        [
            (
                REBUILD_STATE_DIR,
                "rebuild state: non-grantable privileged act and evidence",
            ),
            (
                START_STATE_DIR,
                "start state: non-grantable record of whether this home may run",
            ),
            (
                AGENT_START_DIR,
                "agent start: non-grantable folder unconfined processes start in",
            ),
        ]
        .into_iter()
        .chain(AGY_STATE_DIRS.map(|subtree| {
            (
                subtree,
                "agy state: non-grantable settings of an unconfined process",
            )
        }))
        .map(|(subtree, what)| {
            let (roots, ancestors) = self.home_subtree_sbpl_filters(subtree);
            if roots.is_empty() {
                return String::new();
            }
            let unlink = if ancestors.is_empty() {
                String::new()
            } else {
                format!("(deny file-write-unlink {})\n", ancestors.join(" "))
            };
            format!(
                ";; {what}\n(deny file-write* {})\n{unlink}",
                roots.join(" ")
            )
        })
        .collect()
    }

    // WHY: how Seatbelt regexes treat letter case was measured only on macOS 26.4, so a differently
    // spelled family root keeps its own literal rule instead of relying on it.
    #[cfg(any(test, target_os = "macos"))]
    fn family_regex_covers_subtree(&self, root: &Path, subtree: &str) -> bool {
        let (Some(os_home), Some(member)) = (self.os_home.as_deref(), root.parent()) else {
            return false;
        };
        os_home.to_str().is_some()
            && root.file_name() == Some(OsStr::new(subtree))
            && self.family_rules_name(member)
    }

    // WHY: Seatbelt applies the last matching rule, so these rules must follow every allow.
    #[cfg(any(test, target_os = "macos"))]
    pub(crate) fn sbpl_rules(&self) -> String {
        let mut rules = self.credential_sbpl_rules();
        rules.push_str(&self.private_root_sbpl_rules());
        rules
    }

    #[cfg(any(test, target_os = "macos"))]
    pub(crate) fn private_root_sbpl_rules(&self) -> String {
        self.private_root_sbpl_rules_for_projections(&[])
    }

    #[cfg(any(test, target_os = "macos"))]
    pub(crate) fn sbpl_rules_for_projections(&self, projections: &[PathBuf]) -> String {
        if projections.is_empty() {
            return self.sbpl_rules();
        }
        let mut rules = self.credential_sbpl_rules();
        rules.push_str(&self.private_root_sbpl_rules_for_projections(projections));
        rules
    }

    #[cfg(any(test, target_os = "macos"))]
    fn private_root_sbpl_rules_for_projections(&self, projections: &[PathBuf]) -> String {
        if self.private_roots.is_empty() {
            return String::new();
        }
        let mut roots: Vec<String> = self
            .private_roots
            .iter()
            .map(|root| {
                format!(
                    "(subpath \"{}\")",
                    crate::escape_sbpl(&root.to_string_lossy())
                )
            })
            .collect();
        roots.sort();
        roots.dedup();
        // WHY: renaming an ancestor of a root would carry the tree out from under the rule that
        // names it.
        let mut ancestors: Vec<String> = self
            .private_roots
            .iter()
            .flat_map(|root| {
                root.ancestors()
                    .skip(1)
                    .filter(|path| path.parent().is_some())
                    .map(literal_rule)
                    .collect::<Vec<_>>()
            })
            .collect();
        ancestors.sort();
        ancestors.dedup();
        let unlink = if ancestors.is_empty() {
            String::new()
        } else {
            format!("(deny file-write-unlink {})\n", ancestors.join(" "))
        };
        let read_rules = self
            .private_roots
            .iter()
            .map(|root| {
                let base = format!(
                    "(subpath \"{}\")",
                    crate::escape_sbpl(&root.to_string_lossy())
                );
                let except: Vec<_> = projections
                    .iter()
                    .filter(|projection| is_managed_readonly_projection(root, projection))
                    .map(|projection| {
                        format!(
                            "(require-not (subpath \"{}\"))",
                            crate::escape_sbpl(&projection.to_string_lossy())
                        )
                    })
                    .collect();
                if except.is_empty() {
                    base
                } else {
                    format!("(require-all {base} {})", except.join(" "))
                }
            })
            .collect::<Vec<_>>();
        if read_rules
            .iter()
            .any(|rule| rule.starts_with("(require-all "))
        {
            format!(
                ";; executor private roots: managed projections have no write exception\n(deny file-read* {})\n(deny file-write* {})\n{unlink}",
                read_rules.join(" "),
                roots.join(" ")
            )
        } else {
            format!(
                ";; executor private roots: not a fence rule, never granted\n(deny file-read* file-write* {})\n{unlink}",
                roots.join(" ")
            )
        }
    }

    #[cfg(any(test, target_os = "macos"))]
    fn credential_sbpl_rules(&self) -> String {
        let mut credentials = Vec::new();
        let mut home_nodes = Vec::new();
        let mut planted_links = String::new();
        if let Some(os_home) = &self.os_home {
            let base = regex_literal(&os_home.to_string_lossy());
            let family = regex_literal(HOME_FAMILY_PREFIX);
            credentials.push(format!(
                "(regex #\"{}\")",
                machine_secret_family_regex(&base)
            ));
            credentials.extend(
                self.named
                    .iter()
                    .filter(|home| {
                        self.in_home_family(home)
                            && home
                                .file_name()
                                .is_some_and(|name| name_has_prefix(name, DEV_INSTANCE_HOME_PREFIX))
                    })
                    .map(|home| literal_rule(&home.join(MCP_SECRET_FILE))),
            );
            credentials.extend(
                sealed_prefixes()
                    .map(|prefix| prefix_sbpl_filter(&format!("{base}/{family}[^/]*"), &prefix)),
            );
            for file in CREDENTIAL_FILES
                .into_iter()
                .filter(|file| *file != MCP_SECRET_FILE)
            {
                let file = regex_literal(file);
                credentials.push(format!("(regex #\"^{base}/{family}[^/]*/{file}$\")"));
            }
            home_nodes.push(format!("(regex #\"^{base}/{family}[^/]*$\")"));
            // WHY: a symlink planted at a family name would relocate a future home past every rule
            // above.
            planted_links = format!(
                "(deny file-write-create (require-all (regex #\"^{base}/{family}[^/]*$\") (vnode-type SYMLINK)))\n"
            );
        }
        for home in &self.homes {
            credentials.extend(
                CREDENTIAL_FILES
                    .iter()
                    .map(|file| literal_rule(&home.join(file))),
            );
            let base = regex_literal(&home.to_string_lossy());
            credentials.extend(sealed_prefixes().map(|prefix| prefix_sbpl_filter(&base, &prefix)));
            home_nodes.extend(
                home.ancestors()
                    .filter(|dir| dir.parent().is_some())
                    .map(literal_rule),
            );
        }
        for key in &self.secret_store_keys {
            credentials.push(literal_rule(key));
            if let (Some(dir), Some(name)) = (key.parent(), key.file_name()) {
                credentials.push(prefix_sbpl_filter(
                    &regex_literal(&dir.to_string_lossy()),
                    &staged_prefix(&name.to_string_lossy()),
                ));
            }
            home_nodes.extend(
                key.ancestors()
                    .skip(1)
                    .filter(|dir| dir.parent().is_some())
                    .map(literal_rule),
            );
        }
        let (client_roots, client_ancestors) = self.home_subtree_sbpl_filters(ENROLLED_CLIENT_DIR);
        credentials.extend(client_roots);
        home_nodes.extend(client_ancestors);
        if credentials.is_empty() {
            return String::new();
        }
        home_nodes.dedup();
        let unwritable = self.unwritable_subtree_sbpl_rules();
        format!(
            ";; operator credential boundary: not a fence rule, never granted\n(deny file-read-data file-write* {})\n(deny file-write-unlink {})\n{planted_links}{unwritable}",
            credentials.join(" "),
            home_nodes.join(" ")
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HeldCredentials {
    files: Vec<(PathBuf, &'static str)>,
    unlistable_family: Option<PathBuf>,
}

impl HeldCredentials {
    fn record_home(&mut self, home: &Path) {
        let resolved = resolve(home);
        for file in CREDENTIAL_FILES.into_iter().chain([ENROLLED_CLIENT_DIR]) {
            let known = self
                .files
                .iter()
                .any(|(seen, name)| *name == file && *seen == resolved);
            if !known && home.join(file).exists() {
                self.files.push((resolved.clone(), file));
            }
        }
    }

    pub fn trips_the_floor(&self) -> bool {
        !self.files.is_empty() || self.unlistable_family.is_some()
    }

    pub fn describe(&self) -> Option<String> {
        let mut parts = Vec::new();
        let mut homes: Vec<&Path> = Vec::new();
        for (home, _) in &self.files {
            if !homes.contains(&home.as_path()) {
                homes.push(home);
            }
        }
        let by_home: Vec<String> = homes
            .iter()
            .map(|home| {
                let files: Vec<&str> = self
                    .files
                    .iter()
                    .filter(|(seen, _)| seen == home)
                    .map(|(_, file)| credential_label(file))
                    .collect();
                format!("{} in {}", files.join(" and "), home.display())
            })
            .collect();
        if !by_home.is_empty() {
            parts.push(format!("this machine holds {}", by_home.join("; ")));
        }
        if let Some(os_home) = &self.unlistable_family {
            parts.push(format!(
                "the Cairn homes in {} could not be listed, which the floor reads as holding a credential",
                os_home.display()
            ));
        }
        (!parts.is_empty()).then(|| parts.join("; "))
    }
}

fn credential_label(file: &str) -> &'static str {
    if file == OPERATOR_SECRET_FILE {
        "the operator credential operator_auth_secret"
    } else if file == ENROLLED_CLIENT_DIR {
        "the enrolled client credential directory clients/"
    } else if file == SECRET_STORE_FILE {
        "the sealed secret store secrets.sealed"
    } else if file == BOX_SETUP_CUSTODY_FILE {
        "the box setup tokens box-setup.sealed"
    } else if file == MCP_SECRET_FILE {
        "the machine secret mcp_auth_secret"
    } else {
        "the private provider account or migration file"
    }
}

fn is_managed_readonly_projection(root: &Path, projection: &Path) -> bool {
    let Ok(relative) = projection.strip_prefix(root) else {
        return false;
    };
    let mut parts = relative.iter();
    let valid_id = parts
        .next()
        .and_then(|id| id.to_str())
        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok());
    if !valid_id {
        return false;
    }
    match root.file_name().and_then(|name| name.to_str()) {
        Some("bucket-projections") => match parts.next() {
            None => true,
            Some(part) => part == std::ffi::OsStr::new("files") && parts.next().is_none(),
        },
        Some("project-cache-ro") => {
            parts.next() == Some(std::ffi::OsStr::new("payload")) && parts.next().is_none()
        }
        _ => false,
    }
}

#[derive(Debug, Clone)]
pub struct BranchCodeProjections {
    paths: Vec<PathBuf>,
    writable: Vec<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MacosProfile {
    pub carries_credential_floor: bool,
}

#[allow(
    clippy::large_enum_variant,
    reason = "a spawn builds one and consumes it, so boxing the policy buys nothing"
)]
#[derive(Debug, Clone)]
pub enum Confinement {
    Unconfined,
    CredentialFloor,
    // WHY: a command the operator accepted himself keeps the credential floor but not the block on
    // screen capture, which is for agents. Only an accepted act's own typed environment selects it.
    OperatorFloor,
    BranchCodeWithProjections(BranchCodeProjections),
    Fenced(SandboxPolicy),
    SandboxHost,
    OperatorAct,
}

impl Confinement {
    pub fn for_agent(policy: Option<SandboxPolicy>) -> Self {
        policy.map_or(Self::CredentialFloor, Self::Fenced)
    }

    pub fn for_branch_code() -> Self {
        Self::for_branch_code_on(&OperatorCredentialFloor::for_this_machine())
    }

    pub fn for_branch_code_on(floor: &OperatorCredentialFloor) -> Self {
        // WHY: on macOS branch code carries the floor before any credential or rebuild state
        // exists, so it cannot preplant rebuild inputs, and so it cannot capture the screen.
        if cfg!(target_os = "macos")
            || floor.holds_a_credential()
            || !floor.private_roots.is_empty()
        {
            Self::CredentialFloor
        } else {
            Self::Unconfined
        }
    }

    pub fn for_branch_code_with_projections(
        projections: impl IntoIterator<Item = impl AsRef<Path>>,
        writable: Vec<PathBuf>,
    ) -> std::io::Result<Self> {
        Self::for_branch_code_with_projections_on(
            &OperatorCredentialFloor::for_this_machine(),
            projections,
            writable,
        )
    }

    fn for_branch_code_with_projections_on(
        floor: &OperatorCredentialFloor,
        projections: impl IntoIterator<Item = impl AsRef<Path>>,
        writable: Vec<PathBuf>,
    ) -> std::io::Result<Self> {
        if !cfg!(target_os = "macos") || crate::current_process_is_confined() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "BranchCode projections require an executor that can apply Seatbelt",
            ));
        }
        let paths = projections
            .into_iter()
            .map(|path| path.as_ref().canonicalize())
            .collect::<std::io::Result<Vec<_>>>()?;
        if !paths.iter().all(|path| {
            floor
                .private_roots()
                .iter()
                .any(|root| is_managed_readonly_projection(root, path))
        }) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "BranchCode projection is not an executor-private read-only cache payload",
            ));
        }
        crate::validate_readonly_projections(&paths, &writable)?;
        Ok(Self::BranchCodeWithProjections(BranchCodeProjections {
            paths,
            writable,
        }))
    }

    pub fn granted_projections(&self) -> &[PathBuf] {
        match self {
            Self::BranchCodeWithProjections(projections) => &projections.paths,
            _ => &[],
        }
    }

    pub fn policy(&self) -> Option<&SandboxPolicy> {
        match self {
            Self::Fenced(policy) => Some(policy),
            Self::Unconfined
            | Self::CredentialFloor
            | Self::OperatorFloor
            | Self::BranchCodeWithProjections(_)
            | Self::SandboxHost
            | Self::OperatorAct => None,
        }
    }

    pub fn policy_mut(&mut self) -> Option<&mut SandboxPolicy> {
        match self {
            Self::Fenced(policy) => Some(policy),
            Self::Unconfined
            | Self::CredentialFloor
            | Self::OperatorFloor
            | Self::BranchCodeWithProjections(_)
            | Self::SandboxHost
            | Self::OperatorAct => None,
        }
    }

    pub fn storage_roots(&self) -> Vec<PathBuf> {
        match self {
            Self::Fenced(policy) => policy.writable_paths(),
            Self::Unconfined
            | Self::CredentialFloor
            | Self::OperatorFloor
            | Self::BranchCodeWithProjections(_)
            | Self::SandboxHost
            | Self::OperatorAct => crate::host_temp_roots(),
        }
    }

    pub fn is_fenced(&self) -> bool {
        matches!(self, Self::Fenced(_))
    }

    pub fn carries_credential_floor(&self) -> bool {
        matches!(
            self,
            Self::CredentialFloor
                | Self::OperatorFloor
                | Self::BranchCodeWithProjections(_)
                | Self::Fenced(_)
        )
    }

    pub fn blocks_screen_capture(&self) -> bool {
        cfg!(target_os = "macos")
            && matches!(
                self,
                Self::CredentialFloor | Self::BranchCodeWithProjections(_) | Self::Fenced(_)
            )
    }

    pub fn report_tag(&self) -> crate::ViolationTag {
        match self {
            Self::Fenced(policy) => policy.violation_tag.clone(),
            _ => crate::ViolationTag::fresh(),
        }
    }

    pub fn macos_profile(&self) -> Option<MacosProfile> {
        #[cfg(target_os = "macos")]
        {
            let floor_has_rules = || {
                !OperatorCredentialFloor::for_this_machine()
                    .sbpl_rules()
                    .is_empty()
            };
            match self {
                Self::Unconfined => self.seatbelt_profile().map(|_| MacosProfile {
                    carries_credential_floor: false,
                }),
                Self::SandboxHost | Self::OperatorAct => None,
                Self::OperatorFloor => floor_has_rules().then_some(MacosProfile {
                    carries_credential_floor: true,
                }),
                Self::CredentialFloor | Self::BranchCodeWithProjections(_) | Self::Fenced(_) => {
                    Some(MacosProfile {
                        carries_credential_floor: floor_has_rules(),
                    })
                }
            }
        }
        #[cfg(not(target_os = "macos"))]
        {
            None
        }
    }

    pub fn seatbelt_profile(&self) -> Option<String> {
        let (program, mut args) = self.wrap_argv("/usr/bin/true", &[]);
        if program != "/usr/bin/sandbox-exec" || args.first().map(String::as_str) != Some("-p") {
            return None;
        }
        (args.len() > 1).then(|| args.swap_remove(1))
    }

    pub fn wrap_argv(&self, program: &str, args: &[String]) -> (String, Vec<String>) {
        self.wrap_argv_on(&OperatorCredentialFloor::for_this_machine(), program, args)
    }

    // WHY: a fenced spawn reports under its policy's own tag, so `tag` names a floor-only spawn's
    // denials. Pass `report_tag`, which is right for both.
    pub fn wrap_argv_reporting(
        &self,
        program: &str,
        args: &[String],
        tag: &crate::ViolationTag,
    ) -> (String, Vec<String>) {
        self.wrap_argv_with(
            &OperatorCredentialFloor::for_this_machine(),
            program,
            args,
            tag,
        )
    }

    pub(crate) fn wrap_argv_on(
        &self,
        floor: &OperatorCredentialFloor,
        program: &str,
        args: &[String],
    ) -> (String, Vec<String>) {
        self.wrap_argv_with(floor, program, args, &crate::ViolationTag::canonical())
    }

    fn wrap_argv_with(
        &self,
        floor: &OperatorCredentialFloor,
        program: &str,
        args: &[String],
        tag: &crate::ViolationTag,
    ) -> (String, Vec<String>) {
        match self {
            Self::SandboxHost | Self::OperatorAct => (program.to_string(), args.to_vec()),
            Self::Unconfined => private_root_wrap_argv(floor, program, args),
            Self::CredentialFloor => {
                credential_floor_wrap_argv(floor, program, args, &[], Some(tag))
            }
            Self::OperatorFloor => credential_floor_wrap_argv(floor, program, args, &[], None),
            Self::BranchCodeWithProjections(projections) => {
                credential_floor_wrap_argv(floor, program, args, &projections.paths, Some(tag))
            }
            Self::Fenced(policy) => crate::wrap_argv_on(floor, program, args, policy),
        }
    }

    pub fn install_pre_exec(&self, command: &mut std::process::Command) -> std::io::Result<()> {
        self.install_pre_exec_on(crate::held_executor_private_roots(), command)
    }

    pub(crate) fn install_pre_exec_on(
        &self,
        private_roots: &[PathBuf],
        command: &mut std::process::Command,
    ) -> std::io::Result<()> {
        match self {
            Self::OperatorAct => Ok(()),
            Self::Unconfined | Self::CredentialFloor | Self::OperatorFloor => {
                #[cfg(target_os = "linux")]
                crate::linux::seccomp::add_kernel_floor(command);
                Ok(())
            }
            Self::BranchCodeWithProjections(projections) => {
                crate::validate_readonly_projections(&projections.paths, &projections.writable)
            }
            Self::Fenced(policy) => crate::install_pre_exec(command, policy),
            Self::SandboxHost => {
                #[cfg(target_os = "macos")]
                if !crate::executor_private::sandbox_host_eligible(private_roots) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        crate::SANDBOX_HOST_REFUSED,
                    ));
                }
                let _ = private_roots;
                #[cfg(target_os = "linux")]
                crate::linux::seccomp::add_kernel_floor(command);
                Ok(())
            }
        }
    }
}

fn credential_floor_wrap_argv(
    floor: &OperatorCredentialFloor,
    program: &str,
    args: &[String],
    projections: &[PathBuf],
    block_capture: Option<&crate::ViolationTag>,
) -> (String, Vec<String>) {
    #[cfg(target_os = "macos")]
    {
        let mut rules = String::new();
        for projection in projections {
            rules.push_str(&format!(
                "(allow file-read* (subpath \"{}\"))\n",
                crate::escape_sbpl(&projection.to_string_lossy())
            ));
        }
        rules.push_str(&floor.sbpl_rules_for_projections(projections));
        for projection in projections {
            rules.push_str(&format!(
                "(deny file-write* (subpath \"{}\"))\n",
                crate::escape_sbpl(&projection.to_string_lossy())
            ));
        }
        if let Some(tag) = block_capture {
            rules.push_str(&crate::screen_capture::sbpl_rule(tag));
        }
        if !rules.is_empty() {
            return crate::macos::wrap_argv_with_profile(
                program,
                args,
                format!("(version 1)\n(allow default)\n{rules}"),
            );
        }
    }
    let _ = (floor, projections, block_capture);
    (program.to_string(), args.to_vec())
}

// WHY: a process already under a Seatbelt profile cannot apply a second one, and its cells inherit
// that outer profile either way.
fn private_root_wrap_argv(
    floor: &OperatorCredentialFloor,
    program: &str,
    args: &[String],
) -> (String, Vec<String>) {
    #[cfg(target_os = "macos")]
    {
        let rules = floor.private_root_sbpl_rules();
        if !rules.is_empty() && !crate::current_process_is_confined() {
            return crate::macos::wrap_argv_with_profile(
                program,
                args,
                format!("(version 1)\n(allow default)\n{rules}"),
            );
        }
    }
    let _ = floor;
    (program.to_string(), args.to_vec())
}

pub fn credential_denial(
    output: &str,
    cwd: Option<&Path>,
    logged: Option<&crate::SandboxDenial>,
) -> Option<PathBuf> {
    credential_denial_on(
        &OperatorCredentialFloor::for_this_machine(),
        output,
        cwd,
        logged,
    )
}

fn credential_denial_on(
    floor: &OperatorCredentialFloor,
    output: &str,
    cwd: Option<&Path>,
    logged: Option<&crate::SandboxDenial>,
) -> Option<PathBuf> {
    if let Some(crate::SandboxDenial::Path { path, .. }) = logged {
        if floor.names_credential(path) {
            return Some(path.clone());
        }
    }
    floor.credential_named_by_denial(output, cwd)
}

pub fn private_root_denial(
    output: &str,
    cwd: Option<&Path>,
    logged: Option<&crate::SandboxDenial>,
    granted: &[PathBuf],
) -> Option<PathBuf> {
    private_root_denial_on(
        &OperatorCredentialFloor::for_this_machine(),
        output,
        cwd,
        logged,
        granted,
    )
}

fn private_root_denial_on(
    floor: &OperatorCredentialFloor,
    output: &str,
    cwd: Option<&Path>,
    logged: Option<&crate::SandboxDenial>,
    granted: &[PathBuf],
) -> Option<PathBuf> {
    if let Some(crate::SandboxDenial::Path { path, .. }) = logged {
        if floor.names_private_root_outside(path, granted) {
            return Some(path.clone());
        }
    }
    if !crate::has_denial_signature(output) {
        return None;
    }
    floor.private_root_named_by_denial(output, cwd, granted)
}

pub fn detect_credential_floor_denial(output: &str, cwd: Option<&Path>) -> Option<PathBuf> {
    if !crate::has_denial_signature(output) {
        return None;
    }
    credential_denial(output, cwd, None)
}

pub(crate) fn path_tokens(line: &str) -> Vec<&str> {
    let mut tokens = Vec::new();
    for quote in ['\'', '"', '`'] {
        let mut parts = line.split(quote);
        parts.next();
        while let (Some(inside), Some(_)) = (parts.next(), parts.next()) {
            tokens.push(inside);
        }
    }
    let segments: Vec<&str> = line.split(": ").collect();
    let Some(last) = segments.len().checked_sub(1) else {
        return tokens;
    };
    for (index, segment) in segments.iter().enumerate() {
        if index == last {
            continue;
        }
        let segment = segment.trim().trim_matches(['\'', '"', '`']);
        let is_tool_label = index == 0 && segments.len() >= 3;
        if !is_tool_label && !segment.is_empty() && !segment.contains(char::is_whitespace) {
            tokens.push(segment);
        }
        tokens.extend(segment.split_whitespace().filter(|word| word.contains('/')));
    }
    tokens
}

#[cfg(any(test, target_os = "macos"))]
fn literal_rule(path: &Path) -> String {
    format!(
        "(literal \"{}\")",
        crate::escape_sbpl(&path.to_string_lossy())
    )
}

#[cfg(any(test, target_os = "macos"))]
fn regex_literal(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if matches!(
            ch,
            '.' | '+' | '*' | '?' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$' | '\\'
        ) {
            out.push('\\');
        }
        if ch == '"' {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn same_name(name: &OsStr, expected: &str) -> bool {
    name.to_str()
        .is_some_and(|name| same_spelling(name, expected))
}

fn name_has_prefix(name: &OsStr, prefix: &str) -> bool {
    name.to_str()
        .is_some_and(|name| has_prefix_spelling(name, prefix))
}

pub(crate) fn same_path(left: &Path, right: &Path) -> bool {
    if left == right {
        return true;
    }
    match (left.to_str(), right.to_str()) {
        (Some(left), Some(right)) => same_spelling(left, right),
        _ => false,
    }
}

pub(crate) fn lexically_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

pub(crate) fn resolve(path: &Path) -> PathBuf {
    if let Ok(resolved) = path.canonicalize() {
        return resolved;
    }
    let normalized = lexically_normalize(path);
    let mut trailing = Vec::new();
    let mut cursor = normalized.as_path();
    while let (Some(name), Some(parent)) = (cursor.file_name(), cursor.parent()) {
        trailing.push(name.to_os_string());
        if let Ok(mut resolved) = parent.canonicalize() {
            for part in trailing.iter().rev() {
                resolved.push(part);
            }
            return resolved;
        }
        cursor = parent;
    }
    normalized
}

#[cfg(test)]
mod tests {
    use super::*;

    fn floor_at(os_home: &Path) -> OperatorCredentialFloor {
        OperatorCredentialFloor::new(Some(os_home.to_path_buf()), [])
    }

    #[test]
    fn file_backed_keys_are_credentials_without_a_cairn_home() {
        let temp = tempfile::tempdir().unwrap();
        let root = resolve(temp.path());
        let key = root.join("config/cairn/secret-store-dev.key");
        let floor = OperatorCredentialFloor::new(None, []).with_secret_store_keys([key.clone()]);
        assert!(floor.names_credential(&key));
        assert!(floor.names_credential(&root.join("config/./cairn/secret-store-dev.key")));
        assert!(!floor.names_credential(&root.join("secret-store-dev.key")));
        assert!(!floor.names_credential(&key.with_file_name("ordinary")));
        let staged = ".secret-store-dev.key.Ab12Cd";
        assert!(floor.names_credential(&key.with_file_name(staged)));
        assert!(!floor.names_credential(&root.join(staged)));
        assert!(!floor.names_credential(&key.with_file_name(".secret-store-dev.key")));
        let rules = floor.credential_sbpl_rules();
        assert!(rules.contains(&format!(
            r#"(deny file-read-data file-write* {} (regex #"^{}/\.secret-store-dev\.key\.[^/]*$"))"#,
            literal_rule(&key),
            regex_literal(&root.join("config/cairn").to_string_lossy())
        )));
        let unlink = rules
            .lines()
            .find(|line| line.starts_with("(deny file-write-unlink "))
            .unwrap();
        assert!(unlink.contains(&literal_rule(&root.join("config/cairn"))));
        assert!(unlink.contains(&literal_rule(&root.join("config"))));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn seatbelt_protects_file_backed_keys_live() {
        if crate::skip_without_nested_sandbox("seatbelt_protects_file_backed_keys_live") {
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let root = resolve(temp.path());
        let config = root.join("config");
        let key = config.join("cairn/secret-store-dev.key");
        std::fs::create_dir_all(key.parent().unwrap()).unwrap();
        std::fs::write(&key, "synthetic key").unwrap();
        let staged = key.with_file_name(".secret-store-dev.key.Ab12Cd");
        std::fs::write(&staged, "staged key").unwrap();
        std::fs::write(root.join("secret-store-dev.key"), "ordinary").unwrap();
        let floor = OperatorCredentialFloor::new(None, []).with_secret_store_keys([key.clone()]);
        let confinement = Confinement::for_branch_code_on(&floor);
        assert!(matches!(confinement, Confinement::CredentialFloor));

        let run = |script: &str| {
            let (program, args) =
                confinement.wrap_argv_on(&floor, "/bin/sh", &["-c".into(), script.into()]);
            std::process::Command::new(program)
                .args(args)
                .current_dir(&root)
                .output()
                .unwrap()
        };
        let control = run("/bin/cat secret-store-dev.key; echo writable > config/cairn/ordinary");
        assert!(control.status.success(), "{control:?}");
        assert_eq!(control.stdout, b"ordinary");
        for script in [
            "/bin/cat config/cairn/secret-store-dev.key",
            "echo changed > config/cairn/secret-store-dev.key",
            "/bin/cat config/cairn/.secret-store-dev.key.Ab12Cd",
            "echo changed > config/cairn/.secret-store-dev.key.Ab12Cd",
            "/bin/mv config/cairn/.secret-store-dev.key.Ab12Cd taken",
            "/bin/ln config/cairn/.secret-store-dev.key.Ab12Cd taken",
            "echo planted > config/cairn/.secret-store-dev.key.new",
            "/bin/mv config/cairn moved",
            "/bin/mv config moved",
        ] {
            let result = run(script);
            assert!(!result.status.success(), "{script}: {result:?}");
            assert!(result.stdout.is_empty(), "{script}: {result:?}");
        }
        assert_eq!(std::fs::read(&key).unwrap(), b"synthetic key");
        assert_eq!(std::fs::read(&staged).unwrap(), b"staged key");
        std::fs::rename(&staged, &key).unwrap();
        assert_eq!(std::fs::read(&key).unwrap(), b"staged key");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn branch_code_readonly_projection_keeps_the_floor() {
        if crate::skip_without_nested_sandbox("branch_code_readonly_projection_keeps_the_floor") {
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        let root = base.join("project-cache-ro");
        let own = root.join(uuid::Uuid::new_v4().to_string()).join("payload");
        let sibling = root.join(uuid::Uuid::new_v4().to_string()).join("payload");
        let canonical = base.join("project-caches");
        let checkout = base.join("checkout");
        let home = base.join("cairn-home");
        for dir in [&own, &sibling, &canonical, &checkout, &home] {
            std::fs::create_dir_all(dir).unwrap();
        }
        for dir in [&own, &sibling, &canonical] {
            std::fs::write(dir.join("result"), b"cache").unwrap();
        }
        let credential = home.join(OPERATOR_SECRET_FILE);
        std::fs::write(&credential, b"credential").unwrap();
        let floor = OperatorCredentialFloor::new(None, [home])
            .with_private_root(&root)
            .with_private_root(&canonical);
        let make =
            |writable| Confinement::for_branch_code_with_projections_on(&floor, [&own], writable);
        assert_eq!(
            make(vec![root.clone()]).unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        let confinement = make(vec![checkout.clone()]).unwrap();
        assert!(confinement.carries_credential_floor());
        assert!(!confinement.is_fenced());

        let script = r#"
            test "$(/bin/cat "$PROJECT_CACHE/result")" = cache &&
            ! /bin/ls "$PROJECTION_PARENT" &&
            ! /bin/ls "$PROJECTION_ROOT" &&
            ! /bin/cat "$SIBLING/result" &&
            ! /bin/cat "$CANONICAL/result" &&
            ! /bin/cat "$CREDENTIAL" &&
            ! (echo changed > "$PROJECT_CACHE/result") &&
            (if /bin/ln "$PROJECT_CACHE/result" linked; then
                ! (echo changed > linked)
            fi) &&
            printf private > result
        "#;
        let (program, args) =
            confinement.wrap_argv_on(&floor, "/bin/sh", &["-c".into(), script.into()]);
        assert_eq!(program, "/usr/bin/sandbox-exec");
        assert!(args[1].ends_with(&format!(
            "(deny file-write* (subpath \"{}\"))\n",
            own.display()
        )));
        let mut command = std::process::Command::new(program);
        command
            .args(args)
            .current_dir(&checkout)
            .env("PROJECT_CACHE", &own)
            .env("PROJECTION_PARENT", own.parent().unwrap())
            .env("PROJECTION_ROOT", &root)
            .env("SIBLING", &sibling)
            .env("CANONICAL", &canonical)
            .env("CREDENTIAL", &credential);
        confinement.install_pre_exec(&mut command).unwrap();
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "stdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        for dir in [&own, &sibling, &canonical] {
            assert_eq!(std::fs::read(dir.join("result")).unwrap(), b"cache");
        }
        assert_eq!(std::fs::read(checkout.join("result")).unwrap(), b"private");
    }

    #[test]
    fn private_projection_subtree_has_only_its_own_read_exception() {
        let root = PathBuf::from("/fixture/project-cache-ro");
        let canonical = PathBuf::from("/fixture/project-caches");
        let projection = root.join("bcdc7e07-9be2-41ce-99c5-ae42ec178048/payload");
        let floor = OperatorCredentialFloor::discovered(None, std::iter::empty::<PathBuf>())
            .with_private_root(&root)
            .with_private_root(&canonical);
        let rules = floor.sbpl_rules_for_projections(&[
            projection.clone(),
            root.clone(),
            canonical.join("bcdc7e07-9be2-41ce-99c5-ae42ec178048/payload"),
        ]);
        let exception = format!("(require-not (subpath \"{}\"))", projection.display());
        assert_eq!(rules.matches("(require-not ").count(), 1, "{rules}");
        assert!(rules.contains(&exception), "{rules}");
        assert!(
            rules
                .lines()
                .any(|line| line.starts_with("(deny file-write* ")
                    && line.contains("/fixture/project-cache-ro")),
            "{rules}"
        );
    }

    #[test]
    fn bucket_payload_exception_does_not_open_the_projection_parent_or_cache() {
        let root = PathBuf::from("/fixture/bucket-projections");
        let cache = PathBuf::from("/fixture/blob-cache");
        let batch = root.join("bcdc7e07-9be2-41ce-99c5-ae42ec178048");
        let payload = batch.join("files");
        let floor = OperatorCredentialFloor::discovered(None, std::iter::empty::<PathBuf>())
            .with_private_root(&root)
            .with_private_root(&cache);
        let rules = floor.sbpl_rules_for_projections(&[
            payload.clone(),
            root,
            batch.join(".owner"),
            cache.join("bcdc7e07-9be2-41ce-99c5-ae42ec178048/files"),
        ]);
        assert_eq!(rules.matches("(require-not ").count(), 1, "{rules}");
        assert!(rules.contains(&format!(
            "(require-not (subpath \"{}\"))",
            payload.display()
        )));
        assert!(rules
            .lines()
            .any(|line| line.starts_with("(deny file-write* ")
                && line.contains("/fixture/bucket-projections")
                && line.contains("/fixture/blob-cache")));
    }

    #[test]
    fn rebuild_state_is_protected_before_creation_and_through_aliases() {
        let dir = tempfile::tempdir().unwrap();
        let os_home = dir.path().join("home");
        std::fs::create_dir(&os_home).unwrap();
        let external = dir.path().join("override-home");
        let floor = OperatorCredentialFloor::new(Some(os_home.clone()), [external.clone()]);
        for home in [
            os_home.join(".cairn"),
            os_home.join(".cairn-dev-next"),
            external,
        ] {
            for suffix in [
                "rebuilds",
                "rebuilds/spec.json",
                "rebuilds/id/responses/intent.json",
            ] {
                assert!(floor.names_rebuild_state(&home.join(suffix)));
            }
            assert!(!floor.names_rebuild_state(&home.join("rebuilds-backup/spec.json")));
            for suffix in ["state", "state/move.json", "state/teardown-fence.json"] {
                assert!(floor.names_start_state(&home.join(suffix)));
                assert!(!floor.names_rebuild_state(&home.join(suffix)));
            }
            assert!(!floor.names_start_state(&home.join("state-backup/move.json")));
            for folder in ["agy-sessions", "agy-home", "agy-profiles"] {
                assert!(floor.names_agy_state(&home.join(folder)));
                assert!(floor.names_agy_state(&home.join(folder).join("job/.agents/x")));
                assert!(!floor.names_agy_state(&home.join(format!("{folder}-notes/x"))));
            }
            assert!(!floor.names_agy_state(&home.join("scratch/job/agy/x")));
            assert!(floor.names_agent_start(&home.join("agent-start")));
            assert!(floor.names_agent_start(&home.join("agent-start/empty/.git/config")));
            assert!(!floor.names_agent_start(&home.join("agent-start-notes/x")));
        }
        let root = os_home.join(".cairn/rebuilds");
        std::fs::create_dir_all(&root).unwrap();
        #[cfg(unix)]
        {
            let alias = dir.path().join("alias");
            std::os::unix::fs::symlink(&root, &alias).unwrap();
            assert!(floor.names_rebuild_state(&alias.join("not-created.json")));
            let target = dir.path().join("relocated");
            std::fs::create_dir(&target).unwrap();
            let peer = os_home.join(".cairn-peer");
            std::fs::create_dir(&peer).unwrap();
            std::os::unix::fs::symlink(&target, peer.join("rebuilds")).unwrap();
            assert!(floor.names_rebuild_state(&target.join("spec.json")));
            assert!(floor.sbpl_rules().contains(&format!(
                "(subpath \"{}\")",
                target.canonicalize().unwrap().display()
            )));
        }
        if case_insensitive_platform() {
            assert!(floor.names_rebuild_state(&os_home.join(".CAIRN/REBUILDS/spec.json")));
            assert!(floor.names_rebuild_state(&os_home.join(".cairn/rebuild\u{17f}/spec.json")));
            assert!(floor.names_start_state(&os_home.join(".cairn/\u{fb06}ate/move.json")));
            for typed in [
                "AGY-SESSIONS",
                "agy-se\u{df}ions",
                "agy-\u{17f}essions",
                "Agy-Home",
                "AGY-PROFILES",
                "agy-pro\u{fb01}les",
            ] {
                for home in [os_home.join(".cairn"), dir.path().join("override-home")] {
                    let path = home.join(typed).join("job/.agents/mcp_config.json");
                    assert!(floor.names_agy_state(&path), "{}", path.display());
                }
            }
            for typed in [
                "AGENT-START",
                "agent-\u{17f}tart",
                "agent-\u{fb05}art",
                "agent-\u{fb06}art",
            ] {
                for home in [os_home.join(".cairn"), dir.path().join("override-home")] {
                    let path = home.join(typed).join("empty/.git/config");
                    assert!(floor.names_agent_start(&path), "{}", path.display());
                }
            }
        }
    }

    #[test]
    fn both_secrets_are_credentials_and_other_files_are_not() {
        let os_home = tempfile::tempdir().unwrap();
        let floor = floor_at(os_home.path());
        let home = os_home.path().join(".cairn");
        for name in CREDENTIAL_FILES {
            assert!(floor.names_credential(&home.join(name)), "{name}");
            assert!(
                !floor.names_credential(&os_home.path().join("project").join(name)),
                "{name} outside any Cairn home is a fixture"
            );
        }
        assert!(floor.names_credential(&home.join("clients")));
        assert!(floor.names_credential(&home.join("clients/nested/dummy.key")));
        assert!(floor.sbpl_rules().contains("clients(/|$)"));
        for name in [
            "settings.yaml",
            "operator_auth_secret.bak",
            "served-api/keys/dummy.key",
            "clients-backup/dummy.key",
        ] {
            assert!(!floor.names_credential(&home.join(name)), "{name}");
        }
        for elsewhere in [
            os_home
                .path()
                .join(".cairn/scratch/tmp1")
                .join(OPERATOR_SECRET_FILE),
            os_home.path().join("cairn").join(OPERATOR_SECRET_FILE),
        ] {
            assert!(
                !floor.names_credential(&elsewhere),
                "{}",
                elsewhere.display()
            );
        }
    }

    #[test]
    fn an_explicit_home_outside_the_family_is_covered_once_named() {
        let os_home = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let credential = elsewhere.path().join(OPERATOR_SECRET_FILE);

        assert!(!floor_at(os_home.path()).names_credential(&credential));
        assert!(floor_at(os_home.path())
            .with_home(elsewhere.path())
            .names_credential(&credential));
    }

    #[test]
    fn alternate_spellings_resolve_to_the_credential() {
        let os_home = tempfile::tempdir().unwrap();
        let home = os_home.path().join(".cairn-dev-x");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join(OPERATOR_SECRET_FILE), [0u8; 32]).unwrap();
        let floor = floor_at(os_home.path());

        let dotted = os_home
            .path()
            .join(".cairn/../.cairn-dev-x/./operator_auth_secret");
        assert!(floor.names_credential(&dotted), "`..` and `.` resolve");

        let link = os_home.path().join("elsewhere");
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&home, &link).unwrap();
            assert!(
                floor.names_credential(&link.join(OPERATOR_SECRET_FILE)),
                "a symlinked home is judged by what it reaches"
            );
            let file_link = os_home.path().join("innocent");
            std::os::unix::fs::symlink(home.join(OPERATOR_SECRET_FILE), &file_link).unwrap();
            assert!(floor.names_credential(&file_link), "a symlinked file too");
        }
        if case_insensitive_platform() {
            assert!(floor.names_credential(&home.join("OPERATOR_AUTH_SECRET")));
            let absent = os_home.path().join(".cairn");
            for typed in [
                "operator_auth_\u{17f}ecret",
                "\u{17f}ecrets.sealed",
                "client\u{17f}",
            ] {
                assert!(floor.names_credential(&absent.join(typed)), "{typed}");
            }
        }
    }

    #[test]
    fn only_a_dev_instance_s_own_agents_are_refused_its_machine_secret() {
        let os_home = tempfile::tempdir().unwrap();
        let dev = os_home.path().join(".cairn-dev-feature");
        let host = floor_at(os_home.path());
        assert!(!host.names_credential(&dev.join(MCP_SECRET_FILE)));
        assert!(host.names_credential(&dev.join(OPERATOR_SECRET_FILE)));
        assert!(host.names_credential(&os_home.path().join(".cairn-dev").join(MCP_SECRET_FILE)));

        let own = floor_at(os_home.path()).with_home(&dev);
        assert!(own.names_credential(&dev.join(MCP_SECRET_FILE)));
        assert!(own.sbpl_rules().contains(&format!("{}\"", MCP_SECRET_FILE)));
    }

    #[test]
    fn the_machine_secret_regex_is_the_family_minus_dev_instance_homes() {
        let pattern = regex::Regex::new(&machine_secret_family_regex("/Users/x")).unwrap();
        for refused in [
            ".cairn",
            ".cairnish",
            ".cairn-",
            ".cairn-d",
            ".cairn-de",
            ".cairn-dev",
            ".cairn-devices",
            ".cairn-executor",
            ".cairn-containment-probe-1",
            ".cairn-doc",
            ".cairn-dex",
        ] {
            let path = format!("/Users/x/{refused}/mcp_auth_secret");
            assert!(pattern.is_match(&path), "{path} must be refused");
        }
        for allowed in [
            "/Users/x/.cairn-dev-feature/mcp_auth_secret",
            "/Users/x/.cairn-dev-/mcp_auth_secret",
            "/Users/x/.cairn/sub/mcp_auth_secret",
            "/Users/x/.cairn/operator_auth_secret",
            "/Users/y/.cairn/mcp_auth_secret",
        ] {
            assert!(!pattern.is_match(allowed), "{allowed} must not match");
        }
    }

    #[test]
    fn the_rules_name_every_home_and_refuse_renaming_one_away() {
        let floor = OperatorCredentialFloor::new(
            Some(PathBuf::from("/Users/x")),
            [PathBuf::from("/opt/cairn/home")],
        );
        let rules = floor.sbpl_rules();
        let credential_denial = rules
            .lines()
            .find(|line| line.starts_with("(deny file-read-data file-write* "))
            .expect("credential data and writes are denied");
        assert!(credential_denial
            .contains(r#"(regex #"^/Users/x/\.cairn[^/]*/operator_auth_secret$")"#));
        for file in CREDENTIAL_FILES {
            assert!(
                credential_denial.contains(&literal_rule(&Path::new("/opt/cairn/home").join(file)))
            );
        }
        assert!(rules.contains(r#"(regex #"^/Users/x/\.cairn[^/]*/box-setup\.sealed$")"#));
        assert!(rules.contains(r#"(regex #"^/Users/x/\.cairn[^/]*/secrets\.sealed$")"#));
        assert!(floor.names_credential(Path::new("/Users/x/.cairn-dev-feature/secrets.sealed")));
        assert!(floor.names_credential(Path::new("/opt/cairn/home/secrets.sealed")));
        for sealed in ["secrets.sealed", "box-setup.sealed"] {
            let name = sealed.replace('.', r"\.");
            for home in [r"/Users/x/\.cairn[^/]*", "/opt/cairn/home"] {
                let rule = format!(r#"(regex #"^{home}/\.{name}\.[^/]*$")"#);
                assert!(rules.contains(&rule), "{rule}");
            }
            for home in ["/Users/x/.cairn", "/opt/cairn/home"] {
                let named = |file: String| floor.names_credential(&Path::new(home).join(file));
                assert!(named(format!(".{sealed}.Ab12Cd.tmp")));
                assert!(!named(format!(".{sealed}")));
                for aside in ["orphaned-1798670790", "replaced-1798670790"] {
                    let is_store = sealed == "secrets.sealed";
                    assert_eq!(named(format!("{sealed}.{aside}")), is_store);
                }
                assert!(!named(format!("{sealed}-notes")));
            }
            assert!(!floor.names_credential(&Path::new("/tmp").join(format!(".{sealed}.x.tmp"))));
        }
        for home in [r"/Users/x/\.cairn[^/]*", "/opt/cairn/home"] {
            let rule = format!(r#"(regex #"^{home}/secrets\.sealed\.[^/]*$")"#);
            assert!(rules.contains(&rule), "{rule}");
        }
        assert!(rules.contains(r#"(subpath "/opt/cairn/home/clients")"#));
        assert!(rules.contains(r#"(deny file-write-unlink (regex #"^/Users/x/\.cairn[^/]*$")"#));
        for node in ["/opt/cairn/home", "/opt/cairn", "/opt"] {
            assert!(rules.contains(&format!("(literal \"{node}\")")), "{node}");
        }
        assert!(
            !rules.contains("(literal \"/\")"),
            "the root is never named"
        );
    }

    #[test]
    fn homes_that_differ_only_in_spelling_each_get_their_own_rules() {
        let homes = [
            "/opt/mason/peer",
            "/opt/ma\u{17f}on/peer",
            "/opt/MASON/peer",
            "/Users/ma\u{17f}on/.cairn",
        ]
        .map(PathBuf::from);
        let floor =
            OperatorCredentialFloor::new(Some(PathBuf::from("/Users/mason")), homes.clone());
        let rules = floor.sbpl_rules();
        for home in &homes {
            for file in CREDENTIAL_FILES {
                let rule = literal_rule(&home.join(file));
                assert!(rules.contains(&rule), "{rule}");
            }
            for folder in [
                ENROLLED_CLIENT_DIR,
                REBUILD_STATE_DIR,
                START_STATE_DIR,
                AGENT_START_DIR,
            ]
            .into_iter()
            .chain(AGY_STATE_DIRS)
            {
                let rule = format!("(subpath \"{}\")", home.join(folder).display());
                assert!(rules.contains(&rule), "{rule}");
            }
        }
    }

    #[test]
    fn an_ordinary_family_member_adds_nothing_to_the_rules() {
        let os_home = tempfile::tempdir().unwrap();
        let floor = floor_at(os_home.path());
        let before = floor.sbpl_rules();
        let member = os_home.path().join(".cairn-containment-probe-x");
        std::fs::create_dir_all(member.join("rebuilds")).unwrap();
        assert_eq!(floor.sbpl_rules(), before);

        let resolved = os_home.path().canonicalize().unwrap();
        for node in resolved.ancestors().filter(|path| path.parent().is_some()) {
            assert!(
                before.contains(&format!("(literal \"{}\")", node.display())),
                "the OS home's ancestors refuse unlink: {}",
                node.display()
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_family_home_that_lives_elsewhere_is_covered_at_its_real_location() {
        let os_home = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let peer_home = elsewhere.path().join("peer-home");
        std::fs::create_dir_all(&peer_home).unwrap();
        std::os::unix::fs::symlink(&peer_home, os_home.path().join(".cairn-dev-peer")).unwrap();

        let lexical_only = floor_at(os_home.path());
        let discovered = OperatorCredentialFloor::discovered(Some(os_home.path().into()), []);
        let real = peer_home.canonicalize().unwrap().join(OPERATOR_SECRET_FILE);

        assert!(
            !lexical_only.names_resolved_credential(&real),
            "the family pattern alone does not name the real location"
        );
        assert!(discovered.names_credential(&real));
        assert!(discovered.names_credential(&peer_home.join(OPERATOR_SECRET_FILE)));
        assert!(discovered
            .sbpl_rules()
            .contains(&format!("(literal \"{}\")", real.display())));
    }

    #[test]
    fn branch_code_carries_the_floor_before_rebuild_state_exists() {
        let os_home = tempfile::tempdir().unwrap();
        let home = os_home.path().join(".cairn");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("settings.yaml"), "").unwrap();
        let floor = floor_at(os_home.path());
        assert!(!floor.holds_a_credential());
        assert_eq!(
            Confinement::for_branch_code_on(&floor).carries_credential_floor(),
            cfg!(target_os = "macos"),
            "macOS rebuild state is protected even on a credential-free machine"
        );

        for file in CREDENTIAL_FILES {
            std::fs::write(home.join(file), [0u8; 32]).unwrap();
            assert!(floor.holds_a_credential(), "{file}");
            assert!(matches!(
                Confinement::for_branch_code_on(&floor),
                Confinement::CredentialFloor
            ));
            std::fs::remove_file(home.join(file)).unwrap();
        }
    }

    #[test]
    fn a_denial_is_classified_by_the_path_a_tool_names() {
        let os_home = tempfile::tempdir().unwrap();
        let home = os_home.path().join(".cairn-dev-x");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join(OPERATOR_SECRET_FILE), [0u8; 32]).unwrap();
        let floor = floor_at(os_home.path());
        let secret = home.join(OPERATOR_SECRET_FILE);

        let named = |output: &str, cwd: Option<&Path>| {
            floor.credential_named_by_denial(output, cwd).is_some()
        };
        assert!(named(
            &format!("cat: {}: Operation not permitted", secret.display()),
            None
        ));
        assert!(named(
            &format!(
                "PermissionError: [Errno 1] Operation not permitted: '{}'",
                secret.display()
            ),
            None
        ));
        assert!(named(
            &format!(
                "running build script\nError: open {}: operation not permitted\nexit 1",
                secret.display()
            ),
            None
        ));

        assert!(!named("cat: /etc/master.passwd: Permission denied", None));
        let fixture = os_home.path().join("fixture").join(OPERATOR_SECRET_FILE);
        std::fs::create_dir_all(fixture.parent().unwrap()).unwrap();
        std::fs::write(&fixture, b"fixture").unwrap();
        assert!(!named(
            &format!("cat: {}: Permission denied", fixture.display()),
            None
        ));
        assert!(!named(&format!("read {} ok", secret.display()), None));
    }

    #[cfg(unix)]
    #[test]
    fn a_relative_alias_with_no_log_evidence_is_the_boundary() {
        let os_home = tempfile::tempdir().unwrap();
        let home = os_home.path().join(".cairn-dev-x");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join(OPERATOR_SECRET_FILE), [0u8; 32]).unwrap();
        let work = os_home.path().join("work");
        std::fs::create_dir_all(&work).unwrap();
        std::os::unix::fs::symlink(home.join(OPERATOR_SECRET_FILE), work.join("notes.txt"))
            .unwrap();
        let floor = floor_at(os_home.path());

        let output = "cat: notes.txt: Operation not permitted";
        assert!(credential_denial_on(
            &floor,
            output,
            Some(&work),
            Some(&crate::SandboxDenial::Command)
        )
        .is_some());
        assert!(
            credential_denial_on(&floor, output, Some(&work), None).is_some(),
            "the floor-only path classifies it the same way"
        );
        assert!(credential_denial_on(
            &floor,
            "cat: other.txt: Operation not permitted",
            Some(&work),
            Some(&crate::SandboxDenial::Command)
        )
        .is_none());

        for decoy in ["cat", "Permission", "Error"] {
            std::os::unix::fs::symlink(home.join(OPERATOR_SECRET_FILE), work.join(decoy)).unwrap();
        }
        std::fs::write(work.join(OPERATOR_SECRET_FILE), b"ordinary fixture").unwrap();
        for ordinary in [
            "cat: operator_auth_secret: Permission denied",
            "Error: open operator_auth_secret: permission denied",
        ] {
            assert!(
                credential_denial_on(
                    &floor,
                    ordinary,
                    Some(&work),
                    Some(&crate::SandboxDenial::Command)
                )
                .is_none(),
                "{ordinary}"
            );
        }
        assert!(credential_denial_on(&floor, output, Some(&work), None).is_some());
    }

    #[cfg(unix)]
    #[test]
    fn a_searchable_but_unlistable_home_still_holds_a_credential() {
        use std::os::unix::fs::PermissionsExt as _;
        let os_home = tempfile::tempdir().unwrap();
        let own = os_home.path().join(".cairn");
        std::fs::create_dir_all(&own).unwrap();
        std::fs::write(own.join(OPERATOR_SECRET_FILE), [0u8; 32]).unwrap();
        std::fs::set_permissions(os_home.path(), std::fs::Permissions::from_mode(0o111)).unwrap();

        let listable = std::fs::read_dir(os_home.path()).is_ok();
        let known = OperatorCredentialFloor::discovered(Some(os_home.path().into()), [own.clone()]);
        let unknown = OperatorCredentialFloor::discovered(Some(os_home.path().into()), []);
        let (known_holds, unknown_holds) =
            (known.holds_a_credential(), unknown.holds_a_credential());
        std::fs::set_permissions(os_home.path(), std::fs::Permissions::from_mode(0o755)).unwrap();

        assert!(known_holds, "the known own credential exists");
        assert!(matches!(
            Confinement::for_branch_code_on(&known),
            Confinement::CredentialFloor
        ));
        if !listable {
            assert!(unknown_holds, "an unlistable home fails closed");
        }
    }

    #[test]
    fn regex_metacharacters_in_a_home_path_are_literal() {
        assert_eq!(regex_literal("/Users/a.b+(c)"), r"/Users/a\.b\+\(c\)");
    }

    #[test]
    fn seatbelt_profile_is_what_wrap_argv_applies() {
        let floor = Confinement::CredentialFloor.seatbelt_profile();
        if cfg!(target_os = "macos") {
            floor.expect("the credential floor wraps a macOS spawn in a profile");
        } else {
            assert_eq!(floor, None, "no platform profile is applied off macOS");
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_confined_cell_reads_its_bucket_projection_but_not_an_ungranted_blob() {
        if crate::skip_without_nested_sandbox(
            "a_confined_cell_reads_its_bucket_projection_but_not_an_ungranted_blob",
        ) {
            return;
        }
        let fixture = tempfile::tempdir().unwrap();
        let checkout = fixture.path().join("cell");
        let cache = fixture.path().join("blob-cache");
        let projections = fixture.path().join("bucket-projections");
        let projection = projections.join(uuid::Uuid::new_v4().simple().to_string());
        let blob =
            cache.join("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824/blob");
        std::fs::create_dir_all(&checkout).unwrap();
        std::fs::create_dir_all(blob.parent().unwrap()).unwrap();
        std::fs::create_dir_all(&projection).unwrap();
        let payload = projection.join("files");
        std::fs::create_dir(&payload).unwrap();
        let granted = payload.join("granted");
        let owner = projection.join(".owner");
        std::fs::write(&owner, "metadata").unwrap();
        let sibling = projections.join(uuid::Uuid::new_v4().simple().to_string());
        std::fs::create_dir(&sibling).unwrap();
        let sibling_file = sibling.join("other");
        std::fs::write(&sibling_file, "sibling bytes").unwrap();
        std::fs::write(&blob, "hello").unwrap();
        std::fs::write(&granted, "authorized").unwrap();

        let floor = OperatorCredentialFloor::new(None, [])
            .with_private_root(&cache)
            .with_private_root(&projections);
        let mut policy = crate::SandboxPolicy::for_run(&checkout, &[], Vec::new());
        policy.writable_extra.clear();
        policy.grant_readonly_projection(&payload).unwrap();
        let (program, args) = crate::wrap_argv_on(
            &floor,
            "/bin/sh",
            &[
                "-c".into(),
                r#"test "$(/bin/cat "$1")" = authorized &&
                    ! /bin/cat "$2" && ! /bin/cat "$3" && ! /bin/cat "$4" &&
                    ! (echo changed > "$1") && ! /bin/chmod 777 "$1""#
                    .into(),
                "bucket-probe".into(),
                granted.to_string_lossy().into_owned(),
                blob.to_string_lossy().into_owned(),
                owner.to_string_lossy().into_owned(),
                sibling_file.to_string_lossy().into_owned(),
            ],
            &policy,
        );
        let output = std::process::Command::new(program)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(std::fs::read_to_string(blob).unwrap(), "hello");
    }

    #[test]
    fn the_private_root_block_stands_without_any_credential() {
        let floor =
            OperatorCredentialFloor::new(None, []).with_private_root("/Volumes/Builds/x/inference");
        let rules = floor.sbpl_rules();
        assert!(
            rules.contains(
                "(deny file-read* file-write* (subpath \"/Volumes/Builds/x/inference\"))"
            ),
            "{rules}"
        );
        for ancestor in ["/Volumes/Builds/x", "/Volumes/Builds", "/Volumes"] {
            assert!(
                rules.contains(&format!("(literal \"{ancestor}\")")),
                "{rules}"
            );
        }
        assert!(!rules.contains("(literal \"/\")"), "{rules}");
        assert!(!rules.contains("operator_auth_secret"), "{rules}");
        assert!(OperatorCredentialFloor::new(None, [])
            .sbpl_rules()
            .is_empty());
        assert!(matches!(
            Confinement::for_branch_code_on(&floor),
            Confinement::CredentialFloor
        ));
    }

    #[test]
    fn only_an_operator_act_and_a_sandbox_host_spawn_without_the_block() {
        let floor =
            OperatorCredentialFloor::new(None, []).with_private_root("/Volumes/Builds/x/inference");
        let args = ["-c".to_string(), "true".to_string()];
        for bare in [Confinement::OperatorAct, Confinement::SandboxHost] {
            assert_eq!(
                bare.wrap_argv_on(&floor, "/bin/sh", &args),
                ("/bin/sh".to_string(), args.to_vec())
            );
            assert!(!bare.carries_credential_floor());
        }
        if cfg!(target_os = "macos") && !crate::current_process_is_confined() {
            for wrapped in [Confinement::Unconfined, Confinement::CredentialFloor] {
                let (program, argv) = wrapped.wrap_argv_on(&floor, "/bin/sh", &args);
                assert_eq!(program, "/usr/bin/sandbox-exec");
                assert!(argv[1].contains("executor private roots"), "{}", argv[1]);
            }
        }
    }

    #[test]
    fn a_denial_under_a_private_root_is_its_own_and_not_a_credential() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("inference");
        let floor = OperatorCredentialFloor::new(None, []).with_private_root(&root);
        let settings = root.join("run/test.omlx/settings.json");
        let output = format!("cat: {}: Operation not permitted", settings.display());
        assert!(private_root_denial_on(&floor, &output, None, None, &[]).is_some());
        assert!(credential_denial_on(&floor, &output, None, None).is_none());
        assert!(private_root_denial_on(
            &floor,
            "cat: /etc/x: Operation not permitted",
            None,
            None,
            &[]
        )
        .is_none());
    }

    #[test]
    fn a_denial_inside_the_granted_projection_is_ordinary() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("project-cache-ro");
        let own = root.join("own/payload");
        let sibling = root.join("sibling/payload");
        let floor = OperatorCredentialFloor::new(None, []).with_private_root(&root);
        let denied = |path: &Path| {
            format!(
                "sh: {}: Operation not permitted",
                path.join("result").display()
            )
        };
        let granted = [own.clone()];
        assert!(private_root_denial_on(&floor, &denied(&own), None, None, &granted).is_none());
        assert!(private_root_denial_on(&floor, &denied(&own), None, None, &[]).is_some());
        let both = format!("{}\n{}", denied(&own), denied(&sibling));
        assert_eq!(
            private_root_denial_on(&floor, &both, None, None, &granted),
            Some(sibling.join("result"))
        );
    }

    #[test]
    fn agent_confinement_without_a_fence_is_the_floor() {
        assert!(matches!(
            Confinement::for_agent(None),
            Confinement::CredentialFloor
        ));
    }
}
