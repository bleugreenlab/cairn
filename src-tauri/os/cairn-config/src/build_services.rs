use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

const MANAGED_BUILD_ROOTS: [&str; 2] = ["{worktrees}", CELL_BUILD_ROOT];

const CELL_BUILD_ROOT: &str = "{buildRoot}/build-slots";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct BuildServiceConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub start: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<ReadyProbe>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub write: Vec<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub env: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub launch_env: HashMap<String, String>,
}

// WHY: the service sandbox judges resolved paths, and macOS aliases /var and
// /tmp, so a grant under one spelling would miss writes under the other.
pub fn canonical_path(path: &Path) -> PathBuf {
    if let Ok(real) = std::fs::canonicalize(path) {
        return real;
    }
    let mut remainder = Vec::new();
    let mut cursor = path;
    while let Some(parent) = cursor.parent() {
        let Some(name) = cursor.file_name() else {
            return path.to_path_buf();
        };
        remainder.push(name.to_os_string());
        if let Ok(real) = std::fs::canonicalize(parent) {
            return remainder
                .iter()
                .rev()
                .fold(real, |resolved, name| resolved.join(name));
        }
        cursor = parent;
    }
    path.to_path_buf()
}

pub fn managed_build_roots(templates: &Templates) -> Vec<PathBuf> {
    let mut roots: Vec<PathBuf> = Vec::new();
    for root in MANAGED_BUILD_ROOTS {
        let root = canonical_path(Path::new(&templates.expand(root)));
        if !roots.contains(&root) {
            roots.push(root);
        }
    }
    roots
}

pub fn cell_build_root(templates: &Templates) -> PathBuf {
    canonical_path(Path::new(&templates.expand(CELL_BUILD_ROOT)))
}

// WHY: scripts/cache-wrapper.sh gates output directories on this same shape.
pub fn target_grant_glob(root: &Path) -> String {
    format!("{}/**/target/**", root.display())
}

pub fn managed_root_containing(templates: &Templates, build_dir: &Path) -> Option<PathBuf> {
    let build_dir = canonical_path(build_dir);
    managed_build_roots(templates)
        .into_iter()
        .find(|root| build_dir.starts_with(root))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchFingerprint {
    pub start: String,
    pub launch_env: String,
    pub write: String,
    pub state_dir: String,
}

impl LaunchFingerprint {
    pub fn changed_parts(&self, other: &Self) -> Vec<&'static str> {
        [
            ("start", self.start != other.start),
            ("launchEnv", self.launch_env != other.launch_env),
            ("write", self.write != other.write),
            ("stateDir", self.state_dir != other.state_dir),
        ]
        .into_iter()
        .filter_map(|(part, changed)| changed.then_some(part))
        .collect()
    }
}

fn digest<T: Serialize>(value: &T) -> String {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    hex::encode(Sha256::digest(bytes))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct ReadyProbe {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tcp: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round_trip: Option<Vec<String>>,
}

impl ReadyProbe {
    pub fn tcp(addr: impl Into<String>) -> Self {
        Self {
            tcp: Some(addr.into()),
            command: None,
            round_trip: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Templates {
    pub home: PathBuf,
    pub cache_home: PathBuf,
    pub cairn_home: PathBuf,
    pub build_root: PathBuf,
    pub worktrees: PathBuf,
    pub worktree: Option<PathBuf>,
}

impl Templates {
    pub fn expand(&self, s: &str) -> String {
        let mut out = s
            .replace("{home}", &self.home.to_string_lossy())
            .replace("{cacheHome}", &self.cache_home.to_string_lossy())
            .replace("{cairnHome}", &self.cairn_home.to_string_lossy())
            .replace("{buildRoot}", &self.build_root.to_string_lossy())
            .replace("{worktrees}", &self.worktrees.to_string_lossy());
        if let Some(wt) = &self.worktree {
            out = out.replace("{worktree}", &wt.to_string_lossy());
        }
        out
    }
}

impl BuildServiceConfig {
    pub fn expanded_start(&self, t: &Templates) -> Vec<String> {
        self.start.iter().map(|s| t.expand(s)).collect()
    }

    pub fn expanded_write(&self, t: &Templates) -> Vec<String> {
        self.write.iter().map(|s| t.expand(s)).collect()
    }

    pub fn launch_grant(&self, t: &Templates, roots: &[PathBuf]) -> Vec<String> {
        let mut grant: Vec<String> = Vec::new();
        for glob in roots
            .iter()
            .map(|root| target_grant_glob(root))
            .chain(self.expanded_write(t))
        {
            if !grant.contains(&glob) {
                grant.push(glob);
            }
        }
        grant
    }

    pub fn launch_fingerprint(&self, t: &Templates) -> LaunchFingerprint {
        let launch_env: BTreeMap<String, String> =
            self.expanded_launch_env(t).into_iter().collect();
        LaunchFingerprint {
            start: digest(&self.expanded_start(t)),
            launch_env: digest(&launch_env),
            write: digest(&self.expanded_write(t)),
            state_dir: digest(&self.expanded_state_dir(t)),
        }
    }

    pub fn expanded_state_dir(&self, t: &Templates) -> Option<PathBuf> {
        self.state_dir.as_ref().map(|s| PathBuf::from(t.expand(s)))
    }

    pub fn expanded_env(&self, t: &Templates) -> HashMap<String, String> {
        self.env
            .iter()
            .map(|(k, v)| (k.clone(), t.expand(v)))
            .collect()
    }

    pub fn expanded_launch_env(&self, t: &Templates) -> HashMap<String, String> {
        self.launch_env
            .iter()
            .map(|(k, v)| (k.clone(), t.expand(v)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn templates() -> Templates {
        Templates {
            home: PathBuf::from("/home/u"),
            cache_home: PathBuf::from("/Volumes/Builds/cairn/cache-home"),
            cairn_home: PathBuf::from("/home/u/.cairn"),
            build_root: PathBuf::from("/Volumes/Builds/cairn"),
            worktrees: PathBuf::from("/home/u/.cairn/worktrees"),
            worktree: Some(PathBuf::from("/home/u/.cairn/worktrees/cairn-1")),
        }
    }

    #[test]
    fn ready_probe_yaml_shapes_roundtrip() {
        let cmd: ReadyProbe =
            serde_yaml::from_str("command: [\"sccache\", \"--show-stats\"]").unwrap();
        assert_eq!(
            cmd.command,
            Some(vec!["sccache".to_string(), "--show-stats".to_string()])
        );
    }

    #[test]
    fn build_service_config_yaml_roundtrip() {
        let yaml = r#"
enabled: true
start: ["sccache", "--start-server"]
ready:
  tcp: "127.0.0.1:4226"
stateDir: "{cairnHome}/sccache"
write:
  - "{worktrees}/**/target/**"
env:
  SCCACHE_SERVER_PORT: "4226"
"#;
        let cfg: BuildServiceConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(cfg.enabled);
        assert_eq!(cfg.start, vec!["sccache", "--start-server"]);
        assert_eq!(cfg.ready, Some(ReadyProbe::tcp("127.0.0.1:4226")));
        assert_eq!(cfg.state_dir.as_deref(), Some("{cairnHome}/sccache"));
        assert_eq!(cfg.write, vec!["{worktrees}/**/target/**"]);
        assert_eq!(
            cfg.env.get("SCCACHE_SERVER_PORT").map(String::as_str),
            Some("4226")
        );

        let serialized = serde_yaml::to_string(&cfg).unwrap();
        let reparsed: BuildServiceConfig = serde_yaml::from_str(&serialized).unwrap();
        assert_eq!(cfg, reparsed);
    }

    fn real(path: &str) -> PathBuf {
        canonical_path(Path::new(path))
    }

    #[test]
    fn only_managed_build_roots_are_admitted_to_the_daemon() {
        let t = templates();
        let admitted = |t: &Templates, dir: &str| managed_root_containing(t, Path::new(dir));
        assert_eq!(
            admitted(&t, "/home/u/.cairn/worktrees/cairn-1/src-tauri"),
            Some(real("/home/u/.cairn/worktrees"))
        );
        assert_eq!(
            admitted(&t, "/Volumes/Builds/cairn/build-slots/cairn/slot-3"),
            Some(real("/Volumes/Builds/cairn/build-slots"))
        );
        assert_eq!(admitted(&t, "/home/u/projects/cairn"), None);
        assert_eq!(admitted(&t, "/home/u/.cairn/worktrees-scratch/x"), None);
    }

    #[test]
    fn the_launch_grant_is_every_managed_roots_target_tree_then_the_extras() {
        let t = templates();
        let roots = managed_build_roots(&t);
        let cfg = BuildServiceConfig {
            enabled: true,
            start: vec!["sccache".into()],
            ready: None,
            state_dir: None,
            write: vec!["{worktrees}/**/target/**".into(), "/opt/extra/**".into()],
            env: HashMap::new(),
            launch_env: HashMap::new(),
        };
        let mut constructed: Vec<String> = roots.iter().map(|r| target_grant_glob(r)).collect();
        constructed.push("/opt/extra/**".into());
        let expanded_extra = t.expand("{worktrees}/**/target/**");
        if !constructed.contains(&expanded_extra) {
            constructed.insert(2, expanded_extra);
        }
        assert_eq!(cfg.launch_grant(&t, &roots), constructed);
        assert_eq!(
            target_grant_glob(Path::new("/b/build-slots")),
            "/b/build-slots/**/target/**"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_root_reached_through_a_symlink_is_granted_at_its_real_path() {
        let temp = tempfile::tempdir().unwrap();
        let real_root = temp.path().join("volume");
        std::fs::create_dir_all(real_root.join("build-slots")).unwrap();
        let link = temp.path().join("link");
        std::os::unix::fs::symlink(&real_root, &link).unwrap();
        let t = Templates {
            build_root: link.clone(),
            worktrees: temp.path().join("worktrees"),
            ..templates()
        };
        let resolved = std::fs::canonicalize(real_root.join("build-slots")).unwrap();
        assert!(managed_build_roots(&t).contains(&resolved));
        assert_eq!(cell_build_root(&t), resolved);
        assert_eq!(
            managed_root_containing(&t, &link.join("build-slots/p/slot-1/target/debug")),
            Some(resolved.clone())
        );
        assert_eq!(
            canonical_path(&temp.path().join("worktrees")),
            std::fs::canonicalize(temp.path())
                .unwrap()
                .join("worktrees")
        );
    }

    #[test]
    fn the_launch_fingerprint_names_what_changed_and_ignores_client_env() {
        let t = templates();
        let cfg = BuildServiceConfig {
            enabled: true,
            start: vec!["sccache".into()],
            ready: None,
            state_dir: Some("{cacheHome}/sccache".into()),
            write: vec![],
            env: HashMap::from([("A".into(), "1".into())]),
            launch_env: HashMap::from([("B".into(), "1".into()), ("C".into(), "2".into())]),
        };
        let base = cfg.launch_fingerprint(&t);

        let mut client_only = cfg.clone();
        client_only.env.insert("D".into(), "1".into());
        assert!(client_only
            .launch_fingerprint(&t)
            .changed_parts(&base)
            .is_empty());

        let mut write = cfg.clone();
        write.write.push("/x/**".into());
        assert_eq!(
            write.launch_fingerprint(&t).changed_parts(&base),
            vec!["write"]
        );

        let mut start = cfg.clone();
        start.start.push("--x".into());
        assert_eq!(
            start.launch_fingerprint(&t).changed_parts(&base),
            vec!["start"]
        );

        let mut launch_env = cfg.clone();
        launch_env.launch_env.insert("B".into(), "2".into());
        assert_eq!(
            launch_env.launch_fingerprint(&t).changed_parts(&base),
            vec!["launchEnv"]
        );

        let mut state_dir = cfg;
        state_dir.state_dir = Some("{home}/elsewhere".into());
        assert_eq!(
            state_dir.launch_fingerprint(&t).changed_parts(&base),
            vec!["stateDir"]
        );
    }
}
