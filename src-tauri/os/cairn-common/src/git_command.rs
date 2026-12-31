use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::io::{self, ErrorKind, Seek as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use crate::git_settings::{classify, Verdict};

static DEDICATED_HOST: AtomicBool = AtomicBool::new(false);

// WHY: one per process, because cairn-codec and the crates below the fleet start git too and
// cannot see the fleet's own flag.
pub fn run_as_dedicated_host() {
    DEDICATED_HOST.store(true, Ordering::SeqCst);
}

pub fn is_dedicated_host() -> bool {
    #[cfg(any(test, feature = "test-utils"))]
    if crate::test_seal::SECURITY_SWITCHES && std::env::var_os(DEDICATED_HOST_FOR_TEST).is_some() {
        return true;
    }
    DEDICATED_HOST.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "test-utils"))]
pub const DEDICATED_HOST_FOR_TEST: &str = "CAIRN_TEST_DEDICATED_GIT_HOST";

// WHY: suites use a bare repository on disk as `origin`, which a dedicated host refuses.
#[cfg(any(test, feature = "test-utils"))]
pub const LOCAL_REMOTES_FOR_TEST: &str = "local-remotes";

const PINS: &[(&str, &str)] = &[
    ("core.hooksPath", "/dev/null"),
    ("core.fsmonitor", "false"),
    ("submodule.recurse", "false"),
    ("fetch.recurseSubmodules", "false"),
    ("push.recurseSubmodules", "no"),
];

// WHY: `file` is absent on purpose. Git drops the pins when it starts the other side of a local
// transfer, so that repository's hooks would run.
const PROTOCOLS: &[&str] = &["git", "http", "https", "ssh"];

const FOREIGN_PROGRAMS: &[&str] = &["SSH_ASKPASS", "EDITOR", "VISUAL", "PAGER"];

const LFS_POINTER_MAX_BYTES: usize = 1024;
const LFS_POINTER_STARTS: &[&[u8]] = &[
    b"version https://git-lfs.github.com/spec/v1\n",
    b"version https://hawser.github.com/spec/v1\n",
];

// WHY: getting ready can start git, so whoever bounds the command also runs these, within the same
// bound.
pub type RunCheck<'a> = dyn FnMut(&mut Command) -> io::Result<Output> + 'a;

pub trait ReadyCommand {
    fn ready_with(&mut self, run: &mut RunCheck<'_>) -> io::Result<&mut Command>;
    fn into_ready_with(self, run: &mut RunCheck<'_>) -> io::Result<Command>
    where
        Self: Sized;

    fn ready(&mut self) -> io::Result<&mut Command> {
        self.ready_with(&mut |check| check.output())
    }

    fn into_ready(self) -> io::Result<Command>
    where
        Self: Sized,
    {
        self.into_ready_with(&mut |check| check.output())
    }
}

impl ReadyCommand for Command {
    fn ready_with(&mut self, _run: &mut RunCheck<'_>) -> io::Result<&mut Command> {
        Ok(self)
    }

    fn into_ready_with(self, _run: &mut RunCheck<'_>) -> io::Result<Command> {
        Ok(self)
    }
}

pub struct GitCommand {
    command: Command,
    dedicated: bool,
    pinned: bool,
    starts_git: bool,
}

impl ReadyCommand for GitCommand {
    fn ready_with(&mut self, run: &mut RunCheck<'_>) -> io::Result<&mut Command> {
        if self.dedicated {
            self.check_and_pin(run).inspect_err(warn_once)?;
        }
        Ok(&mut self.command)
    }

    fn into_ready_with(mut self, run: &mut RunCheck<'_>) -> io::Result<Command> {
        self.ready_with(run)?;
        Ok(self.command)
    }
}

pub fn git() -> GitCommand {
    GitCommand::from_command(crate::spawn::command("git"))
}

impl GitCommand {
    pub fn from_command(command: Command) -> Self {
        Self {
            command,
            dedicated: is_dedicated_host(),
            pinned: false,
            starts_git: false,
        }
    }

    // WHY: `gh` and its like start git themselves, in the folder and environment they are given.
    pub fn starting_git_inside(command: Command) -> Self {
        Self {
            starts_git: true,
            ..Self::from_command(command)
        }
    }

    pub fn as_command(&self) -> &Command {
        &self.command
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn on_dedicated_host(&mut self, dedicated: bool) -> &mut Self {
        self.dedicated = dedicated;
        self
    }

    pub fn arg(&mut self, arg: impl AsRef<OsStr>) -> &mut Self {
        self.command.arg(arg);
        self
    }

    pub fn args<I, S>(&mut self, args: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.command.args(args);
        self
    }

    pub fn env(&mut self, key: impl AsRef<OsStr>, value: impl AsRef<OsStr>) -> &mut Self {
        self.command.env(key, value);
        self
    }

    pub fn envs<I, K, V>(&mut self, vars: I) -> &mut Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        self.command.envs(vars);
        self
    }

    pub fn env_remove(&mut self, key: impl AsRef<OsStr>) -> &mut Self {
        self.command.env_remove(key);
        self
    }

    pub fn current_dir(&mut self, dir: impl AsRef<Path>) -> &mut Self {
        self.command.current_dir(dir);
        self
    }

    #[cfg(unix)]
    pub fn process_group(&mut self, group: i32) -> &mut Self {
        std::os::unix::process::CommandExt::process_group(&mut self.command, group);
        self
    }

    pub fn stdin(&mut self, stdin: impl Into<Stdio>) -> &mut Self {
        self.command.stdin(stdin);
        self
    }

    pub fn stdout(&mut self, stdout: impl Into<Stdio>) -> &mut Self {
        self.command.stdout(stdout);
        self
    }

    pub fn stderr(&mut self, stderr: impl Into<Stdio>) -> &mut Self {
        self.command.stderr(stderr);
        self
    }

    pub fn output(&mut self) -> io::Result<Output> {
        self.ready()?.output()
    }

    pub fn status(&mut self) -> io::Result<ExitStatus> {
        self.ready()?.status()
    }

    pub fn spawn(&mut self) -> io::Result<Child> {
        self.ready()?.spawn()
    }

    fn set_by_cairn(&self, name: &OsStr) -> bool {
        self.command
            .get_envs()
            .any(|(key, value)| key == name && value.is_some())
    }

    fn variable(&self, name: &str) -> Option<OsString> {
        match self.command.get_envs().find(|(key, _)| *key == name) {
            Some((_, value)) => value.map(OsStr::to_os_string),
            None => std::env::var_os(name),
        }
    }

    fn check_and_pin(&mut self, run: &mut RunCheck<'_>) -> io::Result<()> {
        if !self.pinned && self.set_by_cairn(OsStr::new("GIT_CONFIG_COUNT")) {
            return Err(refused(
                "a git command set GIT_CONFIG_COUNT itself, which Cairn's own pins need".into(),
            ));
        }
        self.drop_inherited_environment();
        let listing = self.list_settings(run)?;
        let settings = parse_listing(&listing)?;
        self.check_trusted_files(&settings)?;
        self.check_repository(&settings, run)?;
        self.pin();
        self.check_push(&settings, run)
    }

    fn drop_inherited_environment(&mut self) {
        for (key, _) in std::env::vars_os() {
            let name = key.to_string_lossy();
            if (name.starts_with("GIT_") || FOREIGN_PROGRAMS.contains(&name.as_ref()))
                && !self.set_by_cairn(&key)
            {
                self.command.env_remove(&key);
            }
        }
    }

    fn pin(&mut self) {
        self.command.env("GIT_CONFIG_COUNT", PINS.len().to_string());
        for (index, (key, value)) in PINS.iter().enumerate() {
            self.command
                .env(format!("GIT_CONFIG_KEY_{index}"), key)
                .env(format!("GIT_CONFIG_VALUE_{index}"), value);
        }
        let asked = self
            .variable("GIT_ALLOW_PROTOCOL")
            .map(|value| value.to_string_lossy().into_owned());
        let allowed: Vec<&str> = allowed_protocols()
            .into_iter()
            .filter(|protocol| {
                asked
                    .as_deref()
                    .is_none_or(|asked| asked.split(':').any(|name| name == *protocol))
            })
            .collect();
        self.command.env("GIT_ALLOW_PROTOCOL", allowed.join(":"));
        self.pinned = true;
    }

    fn push_arguments(&self) -> Option<Vec<String>> {
        if self.starts_git {
            return None;
        }
        let mut arguments = self
            .command
            .get_args()
            .skip(global_options(&self.command).len());
        (arguments.next()? == "push")
            .then(|| arguments.map(|arg| arg.to_string_lossy().into()).collect())
    }

    fn probe(&self, args: &[&str]) -> Command {
        let mut probe = if self.starts_git {
            crate::spawn::command("git")
        } else {
            let mut probe = crate::spawn::command(self.command.get_program());
            probe.args(global_options(&self.command));
            probe
        };
        probe.args(args);
        for (key, value) in self.command.get_envs() {
            match value {
                Some(value) => probe.env(key, value),
                None => probe.env_remove(key),
            };
        }
        if let Some(dir) = self.command.get_current_dir() {
            probe.current_dir(dir);
        }
        probe.stdin(Stdio::null());
        probe
    }

    fn list_settings(&self, run: &mut RunCheck<'_>) -> io::Result<Vec<u8>> {
        let listing = run(&mut self.probe(&[
            "config",
            "--list",
            "--includes",
            "--show-scope",
            "--show-origin",
            "-z",
        ]))?;
        if !listing.status.success() {
            return Err(refused(format!(
                "git could not list the settings in force: {}",
                String::from_utf8_lossy(&listing.stderr).trim()
            )));
        }
        Ok(listing.stdout)
    }

    // WHY: a setting is allowed when these files hold it too, so whoever can write one can allow
    // anything.
    fn check_trusted_files(&self, settings: &[Setting]) -> io::Result<()> {
        let mut places: Vec<PathBuf> = match self.variable("GIT_CONFIG_GLOBAL") {
            Some(file) => vec![file.into()],
            None => {
                let home = self.variable("HOME").map(PathBuf::from);
                let config = self
                    .variable("XDG_CONFIG_HOME")
                    .filter(|dir| !dir.is_empty())
                    .map(PathBuf::from)
                    .or_else(|| home.as_ref().map(|home| home.join(".config")));
                home.map(|home| home.join(".gitconfig"))
                    .into_iter()
                    .chain(config.map(|config| config.join("git/config")))
                    .collect()
            }
        };
        if self.variable("GIT_CONFIG_NOSYSTEM").is_none() {
            places.push("/etc/gitconfig".into());
        }
        places.retain(|place| place.is_file() || !place.exists());
        for setting in settings
            .iter()
            .filter(|setting| matches!(setting.scope, "global" | "system"))
        {
            if let Some(file) = setting.origin.strip_prefix("file:") {
                places.push(file.into());
            }
            let key = setting.key.to_ascii_lowercase();
            if key == "include.path" || (key.starts_with("includeif.") && key.ends_with(".path")) {
                places.push(self.included_file(setting, &[PathBuf::from("/")])?);
            }
        }
        places.sort();
        places.dedup();
        only_this_account_writes(&places)
    }

    fn check_repository(&self, settings: &[Setting], run: &mut RunCheck<'_>) -> io::Result<()> {
        let trusted: HashSet<(&str, Option<&str>)> = settings
            .iter()
            .filter(|setting| matches!(setting.scope, "global" | "system"))
            .map(|setting| (setting.key, setting.value))
            .collect();
        let own: Vec<&Setting> = settings
            .iter()
            .filter(|setting| !matches!(setting.scope, "global" | "system" | "command"))
            .collect();
        for setting in &own {
            let why = match classify(setting.key) {
                Some(Verdict::Safe | Verdict::Pinned) => continue,
                Some(Verdict::Refused) => "can start a program or redirect git",
                None => "is not a setting Cairn knows",
            };
            if trusted.contains(&(setting.key, setting.value)) {
                continue;
            }
            return Err(refused(format!(
                "{} sets `{}`, which {why}. On this host a repository's own settings may not do \
                 that, because this account holds the key to Cairn's secret store. To allow it, \
                 move the setting to the global git config of the account that runs cairn-orch \
                 (`git config --global`)",
                setting.origin, setting.key
            )));
        }
        self.check_writers(&own, run)
    }

    fn check_writers(&self, own: &[&Setting], run: &mut RunCheck<'_>) -> io::Result<()> {
        let located = run(&mut self.probe(&[
            "rev-parse",
            "--path-format=absolute",
            "--git-dir",
            "--git-common-dir",
        ]))?;
        if !located.status.success() {
            if own.is_empty() {
                return Ok(());
            }
            return Err(refused(format!(
                "git could not locate the repository whose settings it read: {}",
                String::from_utf8_lossy(&located.stderr).trim()
            )));
        }
        let located = String::from_utf8_lossy(&located.stdout).into_owned();
        let mut places: Vec<PathBuf> = located.lines().map(PathBuf::from).collect();
        places.dedup();
        let bases: Vec<PathBuf> = places
            .iter()
            .flat_map(|dir| [Some(dir.clone()), dir.parent().map(Path::to_path_buf)])
            .flatten()
            .collect();
        for dir in places.clone() {
            let submodules = dir.join("modules");
            if std::fs::read_dir(&submodules).is_ok_and(|mut entries| entries.next().is_some()) {
                return Err(refused(format!(
                    "{} holds checked-out submodules, whose own settings and hooks Cairn cannot \
                     hold back",
                    submodules.display()
                )));
            }
        }
        let mut seen = HashSet::new();
        for setting in own {
            let Some(file) = setting.origin.strip_prefix("file:") else {
                continue;
            };
            if !seen.insert(file) {
                continue;
            }
            let file = Path::new(file);
            let found: Vec<PathBuf> = if file.is_absolute() {
                vec![file.to_path_buf()]
            } else {
                bases
                    .iter()
                    .map(|base| base.join(file))
                    .filter(|path| path.exists())
                    .collect()
            };
            if found.is_empty() {
                return Err(refused(format!(
                    "Cairn could not find the settings file {} to check who can write it",
                    file.display()
                )));
            }
            places.extend(found);
        }
        for setting in own {
            if setting.key.eq_ignore_ascii_case("include.path") {
                places.push(self.included_file(setting, &bases)?);
            }
        }
        only_this_account_writes(&places)
    }

    // WHY: Git LFS uploads files from a pre-push hook, and hooks are pinned off here. The pointers
    // decide it, because a checkout can hold them without ever having downloaded a file.
    fn check_push(&self, settings: &[Setting], run: &mut RunCheck<'_>) -> io::Result<()> {
        let Some(push) = self
            .push_arguments()
            .and_then(|arguments| Outgoing::of(&arguments))
        else {
            return Ok(());
        };
        let (held, unknown) = match self.held_by_destination(&push, settings, run)? {
            Ok(held) => (held, String::new()),
            Err(why) => (
                Vec::new(),
                format!(
                    ". Cairn could not ask the destination what it already holds ({why}), so this \
                     counts every pointer in their history"
                ),
            ),
        };
        let excluded: String = held.iter().map(|commit| format!("^{commit}\n")).collect();
        let limit = format!("--filter=blob:limit={LFS_POINTER_MAX_BYTES}");
        let mut arguments = vec![
            "rev-list",
            "--objects",
            "--ignore-missing",
            &limit,
            "--filter=object:type=blob",
        ];
        arguments.extend(push.sources.iter().map(String::as_str));
        arguments.extend(["--stdin", "--"]);
        let mut read = |probe: &mut Command| {
            let output = run(probe.env("GIT_NO_LAZY_FETCH", "1"))?;
            if output.status.success() {
                Ok(output.stdout)
            } else {
                Err(refused(format!(
                    "it could not tell whether this push would publish Git LFS pointers: {}",
                    String::from_utf8_lossy(&output.stderr).trim()
                )))
            }
        };
        let listed = read(self.probe(&arguments).stdin(input_file(&excluded)?))?;
        let listed = String::from_utf8_lossy(&listed);
        let paths: HashMap<&str, &str> = listed
            .lines()
            .map(|line| line.split_once(' ').unwrap_or((line, "")))
            .collect();
        if paths.is_empty() {
            return Ok(());
        }
        let wanted: String = paths.keys().map(|object| format!("{object}\n")).collect();
        let contents = read(
            self.probe(&["cat-file", "--batch"])
                .stdin(input_file(&wanted)?),
        )?;
        let mut pointers: Vec<&str> = lfs_pointers(&contents)?
            .into_iter()
            .map(|object| paths.get(object.as_str()).copied().unwrap_or_default())
            .collect();
        pointers.sort_unstable();
        let Some(first) = pointers.first() else {
            return Ok(());
        };
        Err(refused(format!(
            "this push would publish {} Git LFS pointer(s), `{first}` among them. The hook that \
             uploads the files behind them does not run on this host, so they could arrive without \
             their files. Push these commits from another machine{unknown}",
            pointers.len()
        )))
    }

    // WHY: only the destination's own answer counts. A remote can fetch from one repository and push
    // to another, its tracking refs can be stale, and git checks a lease only on a ref it updates.
    fn held_by_destination(
        &self,
        push: &Outgoing,
        settings: &[Setting],
        run: &mut RunCheck<'_>,
    ) -> io::Result<Result<Vec<String>, String>> {
        let Some(named) = &push.destination else {
            return Ok(Err("the push names no destination".into()));
        };
        let of_remote: Vec<(&str, &Setting)> = settings
            .iter()
            .filter_map(|setting| {
                let (remote, variable) = setting.key.strip_prefix("remote.")?.rsplit_once('.')?;
                (remote == named).then_some((variable, setting))
            })
            .collect();
        // WHY: `git remote get-url` does not know a remote that only the command line defines. Git
        // rewrites the lone URL of such a remote by the rules it applies to a bare URL.
        let one_off = match of_remote.as_slice() {
            [("url", setting)] if setting.scope == "command" => setting.value,
            _ => None,
        };
        let (address, rewrites) = if let Some(url) = one_off {
            (url.to_string(), ".pushinsteadof")
        } else if !of_remote.is_empty() {
            let found = run(&mut self.probe(&["remote", "get-url", "--push", "--all", named]))?;
            if !found.status.success() {
                return Ok(Err(failure(&found)));
            }
            let found = String::from_utf8_lossy(&found.stdout).into_owned();
            let mut addresses = found.lines();
            match (addresses.next(), addresses.next()) {
                (Some(only), None) => (only.to_string(), ".insteadof"),
                _ => return Ok(Err("it pushes to several addresses".into())),
            }
        } else {
            (named.clone(), ".pushinsteadof")
        };
        // WHY: `ls-remote` rewrites an address by the fetch rules, so it could ask a repository the
        // push does not reach.
        let diverted = settings.iter().any(|setting| {
            let key = setting.key.to_ascii_lowercase();
            key.starts_with("url.")
                && key.ends_with(rewrites)
                && setting
                    .value
                    .is_some_and(|prefix| address.starts_with(prefix))
        });
        if diverted || address.starts_with('-') {
            return Ok(Err("git would rewrite its address".into()));
        }
        let listed = run(self
            .probe(&["ls-remote", "--heads", "--tags", &address])
            .env("GIT_TERMINAL_PROMPT", "0"))?;
        if !listed.status.success() {
            return Ok(Err(failure(&listed)));
        }
        Ok(Ok(String::from_utf8_lossy(&listed.stdout)
            .lines()
            .filter_map(|line| line.split('\t').next())
            .filter(|object| is_object_id(object))
            .map(str::to_string)
            .collect()))
    }

    // WHY: git passes over an include that is not there, so a missing one is a file another account
    // could still add between this check and the command.
    fn included_file(&self, setting: &Setting, bases: &[PathBuf]) -> io::Result<PathBuf> {
        let named = setting.value.unwrap_or_default();
        let refuse = |why: &str| {
            refused(format!(
                "{} includes `{named}`, which {why}, so its settings could change after Cairn checks \
                 them",
                setting.origin
            ))
        };
        let target = if let Some(rest) = named.strip_prefix("~/") {
            let home = self
                .variable("HOME")
                .ok_or_else(|| refuse("Cairn could not resolve"))?;
            Path::new(&home).join(rest)
        } else if named.is_empty() || named.starts_with(['~', '%']) {
            return Err(refuse("Cairn could not resolve"));
        } else if Path::new(named).is_absolute() {
            PathBuf::from(named)
        } else {
            let from = Path::new(setting.origin.strip_prefix("file:").unwrap_or_default());
            bases
                .iter()
                .map(|base| base.join(from))
                .filter_map(|from| {
                    from.canonicalize()
                        .ok()?
                        .parent()
                        .map(|dir| dir.join(named))
                })
                .find(|target| target.exists())
                .ok_or_else(|| refuse("does not exist"))?
        };
        if target.exists() {
            Ok(target)
        } else {
            Err(refuse("does not exist"))
        }
    }
}

fn only_this_account_writes(places: &[PathBuf]) -> io::Result<()> {
    match places
        .iter()
        .find_map(|place| crate::sole_writer::refusal_even_if_missing(place))
    {
        None => Ok(()),
        Some(reason) => Err(refused(format!(
            "{reason}, so the settings git reads could change after Cairn checks them. On this \
             host only the account that runs cairn-orch may be able to write them"
        ))),
    }
}

fn failure(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).trim().to_string()
}

fn is_object_id(text: &str) -> bool {
    matches!(text.len(), 40 | 64) && text.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn input_file(text: &str) -> io::Result<std::fs::File> {
    let mut file = tempfile::tempfile()?;
    file.write_all(text.as_bytes())?;
    file.rewind()?;
    Ok(file)
}

struct Outgoing {
    destination: Option<String>,
    sources: Vec<String>,
}

impl Outgoing {
    fn of(arguments: &[String]) -> Option<Self> {
        let mut named = arguments.iter().filter(|arg| !arg.starts_with('-'));
        let destination = named.next().cloned();
        let specs: Vec<&str> = named.map(|spec| spec.trim_start_matches('+')).collect();
        let every_ref = specs.is_empty()
            || specs.iter().any(|spec| *spec == ":" || spec.contains('*'))
            || arguments
                .iter()
                .any(|arg| matches!(arg.as_str(), "--all" | "--branches" | "--mirror" | "--tags"));
        let sources: Vec<String> = if every_ref {
            vec!["--all".into()]
        } else {
            specs
                .iter()
                .filter(|spec| !spec.starts_with('^'))
                .filter_map(|spec| spec.split(':').next())
                .filter(|source| !source.is_empty())
                .map(str::to_string)
                .collect()
        };
        (!sources.is_empty()).then_some(Self {
            destination,
            sources,
        })
    }
}

fn lfs_pointers(batch: &[u8]) -> io::Result<Vec<String>> {
    let unreadable = || refused("git listed the objects of a push in a form it cannot read".into());
    let mut rest = batch;
    let mut pointers = Vec::new();
    while !rest.is_empty() {
        let end = memchr::memchr(b'\n', rest).ok_or_else(unreadable)?;
        let header = std::str::from_utf8(&rest[..end]).map_err(|_| unreadable())?;
        let mut fields = header.split(' ');
        let (Some(object), Some(kind), Some(size)) = (fields.next(), fields.next(), fields.next())
        else {
            return Err(unreadable());
        };
        let size: usize = size.parse().map_err(|_| unreadable())?;
        let body = rest[end + 1..].get(..size).ok_or_else(unreadable)?;
        if kind == "blob"
            && LFS_POINTER_STARTS
                .iter()
                .any(|start| body.starts_with(start))
            && memchr::memmem::find(body, b"\noid sha256:").is_some()
        {
            pointers.push(object.to_string());
        }
        rest = rest.get(end + size + 2..).ok_or_else(unreadable)?;
    }
    Ok(pointers)
}

fn allowed_protocols() -> Vec<&'static str> {
    #[cfg_attr(not(any(test, feature = "test-utils")), allow(unused_mut))]
    let mut allowed = PROTOCOLS.to_vec();
    #[cfg(any(test, feature = "test-utils"))]
    if local_remotes_for_test() {
        allowed.push("file");
    }
    allowed
}

#[cfg(any(test, feature = "test-utils"))]
pub fn local_remotes_for_test() -> bool {
    crate::test_seal::SECURITY_SWITCHES
        && std::env::var_os(DEDICATED_HOST_FOR_TEST)
            .is_some_and(|value| value == LOCAL_REMOTES_FOR_TEST)
}

fn global_options(command: &Command) -> Vec<OsString> {
    let mut options = Vec::new();
    let mut args = command.get_args();
    while let Some(arg) = args.next() {
        let text = arg.to_string_lossy();
        if !text.starts_with('-') {
            break;
        }
        options.push(arg.to_os_string());
        if matches!(
            text.as_ref(),
            "-C" | "-c"
                | "--git-dir"
                | "--work-tree"
                | "--namespace"
                | "--config-env"
                | "--super-prefix"
                | "--attr-source"
        ) {
            options.extend(args.next().map(OsStr::to_os_string));
        }
    }
    options
}

#[derive(Debug, PartialEq, Eq)]
struct Setting<'a> {
    scope: &'a str,
    origin: &'a str,
    key: &'a str,
    value: Option<&'a str>,
}

fn parse_listing(bytes: &[u8]) -> io::Result<Vec<Setting<'_>>> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| refused("a git setting in force is not valid UTF-8".into()))?;
    let mut fields = text.split('\0');
    let mut settings = Vec::new();
    while let Some(scope) = fields.next().filter(|scope| !scope.is_empty()) {
        let (Some(origin), Some(entry)) = (fields.next(), fields.next()) else {
            return Err(refused(
                "git listed its settings in a form Cairn does not know".into(),
            ));
        };
        let (key, value) = match entry.split_once('\n') {
            Some((key, value)) => (key, Some(value)),
            None => (entry, None),
        };
        settings.push(Setting {
            scope,
            origin,
            key,
            value,
        });
    }
    Ok(settings)
}

fn refused(reason: String) -> io::Error {
    io::Error::new(
        ErrorKind::PermissionDenied,
        format!("Cairn did not run git: {reason}"),
    )
}

// WHY: many callers treat a git failure as an answer and drop its text.
fn warn_once(error: &io::Error) {
    static WARNED: Mutex<Option<HashSet<String>>> = Mutex::new(None);
    let message = error.to_string();
    let mut warned = WARNED.lock().unwrap_or_else(|error| error.into_inner());
    if warned
        .get_or_insert_with(HashSet::new)
        .insert(message.clone())
    {
        log::warn!("{message}");
    }
}
