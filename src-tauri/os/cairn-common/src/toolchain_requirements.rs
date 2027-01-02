#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Toolchain {
    pub name: &'static str,
    pub probe: &'static str,
    pub programs: &'static [&'static str],
}

pub const CAIRN_CLI_TOOLCHAIN: &str = "cairn-cli";

pub const TOOLCHAINS: &[Toolchain] = &[
    Toolchain {
        name: "rust",
        probe: "cargo",
        programs: &["cargo", "rustc", "rustup"],
    },
    Toolchain {
        name: "bun",
        probe: "bun",
        programs: &["bun", "bunx"],
    },
    Toolchain {
        name: "node",
        probe: "node",
        programs: &["node"],
    },
    Toolchain {
        name: "npm",
        probe: "npm",
        programs: &["npm", "npx"],
    },
    Toolchain {
        name: CAIRN_CLI_TOOLCHAIN,
        probe: "cairn",
        programs: &["cairn"],
    },
];

pub fn toolchain_for_program(program: &str) -> Option<&'static str> {
    TOOLCHAINS
        .iter()
        .find(|toolchain| toolchain.programs.contains(&program))
        .map(|toolchain| toolchain.name)
}

pub fn setup_toolchain_requirements(commands: &[String]) -> Vec<String> {
    if commands.iter().any(|command| modifies_path(command)) {
        return Vec::new();
    }
    let mut required: Vec<String> = commands
        .iter()
        .filter_map(|command| claimable_chain(command))
        .flatten()
        .filter_map(|simple| toolchain_for_program(&simple.program))
        .map(str::to_string)
        .collect();
    required.sort();
    required.dedup();
    required
}

pub fn setup_identity(commands: &[String]) -> String {
    use sha2::Digest as _;
    let mut hasher = sha2::Sha256::new();
    for command in commands {
        hasher.update(command.as_bytes());
        hasher.update([0]);
    }
    format!("{:x}", hasher.finalize())
}

// WHY: exit 127 alone proves nothing about the host, since a branch script can
// propagate it, so only a provably absent bare-named toolchain is blamed.
pub fn missing_host_program(
    setup_commands: &[String],
    failed_command: &str,
    shell: SetupShell,
    is_on_host_path: impl Fn(&str) -> bool,
) -> Option<String> {
    if setup_commands.iter().any(|command| modifies_path(command)) {
        return None;
    }
    let skippable = shell.builtins_that_cannot_exit_127();
    let first = claimable_chain(failed_command)?
        .into_iter()
        .find(|simple| simple.qualified || !skippable.contains(&simple.program.as_str()))?;
    (!first.qualified
        && toolchain_for_program(&first.program).is_some()
        && !is_on_host_path(&first.program))
    .then_some(first.program)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetupShell {
    PosixSh,
    Cmd,
}

impl SetupShell {
    pub fn current() -> Self {
        if cfg!(windows) {
            Self::Cmd
        } else {
            Self::PosixSh
        }
    }

    fn builtins_that_cannot_exit_127(self) -> &'static [&'static str] {
        match self {
            // WHY: dash has no pushd, so cd is the one builtin every /bin/sh
            // guarantees; cmd.exe guarantees none.
            Self::PosixSh => &["cd"],
            Self::Cmd => &[],
        }
    }
}

fn modifies_path(command: &str) -> bool {
    command
        .split(|character: char| !(character == '_' || character.is_ascii_alphanumeric()))
        .any(|word| word == "PATH")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimpleCommand {
    pub program: String,
    pub qualified: bool,
    pub arguments: Vec<String>,
}

pub fn claimable_chain(line: &str) -> Option<Vec<SimpleCommand>> {
    let chain = and_chain(line)?;
    chain
        .iter()
        .all(|simple| {
            !simple.qualified
                && match simple.program.as_str() {
                    "cd" => {
                        simple.arguments.len() <= 1
                            && simple
                                .arguments
                                .iter()
                                .all(|argument| !argument.starts_with('-'))
                    }
                    program => toolchain_for_program(program).is_some(),
                }
        })
        .then_some(chain)
}

pub fn and_chain(line: &str) -> Option<Vec<SimpleCommand>> {
    let mut segments: Vec<Vec<String>> = Vec::new();
    let mut words: Vec<String> = Vec::new();
    let mut word = String::new();
    let mut in_word = false;
    let mut previous: Option<char> = None;
    let mut chars = line.trim().chars().peekable();
    while let Some(character) = chars.next() {
        match character {
            '\\' => {
                let escaped = chars.next()?;
                if escaped == '\n' {
                    return None;
                }
                word.push(escaped);
                in_word = true;
            }
            '\'' => {
                in_word = true;
                loop {
                    match chars.next()? {
                        '\'' => break,
                        quoted => word.push(quoted),
                    }
                }
            }
            '"' => {
                in_word = true;
                loop {
                    match chars.next()? {
                        '"' => break,
                        '\\' => word.push(chars.next()?),
                        '$' | '`' => return None,
                        quoted => word.push(quoted),
                    }
                }
            }
            '&' if chars.peek() == Some(&'&') => {
                chars.next();
                if in_word {
                    words.push(std::mem::take(&mut word));
                    in_word = false;
                }
                segments.push(std::mem::take(&mut words));
            }
            '&' if previous == Some('>') || chars.peek() == Some(&'>') => {
                word.push(character);
                in_word = true;
            }
            '$' if chars.peek() == Some(&'(') => return None,
            ';' | '\n' | '|' | '&' | '#' | '<' | '`' | '(' | ')' | '{' | '}' => return None,
            other if other.is_whitespace() => {
                if in_word {
                    words.push(std::mem::take(&mut word));
                    in_word = false;
                }
            }
            other => {
                word.push(other);
                in_word = true;
            }
        }
        previous = Some(character);
    }
    if in_word {
        words.push(word);
    }
    segments.push(words);
    segments
        .into_iter()
        .map(|words| {
            let program = program_word(&words)?;
            let position = words
                .iter()
                .position(|word| std::ptr::eq(word.as_str(), program))?;
            Some(SimpleCommand {
                program: program_name(program).to_string(),
                qualified: program.contains(['/', '\\']),
                arguments: words[position + 1..].to_vec(),
            })
        })
        .collect()
}

fn program_word(words: &[String]) -> Option<&str> {
    let mut rest = words
        .iter()
        .map(String::as_str)
        .skip_while(|word| is_assignment(word));
    match rest.next()? {
        "env" => {
            let program = rest.find(|word| !is_assignment(word))?;
            (!program.starts_with('-')).then_some(program)
        }
        // WHY: exec replaces the shell, command -v only asks, and sudo changes the
        // account, so what runs after them is not modelled.
        "exec" | "command" | "time" | "builtin" | "eval" | "source" | "." | "nohup" | "sudo" => {
            None
        }
        program => Some(program),
    }
}

fn program_name(word: &str) -> &str {
    let name = word.rsplit(['/', '\\']).next().unwrap_or(word);
    [".exe", ".cmd"]
        .iter()
        .find_map(|suffix| name.strip_suffix(suffix))
        .unwrap_or(name)
}

fn is_assignment(word: &str) -> bool {
    word.split_once('=').is_some_and(|(name, _)| {
        !name.is_empty()
            && name
                .chars()
                .all(|character| character == '_' || character.is_ascii_alphanumeric())
            && !name.starts_with(|character: char| character.is_ascii_digit())
    })
}

pub const BUILD_PREREQUISITE_SCRIPTS: &[(&str, &str)] = &[
    ("linux", "scripts/setup-self-hosted-runner-linux.sh"),
    ("macos", "scripts/setup-self-hosted-runner-macos.sh"),
    ("windows", "scripts/setup-self-hosted-runner-windows.ps1"),
];

pub fn build_prerequisite_script(os: &str) -> Option<&'static str> {
    BUILD_PREREQUISITE_SCRIPTS
        .iter()
        .find(|(platform, _)| *platform == os)
        .map(|(_, path)| *path)
}

pub fn project_placement_requirements(
    setup_commands: &[String],
    capabilities: &[crate::executor_protocol::ProjectCapability],
    project_root: &std::path::Path,
) -> crate::executor_protocol::ProjectPlacementRequirements {
    let mut capabilities = capabilities.to_vec();
    capabilities.sort();
    capabilities.dedup();
    crate::executor_protocol::ProjectPlacementRequirements {
        setup_toolchains: setup_toolchain_requirements(setup_commands),
        setup_identity: setup_identity(setup_commands),
        prerequisite_scripts: BUILD_PREREQUISITE_SCRIPTS
            .iter()
            .filter(|(_, path)| project_root.join(path).is_file())
            .map(|(_, path)| path.to_string())
            .collect(),
        capabilities,
        includes_learned: false,
    }
}

pub fn prerequisite_script_path(invocation: &str) -> &str {
    invocation.split_whitespace().next().unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn required(commands: &[&str]) -> Vec<String> {
        setup_toolchain_requirements(
            &commands
                .iter()
                .map(|command| command.to_string())
                .collect::<Vec<_>>(),
        )
    }

    #[test]
    fn a_setup_command_requires_the_toolchain_of_the_program_it_runs() {
        assert_eq!(required(&["FOO=1 cargo build"]), ["rust"]);
        assert!(required(&["/usr/local/bin/bun.exe install"]).is_empty());
        assert_eq!(
            required(&["npx prettier --check . || cargo fetch", "bun install"]),
            ["bun"]
        );
    }

    #[test]
    fn only_a_plain_and_chain_contributes_requirements() {
        for unclaimable in [
            "printf '%s\\n' 'setup instructions; cargo build --workspace'",
            "echo \"a && $(cargo build)\"",
            "# comment; cargo build\ntrue",
            "cat <<'EOF'\ncargo build\nEOF",
            "true || cargo build --workspace",
            "cargo fetch; true",
            "(cd api && bun install)",
            "bun install &",
            "command -v bun && bun install",
            "exec true && cargo build",
            "env --help bun",
            "sudo bun install",
            "exit 0 && bun install",
            "./scripts/prepare.sh && bun install",
            "cd -P api && bun install",
        ] {
            assert!(required(&[unclaimable]).is_empty(), "{unclaimable:?}");
        }
        assert!(required(&["export PATH=./tools:$PATH", "bun install"]).is_empty());
        assert_eq!(required(&["\"bun\" install"]), ["bun"]);
        assert_eq!(required(&["env FOO=1 bun install"]), ["bun"]);
        assert_eq!(required(&["bun install 2>&1 > log"]), ["bun"]);
        assert_eq!(
            required(&["cd api && bun install && cargo fetch"]),
            ["bun", "rust"]
        );
    }

    #[test]
    fn only_a_provably_executed_missing_host_toolchain_is_the_hosts_fault() {
        let setup = |commands: &[&str]| commands.iter().map(|c| c.to_string()).collect::<Vec<_>>();
        let nothing_installed = |_: &str| false;
        let blame = |line: &str, installed: &dyn Fn(&str) -> bool| {
            missing_host_program(&setup(&[line]), line, SetupShell::PosixSh, installed)
        };
        assert_eq!(blame("bun install", &nothing_installed), Some("bun".into()));
        assert_eq!(
            blame("cd api && bun install", &nothing_installed),
            Some("bun".into())
        );
        assert_eq!(
            blame("bun install && cargo fetch", &nothing_installed),
            Some("bun".into())
        );
        assert_eq!(
            blame("export CI=1 && bun install", &nothing_installed),
            None
        );
        assert_eq!(
            blame(
                "true || bun install; ./missing-branch-script",
                &nothing_installed
            ),
            None
        );
        assert_eq!(
            blame("./missing-branch-script && bun install", &nothing_installed),
            None
        );
        assert_eq!(
            blame("bun run setup", &|program: &str| program == "bun"),
            None
        );
        assert_eq!(
            missing_host_program(
                &setup(&["export PATH=$PWD/node_modules/.bin:$PATH", "bun install"]),
                "bun install",
                SetupShell::PosixSh,
                nothing_installed
            ),
            None
        );
        let line = "cd api && bun install";
        assert_eq!(
            missing_host_program(&setup(&[line]), line, SetupShell::Cmd, nothing_installed),
            None
        );
        assert_eq!(
            missing_host_program(
                &setup(&["bun install"]),
                "bun install",
                SetupShell::Cmd,
                nothing_installed
            ),
            Some("bun".into())
        );
    }

    #[test]
    fn the_setup_identity_moves_with_the_setup() {
        let a = setup_identity(&["bun install".into()]);
        assert_eq!(a, setup_identity(&["bun install".into()]));
        assert_ne!(a, setup_identity(&["bun install --frozen-lockfile".into()]));
    }

    #[test]
    fn a_verdicts_invocation_names_the_script_path() {
        assert_eq!(
            prerequisite_script_path("scripts/setup-self-hosted-runner-linux.sh --check"),
            "scripts/setup-self-hosted-runner-linux.sh"
        );
        assert_eq!(prerequisite_script_path(""), "");
    }
}
