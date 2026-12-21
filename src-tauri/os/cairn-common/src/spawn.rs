use std::ffi::OsStr;

pub const CREATE_NO_WINDOW: u32 = 0x0800_0000;
pub const DETACHED_PROCESS: u32 = 0x0000_0008;

pub const fn silent_creation_flags(extra: u32) -> u32 {
    CREATE_NO_WINDOW | extra
}

// WHY: Cairn's desktop and daemon are GUI-subsystem processes on Windows, so a
// console-subsystem child started without CREATE_NO_WINDOW gets a new visible
// console window.
pub fn command(program: impl AsRef<OsStr>) -> std::process::Command {
    #[cfg_attr(not(windows), allow(unused_mut))]
    let mut command = std::process::Command::new(program);
    #[cfg(windows)]
    command.set_silent_creation_flags(0);
    command
}

pub fn tokio_command(program: impl AsRef<OsStr>) -> tokio::process::Command {
    #[cfg_attr(not(windows), allow(unused_mut))]
    let mut command = tokio::process::Command::new(program);
    #[cfg(windows)]
    command.set_silent_creation_flags(0);
    command
}

// WHY: an interactive child of a CLI run from a terminal (a password prompt)
// must share that terminal's console; under CREATE_NO_WINDOW it would read from
// a hidden console and hang.
pub fn console_command(program: impl AsRef<OsStr>) -> std::process::Command {
    std::process::Command::new(program)
}

// WHY: process-wrap's JobObject replaces the creation-flag word with only what
// its CreationFlags wrapper registered, so the two are only ever registered
// together, here.
#[cfg(windows)]
pub fn wrap_silent_job_object(command: &mut process_wrap::tokio::CommandWrap) {
    command.wrap(process_wrap::tokio::CreationFlags(
        windows::Win32::System::Threading::PROCESS_CREATION_FLAGS(silent_creation_flags(0)),
    ));
    command.wrap(process_wrap::tokio::JobObject);
}

#[cfg(windows)]
pub trait SilentCreationFlags {
    fn set_silent_creation_flags(&mut self, extra: u32) -> &mut Self;
}

// WHY: `creation_flags` replaces the whole flag word rather than OR-ing into
// it, so setting any other flag must restate CREATE_NO_WINDOW.
#[cfg(windows)]
impl SilentCreationFlags for std::process::Command {
    fn set_silent_creation_flags(&mut self, extra: u32) -> &mut Self {
        use std::os::windows::process::CommandExt;
        self.creation_flags(silent_creation_flags(extra))
    }
}

#[cfg(windows)]
impl SilentCreationFlags for tokio::process::Command {
    fn set_silent_creation_flags(&mut self, extra: u32) -> &mut Self {
        self.creation_flags(silent_creation_flags(extra))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BELOW_NORMAL_PRIORITY_CLASS: u32 = 0x0000_4000;

    #[test]
    fn silent_flags_always_carry_no_window() {
        assert_eq!(silent_creation_flags(0), CREATE_NO_WINDOW);
        for extra in [DETACHED_PROCESS, BELOW_NORMAL_PRIORITY_CLASS] {
            let word = silent_creation_flags(extra);
            assert_eq!(word & CREATE_NO_WINDOW, CREATE_NO_WINDOW);
            assert_eq!(word & extra, extra);
        }
    }

    #[test]
    fn commands_name_the_given_program() {
        assert_eq!(command("x").get_program(), "x");
        assert_eq!(tokio_command("x").as_std().get_program(), "x");
        assert_eq!(console_command("x").get_program(), "x");
    }

    #[derive(Debug, PartialEq)]
    struct Probe {
        visible_window: bool,
        console_pids: Vec<u32>,
        priority_class: u32,
    }

    // WHY: under --nocapture libtest can print `test <name> ... ` without a
    // newline before the test body runs, so the marker may sit mid-line.
    fn parse_probe_stdout(stdout: &str) -> Probe {
        let line = stdout
            .lines()
            .find_map(|line| line.split_once("CAIRN_SPAWN_PROBE ").map(|(_, rest)| rest))
            .unwrap_or_else(|| panic!("no probe line in {stdout}"));
        let field = |name: &str| {
            line.split(' ')
                .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
                .unwrap_or_default()
        };
        Probe {
            visible_window: field("visible") == "true",
            console_pids: field("pids")
                .split(',')
                .filter_map(|pid| pid.parse().ok())
                .collect(),
            priority_class: field("priority").parse().unwrap(),
        }
    }

    #[test]
    fn probe_stdout_parses_at_line_start_and_after_libtest_prefix() {
        for prefix in ["", "test spawn::tests::windows::console_probe ... "] {
            for (visible, pids, console_pids) in [
                (false, "15332", vec![15332]),
                (true, "15332,42", vec![15332, 42]),
                (false, "", vec![]),
            ] {
                let stdout = format!(
                    "\nrunning 1 test\n{prefix}CAIRN_SPAWN_PROBE visible={visible} priority=16384 pids={pids}\nok\n"
                );
                assert_eq!(
                    parse_probe_stdout(&stdout),
                    Probe {
                        visible_window: visible,
                        console_pids,
                        priority_class: BELOW_NORMAL_PRIORITY_CLASS,
                    },
                    "{stdout}"
                );
            }
        }
    }

    #[cfg(windows)]
    mod windows {
        use super::super::*;
        use super::{parse_probe_stdout, Probe, BELOW_NORMAL_PRIORITY_CLASS};
        use std::process::Stdio;

        const PROBE_ENV: &str = "CAIRN_SPAWN_CONSOLE_PROBE";

        #[test]
        fn console_probe() {
            if std::env::var_os(PROBE_ENV).is_none() {
                return;
            }
            use windows_sys::Win32::System::Console::{GetConsoleProcessList, GetConsoleWindow};
            use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetPriorityClass};
            use windows_sys::Win32::UI::WindowsAndMessaging::IsWindowVisible;
            // SAFETY: these calls take no pointers but the sized buffer below.
            let (visible, pids, priority) = unsafe {
                let window = GetConsoleWindow();
                let visible = !window.is_null() && IsWindowVisible(window) != 0;
                let mut pids = [0u32; 64];
                let count = GetConsoleProcessList(pids.as_mut_ptr(), pids.len() as u32) as usize;
                let pids = pids[..count.min(pids.len())].to_vec();
                (visible, pids, GetPriorityClass(GetCurrentProcess()))
            };
            let pids: Vec<String> = pids.iter().map(u32::to_string).collect();
            println!(
                "\nCAIRN_SPAWN_PROBE visible={visible} priority={priority} pids={}",
                pids.join(",")
            );
        }

        fn probe_args(command: &mut std::process::Command) {
            command
                .args([
                    "--exact",
                    "spawn::tests::windows::console_probe",
                    "--nocapture",
                ])
                .env(PROBE_ENV, "1")
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null());
        }

        fn parse(output: std::process::Output) -> Probe {
            assert!(output.status.success(), "probe failed: {output:?}");
            parse_probe_stdout(&String::from_utf8_lossy(&output.stdout))
        }

        fn assert_silent(probe: &Probe) {
            assert!(!probe.visible_window, "the child drew a visible console");
            assert!(
                !probe.console_pids.contains(&std::process::id()),
                "the child shares the parent's console: {:?}",
                probe.console_pids
            );
        }

        fn run(mut command: std::process::Command) -> Probe {
            probe_args(&mut command);
            parse(command.output().unwrap())
        }

        #[test]
        fn a_silent_child_has_no_visible_console() {
            assert_silent(&run(command(std::env::current_exe().unwrap())));
        }

        #[test]
        fn a_detached_silent_child_has_no_console() {
            let mut child = command(std::env::current_exe().unwrap());
            child.set_silent_creation_flags(DETACHED_PROCESS);
            let probe = run(child);
            assert_silent(&probe);
            assert!(probe.console_pids.is_empty(), "{:?}", probe.console_pids);
        }

        #[test]
        fn a_priority_flag_keeps_the_child_silent() {
            let mut child = command(std::env::current_exe().unwrap());
            child.set_silent_creation_flags(BELOW_NORMAL_PRIORITY_CLASS);
            let probe = run(child);
            assert_silent(&probe);
            assert_eq!(probe.priority_class, BELOW_NORMAL_PRIORITY_CLASS);
        }

        #[tokio::test]
        async fn a_silent_tokio_child_has_no_visible_console() {
            let mut child = tokio_command(std::env::current_exe().unwrap());
            probe_args(child.as_std_mut());
            assert_silent(&parse(child.output().await.unwrap()));
        }
    }
}
