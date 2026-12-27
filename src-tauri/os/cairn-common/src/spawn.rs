use std::ffi::OsStr;
use std::io;
use std::process::{Output, Stdio};
use std::time::Duration;

pub const CREATE_NO_WINDOW: u32 = 0x0800_0000;
pub const DETACHED_PROCESS: u32 = 0x0000_0008;

const BUSY_EXECUTABLE_RETRIES: u32 = 50;
const BUSY_EXECUTABLE_BACKOFF: Duration = Duration::from_millis(10);

// WHY: CreateProcessW's documented limit, which counts the terminating NUL.
const WINDOWS_COMMAND_LINE_UNITS: usize = 32_767;

// WHY: Windows CRT argument parsing doubles backslashes before quotes, including
// a closing quote supplied by the encoder.
fn write_windows_argument(
    units: impl Iterator<Item = u16> + Clone,
    mut write: impl FnMut(u16, usize),
) {
    const QUOTE: u16 = b'"' as u16;
    const BACKSLASH: u16 = b'\\' as u16;
    let quoted = units.clone().next().is_none()
        || units
            .clone()
            .any(|unit| unit == b' ' as u16 || unit == b'\t' as u16);
    write(b' ' as u16, 1);
    if quoted {
        write(QUOTE, 1);
    }
    let mut backslashes = 0;
    for unit in units {
        if unit == BACKSLASH {
            backslashes += 1;
            continue;
        }
        if unit == QUOTE {
            write(BACKSLASH, backslashes * 2 + 1);
        } else {
            write(BACKSLASH, backslashes);
        }
        backslashes = 0;
        write(unit, 1);
    }
    write(BACKSLASH, backslashes * if quoted { 2 } else { 1 });
    if quoted {
        write(QUOTE, 1);
    }
}

fn windows_command_line_units(program: &str, args: &[String]) -> usize {
    let mut units = program.encode_utf16().count() + 2;
    for arg in args {
        write_windows_argument(arg.encode_utf16(), |_, count| units += count);
    }
    units
}

#[cfg(windows)]
pub fn windows_command_line(program: &OsStr, args: &[impl AsRef<OsStr>]) -> io::Result<Vec<u16>> {
    use std::os::windows::ffi::OsStrExt;

    let quote = b'"' as u16;
    if program.is_empty() || program.encode_wide().any(|unit| unit == 0 || unit == quote) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid Windows program name",
        ));
    }
    let mut line = vec![quote];
    line.extend(program.encode_wide());
    line.push(quote);
    for arg in args {
        write_windows_argument(arg.as_ref().encode_wide(), |unit, count| {
            line.extend(std::iter::repeat_n(unit, count));
        });
    }
    if line.contains(&0) || line.len() >= WINDOWS_COMMAND_LINE_UNITS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid Windows command line",
        ));
    }
    line.push(0);
    Ok(line)
}

pub fn fits_windows_command_line(program: &str, args: &[String]) -> bool {
    windows_command_line_units(program, args) < WINDOWS_COMMAND_LINE_UNITS
}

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

// WHY: Linux refuses to execute a file any process holds open for writing
// (ETXTBSY). A child forked while the file was being written holds an inherited
// descriptor until its own exec, so the writer closing its handle is not enough.
async fn retry_while_busy<T>(mut attempt: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    let mut retries = 0;
    loop {
        match attempt() {
            Err(error) if error.kind() == io::ErrorKind::ExecutableFileBusy => {
                if retries == BUSY_EXECUTABLE_RETRIES {
                    return Err(io::Error::new(
                        error.kind(),
                        format!(
                            "still open for writing after {} ms: {error}",
                            (BUSY_EXECUTABLE_BACKOFF * BUSY_EXECUTABLE_RETRIES).as_millis()
                        ),
                    ));
                }
                retries += 1;
            }
            settled => return settled,
        }
        tokio::time::sleep(BUSY_EXECUTABLE_BACKOFF).await;
    }
}

pub async fn spawn_staged(
    command: &mut tokio::process::Command,
) -> io::Result<tokio::process::Child> {
    retry_while_busy(|| command.spawn()).await
}

pub async fn output_staged(command: &mut tokio::process::Command) -> io::Result<Output> {
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    spawn_staged(command).await?.wait_with_output().await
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
    fn windows_command_line_units_count_the_encoded_line() {
        for (args, line) in [
            (vec![], r#""b""#),
            (vec!["-e", "x"], r#""b" -e x"#),
            (vec![""], r#""b" """#),
            (vec!["a b"], r#""b" "a b""#),
            (vec![r#"a"b"#], r#""b" a\"b"#),
            (vec![r#"a\"b"#], r#""b" a\\\"b"#),
            (vec![r"a \"], r#""b" "a \\""#),
            (vec![r"a\b\"], r#""b" a\b\"#),
            (vec!["é😀"], "\"b\" é😀"),
        ] {
            let args: Vec<String> = args.into_iter().map(String::from).collect();
            assert_eq!(
                windows_command_line_units("b", &args),
                line.encode_utf16().count(),
                "{line}"
            );
            #[cfg(windows)]
            assert_eq!(
                windows_command_line(OsStr::new("b"), &args).unwrap(),
                line.encode_utf16().chain(Some(0)).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn commands_name_the_given_program() {
        assert_eq!(command("x").get_program(), "x");
        assert_eq!(tokio_command("x").as_std().get_program(), "x");
        assert_eq!(console_command("x").get_program(), "x");
    }

    fn busy() -> io::Error {
        io::Error::from(io::ErrorKind::ExecutableFileBusy)
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_executable_is_retried_until_it_is_released() {
        let mut attempts = 0;
        let spawned = retry_while_busy(|| {
            attempts += 1;
            if attempts <= 3 {
                Err(busy())
            } else {
                Ok("spawned")
            }
        })
        .await;
        assert_eq!(spawned.unwrap(), "spawned");
        assert_eq!(attempts, 4);
    }

    #[tokio::test(start_paused = true)]
    async fn an_executable_that_stays_busy_fails_within_a_second_and_says_so() {
        let started = tokio::time::Instant::now();
        let mut attempts = 0;
        let error = retry_while_busy(|| {
            attempts += 1;
            Err::<(), _>(busy())
        })
        .await
        .unwrap_err();
        assert_eq!(attempts, BUSY_EXECUTABLE_RETRIES + 1);
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(error.kind(), io::ErrorKind::ExecutableFileBusy);
        assert!(
            error
                .to_string()
                .contains("still open for writing after 500 ms"),
            "{error}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn any_other_spawn_error_fails_on_the_first_attempt() {
        for kind in [
            io::ErrorKind::NotFound,
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::ResourceBusy,
            io::ErrorKind::TimedOut,
            io::ErrorKind::WouldBlock,
        ] {
            let started = tokio::time::Instant::now();
            let mut attempts = 0;
            let error = retry_while_busy(|| {
                attempts += 1;
                Err::<(), _>(io::Error::from(kind))
            })
            .await
            .unwrap_err();
            assert_eq!(error.kind(), kind);
            assert_eq!(attempts, 1, "{kind:?}");
            assert_eq!(started.elapsed(), Duration::ZERO, "{kind:?}");
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_staged_executable_still_open_for_writing_runs_once_released() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let executable = directory.path().join("staged");
        std::fs::write(&executable, "#!/bin/sh\necho staged\n").unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .open(&executable)
            .unwrap();
        let mut command = tokio_command(&executable);
        let refused = command
            .spawn()
            .expect_err("Linux refuses to execute a file open for writing");
        assert_eq!(refused.kind(), io::ErrorKind::ExecutableFileBusy);

        let release = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(writer);
        };
        let (output, ()) = tokio::join!(output_staged(&mut command), release);
        let output = output.expect("the spawn waits out the writer");
        assert!(output.status.success());
        assert_eq!(output.stdout, b"staged\n");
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

        #[test]
        fn windows_accepts_the_longest_line_that_fits_and_refuses_the_next() {
            const FILENAME_EXCED_RANGE: i32 = 206;
            let program = std::env::current_exe().unwrap();
            let name = program.to_str().unwrap();
            for text in [r#"a "quoted\" word\"#, "é😀\n%PATH%"] {
                let args = |padding: usize| {
                    [
                        "--exact".to_string(),
                        format!("{}{text}", "x".repeat(padding)),
                    ]
                };
                let longest = (0..WINDOWS_COMMAND_LINE_UNITS)
                    .rev()
                    .find(|padding| fits_windows_command_line(name, &args(*padding)))
                    .unwrap();
                let run = |padding| {
                    command(&program)
                        .args(args(padding))
                        .stdout(Stdio::null())
                        .status()
                };
                assert!(run(longest).unwrap().success());
                assert_eq!(
                    run(longest + 1).unwrap_err().raw_os_error(),
                    Some(FILENAME_EXCED_RANGE)
                );
            }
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
