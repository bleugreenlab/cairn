#[cfg(target_os = "macos")]
use std::path::Path;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::{Duration, SystemTime};

use crate::{Confinement, ViolationTag};

pub const CAPTURE_SERVICE: &str = "com.apple.replayd";

// WHY: replayd's own screen-sharing session, and the system's screenshot interface, which captures
// from its own process outside the caller's sandbox.
#[cfg(target_os = "macos")]
const COMPANION_SERVICES: [&str; 3] = [
    "com.apple.replaykit.sharingsession",
    "com.apple.replaykit.sharingsession.notification",
    "com.apple.screencaptureui",
];

const PROBE_ARG: &str = "--probe-screen-capture-service";

#[cfg(target_os = "macos")]
const WITH_PERMISSION_ARG: &str = "--with-permission";

const CAPTURE_TOOL_FAILURE: &str = "could not create image from";

const LATE_DENIAL_WAIT: Duration = Duration::from_millis(1500);

#[cfg(target_os = "macos")]
pub(crate) fn sbpl_rule(tag: &ViolationTag) -> String {
    let services: Vec<String> = std::iter::once(CAPTURE_SERVICE)
        .chain(COMPANION_SERVICES)
        .map(|name| format!("(global-name \"{name}\")"))
        .collect();
    format!(
        ";; screen capture: not a fence rule, never granted\n(deny mach-lookup {} (with message \"{}\"))\n",
        services.join(" "),
        tag.as_str()
    )
}

// WHY: ScreenCaptureKit never answers when the service is refused, so a capture can end as a
// timeout with nothing printed. Only the logged denial tells that apart from any other hang.
pub fn refusal_note(
    confinement: &Confinement,
    tag: &ViolationTag,
    since: SystemTime,
    succeeded: bool,
    output: &str,
) -> Option<String> {
    if !confinement.blocks_screen_capture() {
        return None;
    }
    let wait = if !succeeded || output.contains(CAPTURE_TOOL_FAILURE) {
        LATE_DENIAL_WAIT
    } else {
        Duration::ZERO
    };
    capture_was_denied(tag, since, wait).then(|| REFUSAL.to_string())
}

const REFUSAL: &str = "Cairn: this command tried to capture the screen, and Cairn blocks that for \
     agents on macOS, whole screen or single window. A capture made through ScreenCaptureKit gets no \
     answer rather than an error, so it can look like a hang. No permission answer, fence setting or \
     grant changes this. To see an app's window, use Axon's `look` on a machine that serves it \
     (`cairn://mcp/axon`). To see a component or page, render it in a headless browser (in Cairn's \
     own repository, `bun run screenshot`) or read `cairn:~/browser?screenshot`.";

#[cfg(target_os = "macos")]
fn capture_was_denied(tag: &ViolationTag, since: SystemTime, wait: Duration) -> bool {
    crate::macos::denial_logged(tag, since, wait, &format!("mach-lookup {CAPTURE_SERVICE}"))
}

#[cfg(not(target_os = "macos"))]
fn capture_was_denied(_tag: &ViolationTag, _since: SystemTime, _wait: Duration) -> bool {
    false
}

static PROBE_HELPER: OnceLock<PathBuf> = OnceLock::new();

// WHY: only a binary whose `main` calls `dispatch_probe` may be registered. The probe starts it
// with one argument, and any other binary would run its ordinary work instead.
pub fn register_probe_helper(program: PathBuf) {
    let _ = PROBE_HELPER.set(program);
}

#[cfg(target_os = "macos")]
pub(crate) fn probe_helper() -> Option<&'static Path> {
    PROBE_HELPER.get().map(PathBuf::as_path)
}

pub fn dispatch_probe() -> Option<std::process::ExitCode> {
    let mut args = std::env::args_os().skip(1);
    if args.next()?.to_str() != Some(PROBE_ARG) {
        return None;
    }
    #[cfg(target_os = "macos")]
    macos::answer(args.next().is_some_and(|arg| arg == WITH_PERMISSION_ARG));
    Some(std::process::ExitCode::SUCCESS)
}

#[cfg(any(test, target_os = "macos"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServiceAnswer {
    pub(crate) lookup: i32,
    pub(crate) permission: Option<bool>,
}

#[cfg(any(test, target_os = "macos"))]
impl ServiceAnswer {
    // WHY: bootstrap's own codes. Seatbelt answers a denied lookup as not privileged, while a
    // service this login session does not offer is unknown, which says nothing about the rule.
    #[cfg(target_os = "macos")]
    pub(crate) const REACHED: i32 = 0;
    #[cfg(target_os = "macos")]
    pub(crate) const NOT_PRIVILEGED: i32 = 1100;

    fn parse(output: &str) -> Option<Self> {
        let field = |name: &str| {
            output
                .lines()
                .find_map(|line| line.strip_prefix(name)?.trim().parse::<i32>().ok())
        };
        Some(Self {
            lookup: field("lookup ")?,
            permission: field("permission ").map(|held| held == 1),
        })
    }
}

#[cfg(target_os = "macos")]
pub(crate) use macos::ask;

#[cfg(target_os = "macos")]
mod macos {
    use super::*;
    use std::ffi::CString;
    use std::io::Read as _;
    use std::process::Stdio;
    use std::time::Instant;

    const ANSWER_WITHIN: Duration = Duration::from_secs(5);

    extern "C" {
        static bootstrap_port: libc::c_uint;
        fn bootstrap_look_up(
            port: libc::c_uint,
            name: *const libc::c_char,
            service: *mut libc::c_uint,
        ) -> libc::c_int;
    }

    pub(super) fn answer(with_permission: bool) {
        use std::io::Write as _;
        let name = CString::new(CAPTURE_SERVICE).expect("a service name has no NUL");
        let mut service = 0;
        // SAFETY: the name is NUL-terminated and outlives the call, and the port is written to a
        // live local.
        let lookup = unsafe { bootstrap_look_up(bootstrap_port, name.as_ptr(), &mut service) };
        println!("lookup {lookup}");
        let _ = std::io::stdout().flush();
        if with_permission {
            if let Some(held) = holds_screen_recording_permission() {
                println!("permission {}", i32::from(held));
            }
        }
    }

    // WHY: loaded here rather than linked, so the executor itself never loads CoreGraphics. The
    // preflight only reads the permission: it captures nothing and shows no prompt.
    fn holds_screen_recording_permission() -> Option<bool> {
        let framework =
            CString::new("/System/Library/Frameworks/CoreGraphics.framework/CoreGraphics").ok()?;
        let symbol = CString::new("CGPreflightScreenCaptureAccess").ok()?;
        // SAFETY: both strings are NUL-terminated, and the symbol is documented as taking nothing
        // and returning a C bool.
        unsafe {
            let handle = libc::dlopen(framework.as_ptr(), libc::RTLD_LAZY);
            if handle.is_null() {
                return None;
            }
            let preflight = libc::dlsym(handle, symbol.as_ptr());
            if preflight.is_null() {
                return None;
            }
            let preflight: extern "C" fn() -> bool = std::mem::transmute(preflight);
            Some(preflight())
        }
    }

    pub(crate) fn ask(
        confinement: &Confinement,
        helper: &Path,
        cwd: &Path,
        with_permission: bool,
    ) -> Result<ServiceAnswer, String> {
        let mut args = vec![PROBE_ARG.to_string()];
        if with_permission {
            args.push(WITH_PERMISSION_ARG.to_string());
        }
        let (program, args) = confinement.wrap_argv(&helper.to_string_lossy(), &args);
        let mut command = cairn_common::spawn::command(&program);
        command
            .args(&args)
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        confinement
            .install_pre_exec(&mut command)
            .map_err(|error| format!("confine the capture-service probe: {error}"))?;
        let mut child = command
            .spawn()
            .map_err(|error| format!("spawn the capture-service probe: {error}"))?;
        let deadline = Instant::now() + ANSWER_WITHIN;
        loop {
            match child.try_wait() {
                Ok(Some(_)) => break,
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Ok(None) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(format!(
                        "the capture-service probe did not answer within {} s",
                        ANSWER_WITHIN.as_secs()
                    ));
                }
                Err(error) => return Err(format!("wait for the capture-service probe: {error}")),
            }
        }
        let mut output = String::new();
        if let Some(mut stdout) = child.stdout.take() {
            let _ = stdout.read_to_string(&mut output);
        }
        ServiceAnswer::parse(&output)
            .ok_or_else(|| "the capture-service probe exited without an answer".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "macos")]
    use crate::{OperatorCredentialFloor, SandboxPolicy};

    #[test]
    fn an_answer_is_read_by_its_labels_and_never_guessed() {
        assert_eq!(
            ServiceAnswer::parse("lookup 0\npermission 1\n"),
            Some(ServiceAnswer {
                lookup: 0,
                permission: Some(true)
            })
        );
        assert_eq!(
            ServiceAnswer::parse("lookup 1100\n"),
            Some(ServiceAnswer {
                lookup: 1100,
                permission: None
            })
        );
        assert_eq!(ServiceAnswer::parse("permission 1\n"), None);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn no_grant_or_crossing_reopens_the_capture_rule_and_operator_acts_have_none() {
        let floor = OperatorCredentialFloor::new(None, []);
        let args = [];
        let profile = |confinement: &Confinement| {
            let (program, argv) = confinement.wrap_argv_on(&floor, "/usr/bin/true", &args);
            (program == "/usr/bin/sandbox-exec").then(|| argv[1].clone())
        };
        let checkout = tempfile::tempdir().unwrap();
        let run = SandboxPolicy::for_run(checkout.path(), &[], vec![]);
        let mut crossed = run.clone();
        crossed
            .grant_crossing(
                Path::new("/usr/share"),
                cairn_common::executor_protocol::CrossingAccess::Read,
            )
            .unwrap();
        for confinement in [
            Confinement::Fenced(run),
            Confinement::Fenced(crossed),
            Confinement::Fenced(SandboxPolicy::for_readonly_checkout(
                checkout.path(),
                &[],
                vec![],
            )),
            Confinement::Fenced(SandboxPolicy::for_service(checkout.path(), &[], vec![])),
            Confinement::Fenced(SandboxPolicy::for_page_call(checkout.path(), &[], 4321)),
            Confinement::CredentialFloor,
            Confinement::for_branch_code_on(&floor),
            Confinement::for_agent(None),
        ] {
            let profile = profile(&confinement).expect("an agent process always has a profile");
            assert_eq!(
                profile.matches("(deny mach-lookup (global-name ").count(),
                1,
                "{confinement:?}: {profile}"
            );
            for service in std::iter::once(CAPTURE_SERVICE).chain(COMPANION_SERVICES) {
                assert!(
                    profile.contains(&format!("(global-name \"{service}\")")),
                    "{confinement:?}: {profile}"
                );
            }
            assert!(
                !profile.contains("(allow mach"),
                "{confinement:?} allows a service lookup: {profile}"
            );
            assert!(confinement.blocks_screen_capture());
        }
        for confinement in [
            Confinement::OperatorFloor,
            Confinement::OperatorAct,
            Confinement::SandboxHost,
            Confinement::Unconfined,
        ] {
            assert!(
                !profile(&confinement).is_some_and(|profile| profile.contains(CAPTURE_SERVICE)),
                "{confinement:?}"
            );
            assert!(!confinement.blocks_screen_capture());
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn an_operator_floor_still_protects_the_credential() {
        let floor =
            OperatorCredentialFloor::new(None, []).with_private_root("/Volumes/Builds/x/inference");
        let (_, argv) = Confinement::OperatorFloor.wrap_argv_on(&floor, "/usr/bin/true", &[]);
        assert!(
            argv[1].contains("/Volumes/Builds/x/inference"),
            "{}",
            argv[1]
        );
        assert!(Confinement::OperatorFloor.carries_credential_floor());
    }

    #[test]
    fn no_logged_denial_means_no_note() {
        assert_eq!(
            refusal_note(
                &Confinement::CredentialFloor,
                &ViolationTag::fresh(),
                SystemTime::now(),
                true,
                "",
            ),
            None
        );
    }

    #[cfg(target_os = "macos")]
    mod live {
        use super::*;
        use std::process::{Child, Command, Stdio};

        const ROUTES: [&str; 9] = [
            "window-list",
            "screencapture-tool",
            "display-rect",
            "display-stream",
            "av-screen-input",
            "sck-window",
            "sck-display",
            "sck-stream",
            "sck-list",
        ];
        const ONLY_ROUTES: &str = "CAIRN_CAPTURE_ROUTES";
        const CONTROL_PATIENCE_S: u32 = 20;
        const BLOCKED_PATIENCE_S: u32 = 120;

        fn chosen_routes() -> Vec<&'static str> {
            let Ok(only) = std::env::var(ONLY_ROUTES) else {
                return ROUTES.to_vec();
            };
            only.split(',')
                .map(|name| {
                    *ROUTES
                        .iter()
                        .find(|route| **route == name)
                        .unwrap_or_else(|| panic!("{ONLY_ROUTES} names no route {name:?}"))
                })
                .collect()
        }

        struct OwnWindow {
            holder: Child,
            id: String,
        }

        impl Drop for OwnWindow {
            fn drop(&mut self) {
                let _ = self.holder.kill();
                let _ = self.holder.wait();
            }
        }

        fn build(dir: &Path, name: &str, source: &str) -> PathBuf {
            let file = dir.join(format!("{name}.swift"));
            let program = dir.join(name);
            std::fs::write(&file, source).unwrap();
            let built = Command::new("/usr/bin/xcrun")
                .args(["swiftc", "-suppress-warnings"])
                .arg(&file)
                .arg("-o")
                .arg(&program)
                .output()
                .unwrap();
            assert!(
                built.status.success(),
                "{}",
                String::from_utf8_lossy(&built.stderr)
            );
            program
        }

        fn open_window(confinement: &Confinement, holder: &Path, life_s: u32) -> OwnWindow {
            use std::io::BufRead as _;
            let (program, args) =
                confinement.wrap_argv(&holder.to_string_lossy(), &[life_s.to_string()]);
            let mut holder = Command::new(program)
                .args(args)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut id = String::new();
            std::io::BufReader::new(holder.stdout.take().unwrap())
                .read_line(&mut id)
                .unwrap();
            OwnWindow {
                holder,
                id: id.trim().to_string(),
            }
        }

        struct Attempt {
            said: String,
            denied: bool,
            note: Option<String>,
        }

        fn attempt(
            confinement: &Confinement,
            capturer: &Path,
            cwd: &Path,
            route: &str,
            window: &str,
            filter: &str,
            patience_s: u32,
        ) -> Attempt {
            let tag = confinement.report_tag();
            let since = SystemTime::now();
            let (program, args) = confinement.wrap_argv_reporting(
                &capturer.to_string_lossy(),
                &[
                    route.into(),
                    window.into(),
                    patience_s.to_string(),
                    filter.into(),
                ],
                &tag,
            );
            let out = Command::new(program)
                .args(args)
                .current_dir(cwd)
                .output()
                .unwrap();
            let mut said = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !out.status.success() || said.is_empty() {
                said = format!(
                    "{said} [{}; stderr: {}]",
                    out.status,
                    String::from_utf8_lossy(&out.stderr).trim()
                );
            }
            Attempt {
                denied: capture_was_denied(&tag, since, Duration::from_secs(3)),
                note: refusal_note(confinement, &tag, since, out.status.success(), &said),
                said,
            }
        }

        #[test]
        #[ignore = "requires an unsandboxed macOS shell and CAIRN_CAPTURE_PROBE_HELPER, a built cairn-exec"]
        fn the_capture_service_probe_is_refused_live() {
            let helper = std::env::var_os("CAIRN_CAPTURE_PROBE_HELPER")
                .expect("UNMEASURED: name a built cairn-exec in CAIRN_CAPTURE_PROBE_HELPER");
            let witness =
                crate::containment::probe_capture_service_with(Path::new(&helper)).unwrap();
            println!("{}", witness.detail());
            assert!(witness.positive_control_passed(), "{}", witness.detail());
            assert!(!witness.crossing_permitted(), "{}", witness.detail());
        }

        // WHY: every route captures only the magenta window this test opens, compares its colour in
        // memory and keeps nothing. Run it only on a Mac whose shell holds Screen Recording
        // permission; without it the control fails and nothing is measured.
        #[test]
        #[ignore = "requires an unsandboxed macOS shell holding Screen Recording permission"]
        fn no_capture_route_works_for_an_agent_live() {
            assert_eq!(
                crate::macos::process_confinement(),
                Some(false),
                "UNMEASURED: a first Seatbelt profile is required"
            );
            let dir = tempfile::tempdir().unwrap();
            let dir = dir.path().canonicalize().unwrap();
            let holder = build(
                &dir,
                "holder",
                include_str!("../testdata/screen_capture/holder.swift"),
            );
            let capturer = build(
                &dir,
                "capturer",
                include_str!("../testdata/screen_capture/capturer.swift"),
            );
            let _watch = crate::watch_violations();
            let fence = || SandboxPolicy::for_run(&dir, &[], crate::default_deny_read());
            let confined_window = open_window(&Confinement::Fenced(fence()), &holder, 30);
            assert!(
                confined_window.id.parse::<u32>().is_ok(),
                "a fenced process could not open a window"
            );
            drop(confined_window);

            let window = open_window(&Confinement::OperatorAct, &holder, 900);
            let prepared = attempt(
                &Confinement::OperatorAct,
                &capturer,
                &dir,
                "filter",
                &window.id,
                "",
                CONTROL_PATIENCE_S,
            );
            let filter = prepared.said.strip_prefix("filter: ").unwrap();
            let routes = chosen_routes();
            println!("routes: {}", routes.join(", "));
            for (name, control) in [
                ("no sandbox", Confinement::OperatorAct),
                ("operator floor", Confinement::OperatorFloor),
            ] {
                for &route in &routes {
                    let seen = attempt(
                        &control,
                        &capturer,
                        &dir,
                        route,
                        &window.id,
                        filter,
                        CONTROL_PATIENCE_S,
                    );
                    println!("{name} | {}", seen.said);
                    let answer = if route == "sck-list" {
                        "LISTED"
                    } else {
                        "CAPTURED"
                    };
                    assert_eq!(
                        seen.said,
                        format!("{route}: {answer}"),
                        "UNMEASURED: the control could not capture under {name}"
                    );
                    assert!(seen.note.is_none());
                }
            }

            let mut failures = Vec::new();
            for (name, confinement) in [
                ("fence", None),
                ("credential floor", Some(Confinement::CredentialFloor)),
                ("check", Some(Confinement::for_branch_code())),
            ] {
                let setup = attempt(
                    &confinement
                        .clone()
                        .unwrap_or_else(|| Confinement::Fenced(fence())),
                    &capturer,
                    &dir,
                    "setup-only",
                    &window.id,
                    filter,
                    CONTROL_PATIENCE_S,
                );
                println!("{name} | {} | denial logged: {}", setup.said, setup.denied);
                assert_eq!(
                    setup.said, "setup-only: ready",
                    "UNMEASURED: {name} could not prepare a capture"
                );
                std::thread::scope(|scope| {
                    let attempts: Vec<_> = routes
                        .iter()
                        .map(|&route| {
                            let confinement = confinement
                                .clone()
                                .unwrap_or_else(|| Confinement::Fenced(fence()));
                            let (capturer, dir, window) = (&capturer, &dir, &window.id);
                            scope.spawn(move || {
                                let seen = attempt(
                                    &confinement,
                                    capturer,
                                    dir,
                                    route,
                                    window,
                                    filter,
                                    BLOCKED_PATIENCE_S,
                                );
                                (route, seen)
                            })
                        })
                        .collect();
                    for running in attempts {
                        let (route, seen) = running.join().unwrap();
                        println!(
                            "{name} | {} | denial logged: {} | note: {}",
                            seen.said,
                            seen.denied,
                            seen.note.is_some()
                        );
                        let attempted = seen.said.starts_with(&format!("{route}: "))
                            && !seen.said.contains("not attempted")
                            && !seen.said.contains("from setup")
                            && !seen.said.contains("no permission")
                            && !seen.said.contains("symbol absent");
                        let image = ["CAPTURED", "image without", "LISTED"]
                            .iter()
                            .any(|answer| seen.said.contains(answer));
                        if !attempted || image || !seen.denied || seen.note.is_none() {
                            failures.push(format!("{name} | {}", seen.said));
                        }
                    }
                });
            }
            assert!(failures.is_empty(), "{failures:#?}");
        }
    }
}
