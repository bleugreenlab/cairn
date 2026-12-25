pub const INHERITED_GUARD_ADVICE: &str = "an installer started this process with Windows' redirection guard on, so it and every command it runs cannot follow folder links made without administrator rights (os error 448). Quit Cairn and open it from the Start menu to clear it.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedirectionGuard {
    Enforced,
    Clear,
    Unknown,
}

pub fn inherited_guard_advice() -> Option<&'static str> {
    (of_this_process() == RedirectionGuard::Enforced).then_some(INHERITED_GUARD_ADVICE)
}

#[cfg(not(windows))]
pub fn of_this_process() -> RedirectionGuard {
    RedirectionGuard::Clear
}

#[cfg(not(windows))]
pub fn of_process(_pid: u32) -> RedirectionGuard {
    RedirectionGuard::Clear
}

#[cfg(windows)]
pub fn of_this_process() -> RedirectionGuard {
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    read(unsafe { GetCurrentProcess() })
}

#[cfg(windows)]
pub fn of_process(pid: u32) -> RedirectionGuard {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_QUERY_INFORMATION};

    let handle = unsafe { OpenProcess(PROCESS_QUERY_INFORMATION, 0, pid) };
    if handle.is_null() {
        return RedirectionGuard::Unknown;
    }
    let guard = read(handle);
    unsafe { CloseHandle(handle) };
    guard
}

#[cfg(windows)]
fn read(process: windows_sys::Win32::Foundation::HANDLE) -> RedirectionGuard {
    use windows_sys::Win32::System::Threading::{
        GetProcessMitigationPolicy, ProcessRedirectionTrustPolicy,
    };

    // WHY: PROCESS_MITIGATION_REDIRECTION_TRUST_POLICY is one DWORD of flags whose lowest bit is
    // EnforceRedirectionTrust; the next bit only audits.
    let mut flags = 0u32;
    let answered = unsafe {
        GetProcessMitigationPolicy(
            process,
            ProcessRedirectionTrustPolicy,
            (&mut flags as *mut u32).cast(),
            std::mem::size_of::<u32>(),
        )
    };
    match (answered != 0, flags & 1 != 0) {
        (false, _) => RedirectionGuard::Unknown,
        (true, true) => RedirectionGuard::Enforced,
        (true, false) => RedirectionGuard::Clear,
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;

    const LINKED_FILE_ENV: &str = "CAIRN_TEST_REDIRECTION_GUARD_FILE";
    const ENFORCE_ENV: &str = "CAIRN_TEST_REDIRECTION_GUARD_ENFORCE";
    const ERROR_UNTRUSTED_MOUNT_POINT: i32 = 448;

    fn enforce_on_this_process() {
        use windows_sys::Win32::System::Threading::{
            ProcessRedirectionTrustPolicy, SetProcessMitigationPolicy,
        };

        let flags = 1u32;
        let set = unsafe {
            SetProcessMitigationPolicy(
                ProcessRedirectionTrustPolicy,
                (&flags as *const u32).cast(),
                std::mem::size_of::<u32>(),
            )
        };
        assert_ne!(set, 0, "{}", std::io::Error::last_os_error());
    }

    #[test]
    fn the_flag_reads_as_the_kernel_enforces_it() {
        if let Some(file) = std::env::var_os(LINKED_FILE_ENV) {
            let read = |expected| {
                assert_eq!(of_this_process(), expected);
                assert_eq!(of_process(std::process::id()), expected);
                std::fs::read_to_string(&file)
            };
            assert_eq!(
                read(RedirectionGuard::Clear).expect("an ordinary process follows the junction"),
                "linked"
            );
            if std::env::var_os(ENFORCE_ENV).is_some() {
                enforce_on_this_process();
                let refused = read(RedirectionGuard::Enforced)
                    .expect_err("a guarded process cannot follow the junction");
                assert_eq!(refused.raw_os_error(), Some(ERROR_UNTRUSTED_MOUNT_POINT));
                assert_eq!(inherited_guard_advice(), Some(INHERITED_GUARD_ADVICE));
            }
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        let link = dir.path().join("link");
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("file.txt"), "linked").unwrap();
        let made = std::process::Command::new("cmd")
            .args(["/C", "mklink", "/J"])
            .arg(&link)
            .arg(&target)
            .output()
            .unwrap();
        assert!(made.status.success(), "mklink /J: {made:?}");

        let name = "redirection_guard::windows_tests::the_flag_reads_as_the_kernel_enforces_it";
        for enforce in [false, true] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child
                .args(["--exact", name, "--nocapture", "--test-threads=1"])
                .env(LINKED_FILE_ENV, link.join("file.txt"));
            if enforce {
                child.env(ENFORCE_ENV, "1");
            }
            crate::child_test::assert_passed(
                &child.output().unwrap(),
                name,
                &format!("enforce={enforce}"),
            );
        }
        std::fs::remove_dir(&link).unwrap();
    }
}
