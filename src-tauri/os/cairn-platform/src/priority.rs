use std::fmt;

use serde::Serialize;

#[cfg(target_os = "macos")]
const QOS_CLASS_USER_INITIATED: u32 = 0x19;

#[cfg(target_os = "macos")]
extern "C" {
    fn pthread_set_qos_class_self_np(qos_class: u32, relative_priority: libc::c_int)
        -> libc::c_int;
    #[cfg(test)]
    fn qos_class_self() -> u32;
}

// WHY: Linux has no unprivileged way to raise a thread above the default, so
// lowering bulk work is the whole mechanism there.
pub fn raise_current_thread_for_orchestration() {
    #[cfg(target_os = "macos")]
    // SAFETY: sets only the calling thread's own QoS; no pointers.
    unsafe {
        pthread_set_qos_class_self_np(QOS_CLASS_USER_INITIATED, 0);
    }
}

pub const AGENT_NICE_STEPS: i32 = 5;

const NICE_MAX: i32 = 19;

pub fn agent_nice(spawner: i32) -> i32 {
    spawner
        .saturating_add(AGENT_NICE_STEPS)
        .min(NICE_MAX)
        .max(spawner)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SpawnPriority {
    #[default]
    Inherited,
    Agent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", tag = "kind", content = "value")]
pub enum CpuPriority {
    Nice(i32),
    Class(PriorityClass),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum PriorityClass {
    Idle,
    BelowNormal,
    Normal,
    AboveNormal,
    High,
    Realtime,
}

impl fmt::Display for CpuPriority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CpuPriority::Nice(nice) => write!(f, "nice {nice}"),
            CpuPriority::Class(class) => f.write_str(match class {
                PriorityClass::Idle => "idle",
                PriorityClass::BelowNormal => "below normal",
                PriorityClass::Normal => "normal",
                PriorityClass::AboveNormal => "above normal",
                PriorityClass::High => "high",
                PriorityClass::Realtime => "realtime",
            }),
        }
    }
}

pub fn of_process(pid: u32) -> Option<CpuPriority> {
    imp::of_process(pid)
}

pub fn of_current_process() -> Option<CpuPriority> {
    imp::of_current_process()
}

#[cfg(unix)]
pub(crate) use imp::apply_to_spawned_group;
#[cfg(windows)]
pub(crate) use imp::creation_flags;

#[cfg(unix)]
mod imp {
    use super::{agent_nice, CpuPriority, SpawnPriority};

    // WHY: -1 is a legal nice, so only errno tells failure apart.
    fn checked(read: impl FnOnce() -> libc::c_int) -> std::io::Result<i32> {
        nix::errno::Errno::clear();
        let value = read();
        if value == -1 && nix::errno::Errno::last_raw() != 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(value)
        }
    }

    fn own_nice() -> std::io::Result<i32> {
        // SAFETY: reads the calling thread's own priority; no pointers.
        checked(|| unsafe { libc::getpriority(libc::PRIO_PROCESS, 0) })
    }

    pub(super) fn of_process(pid: u32) -> Option<CpuPriority> {
        // SAFETY: reads a priority; no pointers.
        checked(|| unsafe { libc::getpriority(libc::PRIO_PROCESS, pid as libc::id_t) })
            .ok()
            .map(CpuPriority::Nice)
    }

    pub(super) fn of_current_process() -> Option<CpuPriority> {
        own_nice().ok().map(CpuPriority::Nice)
    }

    // WHY: runs after the spawn, never in `pre_exec`, which forces `fork()`. It
    // targets `PRIO_PGRP` because a Linux nice belongs to a thread and the child
    // may already have forked.
    pub(crate) fn apply_to_spawned_group(
        pgid: u32,
        priority: SpawnPriority,
    ) -> std::io::Result<()> {
        if priority == SpawnPriority::Inherited {
            return Ok(());
        }
        let own = own_nice()?;
        let target = agent_nice(own);
        if target == own {
            return Ok(());
        }
        // SAFETY: sets a priority on a process group this process just created;
        // no pointers.
        if unsafe { libc::setpriority(libc::PRIO_PGRP, pgid as libc::id_t, target) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
}

#[cfg(windows)]
mod imp {
    use super::{CpuPriority, PriorityClass, SpawnPriority};
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, GetCurrentProcessId, GetPriorityClass, OpenProcess,
        ABOVE_NORMAL_PRIORITY_CLASS, BELOW_NORMAL_PRIORITY_CLASS, HIGH_PRIORITY_CLASS,
        IDLE_PRIORITY_CLASS, NORMAL_PRIORITY_CLASS, PROCESS_QUERY_LIMITED_INFORMATION,
        REALTIME_PRIORITY_CLASS,
    };

    fn class(raw: u32) -> Option<PriorityClass> {
        Some(match raw {
            IDLE_PRIORITY_CLASS => PriorityClass::Idle,
            BELOW_NORMAL_PRIORITY_CLASS => PriorityClass::BelowNormal,
            NORMAL_PRIORITY_CLASS => PriorityClass::Normal,
            ABOVE_NORMAL_PRIORITY_CLASS => PriorityClass::AboveNormal,
            HIGH_PRIORITY_CLASS => PriorityClass::High,
            REALTIME_PRIORITY_CLASS => PriorityClass::Realtime,
            _ => return None,
        })
    }

    fn own_class() -> Option<PriorityClass> {
        // SAFETY: the pseudo-handle needs no closing and is always valid.
        class(unsafe { GetPriorityClass(GetCurrentProcess()) })
    }

    pub(super) fn of_process(pid: u32) -> Option<CpuPriority> {
        // SAFETY: GetCurrentProcessId takes nothing.
        if pid == unsafe { GetCurrentProcessId() } {
            return of_current_process();
        }
        // SAFETY: the handle is checked before use and closed exactly once.
        unsafe {
            let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
            if handle.is_null() {
                return None;
            }
            let raw = GetPriorityClass(handle);
            CloseHandle(handle);
            class(raw).map(CpuPriority::Class)
        }
    }

    pub(super) fn of_current_process() -> Option<CpuPriority> {
        own_class().map(CpuPriority::Class)
    }

    pub(crate) fn creation_flags(priority: SpawnPriority) -> u32 {
        match (priority, own_class()) {
            (SpawnPriority::Inherited, _) => 0,
            (SpawnPriority::Agent, Some(own)) if own <= PriorityClass::BelowNormal => 0,
            (SpawnPriority::Agent, _) => BELOW_NORMAL_PRIORITY_CLASS,
        }
    }
}

#[cfg(not(any(unix, windows)))]
mod imp {
    use super::CpuPriority;

    pub(super) fn of_process(_pid: u32) -> Option<CpuPriority> {
        None
    }

    pub(super) fn of_current_process() -> Option<CpuPriority> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(any(unix, windows))]
    use crate::services::process::{ProcessSpawner, RealProcessSpawner, SpawnConfig};
    #[cfg(any(unix, windows))]
    use std::io::BufRead;

    #[cfg(target_os = "macos")]
    #[test]
    fn an_orchestration_thread_runs_at_user_initiated_qos() {
        let qos = std::thread::spawn(|| {
            super::raise_current_thread_for_orchestration();
            // SAFETY: reads the calling thread's own QoS.
            unsafe { super::qos_class_self() }
        })
        .join()
        .unwrap();
        assert_eq!(qos, super::QOS_CLASS_USER_INITIATED);
    }

    #[test]
    fn an_agent_runs_five_steps_below_its_spawner_and_never_above_it() {
        assert_eq!(agent_nice(0), 5);
        assert_eq!(agent_nice(10), 15);
        assert_eq!(agent_nice(17), 19);
        assert_eq!(agent_nice(19), 19);
        assert_eq!(agent_nice(-5), 0);
    }

    #[test]
    fn a_priority_reads_as_its_os_names_it() {
        assert_eq!(CpuPriority::Nice(5).to_string(), "nice 5");
        assert_eq!(
            CpuPriority::Class(PriorityClass::BelowNormal).to_string(),
            "below normal"
        );
        assert_eq!(
            serde_json::to_value(CpuPriority::Nice(5)).unwrap(),
            serde_json::json!({"kind": "nice", "value": 5})
        );
    }

    #[cfg(unix)]
    fn parent_of_a_sleeper() -> SpawnConfig {
        SpawnConfig::new("/bin/sh")
            .args(["-c", "read _; sleep 30 & echo $!; wait"])
            .stdin(true)
    }

    #[cfg(unix)]
    fn child_and_grandchild(
        child: &mut Box<dyn crate::services::process::ChildProcess>,
    ) -> (u32, u32) {
        use std::io::Write;
        let mut stdin = child.take_stdin().unwrap();
        writeln!(stdin).unwrap();
        let mut line = String::new();
        child.take_stdout().unwrap().read_line(&mut line).unwrap();
        (child.id(), line.trim().parse().expect("the sleeper's pid"))
    }

    #[cfg(unix)]
    #[test]
    fn an_agent_spawn_and_its_descendants_run_below_the_spawner_on_unix() {
        use crate::services::process::InheritedSecret;
        let before = of_current_process().expect("own priority");
        let CpuPriority::Nice(own) = before else {
            panic!("a Unix priority is a nice value")
        };
        let expected = CpuPriority::Nice(agent_nice(own));
        for (path, config) in [
            ("std", parent_of_a_sleeper()),
            (
                "inherited secret",
                parent_of_a_sleeper().inherited_secret(InheritedSecret::new(3, "secret")),
            ),
        ] {
            let mut child = RealProcessSpawner
                .spawn(config.priority(SpawnPriority::Agent))
                .unwrap();
            let (pid, grandchild) = child_and_grandchild(&mut child);
            assert_eq!(of_process(pid), Some(expected), "{path}: the child");
            assert_eq!(
                of_process(grandchild),
                Some(expected),
                "{path}: what the child started"
            );
            let _ = child.kill();
        }
        assert_eq!(of_current_process(), Some(before), "the spawner itself");
    }

    #[cfg(unix)]
    #[test]
    fn an_ordinary_spawn_runs_at_the_spawners_priority_on_unix() {
        let own = of_current_process().unwrap();
        let mut child = RealProcessSpawner.spawn(parent_of_a_sleeper()).unwrap();
        let (pid, grandchild) = child_and_grandchild(&mut child);
        assert_eq!(of_process(pid), Some(own));
        assert_eq!(of_process(grandchild), Some(own));
        let _ = child.kill();
    }

    #[cfg(windows)]
    #[test]
    fn an_agent_spawn_and_its_descendants_run_below_the_spawner_on_windows() {
        let before = of_current_process().expect("own priority");
        let expected = match before {
            CpuPriority::Class(own) if own <= PriorityClass::BelowNormal => before,
            _ => CpuPriority::Class(PriorityClass::BelowNormal),
        };
        let mut child = RealProcessSpawner
            .spawn(
                SpawnConfig::new("cmd")
                    .args([
                        "/d",
                        "/c",
                        "powershell",
                        "-NoProfile",
                        "-NonInteractive",
                        "-Command",
                        "[System.Diagnostics.Process]::GetCurrentProcess().PriorityClass",
                    ])
                    .priority(SpawnPriority::Agent),
            )
            .unwrap();
        assert_eq!(of_process(child.id()), Some(expected), "the child");
        let mut line = String::new();
        child.take_stdout().unwrap().read_line(&mut line).unwrap();
        let reported = match expected {
            CpuPriority::Class(PriorityClass::Idle) => "Idle",
            _ => "BelowNormal",
        };
        assert_eq!(line.trim(), reported, "what the child started");
        assert_eq!(of_current_process(), Some(before), "the spawner itself");
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn a_run_to_completion_refuses_an_agent_priority() {
        let error = RealProcessSpawner
            .run(SpawnConfig::new("true").priority(SpawnPriority::Agent))
            .unwrap_err();
        assert!(error.contains("only by spawn"), "{error}");
    }
}
