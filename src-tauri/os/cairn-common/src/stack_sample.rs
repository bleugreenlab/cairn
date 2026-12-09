//! A report of a running process's stacks, for a process that has stopped
//! making progress and logs nothing about where.
//!
//! Two callers take one: the Codex client samples an app-server whose request
//! is about to time out, and the runner samples itself when its database write
//! path is stuck. Both run the sampler on a thread of their own, because a
//! sample of a large process is slow: on macOS, `sample` spends most of its
//! time symbolicating, and one second of sampling a 4.7 GB runner took 45 s
//! end to end (cairn/8702).

use std::time::Duration;

/// Takes a report of a running process's stacks.
pub trait StackSampler: Send + Sync {
    /// A report of `pid`'s stacks, sampled for `seconds` and finished within
    /// `limit`, or why none was.
    fn sample(&self, pid: u32, seconds: u32, limit: Duration) -> Result<String, String>;
}

/// This machine's sampler. On macOS, `sample <pid> <seconds>`, which needs
/// only the same user as the target (no root, even against the signed,
/// hardened runner). On Linux every stack sampler needs ptrace rights over the
/// process, which a sibling of the target does not have without root, so the
/// report is each thread's name, state and kernel wait channel from `/proc`
/// instead. Elsewhere, none.
#[derive(Debug, Default, Clone, Copy)]
pub struct PlatformSampler;

impl StackSampler for PlatformSampler {
    #[cfg(target_os = "macos")]
    fn sample(&self, pid: u32, seconds: u32, limit: Duration) -> Result<String, String> {
        use std::io::Read;
        use std::process::{Command, Stdio};
        use std::time::{Instant, SystemTime, UNIX_EPOCH};

        // `-file` keeps `sample` from leaving its own copy in /tmp.
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        let report = std::env::temp_dir().join(format!(
            "cairn-stack-sample-{}-{pid}-{nanos}.txt",
            std::process::id()
        ));
        let _cleanup = RemoveOnDrop(&report);
        let mut child = Command::new("/usr/bin/sample")
            .arg(pid.to_string())
            .arg(seconds.max(1).to_string())
            .arg("-file")
            .arg(&report)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("could not run sample: {error}"))?;
        let deadline = Instant::now() + limit;
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50))
                }
                Ok(None) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(format!("sample did not finish within {}s", limit.as_secs()));
                }
                Err(error) => return Err(format!("could not wait for sample: {error}")),
            }
        };
        if !status.success() {
            let mut stderr = String::new();
            if let Some(mut pipe) = child.stderr.take() {
                let _ = pipe.read_to_string(&mut stderr);
            }
            return Err(format!("sample exited with {status}: {}", stderr.trim()));
        }
        std::fs::read_to_string(&report)
            .map_err(|error| format!("could not read the sample: {error}"))
    }

    #[cfg(target_os = "linux")]
    fn sample(&self, pid: u32, _seconds: u32, _limit: Duration) -> Result<String, String> {
        use std::path::{Path, PathBuf};

        let tasks = Path::new("/proc").join(pid.to_string()).join("task");
        let mut threads: Vec<PathBuf> = std::fs::read_dir(&tasks)
            .map_err(|error| format!("could not read {}: {error}", tasks.display()))?
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .collect();
        threads.sort();
        let mut report = format!(
            "Threads of pid {pid}: id, name, state, kernel wait channel. Linux offers no \
             stack sample of this process without ptrace rights.\n"
        );
        for task in threads {
            let read = |file: &str| {
                std::fs::read_to_string(task.join(file))
                    .map(|text| text.trim().to_string())
                    .unwrap_or_else(|_| "?".to_string())
            };
            // The state is the first field after the parenthesized name.
            let stat = read("stat");
            let state = stat
                .rsplit_once(')')
                .and_then(|(_, rest)| rest.split_whitespace().next())
                .unwrap_or("?")
                .to_string();
            let tid = task
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            report.push_str(&format!(
                "{tid} {} {state} {}\n",
                read("comm"),
                read("wchan")
            ));
        }
        Ok(report)
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    fn sample(&self, _pid: u32, _seconds: u32, _limit: Duration) -> Result<String, String> {
        Err("there is no stack sampler on this platform".to_string())
    }
}

#[cfg(target_os = "macos")]
struct RemoveOnDrop<'a>(&'a std::path::Path);

#[cfg(target_os = "macos")]
impl Drop for RemoveOnDrop<'_> {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The machine's own sampler reads a live process, or says why it
    /// cannot; either way it answers within its limit.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn the_platform_sampler_reports_on_a_live_process() {
        const LIMIT: Duration = Duration::from_secs(20);
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let started = std::time::Instant::now();
        let outcome = PlatformSampler.sample(child.id(), 1, LIMIT);
        let _ = child.kill();
        let _ = child.wait();
        assert!(started.elapsed() <= LIMIT + Duration::from_secs(2));
        match outcome {
            Ok(report) => assert!(report.contains(&child.id().to_string()), "{report}"),
            // A confined test shell may be refused the task port; the
            // refusal is still an answer.
            Err(reason) => assert!(!reason.is_empty()),
        }
    }
}
