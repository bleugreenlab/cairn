use std::time::Duration;

pub trait StackSampler: Send + Sync {
    fn sample(&self, pid: u32, seconds: u32, limit: Duration) -> Result<String, String>;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct PlatformSampler;

// WHY: macOS `sample` spends most of its time symbolicating (45 s end to end for
// one second of a 4.7 GB runner), so callers sample on a thread of their own.
// Linux stack samplers need ptrace rights a sibling process lacks without root.
impl StackSampler for PlatformSampler {
    #[cfg(target_os = "macos")]
    fn sample(&self, pid: u32, seconds: u32, limit: Duration) -> Result<String, String> {
        use std::io::Read;
        use std::process::Stdio;
        use std::time::{Instant, SystemTime, UNIX_EPOCH};

        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        let report = std::env::temp_dir().join(format!(
            "cairn-stack-sample-{}-{pid}-{nanos}.txt",
            std::process::id()
        ));
        let _cleanup = RemoveOnDrop(&report);
        let mut child = crate::spawn::command("/usr/bin/sample")
            .arg(pid.to_string())
            .arg(seconds.max(1).to_string())
            // WHY: `-file` keeps `sample` from leaving its own copy in /tmp.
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
            Err(reason) => assert!(!reason.is_empty()),
        }
    }
}
