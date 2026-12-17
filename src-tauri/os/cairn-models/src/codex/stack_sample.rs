use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cairn_common::stack_sample::StackSampler;
use crossbeam_channel::{bounded, Receiver};

pub const SAMPLE_AFTER: Duration = Duration::from_secs(30);
const SAMPLE_SECONDS: u32 = 5;
const SAMPLE_LIMIT: Duration = Duration::from_secs(20);
pub const EXCERPT_BYTES: usize = 4096;

pub(crate) struct PendingSample(Sample);

enum Sample {
    Running {
        pid: u32,
        file: Option<PathBuf>,
        done: Receiver<String>,
    },
    Skipped(String),
}

impl PendingSample {
    pub(crate) fn start(
        sampler: Arc<dyn StackSampler>,
        pid: Option<u32>,
        log_dir: Option<&Path>,
        method: &str,
        waited: Duration,
    ) -> Self {
        let Some(pid) = pid else {
            log::warn!(
                "codex app-server request {method} still pending after {}s; no process to take a stack sample of",
                waited.as_secs()
            );
            return Self(Sample::Skipped(
                "no stack sample was taken: no app-server process".to_string(),
            ));
        };
        log::warn!(
            "codex app-server request {method} still pending after {}s; sampling the stacks of pid {pid}",
            waited.as_secs()
        );
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs())
            .unwrap_or_default();
        let file = log_dir.map(|dir| dir.join(format!("app-server-stack-{pid}-{stamp}.txt")));
        let target = file.clone();
        let (tx, done) = bounded(1);
        let spawned = thread::Builder::new()
            .name("codex-stack-sample".to_string())
            .spawn(move || {
                let _ = tx.send(take(sampler.as_ref(), pid, target.as_deref()));
            });
        match spawned {
            Ok(_) => Self(Sample::Running { pid, file, done }),
            Err(error) => Self(Sample::Skipped(format!(
                "no stack sample was taken of pid {pid}: {error}"
            ))),
        }
    }

    pub(crate) fn report(&self) -> String {
        match &self.0 {
            Sample::Skipped(note) => note.clone(),
            Sample::Running { pid, file, done } => done.try_recv().unwrap_or_else(|_| {
                let destination = file
                    .as_ref()
                    .map(|file| format!("; it will be written to {}", file.display()))
                    .unwrap_or_default();
                format!("the stack sample of pid {pid} was still running{destination}")
            }),
        }
    }
}

fn take(sampler: &dyn StackSampler, pid: u32, file: Option<&Path>) -> String {
    let report = match sampler.sample(pid, SAMPLE_SECONDS, SAMPLE_LIMIT) {
        Ok(report) => report,
        Err(reason) => {
            log::warn!("No stack sample was taken of codex app-server pid {pid}: {reason}");
            return format!("no stack sample was taken of pid {pid}: {reason}");
        }
    };
    let saved = match file {
        Some(file) => match save(file, &report) {
            Ok(()) => {
                log::warn!(
                    "Stack sample of codex app-server pid {pid} written to {}",
                    file.display()
                );
                format!("full output: {}", file.display())
            }
            Err(error) => format!("full output not saved: {error}"),
        },
        None => "full output not saved: the server has no Codex home".to_string(),
    };
    format!("stack sample of pid {pid} ({saved}):\n{}", excerpt(&report))
}

fn save(file: &Path, report: &str) -> std::io::Result<()> {
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(file, report)
}

fn excerpt(report: &str) -> String {
    if report.len() <= EXCERPT_BYTES {
        return report.to_string();
    }
    let mut end = EXCERPT_BYTES;
    while !report.is_char_boundary(end) {
        end -= 1;
    }
    format!(
        "{}\n[{} more bytes in the full output]",
        &report[..end],
        report.len() - end
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_excerpt_is_capped_on_a_character_boundary() {
        let report = "é".repeat(EXCERPT_BYTES);
        let cut = excerpt(&report);
        assert!(cut.len() < EXCERPT_BYTES + 64, "{}", cut.len());
        assert_eq!(excerpt("short"), "short");
    }
}
