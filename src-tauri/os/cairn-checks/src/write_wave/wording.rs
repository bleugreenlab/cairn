use super::*;

pub fn format_fixed_batch_summary(summary: &str, commits: &[String], paths: &[String]) -> String {
    let short = commits
        .iter()
        .map(|commit| commit.get(..12).unwrap_or(commit))
        .collect::<Vec<_>>()
        .join(", ");
    let verdicts = summary.strip_prefix("Checks: ").unwrap_or(summary);
    format!(
        "Checks: ✓ write-check fixes (fixed, {short}; {} file{}) · {verdicts}",
        paths.len(),
        if paths.len() == 1 { "" } else { "s" }
    )
}

pub fn format_withheld_fixes(withheld: &[(String, Vec<String>)]) -> Option<String> {
    if withheld.is_empty() {
        return None;
    }
    let lines = withheld
        .iter()
        .map(|(fixer, paths)| {
            let paths = paths
                .iter()
                .map(|path| format!("`{path}`"))
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "{fixer}: fix skipped for {paths}: in a pending rebase conflict (cairn:~/rebase), \
                 where a fix computed from the pre-replay tree would undo the resolution. The \
                 check runs again once the replay lands."
            )
        })
        .collect::<Vec<_>>();
    Some(lines.join("\n"))
}

#[doc(hidden)]
pub struct LateWave<'a> {
    pub commit: Option<&'a str>,
    pub wave_id: &'a str,
    pub superseded: Option<&'a crate::late_write_checks::SupersededWaves>,
}

pub fn late_write_check_key(job_id: &str, wave_id: &str) -> String {
    format!("write-checks:{job_id}:{wave_id}")
}

#[doc(hidden)]
pub fn late_write_check_message(wave: &LateWave<'_>, summary: &str) -> String {
    let subject = match wave.commit {
        Some(commit) => format!("commit {}", crate::late_write_checks::short_commit(commit)),
        None => "an earlier commit".to_string(),
    };
    let folded = wave
        .superseded
        .map(|superseded| {
            let unnamed = superseded.total - superseded.commits.len();
            let mut commits = superseded.commits.join(", ");
            if unnamed > 0 {
                if !commits.is_empty() {
                    commits.push_str(", ");
                }
                commits.push_str(&format!("{unnamed} more"));
            }
            let waves = if superseded.total == 1 {
                "1 earlier pending wave".to_string()
            } else {
                format!("{} earlier pending waves", superseded.total)
            };
            let failures = if superseded.failures.is_empty() {
                String::new()
            } else {
                let named = superseded
                    .failures
                    .iter()
                    .map(|failure| {
                        format!(
                            "{}: {} failed",
                            failure.commit.as_deref().unwrap_or("unplanned"),
                            failure.lane
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("; ");
                format!(
                    " No newer wave has recorded a verdict on these failures from them: {named}."
                )
            };
            format!(
                "\n\nThis summary supersedes {waves} (commits {commits}); their own summaries are not sent.{failures}"
            )
        })
        .unwrap_or_default();
    format!(
        "[Write checks] The when:write checks for {subject} (wave {}) have finished; that commit's \
         call had returned pending.\n\n{summary}{folded}\n\nCurrent verdicts for the branch: cairn:~/checks",
        wave.wave_id
    )
}

pub fn pending_write_checks_summary(why: &str) -> String {
    format!(
        "Checks: \u{22EF} pending ({why}) \u{2014} the commit above landed; its when:write checks continue \
         in the background. Their verdicts (and any formatter fix, which lands as its own commit) appear \
         at cairn:~/checks, and a [Write checks] message follows when they finish. Wait for them with \
         `run({{commands:[{{waitFor:{{kind:\"checks\",ref:\"cairn:~/checks\",on:\"settled\"}}}}]}})`."
    )
}

pub fn pending_wave_reason(wave: &PendingWave, now_unix_ms: u64) -> String {
    let waited = describe_ms(whole_ms(wave.waited));
    let progress = &wave.progress;
    let held = || {
        progress
            .reason
            .clone()
            .unwrap_or_else(|| stage_words(progress.stage).to_string())
    };
    match wave.outcome {
        InlineWaitOutcome::PendingRunning => {
            let on = progress
                .executor
                .as_deref()
                .map(|executor| format!(" on {executor}"))
                .unwrap_or_default();
            match progress.since_unix_ms {
                Some(since) => format!(
                    "running{on} since {}, {} in",
                    clock_utc(since),
                    describe_ms(now_unix_ms.saturating_sub(since))
                ),
                None => format!("running{on}, still running after {waited}"),
            }
        }
        InlineWaitOutcome::PendingAtBound => {
            format!("admitted but not running after {waited}: {}", held())
        }
        InlineWaitOutcome::PendingNotStarted | InlineWaitOutcome::Served => {
            format!("not admitted after {waited}: {}", held())
        }
    }
}

pub fn stage_words(stage: WaveStage) -> &'static str {
    match stage {
        WaveStage::Planning => "still planning",
        WaveStage::Preparing => "still preparing the check's inputs",
        WaveStage::Queued => "queued, and no machine has claimed it",
        WaveStage::Running => "running",
    }
}
