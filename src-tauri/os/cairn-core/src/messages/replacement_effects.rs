use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::models::Event;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectCategory {
    Files,
    Commits,
    Resources,
    Messages,
    Issues,
    Processes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectOutcome {
    Applied,
    Failed,
    Cancelled,
    Unknown,
    Continuing,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EffectsNotice {
    pub counts: BTreeMap<EffectCategory, BTreeMap<EffectOutcome, usize>>,
    pub commit_ids: BTreeSet<String>,
    pub continuing_batch_ids: BTreeSet<String>,
    pub continuing_terminal_ids: BTreeSet<String>,
    pub continuing_child_job_ids: BTreeSet<String>,
    #[serde(skip)]
    created_child_job_ids: BTreeSet<String>,
    pub blocks_admission: bool,
}

impl EffectsNotice {
    fn add(&mut self, category: EffectCategory, outcome: EffectOutcome, count: usize) {
        if count > 0 {
            *self
                .counts
                .entry(category)
                .or_default()
                .entry(outcome)
                .or_default() += count;
        }
    }

    pub fn context(&self) -> Option<String> {
        if self.counts.is_empty()
            && self.continuing_batch_ids.is_empty()
            && self.continuing_terminal_ids.is_empty()
            && self.continuing_child_job_ids.is_empty()
        {
            return None;
        }
        let mut lines = Vec::new();
        for (category, outcomes) in &self.counts {
            let category = match category {
                EffectCategory::Files => "File changes",
                EffectCategory::Commits => "Commits",
                EffectCategory::Resources => "Resource changes",
                EffectCategory::Messages => "Messages",
                EffectCategory::Issues => "Issue changes",
                EffectCategory::Processes => "Process work",
            };
            let statuses: Vec<String> = outcomes
                .iter()
                .map(|(outcome, count)| {
                    let label = match outcome {
                        EffectOutcome::Applied => "applied",
                        EffectOutcome::Failed => "failed",
                        EffectOutcome::Cancelled => "cancelled",
                        EffectOutcome::Unknown => "outcome unknown",
                        EffectOutcome::Continuing => "still running",
                    };
                    format!("{count} {label}")
                })
                .collect();
            lines.push(format!("{category}: {}.", statuses.join(", ")));
        }
        if !self.commit_ids.is_empty() {
            lines.push(format!(
                "Recorded commit IDs: {}.",
                self.commit_ids
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        for id in &self.continuing_batch_ids {
            lines.push(format!(
                "Continuing batch ID: {id}. Normal completion notices remain enabled."
            ));
        }
        for id in &self.continuing_terminal_ids {
            lines.push(format!(
                "Continuing terminal ID: {id}. Stop does not undo terminal work."
            ));
        }
        for id in &self.continuing_child_job_ids {
            lines.push(format!(
                "Continuing child job ID: {id}. Its existing parent relationship and completion notices remain in place."
            ));
        }
        Some(format!(
            "Replacement effects notice: the abandoned response was removed from conversation context, not undone.\n\n{}",
            lines
                .into_iter()
                .map(|line| format!("- {line}"))
                .collect::<Vec<_>>()
                .join("\n")
        ))
    }

    #[doc(hidden)]
    pub fn write_report(&mut self, report: &str, finalized: bool) {
        let pending = crate::callback::write_replay::is_pending(report);
        let body = report
            .strip_prefix(crate::callback::write_replay::RESOURCE_PENDING)
            .unwrap_or(report)
            .trim_start();
        let Ok(value) = serde_json::from_str::<Value>(body) else {
            self.add(EffectCategory::Resources, EffectOutcome::Unknown, 1);
            self.blocks_admission |= !finalized || pending;
            return;
        };
        if value.get("preview").and_then(Value::as_bool) == Some(true) {
            return;
        }
        if let Some(applied) = value.get("applied").and_then(Value::as_array) {
            for item in applied {
                self.add(category(item), EffectOutcome::Applied, 1);
                if item
                    .get("target")
                    .and_then(Value::as_str)
                    .is_some_and(|target| target.rsplit('/').next() == Some("tasks"))
                {
                    if let Some(id) = item
                        .pointer("/data/jobId")
                        .and_then(Value::as_str)
                        .filter(|id| safe_uuid(id))
                    {
                        self.created_child_job_ids.insert(id.to_string());
                    }
                }
            }
        }
        if let Some(failed) = value.get("failures").and_then(Value::as_array) {
            for item in failed {
                self.add(category(item), EffectOutcome::Failed, 1);
            }
        }
        if let Some(unsettled) = value.get("unsettled").and_then(Value::as_array) {
            for item in unsettled {
                // WHY: An interrupted write can have applied an item before losing its receipt.
                let outcome = match item.get("state").and_then(Value::as_str) {
                    Some("not_started" | "not_applied") => EffectOutcome::Cancelled,
                    _ => EffectOutcome::Unknown,
                };
                self.add(category(item), outcome, 1);
            }
        }
        if let Some(commit) = value.get("commit") {
            if let Some(hash) = commit
                .get("sha")
                .and_then(Value::as_str)
                .filter(|hash| safe_hash(hash))
            {
                if self.commit_ids.insert(hash.to_string()) {
                    self.add(EffectCategory::Commits, EffectOutcome::Applied, 1);
                }
            }
        }
        if pending || !finalized {
            self.add(EffectCategory::Resources, EffectOutcome::Unknown, 1);
            self.blocks_admission = true;
        }
    }
}

fn safe_hash(hash: &str) -> bool {
    matches!(hash.len(), 40 | 64) && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn safe_uuid(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
}

fn category(item: &Value) -> EffectCategory {
    if item.get("kind").and_then(Value::as_str) == Some("file") {
        return EffectCategory::Files;
    }
    let target = item
        .get("target")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if target.starts_with("file:") {
        EffectCategory::Files
    } else if target.split('/').any(|part| part == "messages") {
        EffectCategory::Messages
    } else if target.split('/').any(|part| part == "issues") {
        EffectCategory::Issues
    } else {
        EffectCategory::Resources
    }
}

pub async fn collect_effects_notice(
    db: &LocalDb,
    job_id: &str,
    source: &[Event],
    suffix_ids: &[String],
) -> DbResult<EffectsNotice> {
    let suffix: std::collections::HashSet<_> = suffix_ids.iter().map(String::as_str).collect();
    let mut calls = BTreeMap::new();
    let mut results = BTreeMap::new();
    let mut completed_before = BTreeSet::new();
    let mut run_ids = BTreeSet::new();
    for event in source {
        let in_suffix = suffix.contains(event.id.as_str());
        if in_suffix {
            run_ids.insert(event.run_id.clone());
        }
        let Ok(data) = serde_json::from_str::<Value>(&event.data) else {
            continue;
        };
        if event.event_type == "tool_result" {
            if let Some(id) = data.get("toolUseId").and_then(Value::as_str) {
                let outcome = if data.pointer("/raw/effect").and_then(Value::as_str) == Some("none")
                {
                    Some(EffectOutcome::Cancelled)
                } else if data.get("isError").and_then(Value::as_bool) == Some(true) {
                    Some(EffectOutcome::Failed)
                } else {
                    None
                };
                let key = (event.run_id.clone(), id.to_string());
                if in_suffix {
                    results.insert(key, outcome);
                } else {
                    completed_before.insert(key);
                }
            }
        }
        if let Some(uses) = data.get("toolUses").and_then(Value::as_array) {
            for call in uses {
                if let (Some(id), Some(name)) = (
                    call.get("id").and_then(Value::as_str),
                    call.get("name").and_then(Value::as_str),
                ) {
                    calls.insert(
                        (event.run_id.clone(), id.to_string()),
                        (name.to_string(), in_suffix),
                    );
                }
            }
        }
        if event.event_type == "tool_use" {
            if let (Some(id), Some(name)) = (
                data.get("toolUseId").and_then(Value::as_str),
                data.get("toolName").and_then(Value::as_str),
            ) {
                calls.insert(
                    (event.run_id.clone(), id.to_string()),
                    (name.to_string(), in_suffix),
                );
            }
        }
    }
    let mut notice = EffectsNotice::default();
    for ((run_id, tool_id), (name, in_suffix)) in calls {
        if !in_suffix && completed_before.contains(&(run_id.clone(), tool_id.clone())) {
            continue;
        }
        let tool = name.rsplit("__").next().unwrap_or(&name);
        if tool.eq_ignore_ascii_case("write") {
            let report = db.query_opt(
                "SELECT report, finalized FROM write_replay_ledger WHERE run_id = ?1 AND tool_use_id = ?2",
                (run_id.clone(), tool_id.clone()),
                |row| Ok((row.text(0)?, row.i64(1)? != 0)),
            ).await?;
            match report {
                Some((report, finalized)) => notice.write_report(&report, finalized),
                None => {
                    // WHY: Missing ledger evidence does not prove an external or file action had no effect.
                    let outcome = results
                        .get(&(run_id.clone(), tool_id.clone()))
                        .copied()
                        .flatten()
                        .unwrap_or(EffectOutcome::Unknown);
                    notice.add(EffectCategory::Resources, outcome, 1);
                }
            }
        } else if tool.eq_ignore_ascii_case("run") || tool.eq_ignore_ascii_case("bash") {
            let batches = db.query_all(
                "SELECT q.request_id, q.started_ms, q.\"end\", d.state,
                        COALESCE(d.commit_id, (SELECT a.published_commit
                            FROM run_batch_adopted_outcomes a
                            WHERE a.request_id = q.request_id AND a.state IN (\'published\', \'delivered\')
                              AND a.published_commit IS NOT NULL
                            ORDER BY a.settled_ms DESC, a.attempt_id DESC LIMIT 1))
                 FROM run_batch_requests q LEFT JOIN run_batch_detached d ON d.request_id = q.request_id
                 WHERE q.job_id = ?1 AND q.run_id = ?2 AND q.tool_use_id = ?3",
                (job_id.to_string(), run_id, tool_id),
                |row| Ok((row.text(0)?, row.opt_i64(1)?, row.opt_text(2)?, row.opt_text(3)?, row.opt_text(4)?)),
            ).await?;
            if batches.is_empty() {
                notice.add(EffectCategory::Processes, EffectOutcome::Unknown, 1);
            }
            for (id, started, end, detached, commit) in batches {
                if let Some(hash) = commit.filter(|hash| safe_hash(hash)) {
                    if notice.commit_ids.insert(hash) {
                        notice.add(EffectCategory::Commits, EffectOutcome::Applied, 1);
                    }
                }
                let outcome = match (end.as_deref(), detached.as_deref(), started) {
                    (_, Some("parked" | "running"), _) => {
                        if safe_uuid(&id) {
                            notice.continuing_batch_ids.insert(id);
                        }
                        EffectOutcome::Continuing
                    }
                    (Some("refused"), _, None) => EffectOutcome::Failed,
                    (Some("cancelled"), _, None) => EffectOutcome::Cancelled,
                    (None, _, _) => {
                        notice.blocks_admission = true;
                        EffectOutcome::Unknown
                    }
                    _ => EffectOutcome::Unknown,
                };
                notice.add(EffectCategory::Processes, outcome, 1);
            }
        }
    }
    for run_id in run_ids {
        let ids = db.query_all(
            "SELECT id FROM job_terminals WHERE created_by_run_id = ?1 AND status IN ('running', 'recovering')",
            (run_id,),
            |row| row.text(0),
        ).await?;
        for id in ids {
            if safe_uuid(&id) {
                notice.continuing_terminal_ids.insert(id);
            }
        }
    }
    for id in &notice.created_child_job_ids {
        let state = db
            .query_opt(
                "SELECT status FROM jobs WHERE id = ?1 AND parent_job_id = ?2",
                (id.clone(), job_id.to_string()),
                |row| row.text(0),
            )
            .await?;
        if state
            .and_then(|state| state.parse::<crate::models::JobStatus>().ok())
            .is_some_and(|state| !state.is_terminal())
        {
            notice.continuing_child_job_ids.insert(id.clone());
        }
    }
    Ok(notice)
}
