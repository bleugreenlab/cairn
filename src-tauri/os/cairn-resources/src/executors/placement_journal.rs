use cairn_common::executor_protocol::{ExecutorInspection, PlacementDecision};

use super::placement::render_placement;
use super::text::age;

const JOURNAL_PLACEMENT_PAGE: i64 = 32;

#[derive(Debug, Default)]
pub(crate) struct JournaledPlacement {
    pub(crate) found: Option<JournaledDecision>,
    pub(crate) unreadable: usize,
    pub(crate) error: Option<String>,
}

#[derive(Debug)]
pub(crate) struct JournaledDecision {
    pub(crate) decision: PlacementDecision,
    pub(super) retired_role_rejections: Vec<usize>,
    pub(crate) entry_id: String,
    pub(crate) sequence: i64,
    pub(crate) recorded_at_unix_ms: u64,
    pub(crate) unchanged_evaluations: u64,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct JournaledScoring {
    placement_decision: serde_json::Value,
    #[serde(default)]
    unchanged_evaluations: u64,
}

impl JournaledScoring {
    fn decode(self) -> serde_json::Result<(PlacementDecision, Vec<usize>)> {
        let mut decision = self.placement_decision;
        if decision
            .pointer("/policy/workClass")
            .and_then(serde_json::Value::as_str)
            == Some("mergeQueue")
        {
            decision["policy"] = serde_json::Value::Null;
        }
        let mut retired_role_rejections = Vec::new();
        if let Some(rejections) = decision
            .get_mut("rejected")
            .and_then(serde_json::Value::as_array_mut)
        {
            for (index, rejection) in rejections.iter_mut().enumerate() {
                if rejection
                    .pointer("/reason/kind")
                    .and_then(serde_json::Value::as_str)
                    == Some("roleExcluded")
                    && rejection
                        .pointer("/reason/workClass")
                        .and_then(serde_json::Value::as_str)
                        == Some("mergeQueue")
                {
                    rejection["reason"]["workClass"] = serde_json::json!("reviewChecks");
                    retired_role_rejections.push(index);
                }
            }
        }
        Ok((serde_json::from_value(decision)?, retired_role_rejections))
    }
}

pub(crate) async fn read_placement(
    db: &cairn_core_base::storage::LocalDb,
    executor: &ExecutorInspection,
    request_id: &str,
    queued: Option<cairn_fleet::placement_state::CheckDispatchPhase>,
) -> String {
    let in_window = executor
        .recent_placements
        .iter()
        .any(|decision| decision.request_id == request_id);
    let journal = if in_window {
        None
    } else {
        Some(journaled_placement(db, request_id, &executor.health.identity.executor_id).await)
    };
    let Some(queued) = queued else {
        return render_placement(executor, request_id, journal.as_ref());
    };
    let mut out = render_queued_account(executor, request_id, &queued);
    let decided = in_window
        || journal
            .as_ref()
            .is_some_and(|journal| journal.found.is_some());
    if decided {
        out.push_str("\n## The latest placement decision naming this machine\n\n");
        out.push_str(&render_placement(executor, request_id, journal.as_ref()));
    }
    out
}

pub(crate) fn render_queued_account(
    executor: &ExecutorInspection,
    request_id: &str,
    queued: &cairn_fleet::placement_state::CheckDispatchPhase,
) -> String {
    let cairn_fleet::placement_state::CheckDispatchPhase::Placing {
        since_unix_ms,
        declines,
        placement,
        turn,
    } = queued
    else {
        return String::new();
    };
    let mut out = format!(
        "# Executor {} placement `{request_id}`\n\n- Queued and unclaimed since {}\n",
        executor.name,
        age(executor.captured_at_unix_ms.saturating_sub(*since_unix_ms))
    );
    match declines
        .iter()
        .find(|decline| decline.executor_name == executor.name)
    {
        Some(decline) => out.push_str(&format!(
            "- Its latest refusal here, {}: {}\n",
            age(executor
                .captured_at_unix_ms
                .saturating_sub(decline.at_unix_ms)),
            cairn_fleet::placement_account::describe_decline(decline)
        )),
        None => match placement.as_ref().and_then(|account| {
            cairn_fleet::placement_account::describe_machine_standing(account, &executor.name)
        }) {
            Some(standing) => out.push_str(&format!(
                "- {} has not refused it; where it stands here: {standing}\n",
                executor.name
            )),
            None => out.push_str(&format!("- {} has not refused it\n", executor.name)),
        },
    }
    out.push_str(&format!(
        "- What holds it: {}\n",
        cairn_fleet::placement_account::describe_queued_hold(
            declines,
            placement.as_ref(),
            turn.as_ref()
        )
        .unwrap_or_else(|| {
            "nothing yet: no machine has refused it and no placement pass has run".into()
        })
    ));
    out
}

// WHY: Pages run newest first; a row journaled mid-lookup lands ahead of the cursor and can only
// repeat a row, never skip one.
async fn journaled_placement(
    db: &cairn_core_base::storage::LocalDb,
    request_id: &str,
    executor_id: &str,
) -> JournaledPlacement {
    use cairn_core_base::storage::RowExt;

    let mut journal = JournaledPlacement::default();
    let mut offset = 0;
    loop {
        let page = db
            .query_all(
                "SELECT entry_id, sequence, created_at, scoring_json
                 FROM execution_queue
                 WHERE request_id = ?1 AND scoring_json LIKE '{\"placementDecision\":%'
                 ORDER BY created_at DESC, sequence DESC
                 LIMIT ?2 OFFSET ?3",
                (request_id.to_string(), JOURNAL_PLACEMENT_PAGE, offset),
                |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?, row.text(3)?)),
            )
            .await;
        let page = match page {
            Ok(page) => page,
            Err(error) => {
                journal.error = Some(error.to_string());
                return journal;
            }
        };
        let exhausted = (page.len() as i64) < JOURNAL_PLACEMENT_PAGE;
        for (entry_id, sequence, created_at, scoring) in page {
            let decoded = serde_json::from_str::<JournaledScoring>(&scoring).and_then(|row| {
                let unchanged_evaluations = row.unchanged_evaluations;
                row.decode()
                    .map(|(decision, retired)| (decision, retired, unchanged_evaluations))
            });
            match decoded {
                Ok((decision, retired_role_rejections, unchanged_evaluations))
                    if decision.request_id == request_id
                        && decision.mentions_executor(executor_id) =>
                {
                    journal.found = Some(JournaledDecision {
                        decision,
                        retired_role_rejections,
                        entry_id,
                        sequence,
                        recorded_at_unix_ms: u64::try_from(created_at).unwrap_or(0),
                        unchanged_evaluations,
                    });
                    return journal;
                }
                Ok(_) => {}
                Err(_) => journal.unreadable += 1,
            }
        }
        if exhausted {
            return journal;
        }
        offset += JOURNAL_PLACEMENT_PAGE;
    }
}
