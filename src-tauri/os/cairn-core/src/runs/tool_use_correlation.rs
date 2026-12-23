use cairn_core_base::storage::{DbResult, LocalDb};
use std::collections::HashSet;

#[derive(Debug, PartialEq, Eq)]
pub enum Claim {
    One(String),
    None,
    Ambiguous(usize),
}

// WHY: One assistant event can contain byte-identical invocations. Refuse a tie
// rather than giving one call another call's result.
pub fn claim_from_events<P>(
    event_data: &[String],
    spoken_for: &HashSet<String>,
    matches: P,
) -> Claim
where
    P: Fn(&str, &serde_json::Value) -> bool,
{
    let mut candidates: Vec<String> = Vec::new();
    for data in event_data {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(data) else {
            continue;
        };
        let Some(tools) = value.get("toolUses").and_then(|value| value.as_array()) else {
            continue;
        };
        for tool in tools.iter().rev() {
            let Some(name) = tool.get("name").and_then(|value| value.as_str()) else {
                continue;
            };
            let Some(input) = tool.get("input") else {
                continue;
            };
            if !matches(name, &cairn_common::call_shape::shaped(name, input)) {
                continue;
            }
            let Some(id) = tool
                .get("id")
                .or_else(|| tool.get("toolUseId"))
                .and_then(|value| value.as_str())
            else {
                continue;
            };
            if spoken_for.contains(id) || candidates.iter().any(|seen| seen == id) {
                continue;
            }
            candidates.push(id.to_string());
        }
    }
    match candidates.len() {
        0 => Claim::None,
        1 => Claim::One(candidates.remove(0)),
        n => Claim::Ambiguous(n),
    }
}

pub async fn claim_tool_use_id<P>(db: &LocalDb, run_id: &str, turn_id: &str, matches: P) -> Claim
where
    P: Fn(&str, &serde_json::Value) -> bool,
{
    try_claim_tool_use_id(db, run_id, turn_id, matches)
        .await
        .unwrap_or_else(|error| {
            log::warn!("could not read run {run_id}'s transcript to claim its tool call: {error}");
            Claim::None
        })
}

pub async fn try_claim_tool_use_id<P>(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
    matches: P,
) -> DbResult<Claim>
where
    P: Fn(&str, &serde_json::Value) -> bool,
{
    for _ in 0..20 {
        match try_claim_available_tool_use_id(db, run_id, turn_id, &matches).await? {
            // WHY: Callback delivery can precede persistence of the assistant event.
            Claim::None => {}
            settled => return Ok(settled),
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    Ok(Claim::None)
}

// WHY: A carried provider key cannot wait for the assistant stream. Both reads
// must succeed or an already-answered invocation could look open.
pub async fn try_claim_available_tool_use_id<P>(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
    matches: P,
) -> DbResult<Claim>
where
    P: Fn(&str, &serde_json::Value) -> bool,
{
    let spoken_for = spoken_for_ids(db, run_id).await?;
    let rows = assistant_events(db, run_id, turn_id).await?;
    Ok(claim_from_events(&rows, &spoken_for, matches))
}

// WHY: Tool results can lack a turn ID. Gather exclusions across the run, then
// match only against candidates from this turn.
async fn spoken_for_ids(db: &LocalDb, run_id: &str) -> DbResult<HashSet<String>> {
    ids_closed_by(
        db,
        run_id,
        "SELECT tool_use_id FROM agent_waits WHERE run_id = ?1",
    )
    .await
}

// WHY: Restart settlement protects active waits only. A failed exclusion read
// must not look like an empty set and permit duplicate results.
pub async fn answered_or_actively_owned_ids(
    db: &LocalDb,
    run_id: &str,
) -> DbResult<HashSet<String>> {
    ids_closed_by(
        db,
        run_id,
        concat!(
            "SELECT tool_use_id FROM agent_waits
             WHERE run_id = ?1 AND state IN ('pending', 'resolving')
             UNION ALL SELECT pr.tool_use_id FROM permission_requests pr
             WHERE pr.run_id = ?1 AND ((",
            cairn_db::batch_fence_permission_sql!(),
            " AND pr.status = 'pending') OR EXISTS (
                SELECT 1 FROM turns t WHERE t.state = 'pending' AND ",
            cairn_db::permission_owns_successor_sql!(),
            "))"
        ),
    )
    .await
}

async fn ids_closed_by(
    db: &LocalDb,
    run_id: &str,
    waits_sql: &'static str,
) -> DbResult<HashSet<String>> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut out = HashSet::new();
            let mut answered = conn
                .query(
                    "SELECT json_extract(data, '$.toolUseId') FROM events
                     WHERE run_id = ?1 AND event_type = 'tool_result'",
                    cairn_db::turso::params![run_id.clone()],
                )
                .await?;
            while let Some(row) = answered.next().await? {
                if let Some(id) = row.opt_text(0)? {
                    out.insert(id);
                }
            }
            let mut claimed = conn
                .query(waits_sql, cairn_db::turso::params![run_id])
                .await?;
            while let Some(row) = claimed.next().await? {
                out.insert(row.text(0)?);
            }
            Ok(out)
        })
    })
    .await
}

async fn assistant_events(db: &LocalDb, run_id: &str, turn_id: &str) -> DbResult<Vec<String>> {
    let (run_id, turn_id) = (run_id.to_string(), turn_id.to_string());
    db.read(|conn| {
        let (run_id, turn_id) = (run_id.clone(), turn_id.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT data FROM events
                     WHERE run_id = ?1 AND event_type = 'assistant' AND turn_id = ?2
                     ORDER BY sequence DESC LIMIT 8",
                    cairn_db::turso::params![run_id, turn_id],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(row.text(0)?);
            }
            Ok(out)
        })
    })
    .await
}

pub async fn recorded_input(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
    tool_use_id: &str,
) -> Option<serde_json::Value> {
    let (run_id, turn_id) = (run_id.to_string(), turn_id.to_string());
    let events: Vec<String> = db
        .read(|conn| {
            let (run_id, turn_id) = (run_id.clone(), turn_id.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT data FROM events
                         WHERE run_id = ?1 AND turn_id = ?2 AND event_type = 'assistant'
                         ORDER BY sequence DESC",
                        cairn_db::turso::params![run_id, turn_id],
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row.text(0)?);
                }
                Ok(out)
            })
        })
        .await
        .ok()?;
    input_of(&events, tool_use_id)
}

fn input_of(event_data: &[String], tool_use_id: &str) -> Option<serde_json::Value> {
    event_data.iter().find_map(|data| {
        let value = serde_json::from_str::<serde_json::Value>(data).ok()?;
        value
            .get("toolUses")?
            .as_array()?
            .iter()
            .find(|tool| {
                tool.get("id")
                    .or_else(|| tool.get("toolUseId"))
                    .and_then(|value| value.as_str())
                    == Some(tool_use_id)
            })
            .and_then(|tool| tool.get("input").cloned())
    })
}

use cairn_core_base::storage::RowExt;

#[cfg(test)]
mod tests {
    use super::*;

    fn run_wait(name: &str, id_key: &str, id: &str, duration: &str) -> serde_json::Value {
        serde_json::json!({
            "name": name,
            id_key: id,
            "input": {"commands": [{"waitFor": {"duration": duration}}]}
        })
    }

    fn wait_match(name: &str, input: &serde_json::Value) -> bool {
        (name == "run" || name.ends_with("__run"))
            && input == &serde_json::json!({"commands": [{"waitFor": {"duration": "3m"}}]})
    }

    #[test]
    fn accepts_both_provider_id_spellings_and_namespaced_run() {
        for (key, name) in [("id", "run"), ("toolUseId", "mcp__cairn__run")] {
            let event = serde_json::json!({"toolUses": [run_wait(name, key, "provider-id", "3m")]})
                .to_string();
            assert_eq!(
                claim_from_events(&[event], &HashSet::new(), wait_match),
                Claim::One("provider-id".into())
            );
        }
    }

    #[test]
    fn a_stringified_call_is_matched_as_the_call_it_holds() {
        let commands = serde_json::json!([{"waitFor": {"duration": "3m"}}]).to_string();
        let event = serde_json::json!({"toolUses": [
            {"id": "held", "name": "mcp__cairn__run", "input": {"commands": commands}}
        ]})
        .to_string();
        assert_eq!(
            claim_from_events(&[event], &HashSet::new(), wait_match),
            Claim::One("held".into())
        );
    }

    fn run_batch(id: &str, command: &str) -> serde_json::Value {
        serde_json::json!({
            "id": id,
            "name": "mcp__cairn__run",
            "input": {"commands": [{"command": command}]}
        })
    }

    fn batch_match(command: &'static str) -> impl Fn(&str, &serde_json::Value) -> bool {
        move |name, input| {
            (name == "run" || name.ends_with("__run"))
                && input == &serde_json::json!({"commands": [{"command": command}]})
        }
    }

    #[test]
    fn the_recorded_input_is_found_by_its_id_in_either_spelling() {
        let events = vec![
            event(vec![run_batch("toolu_b", "cargo test")]),
            serde_json::json!({"toolUses":[{"toolUseId":"toolu_a","name":"run","input":{"commands":[{"command":"ls"}]}}]}).to_string(),
        ];
        assert_eq!(
            input_of(&events, "toolu_a").unwrap()["commands"][0]["command"],
            "ls"
        );
        assert_eq!(
            input_of(&events, "toolu_b").unwrap()["commands"][0]["command"],
            "cargo test"
        );
        assert_eq!(input_of(&events, "toolu_missing"), None);
    }

    fn event(tools: Vec<serde_json::Value>) -> String {
        serde_json::json!({"toolUses": tools}).to_string()
    }

    #[test]
    fn a_claim_picks_the_matching_invocation_not_the_newest() {
        let rows = vec![event(vec![
            run_batch("toolu-mine", "sleep 300"),
            run_batch("toolu-sibling", "bun run check:rust"),
        ])];
        assert_eq!(
            claim_from_events(&rows, &HashSet::new(), batch_match("sleep 300")),
            Claim::One("toolu-mine".into())
        );
    }

    #[test]
    fn indistinguishable_concurrent_invocations_are_refused_not_guessed() {
        let rows = vec![event(vec![
            run_batch("toolu-first", "sleep 300"),
            run_batch("toolu-second", "sleep 300"),
        ])];
        assert_eq!(
            claim_from_events(&rows, &HashSet::new(), batch_match("sleep 300")),
            Claim::Ambiguous(2)
        );
    }

    #[test]
    fn an_answered_twin_leaves_the_open_invocation_claimable() {
        let rows = vec![
            event(vec![run_batch("toolu-second", "bun run test:rust")]),
            event(vec![run_batch("toolu-first", "bun run test:rust")]),
        ];
        let answered = HashSet::from(["toolu-first".to_string()]);
        assert_eq!(
            claim_from_events(&rows, &answered, batch_match("bun run test:rust")),
            Claim::One("toolu-second".into())
        );
    }

    #[test]
    fn a_claim_ignores_unrelated_and_malformed_events() {
        let rows = vec![
            "not json".to_string(),
            event(vec![
                serde_json::json!({"id": "read-id", "name": "read", "input": {}}),
            ]),
            event(vec![run_batch("toolu-other", "echo other")]),
        ];
        assert_eq!(
            claim_from_events(&rows, &HashSet::new(), batch_match("sleep 300")),
            Claim::None
        );
    }
}
