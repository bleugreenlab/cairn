use cairn_common::authorization::AuthorityMutation;
use cairn_common::protocol::{DispatchOrigin, RowWriteOrigin};
use cairn_uri::{parse_uri, CairnResource};
use serde_json::{Map, Value};

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

pub(crate) struct Change<'a> {
    pub object: &'a Map<String, Value>,
    pub target: String,
    pub mode: String,
}

pub(crate) fn read_change<'a>(change: &'a Value, noun: &str) -> Result<Change<'a>, String> {
    let object = change
        .as_object()
        .ok_or_else(|| "each change is an object {target, mode, payload}".to_string())?;
    if let Some(key) = object
        .keys()
        .find(|key| !matches!(key.as_str(), "target" | "mode" | "payload"))
    {
        return Err(format!(
            "{noun}'s change carries target, mode and payload only, not `{key}`"
        ));
    }
    let text = |key: &str| {
        object
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_string()
    };
    Ok(Change {
        object,
        target: text("target"),
        mode: text("mode"),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RowTarget {
    pub project: String,
    pub home: cairn_uri::ThreadHome,
    pub table: String,
    pub row: bool,
    pub scoped: bool,
}

impl RowTarget {
    pub(crate) fn mutation(&self, mode: &str) -> Option<AuthorityMutation> {
        match (self.row, self.scoped, mode) {
            (false, false, "append") => Some(AuthorityMutation::Create),
            (true, false, "patch") | (false, true, "patch") => Some(AuthorityMutation::Update),
            (true, false, "delete") | (false, true, "delete") => Some(AuthorityMutation::Delete),
            _ => None,
        }
    }

    pub(crate) fn collection(&self) -> String {
        cairn_uri::build_db_table_uri(
            &cairn_uri::build_thread_db_uri(&self.project, &self.home),
            &self.table,
        )
    }
}

pub(crate) fn row_target(resolved: &str, target: &str) -> Result<Option<RowTarget>, String> {
    if resolved.contains('#') {
        return Err(format!("{target}: a write target carries no fragment"));
    }
    let scoped = match resolved.split_once('?') {
        None => false,
        Some((_, query)) => {
            let only_where = cairn_common::query::parse_query_params(query)
                .is_ok_and(|params| params.iter().all(|param| param.key == "where"));
            if !only_where {
                return Err(format!(
                    "{target}: a write target's only query is where=, scoping a patch or delete of a table's rows"
                ));
            }
            true
        }
    };
    let resource =
        parse_uri(resolved).and_then(|parsed| cairn_uri::delegate_thread_descendant(parsed).ok());
    Ok(match resource {
        Some(CairnResource::ThreadDbTable {
            project,
            home,
            table,
        }) => Some(RowTarget {
            project,
            home,
            table,
            row: false,
            scoped,
        }),
        Some(CairnResource::ThreadDbRow {
            project,
            home,
            table,
            ..
        }) => Some(RowTarget {
            project,
            home,
            table,
            row: true,
            scoped,
        }),
        _ => None,
    })
}

pub(crate) struct GatedChange {
    pub item: Value,
    pub mutation: AuthorityMutation,
    pub collection: String,
}

impl GatedChange {
    pub(crate) fn new(
        change: &Change<'_>,
        resolved: String,
        target: &RowTarget,
        mutation: AuthorityMutation,
    ) -> Self {
        let mut item = change.object.clone();
        item.insert(
            "target".to_string(),
            Value::String(cairn_uri::canonicalize_uri_identity(&resolved)),
        );
        Self {
            item: Value::Object(item),
            mutation,
            collection: target.collection(),
        }
    }

    pub(crate) fn target(&self) -> Option<&str> {
        self.item.get("target").and_then(Value::as_str)
    }
}

#[derive(Debug)]
pub(crate) enum InputError {
    BadRequest(String),
    Refused(String),
}

pub(crate) fn split_input(
    input: &Value,
    command: &str,
    noun: &str,
) -> Result<(Vec<Value>, Option<bool>), InputError> {
    let object = input.as_object().ok_or_else(|| {
        InputError::BadRequest(format!(
            "{command}'s input is an object {{changes, atomic?}}"
        ))
    })?;
    let extra: Vec<&str> = object
        .keys()
        .map(String::as_str)
        .filter(|key| !matches!(*key, "changes" | "atomic"))
        .collect();
    if !extra.is_empty() {
        return Err(InputError::Refused(format!(
            "a write through {noun} carries only changes and atomic; {} refused",
            extra
                .iter()
                .map(|key| format!("`{key}` is"))
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    let changes = object
        .get("changes")
        .and_then(Value::as_array)
        .filter(|changes| !changes.is_empty())
        .cloned()
        .ok_or_else(|| {
            InputError::BadRequest(format!("{command} requires a non-empty `changes` array"))
        })?;
    let atomic = match object.get("atomic") {
        None | Some(Value::Null) => None,
        Some(Value::Bool(atomic)) => Some(*atomic),
        Some(_) => {
            return Err(InputError::BadRequest("`atomic` is a boolean".to_string()));
        }
    };
    Ok((changes, atomic))
}

// WHY: the write path, not the caller's gate, confines a row-write origin to row writes in its one
// thread and never lets it cross an approval boundary.
pub(crate) async fn dispatch(
    orch: &Orchestrator,
    origin: &RowWriteOrigin,
    gated: &[GatedChange],
    atomic: Option<bool>,
) -> String {
    let mut payload = serde_json::json!({
        "changes": gated.iter().map(|change| change.item.clone()).collect::<Vec<_>>(),
    });
    if let Some(atomic) = atomic {
        payload["atomic"] = Value::Bool(atomic);
    }
    let request = McpCallbackRequest {
        tool: "write".to_string(),
        payload,
        origin: Some(DispatchOrigin::RowWrite(Box::new(origin.clone()))),
        ..Default::default()
    };
    orch.callbacks().write_gated_rows(orch, &request).await
}

pub(crate) fn written_uris(report: &Value) -> Vec<String> {
    report
        .get("applied")
        .and_then(Value::as_array)
        .map(|applied| {
            applied
                .iter()
                .flat_map(|change| {
                    let mut uris: Vec<String> = change
                        .pointer("/data/uris")
                        .and_then(Value::as_array)
                        .map(|uris| {
                            uris.iter()
                                .filter_map(Value::as_str)
                                .map(str::to_string)
                                .collect()
                        })
                        .unwrap_or_default();
                    if uris.is_empty() {
                        uris.extend(
                            change
                                .pointer("/data/uri")
                                .or_else(|| change.get("target"))
                                .and_then(Value::as_str)
                                .map(str::to_string),
                        );
                    }
                    uris
                })
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) fn failures(report: &Value) -> Vec<String> {
    report
        .get("failures")
        .and_then(Value::as_array)
        .map(|failures| {
            failures
                .iter()
                .map(|failure| {
                    format!(
                        "{}: {}",
                        failure
                            .get("target")
                            .and_then(Value::as_str)
                            .unwrap_or_default(),
                        failure
                            .get("error")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) fn is_blocking(report: &Value) -> bool {
    report
        .get("blocking")
        .is_some_and(|blocking| !blocking.is_null())
}

pub(crate) async fn journal(
    orch: &Orchestrator,
    origin: &RowWriteOrigin,
    report: &Value,
    gated: &[GatedChange],
) {
    let entries: Vec<cairn_core::authorization::InstrumentedWrite> = report
        .get("applied")
        .and_then(Value::as_array)
        .map(|applied| {
            applied
                .iter()
                .filter_map(|change| {
                    let index = usize::try_from(change.get("index")?.as_u64()?).ok()?;
                    let gated = gated.get(index)?;
                    let summary = change
                        .pointer("/data/uri")
                        .or_else(|| change.get("target"))
                        .and_then(Value::as_str)?
                        .to_string();
                    Some(cairn_core::authorization::InstrumentedWrite {
                        mutation: gated.mutation,
                        collection: gated.collection.clone(),
                        summary,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    if entries.is_empty() {
        return;
    }
    let authority = cairn_core::authorization::row_write_actor(orch, origin);
    cairn_core::authorization::journal_instrumented_write(&authority, &origin.appearance, &entries)
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_target_is_a_thread_table_or_row_with_at_most_a_where() {
        let table = row_target("cairn://p/prj/t/roadmap/db/attempts", "t")
            .unwrap()
            .unwrap();
        assert_eq!(table.collection(), "cairn://p/prj/t/roadmap/db/attempts");

        let row = row_target("cairn://p/prj/t/roadmap/db/attempts/7", "t")
            .unwrap()
            .unwrap();
        assert_eq!(row.mutation("append"), None);

        let scoped = row_target("cairn://p/prj/t/roadmap/db/attempts?where=result=null", "t")
            .unwrap()
            .unwrap();
        assert_eq!(scoped.mutation("delete"), Some(AuthorityMutation::Delete));

        row_target("cairn://p/prj/t/roadmap/db/attempts?limit=1", "t").unwrap_err();
        row_target("cairn://p/prj/t/roadmap/db/attempts#x", "t").unwrap_err();
    }

    #[test]
    fn an_input_carries_changes_and_atomic_only() {
        let (changes, atomic) = split_input(
            &serde_json::json!({"changes": [{}], "atomic": true}),
            "write_db_rows",
            "the database browser",
        )
        .unwrap();
        assert_eq!((changes.len(), atomic), (1, Some(true)));
        assert!(matches!(
            split_input(&serde_json::json!({"changes": []}), "write_db_rows", "x"),
            Err(InputError::BadRequest(_))
        ));
    }
}
