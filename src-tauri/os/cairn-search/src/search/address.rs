use cairn_common::query::{parse_flag, QueryParam};
use cairn_common::search_call::{parse_search_item, SearchItem};
use cairn_uri::{CairnResource, NodeAddress};
use serde_json::{Map, Value};

pub fn item_for(resource: &CairnResource, params: &[QueryParam]) -> Option<SearchItem> {
    let mut item = Map::new();
    let mut scope = match resource {
        CairnResource::SearchWeb => "web".to_string(),
        CairnResource::WorkspaceSearch => "workspace".to_string(),
        CairnResource::ProjectSearch { project } => cairn_uri::build_project_uri(project),
        CairnResource::JobSearch {
            project,
            number,
            exec_seq,
            node_id,
            ..
        } => match NodeAddress::new(*number, *exec_seq, node_id) {
            NodeAddress::Thread { home } => cairn_uri::build_thread_uri(project, &home),
            NodeAddress::Node { number, .. } => cairn_uri::build_issue_uri(project, number),
        },
        _ => return None,
    };
    for QueryParam { key, value } in params {
        let value = value.trim();
        let (field, value) = match key.as_str() {
            "q" => ("query", Value::from(value)),
            "kind" | "since" | "until" | "issue" | "thread" | "role" | "authored" | "order"
            | "limit" | "offset" => (key.as_str(), value.into()),
            "in" if value == "title" => ("title_only", Value::Bool(true)),
            "semantic" | "local" => (
                key.as_str(),
                Value::Bool(parse_flag(Some(value), key).ok().flatten()?),
            ),
            "project" => {
                scope = cairn_uri::build_project_uri(value);
                continue;
            }
            _ => return None,
        };
        item.insert(field.to_string(), value);
    }
    item.get("query")?;
    item.insert("scope".to_string(), scope.into());
    parse_search_item(&Value::Object(item)).ok()
}
