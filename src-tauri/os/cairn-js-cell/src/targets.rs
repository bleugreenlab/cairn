use djs_embed::Data;

use crate::Binding;

const TARGET_BYTES: usize = 8192;

pub fn read_targets(binding: Binding, args: &[Data]) -> Result<Vec<String>, String> {
    let targets = match (binding, args) {
        (Binding::Read, [Data::String(uri)]) => vec![uri.clone()],
        (Binding::ReadMany, [Data::Array(items)]) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| "cairn.readMany requires an array of URI strings.".to_string())
            })
            .collect::<Result<Vec<_>, _>>()?,
        (Binding::Search, [Data::String(query)]) => vec![search_target(query, None)?],
        (Binding::Search, [Data::String(query), options]) => {
            vec![search_target(query, Some(options))?]
        }
        (Binding::Read, _) => return Err("cairn.read(uri) requires one URI string.".into()),
        (Binding::ReadMany, _) => {
            return Err("cairn.readMany(uris) requires an array of URI strings.".into())
        }
        _ => return Err("cairn.search(query, options?) requires a query string.".into()),
    };
    if targets
        .iter()
        .any(|target| target.is_empty() || target.len() > TARGET_BYTES)
    {
        return Err("Each JavaScript read target must be between 1 and 8192 bytes.".into());
    }
    Ok(targets)
}

fn search_target(query: &str, options: Option<&Data>) -> Result<String, String> {
    use cairn_common::query::{encode_query_params, QueryParam};
    if query.trim().is_empty() {
        return Err("cairn.search requires a non-empty query.".into());
    }
    let mut target = "cairn:@/search";
    let mut params = vec![QueryParam {
        key: "q".into(),
        value: query.into(),
    }];
    if let Some(options) = options.filter(|options| !options.is_undefined()) {
        let Some(entries) = options.as_object() else {
            return Err("cairn.search options must be an object.".into());
        };
        for (key, value) in entries {
            if key == "scope" {
                target = match value.as_str() {
                    Some("here") => "cairn:~/search",
                    Some("project") => "cairn:@/search",
                    Some("workspace") => "cairn://search",
                    _ => {
                        return Err("cairn.search scope must be here, project, or workspace.".into())
                    }
                };
                continue;
            }
            let value = match (key.as_str(), value) {
                (
                    "kind" | "since" | "until" | "issue" | "thread" | "role" | "in" | "authored"
                    | "order",
                    Data::String(s),
                ) => s.clone(),
                ("offset" | "limit", Data::Number(n))
                    if n.fract() == 0.0 && *n >= 0.0 && *n <= f64::from(u32::MAX) =>
                {
                    (*n as u32).to_string()
                }
                ("semantic" | "local", Data::Bool(b)) => b.to_string(),
                _ => return Err(format!("Invalid cairn.search option: {key}.")),
            };
            params.push(QueryParam {
                key: key.clone(),
                value,
            });
        }
    }
    Ok(format!("{target}?{}", encode_query_params(&params)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_values_cannot_add_query_keys() {
        let target = search_target("r&limit=0 + x", None).unwrap();
        let parsed = cairn_common::query::split_target_query(&target).unwrap();
        assert_eq!(parsed.params.len(), 1);
        assert_eq!(parsed.params[0].key, "q");
        assert_eq!(parsed.params[0].value, "r&limit=0 + x");
    }
}
