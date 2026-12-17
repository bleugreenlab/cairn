use crate::percent::{decode_component, encode_component};

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct QueryParam {
    pub key: String,
    pub value: String,
}

pub const RAW_VALUE_KEYS: &[&str] = &["sql", "q"];

fn next_token_is_query_key(rest: &str, is_query_key: &impl Fn(&str) -> bool) -> bool {
    let token = rest.split(['=', '&']).next().unwrap_or("");
    is_query_key(token)
}

pub fn split_query_segments(query: &str, is_query_key: impl Fn(&str) -> bool) -> Vec<&str> {
    if query.is_empty() {
        return Vec::new();
    }

    let mut segments: Vec<&str> = Vec::new();
    let mut segment_start = 0;
    let bytes = query.as_bytes();
    let mut in_sql_literal = false;
    for index in 0..bytes.len() {
        if bytes[index] == b'\'' && query[segment_start..].starts_with("sql=") {
            in_sql_literal = !in_sql_literal;
        } else if bytes[index] == b'&'
            && !in_sql_literal
            && next_token_is_query_key(&query[index + 1..], &is_query_key)
        {
            segments.push(&query[segment_start..index]);
            segment_start = index + 1;
        }
    }
    segments.push(&query[segment_start..]);
    segments
}

pub fn is_raw_value_segment(pair: &str) -> bool {
    let raw_key = pair.split_once('=').map_or(pair, |(key, _)| key);
    RAW_VALUE_KEYS.contains(&raw_key)
}

pub fn parse_query_params(
    query: &str,
    is_query_key: impl Fn(&str) -> bool,
) -> Result<Vec<QueryParam>, String> {
    split_query_segments(query, is_query_key)
        .into_iter()
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = decode_component(raw_key)?;
            let value = if key == "q" {
                decode_search_query(raw_value)
            } else if RAW_VALUE_KEYS.contains(&key.as_str()) {
                raw_value.to_string()
            } else {
                decode_component(raw_value)?
            };
            Ok(QueryParam { key, value })
        })
        .collect()
}

pub fn encode_query_params(params: &[QueryParam]) -> String {
    params
        .iter()
        .map(|param| {
            let value = if param.key == "q" {
                encode_search_query(&param.value)
            } else if RAW_VALUE_KEYS.contains(&param.key.as_str()) {
                param.value.clone()
            } else {
                encode_component(&param.value)
            };
            format!("{}={value}", encode_component(&param.key))
        })
        .collect::<Vec<_>>()
        .join("&")
}

fn decode_search_query(raw: &str) -> String {
    raw.replace("%26", "&").replace("%25", "%")
}

pub(super) fn encode_search_query(query: &str) -> String {
    let mut encoded = String::new();
    for (i, part) in query.split('%').enumerate() {
        if i != 0 {
            encoded.push_str(if part.starts_with("25") || part.starts_with("26") {
                "%25"
            } else {
                "%"
            });
        }
        encoded.push_str(part);
    }
    encoded.replace('&', "%26")
}
