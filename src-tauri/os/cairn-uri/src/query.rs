//! Query splitting and encoding, independent of the caller’s key vocabulary.

use crate::percent::{decode_component, encode_component};

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct QueryParam {
    pub key: String,
    pub value: String,
}

/// Keys whose value is a free-text payload taken verbatim: the value is NOT
/// fully percent-decoded, so a literal `%` — a SQL `LIKE '%x%'` wildcard, a
/// `%`-carrying search query — rides through as-is instead of tripping the
/// percent-escape validation (`Invalid percent escape in query component`).
/// Segment splitting on `&`-before-a-query-key still applies to these values, so
/// `?sql=...&limit=N` continues to separate in either order; only the decode
/// step is skipped. These keys have the same raw grammar in every scope.
/// For q, only the delimiter escape %26 and its escape %25 are decoded.
pub const RAW_VALUE_KEYS: &[&str] = &["sql", "q"];

/// Return true when the start of `rest` (the text immediately after a `&`) is a
/// query key: the chars up to the next `=`, `&`, or end of string are exactly a
/// key. This decides whether a `&` separates params or is literal value
/// content, so `&mut self`, `&new(` and `&state.x)` stay inside a grep pattern
/// while `&limit=5`, `&-i&` and a trailing `&full` split.
fn next_token_is_query_key(rest: &str, is_query_key: &impl Fn(&str) -> bool) -> bool {
    let token = rest.split(['=', '&']).next().unwrap_or("");
    is_query_key(token)
}

/// The raw `key=value` segments of `query`, in order and undecoded, split
/// exactly as [`parse_query_params`] splits them. Empty segments are kept, so
/// joining the result with `&` gives back `query`.
pub fn split_query_segments(query: &str, is_query_key: impl Fn(&str) -> bool) -> Vec<&str> {
    if query.is_empty() {
        return Vec::new();
    }

    // Split into segments left-to-right. A `&` is a separator only when the
    // token that follows it is a recognized key; otherwise the `&` is literal
    // value content and stays in the current segment.
    let mut segments: Vec<&str> = Vec::new();
    let mut segment_start = 0;
    let bytes = query.as_bytes();
    // Inside a `sql=` value's single-quoted literal a `&` is SQL text, never a
    // separator: `hits('x', 'kind=chat_turn&since=2026-11-01')` stays whole.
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

/// Whether the raw segment `pair` carries a [`RAW_VALUE_KEYS`] value, which is
/// taken verbatim and never percent-decoded.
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
            // Free-text payloads (sql/q) are taken verbatim so a literal `%`
            // survives; every other value is percent-decoded as usual.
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
    // Decode the escape for percent last, so %2526 is the literal text %26.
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
