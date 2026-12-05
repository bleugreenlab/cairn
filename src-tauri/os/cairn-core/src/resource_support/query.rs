//! Query-parameter lookup shared by every resource reader.

use cairn_common::query::QueryParam;

pub fn find_query_value<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .rev()
        .find(|param| param.key == key)
        .map(|param| param.value.as_str())
}
