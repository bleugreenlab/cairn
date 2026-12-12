use super::*;
use crate::query::parse_query_params;

#[test]
fn the_entire_old_tail_is_one_literal_query() {
    let query = "C++ 100% &limit=2 &kind=post %26 %25";
    let redirect = translate(&format!("{OLD_ADDRESS}?q={query}")).unwrap();
    let (identity, params) = redirect.uri.split_once('?').unwrap();
    assert_eq!(identity, "cairn://search/web");
    let parsed = parse_query_params(params, |_| true).unwrap();
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0].value, query);
    assert!(crate::parse_uri(OLD_ADDRESS).is_none());
    assert!(translate("cairn://websearch/other").is_none());
}
