//! The `?key=value&...` grammar shared by every read and write target.
//!
//! A `&` separates params only when the token after it is a query key, so a
//! literal `&` inside a value (`grep=&mut self`) stays whole. The split set is
//! derived: every key a resource contract declares in `read_projections`, plus
//! [`STATIC_QUERY_KEYS`] for the filesystem and universal read-view modifiers no
//! contract owns. Adding a resource query key therefore means declaring it on
//! that resource's contract; nothing here changes.
//!
//! The set is global, so a value containing `&` followed by any key's exact
//! name (e.g. `grep=a&state`) splits there. Every target rejects keys it does
//! not accept by name, so such a collision fails loudly as an unsupported
//! parameter instead of silently corrupting the preceding value. The escape for
//! a literal `&` immediately before a key token is `%26`.

use crate::contract::RESOURCE_CONTRACTS;
use cairn_uri::percent::{decode_component, encode_component};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryParam {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitTargetQuery {
    pub identity: String,
    pub raw_query: Option<String>,
    pub params: Vec<QueryParam>,
}

pub fn split_target_query(target: &str) -> Result<SplitTargetQuery, String> {
    let (identity, raw_query) = match target.split_once('?') {
        Some((identity, query)) => (identity, Some(query)),
        None => (target, None),
    };

    let params = match raw_query {
        Some(query) => parse_query_params(query)?,
        None => Vec::new(),
    };

    Ok(SplitTargetQuery {
        identity: identity.to_string(),
        raw_query: raw_query.map(|query| query.to_string()),
        params,
    })
}

/// Query keys no resource contract can own: the filesystem-target projections
/// and the universal read-view modifiers every target shares. Every other split
/// key comes from a contract's `read_projections` (see [`is_query_key`]), so a
/// resource's new query key is declared there, never here.
/// `static_keys_are_a_true_remainder` keeps this list from regrowing into a
/// mirror of the contracts.
const STATIC_QUERY_KEYS: &[&str] = &[
    // Universal body grep (file targets, and any rendered target via the batch
    // view layer) and its ripgrep-style modifiers.
    "grep",
    "type",
    "context",
    "-A",
    "-B",
    "-C",
    "-i",
    "-n",
    "head_limit",
    "multiline",
    // Shared read-view continuation for a single line larger than the batch
    // budget, consumed together with `offset` to resume within a line.
    "char_offset",
    // File targets: issues that touched the file, a read at another revision,
    // and the structural projections.
    "issue_history",
    "branch",
    "ast",
    "outline",
    // Blocking long-poll on a call/task-artifact URI: the workflow harness
    // `agent()` await. A machine protocol whose body the harness parses, so the
    // task-artifact contract deliberately does not advertise it to agents.
    "wait",
    // Accepted and ignored by terminal reads (`full`) and by terminal and file
    // reads (`annotations`); kept splitting so old URIs still parse, but not
    // advertised because neither changes what a read returns.
    "full",
    "annotations",
    // Retired project-issues filter: the reader refuses it with a message
    // naming its replacement, which only reaches the caller if it splits.
    "ready",
    // A read alias [`normalize_read_target`] rewrites before any reader sees
    // it: `pattern` for `grep`. (`lines`, its other alias, already splits as
    // the vcs blame contract's own key.)
    "pattern",
];

/// Keys whose value is a free-text payload taken verbatim: the value is NOT
/// percent-decoded, so a literal `%` — a SQL `LIKE '%x%'` wildcard, a
/// `%`-carrying search query — rides through as-is instead of tripping the
/// percent-escape validation (`Invalid percent escape in query component`).
/// Segment splitting on `&`-before-a-query-key still applies to these values, so
/// `?sql=...&limit=N` continues to separate in either order; only the decode
/// step is skipped. These keys are unique to `cairn://db` / `cairn://dev/db`
/// (`sql`) and `cairn://websearch` (`q`), so treating them as raw wherever they
/// appear is unambiguous.
const RAW_VALUE_KEYS: &[&str] = &["sql", "q"];

/// Whether `token` is a query key the grammar splits on: a key some resource
/// contract declares in its `read_projections`, or one of
/// [`STATIC_QUERY_KEYS`]. The set is global rather than scoped to the target's
/// kind, so a `cairn:~/` or `cairn:@/` target parses before it resolves.
fn is_query_key(token: &str) -> bool {
    STATIC_QUERY_KEYS.contains(&token)
        || RESOURCE_CONTRACTS
            .iter()
            .flat_map(|contract| contract.read_projections)
            .any(|projection| projection.key == token)
}

/// Return true when the start of `rest` (the text immediately after a `&`) is a
/// query key: the chars up to the next `=`, `&`, or end of string are exactly a
/// key. This decides whether a `&` separates params or is literal value
/// content, so `&mut self`, `&new(` and `&state.x)` stay inside a grep pattern
/// while `&limit=5`, `&-i&` and a trailing `&full` split.
fn next_token_is_query_key(rest: &str) -> bool {
    let token = rest.split(['=', '&']).next().unwrap_or("");
    is_query_key(token)
}

pub fn parse_query_params(query: &str) -> Result<Vec<QueryParam>, String> {
    if query.is_empty() {
        return Ok(Vec::new());
    }

    // Split into segments left-to-right. A `&` is a separator only when the
    // token that follows it is a recognized key; otherwise the `&` is literal
    // value content and stays in the current segment.
    let mut segments: Vec<&str> = Vec::new();
    let mut segment_start = 0;
    let bytes = query.as_bytes();
    for index in 0..bytes.len() {
        if bytes[index] == b'&' && next_token_is_query_key(&query[index + 1..]) {
            segments.push(&query[segment_start..index]);
            segment_start = index + 1;
        }
    }
    segments.push(&query[segment_start..]);

    segments
        .into_iter()
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = decode_component(raw_key)?;
            // Free-text payloads (sql/q) are taken verbatim so a literal `%`
            // survives; every other value is percent-decoded as usual.
            let value = if RAW_VALUE_KEYS.contains(&key.as_str()) {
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
            let value = if RAW_VALUE_KEYS.contains(&param.key.as_str()) {
                param.value.clone()
            } else {
                encode_component(&param.value)
            };
            format!("{}={value}", encode_component(&param.key))
        })
        .collect::<Vec<_>>()
        .join("&")
}

/// Query keys whose value is an integer: a line or record window, a match cap,
/// and grep context. `offset` may be negative (a tail).
const INTEGER_READ_KEYS: &[&str] = &["offset", "limit", "head_limit", "context", "-A", "-B", "-C"];

const DEFAULT_APPLIES: &str = "not a whole number, so the key's default applies";
const LITERAL_PERCENT: &str =
    "a percent escape is `%` and two hex digits; anything else is the character itself";
const EMPTY_SEGMENTS: &str = "an empty path segment names nothing";
const EXECUTION_OVERVIEW: &str = "an execution's page is under its issue's executions";
const NEAREST_FAMILY: &str = "the one known address that name is close to";
const ALIAS: &str = "the read key that spelling means";
const ISSUE_SEARCH: &str =
    "the issues collection filters; full-text search over issues is the project's search";
const WINDOWED_GREP: &str = "the window chooses the lines, and grep searches within them";
const SINGLE_BODY_COUNT: &str =
    "a single body is one file's worth of text, so its count answers whether it matches";
const UNKNOWN_OUTPUT_MODE: &str = "a single body's grep renders content";

/// `lines 11–50`, `lines 11 onward` or `the last 5 lines`: the window an
/// `offset`/`limit` pair names.
pub fn describe_line_window(offset: i64, limit: Option<usize>) -> String {
    match limit {
        _ if offset < 0 => format!("the last {} lines", offset.unsigned_abs()),
        Some(limit) => format!("lines {}\u{2013}{}", offset + 1, offset + limit as i64),
        None => format!("lines {} onward", offset + 1),
    }
}

/// The adjustment a grep that searched only an `offset`/`limit` window carries.
/// Named by the reader that applied the window, since only it knows whether
/// `offset` was a line window (one file, one rendered body) or something else
/// (a resource's own record paging, a tree of files).
pub fn windowed_grep_adjustment(
    offset: i64,
    limit: Option<usize>,
) -> crate::adjustment::Adjustment {
    crate::adjustment::Adjustment::new(
        "?offset",
        "beside grep",
        format!("grep searched {}", describe_line_window(offset, limit)),
        WINDOWED_GREP,
    )
}

/// [`windowed_grep_adjustment`] for a target's query, when it carries both
/// `grep` and an integer `offset`.
pub fn windowed_grep_adjustment_for(
    params: &[QueryParam],
) -> Option<crate::adjustment::Adjustment> {
    params.iter().find(|p| p.key == "grep")?;
    let offset = params
        .iter()
        .find(|p| p.key == "offset")?
        .value
        .parse::<i64>()
        .ok()?;
    let limit = params
        .iter()
        .find(|p| p.key == "limit")
        .and_then(|p| p.value.parse::<usize>().ok());
    Some(windowed_grep_adjustment(offset, limit))
}

/// Bring a read target to the form its reader accepts wherever the request
/// can mean exactly one thing, and return what was changed. A read mutates
/// nothing and shows what it returned, so a definite rewrite is carried out
/// and named rather than refused (tenet 1463). The target is returned
/// unchanged, byte for byte, when nothing applies.
///
/// - A `%` not followed by two hex digits is a literal `%`.
/// - Empty segments (`//`, a trailing `/`) in a `cairn://` address are dropped.
/// - `cairn://p/P/N/E` reads that execution at `cairn://p/P/N/executions/E`;
///   an unknown family close to exactly one known one reads that one.
/// - `pattern` is `grep`; `lines=A-B` is `offset=A-1&limit=B-A+1`.
/// - A non-integer window or context value is dropped, so its default applies.
/// - `?search=` on `cairn://p/P/issues` is the project search over issues.
/// - On a `cairn://` body, grep's `files_with_matches` is `count`, and any other
///   unknown output mode is dropped.
/// - grep beside `offset` is left to the reader, which alone knows whether
///   `offset` is a line window ([`windowed_grep_adjustment`]).
pub fn normalize_read_target(target: &str) -> (String, Vec<crate::adjustment::Adjustment>) {
    use crate::adjustment::Adjustment;
    let mut adjustments = Vec::new();
    let (identity, raw_query) = match target.split_once('?') {
        Some((identity, query)) => (identity.to_string(), Some(query.to_string())),
        None => (target.to_string(), None),
    };
    let mut identity = identity;
    let mut changed = false;

    let mut raw_query = raw_query;
    if let Some(query) = raw_query.as_deref() {
        if parse_query_params(query).is_err_and(|error| error.contains("percent")) {
            let bytes = query.as_bytes();
            let mut fixed = String::with_capacity(query.len() + 4);
            for (index, ch) in query.char_indices() {
                let escape = ch == '%'
                    && bytes.len() > index + 2
                    && bytes[index + 1].is_ascii_hexdigit()
                    && bytes[index + 2].is_ascii_hexdigit();
                if ch == '%' && !escape {
                    fixed.push_str("%25");
                } else {
                    fixed.push(ch);
                }
            }
            adjustments.push(Adjustment::new(
                "?",
                "a `%` not followed by two hex digits",
                "a literal `%`",
                LITERAL_PERCENT,
            ));
            raw_query = Some(fixed);
            changed = true;
        }
    }

    let canonical = identity.starts_with("cairn://");
    if canonical {
        let path = &identity["cairn://".len()..];
        let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        let rebuilt = format!("cairn://{}", segments.join("/"));
        if rebuilt != identity && !segments.is_empty() {
            adjustments.push(Adjustment::new(
                "address",
                format!("`{identity}`"),
                format!("`{rebuilt}`"),
                EMPTY_SEGMENTS,
            ));
            identity = rebuilt;
            changed = true;
        }
        if cairn_uri::parse_uri(&identity).is_none() {
            let segments: Vec<&str> = identity["cairn://".len()..].split('/').collect();
            if let ["p", project, number, exec] = segments.as_slice() {
                if number.parse::<u32>().is_ok() && exec.parse::<u32>().is_ok() {
                    let issue = format!("cairn://p/{project}/{number}/executions/{exec}");
                    if cairn_uri::parse_uri(&issue).is_some() {
                        adjustments.push(Adjustment::new(
                            "address",
                            format!("`{identity}`"),
                            format!("`{issue}`"),
                            EXECUTION_OVERVIEW,
                        ));
                        identity = issue;
                        changed = true;
                    }
                }
            }
        }
        if let Err(cairn_uri::UriRefusal::Unknown(unknown)) = cairn_uri::classify_uri(&identity) {
            if let Some(nearest) = unknown.nearest.as_deref() {
                let candidate =
                    identity.replacen(&unknown.address(), &unknown.address_of(nearest), 1);
                if cairn_uri::parse_uri(&candidate).is_some() {
                    adjustments.push(Adjustment::new(
                        "address",
                        format!("`{}`", unknown.address()),
                        format!("`{}`", unknown.address_of(nearest)),
                        NEAREST_FAMILY,
                    ));
                    identity = candidate;
                    changed = true;
                }
            }
        }
    }

    let mut params = match raw_query.as_deref().map(parse_query_params) {
        Some(Ok(params)) => params,
        Some(Err(_)) => return (target.to_string(), Vec::new()),
        None => Vec::new(),
    };
    let has = |params: &[QueryParam], key: &str| params.iter().any(|p| p.key == key);
    // An alias applies only where it cannot be the target's own key: a file
    // read, or a canonical resource whose contract does not declare it. A
    // home-relative resource is not resolved here, so it is left alone.
    let aliasable = |key: &str| {
        if identity.starts_with("file:") {
            return true;
        }
        canonical
            && cairn_uri::parse_uri(&identity)
                .and_then(|resource| crate::contract::contract_for(resource.kind()))
                .is_some_and(|contract| {
                    !contract
                        .read_projections
                        .iter()
                        .any(|projection| projection.key == key)
                })
    };

    if !has(&params, "grep") && aliasable("pattern") {
        if let Some(param) = params.iter_mut().find(|p| p.key == "pattern") {
            param.key = "grep".to_string();
            adjustments.push(Adjustment::new("?pattern", "`pattern`", "`grep`", ALIAS));
            changed = true;
        }
    }
    if let Some(at) = params
        .iter()
        .position(|p| p.key == "lines")
        .filter(|_| aliasable("lines"))
    {
        let value = params.remove(at).value;
        let range = match value.split_once(['-', ':']) {
            Some((start, end)) => start
                .trim()
                .parse::<usize>()
                .ok()
                .zip(end.trim().parse::<usize>().ok()),
            None => value.trim().parse::<usize>().ok().map(|line| (line, line)),
        };
        match range {
            Some((start, end))
                if start >= 1 && end >= start && !has(&params, "offset") && !has(&params, "limit") =>
            {
                let (offset, limit) = (start - 1, end - start + 1);
                params.push(QueryParam { key: "offset".into(), value: offset.to_string() });
                params.push(QueryParam { key: "limit".into(), value: limit.to_string() });
                adjustments.push(Adjustment::new(
                    "?lines",
                    format!("`lines={value}`"),
                    format!("`offset={offset}&limit={limit}`"),
                    ALIAS,
                ));
            }
            _ => adjustments.push(Adjustment::new(
                "?lines",
                format!("`lines={value}`"),
                "ignored",
                "lines takes A-B (1-based, inclusive) and is ignored beside an explicit offset or limit",
            )),
        }
        changed = true;
    }
    params.retain(|param| {
        if !INTEGER_READ_KEYS.contains(&param.key.as_str()) {
            return true;
        }
        let whole = if param.key == "offset" {
            param.value.parse::<i64>().is_ok()
        } else {
            param.value.parse::<u32>().is_ok()
        };
        if !whole {
            adjustments.push(Adjustment::new(
                format!("?{}", param.key),
                format!("`{}`", param.value),
                "ignored",
                DEFAULT_APPLIES,
            ));
            changed = true;
        }
        whole
    });

    if canonical && has(&params, "search") {
        let segments: Vec<&str> = identity["cairn://".len()..].split('/').collect();
        if let ["p", project, "issues"] = segments.as_slice() {
            let project_uri = format!("cairn://p/{project}");
            let kept: Vec<QueryParam> = params
                .iter()
                .filter(|p| matches!(p.key.as_str(), "search" | "limit" | "offset" | "grep"))
                .cloned()
                .chain(std::iter::once(QueryParam {
                    key: "content_types".into(),
                    value: "issue".into(),
                }))
                .collect();
            adjustments.push(Adjustment::new(
                "address",
                format!("`{identity}?search=`"),
                format!("`{project_uri}?search=...&content_types=issue`"),
                ISSUE_SEARCH,
            ));
            identity = project_uri;
            params = kept;
            changed = true;
        }
    }

    if has(&params, "grep") && canonical {
        if let Some(at) = params.iter().position(|p| p.key == "output_mode") {
            match params[at].value.as_str() {
                "content" | "count" => {}
                "files_with_matches" => {
                    params[at].value = "count".into();
                    adjustments.push(Adjustment::new(
                        "?output_mode",
                        "`files_with_matches`",
                        "`count`",
                        SINGLE_BODY_COUNT,
                    ));
                    changed = true;
                }
                other => {
                    adjustments.push(Adjustment::new(
                        "?output_mode",
                        format!("`{other}`"),
                        "ignored",
                        UNKNOWN_OUTPUT_MODE,
                    ));
                    params.remove(at);
                    changed = true;
                }
            }
        }
    }

    if !changed {
        return (target.to_string(), adjustments);
    }
    let rebuilt = if params.is_empty() {
        identity
    } else {
        format!("{identity}?{}", encode_query_params(&params))
    };
    (rebuilt, adjustments)
}

#[cfg(test)]
mod normalize_read_target_tests {
    use super::*;

    fn normalized(target: &str) -> (String, Vec<String>) {
        let (target, adjustments) = normalize_read_target(target);
        (
            target,
            adjustments.iter().map(ToString::to_string).collect(),
        )
    }

    #[test]
    fn a_well_formed_target_is_returned_byte_for_byte() {
        for target in [
            "file:src/lib.rs?offset=10&limit=5",
            "cairn://p/CAIRN/issues?status=active",
            "cairn://db?sql=SELECT 1 WHERE x LIKE '%a%'",
            "https://example.com/a?b=c",
        ] {
            assert_eq!(
                normalized(target),
                (target.to_string(), Vec::new()),
                "{target}"
            );
        }
    }

    #[test]
    fn aliases_and_bad_integers_are_rewritten_and_named() {
        let (target, said) = normalized("file:a.rs?lines=10-19");
        assert_eq!(target, "file:a.rs?offset=9&limit=10");
        assert!(
            said[0].contains("`lines=10-19` \u{2192} `offset=9&limit=10`"),
            "{said:?}"
        );

        let (target, said) = normalized("file:src?pattern=needle&head_limit=x");
        assert_eq!(target, "file:src?grep=needle");
        assert_eq!(said.len(), 2, "{said:?}");

        // A resource whose own key is `lines` keeps it.
        let blame = "cairn://p/CAIRN/vcs/blame?path=a.rs&lines=3-9";
        assert_eq!(normalized(blame).0, blame);

        // grep beside offset is the reader's to carry out and name.
        let windowed = "file:a.rs?grep=foo&offset=10&limit=40";
        assert_eq!(normalized(windowed), (windowed.to_string(), Vec::new()));
        let params = split_target_query(windowed).unwrap().params;
        assert!(windowed_grep_adjustment_for(&params)
            .unwrap()
            .to_string()
            .contains("grep searched lines 11\u{2013}50"));
        assert_eq!(describe_line_window(-5, Some(3)), "the last 5 lines");
    }

    #[test]
    fn addresses_with_one_meaning_are_followed() {
        assert_eq!(normalized("cairn://p/CAIRN//7/").0, "cairn://p/CAIRN/7");
        assert_eq!(
            normalized("cairn://p/CAIRN/7/1").0,
            "cairn://p/CAIRN/7/executions/1"
        );
        let (target, said) = normalized("cairn://p/CAIRN/issues?search=lockleak&limit=5");
        assert_eq!(
            target,
            "cairn://p/CAIRN?search=lockleak&limit=5&content_types=issue"
        );
        assert!(said[0].contains("content_types=issue"), "{said:?}");
        let (target, said) = normalized("cairn://p/CAIRN?search=100%done");
        let reparsed = split_target_query(&target).unwrap();
        assert_eq!(reparsed.params[0].value, "100%done");
        assert!(said[0].contains("literal `%`"), "{said:?}");
    }

    #[test]
    fn a_single_body_grep_counts_for_files_with_matches() {
        let (target, said) = normalized("cairn://p/CAIRN/7?grep=x&output_mode=files_with_matches");
        assert_eq!(target, "cairn://p/CAIRN/7?grep=x&output_mode=count");
        assert_eq!(said.len(), 1);
        let (target, _) = normalized("cairn://p/CAIRN/7?grep=x&output_mode=lines");
        assert_eq!(target, "cairn://p/CAIRN/7?grep=x");
        // A tree keeps its modes.
        let tree = "file:src?grep=x&output_mode=files_with_matches";
        assert_eq!(normalized(tree).0, tree);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_target_query_without_query() {
        let split = split_target_query("src/lib.rs").unwrap();
        assert_eq!(split.identity, "src/lib.rs");
        assert_eq!(split.raw_query, None);
        assert!(split.params.is_empty());
    }

    #[test]
    fn split_target_query_decodes_params() {
        // `+` is literal now (not form-decoded to a space); a literal space rides
        // through unchanged. `&limit=` still separates because `limit` is a known key.
        let split = split_target_query("cairn://p/CAIRN?search=memory leak&limit=5").unwrap();
        assert_eq!(split.identity, "cairn://p/CAIRN");
        assert_eq!(
            split.raw_query.as_deref(),
            Some("search=memory leak&limit=5")
        );
        assert_eq!(
            split.params,
            vec![
                QueryParam {
                    key: "search".to_string(),
                    value: "memory leak".to_string(),
                },
                QueryParam {
                    key: "limit".to_string(),
                    value: "5".to_string(),
                },
            ]
        );
    }

    #[test]
    fn literal_ampersand_in_value_stays_whole() {
        // `&mut` and `&-C=` differ: `mut` is not a known key (literal), `-C` is.
        let split = split_target_query("file:lib.rs?grep=&mut&-C=2").unwrap();
        assert_eq!(
            split.params,
            vec![
                QueryParam {
                    key: "grep".to_string(),
                    value: "&mut".to_string(),
                },
                QueryParam {
                    key: "-C".to_string(),
                    value: "2".to_string(),
                },
            ]
        );
    }

    #[test]
    fn bare_known_key_splits_as_empty_value() {
        let split = split_target_query("file:lib.rs?grep=skill&-i&-C=3").unwrap();
        assert_eq!(
            split.params,
            vec![
                QueryParam {
                    key: "grep".to_string(),
                    value: "skill".to_string(),
                },
                QueryParam {
                    key: "-i".to_string(),
                    value: "".to_string(),
                },
                QueryParam {
                    key: "-C".to_string(),
                    value: "3".to_string(),
                },
            ]
        );
    }

    #[test]
    fn double_ampersand_and_amp_str_are_literal() {
        // Neither an empty token (`&&`) nor `str` is a known key, so both `&`s
        // stay inside the grep value.
        let split = split_target_query("file:lib.rs?grep=a&&b&str").unwrap();
        assert_eq!(
            split.params,
            vec![QueryParam {
                key: "grep".to_string(),
                value: "a&&b&str".to_string(),
            }]
        );
    }

    #[test]
    fn literal_plus_is_preserved() {
        // A regex `\d+` must survive intact rather than becoming `\d ` (space).
        let split = split_target_query("file:lib.rs?grep=\\d+&output_mode=count").unwrap();
        assert_eq!(
            split.params,
            vec![
                QueryParam {
                    key: "grep".to_string(),
                    value: "\\d+".to_string(),
                },
                QueryParam {
                    key: "output_mode".to_string(),
                    value: "count".to_string(),
                },
            ]
        );
    }

    #[test]
    fn percent_escaped_ampersand_before_known_key_is_literal() {
        // `%26` is the escape for a literal `&` immediately preceding a key token.
        let split = split_target_query("file:lib.rs?grep=a%26limit=5").unwrap();
        assert_eq!(
            split.params,
            vec![QueryParam {
                key: "grep".to_string(),
                value: "a&limit=5".to_string(),
            }]
        );
    }

    #[test]
    fn encode_decode_round_trip_for_reserved_bytes() {
        // Values containing `&`, `+`, and a space must re-parse identically after
        // a canonical re-encode (every reserved byte percent-encodes).
        let params = vec![QueryParam {
            key: "grep".to_string(),
            value: "a & b + c d".to_string(),
        }];
        let encoded = encode_query_params(&params);
        let reparsed = parse_query_params(&encoded).unwrap();
        assert_eq!(reparsed, params);
    }

    #[test]
    fn repeated_where_keys_split_and_survive_in_order() {
        let split = split_target_query(
            "cairn:~/db/attempts?where=problem=two-sum&where=lang=rust&order=-created_at&limit=5",
        )
        .unwrap();
        let pairs: Vec<(&str, &str)> = split
            .params
            .iter()
            .map(|p| (p.key.as_str(), p.value.as_str()))
            .collect();
        assert_eq!(
            pairs,
            [
                ("where", "problem=two-sum"),
                ("where", "lang=rust"),
                ("order", "-created_at"),
                ("limit", "5"),
            ]
        );
    }

    #[test]
    fn raw_value_keys_skip_percent_decoding() {
        // A SQL LIKE wildcard carries a literal `%` that is NOT a valid percent
        // escape. For `sql` (a raw-value key) it rides through verbatim rather
        // than failing with "Invalid percent escape", and `&limit=` still splits.
        let split =
            split_target_query("cairn://db?sql=SELECT * FROM issues WHERE t LIKE '%bug%'&limit=5")
                .unwrap();
        assert_eq!(
            split.params,
            vec![
                QueryParam {
                    key: "sql".to_string(),
                    value: "SELECT * FROM issues WHERE t LIKE '%bug%'".to_string(),
                },
                QueryParam {
                    key: "limit".to_string(),
                    value: "5".to_string(),
                },
            ]
        );

        // Web search `q` is a raw-value key too: `100%` no longer breaks parsing.
        let split = split_target_query("cairn://websearch?q=100% uptime claims").unwrap();
        assert_eq!(
            split.params,
            vec![QueryParam {
                key: "q".to_string(),
                value: "100% uptime claims".to_string(),
            }]
        );
    }

    #[test]
    fn non_raw_value_keys_still_reject_bad_percent_escapes() {
        // Only sql/q are raw; a stray `%` in an ordinary value (grep) still fails
        // fast rather than corrupting the pattern.
        assert!(split_target_query("file:lib.rs?grep=100%25done")
            .unwrap()
            .params
            .iter()
            .any(|p| p.key == "grep" && p.value == "100%done"));
        assert!(split_target_query("file:lib.rs?grep=100%done").is_err());
    }

    #[test]
    fn encode_query_params_preserves_raw_values_for_parser_symmetry() {
        let params = vec![
            QueryParam {
                key: "sql".to_string(),
                value: "SELECT * FROM issues WHERE title LIKE '%bug%'".to_string(),
            },
            QueryParam {
                key: "limit".to_string(),
                value: "5".to_string(),
            },
        ];
        let encoded = encode_query_params(&params);
        assert_eq!(parse_query_params(&encoded).unwrap(), params);

        let websearch = vec![QueryParam {
            key: "q".to_string(),
            value: "100% uptime claims".to_string(),
        }];
        let encoded = encode_query_params(&websearch);
        assert_eq!(parse_query_params(&encoded).unwrap(), websearch);
    }

    fn pairs(target: &str) -> Vec<(String, String)> {
        split_target_query(target)
            .unwrap_or_else(|error| panic!("{target}: {error}"))
            .params
            .into_iter()
            .map(|param| (param.key, param.value))
            .collect()
    }

    fn owned(expected: &[(&str, &str)]) -> Vec<(String, String)> {
        expected
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    /// A concrete target for a contract's URI template: every `{placeholder}`
    /// becomes `x`, so the grammar sees the resource's real path shape.
    fn instantiate(template: &str) -> String {
        let mut out = String::new();
        let mut in_placeholder = false;
        for c in template.split('?').next().unwrap_or(template).chars() {
            match c {
                '{' => in_placeholder = true,
                '}' => {
                    in_placeholder = false;
                    out.push('x');
                }
                _ if !in_placeholder => out.push(c),
                _ => {}
            }
        }
        out
    }

    fn neighbour(key: &str) -> &'static str {
        if key == "limit" {
            "offset"
        } else {
            "limit"
        }
    }

    #[test]
    fn every_contract_projection_key_splits_when_not_leading() {
        for contract in RESOURCE_CONTRACTS {
            let base = instantiate(contract.uri_template);
            for projection in contract.read_projections {
                let key = projection.key;
                let other = neighbour(key);
                assert_eq!(
                    pairs(&format!("{base}?{other}=a&{key}=b")),
                    owned(&[(other, "a"), (key, "b")]),
                    "{:?} declares `{key}`, which must split after another param",
                    contract.kind
                );
            }
        }
    }

    #[test]
    fn static_keys_are_a_true_remainder() {
        for key in STATIC_QUERY_KEYS {
            let owner = RESOURCE_CONTRACTS.iter().find(|contract| {
                contract
                    .read_projections
                    .iter()
                    .any(|projection| projection.key == *key)
            });
            assert!(
                owner.is_none(),
                "`{key}` is declared by the {:?} contract; drop it from STATIC_QUERY_KEYS",
                owner.map(|contract| contract.kind)
            );
        }
    }

    #[test]
    fn split_keys_are_plain_tokens() {
        let plain = |key: &str| {
            !key.is_empty()
                && key
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
        };
        let contract_keys = RESOURCE_CONTRACTS
            .iter()
            .flat_map(|contract| contract.read_projections)
            .map(|projection| projection.key);
        for key in STATIC_QUERY_KEYS.iter().copied().chain(contract_keys) {
            assert!(
                plain(key),
                "split key `{key}` must be [A-Za-z0-9_-]+ or it breaks the tokenizer"
            );
        }
        for key in RAW_VALUE_KEYS {
            assert!(is_query_key(key), "raw-value key `{key}` must also split");
        }
    }

    /// Several contract keys are everyday identifiers (`new`, `state`, `table`,
    /// `match`, `diff`, `process`). A token after `&` is a key only when the key
    /// is followed by `=`, `&`, or the end of the query, so code-shaped text
    /// that merely starts with one stays inside the grep value.
    #[test]
    fn code_shaped_ampersands_do_not_split() {
        for pattern in [
            "&new(",
            "Foo::new(&state.x)",
            "(&table)",
            "&match_arm",
            "&diff[0]",
            "&process_id",
        ] {
            assert_eq!(
                pairs(&format!("file:src/lib.rs?grep={pattern}")),
                owned(&[("grep", pattern)]),
                "`{pattern}` must stay one grep value"
            );
        }
    }

    /// The one ambiguous shape: a key name ending the query. It splits as a
    /// bare flag, which the file target then rejects by name (`%26full` keeps
    /// it literal).
    #[test]
    fn a_trailing_bare_key_splits_as_a_flag() {
        assert_eq!(
            pairs("file:src/lib.rs?grep=x&full"),
            owned(&[("grep", "x"), ("full", "")])
        );
    }
}
