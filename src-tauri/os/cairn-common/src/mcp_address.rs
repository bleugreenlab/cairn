use crate::query::{QueryParam, SplitTargetQuery, GREP_MODIFIER_KEYS};

const GATEWAY: &str = "cairn://mcp/";

const BODY_MODIFIER_KEYS: &[&str] = &["grep", "offset", "limit", "char_offset", "affordance"];

fn is_modifier(key: &str) -> bool {
    BODY_MODIFIER_KEYS.contains(&key) || GREP_MODIFIER_KEYS.contains(&key)
}

fn raw_key(segment: &str) -> &str {
    segment.split_once('=').map_or(segment, |(key, _)| key)
}

pub fn resource_tail(target: &str) -> Option<&str> {
    let (server, tail) = target.strip_prefix(GATEWAY)?.split_once('/')?;
    (!server.is_empty() && !server.contains('?') && !tail.is_empty()).then_some(tail)
}

fn split_fragment(uri: &str) -> (&str, &str) {
    uri.split_at(uri.find('#').unwrap_or(uri.len()))
}

pub(crate) fn join(identity: &str, query: &str) -> Option<String> {
    resource_tail(identity)?;
    let (base, fragment) = split_fragment(identity);
    let separator = if base.contains('?') { '&' } else { '?' };
    Some(format!("{base}{separator}{query}{fragment}"))
}

pub(crate) fn split(target: &str) -> Option<Result<SplitTargetQuery, String>> {
    resource_tail(target)?;
    let whole = || SplitTargetQuery {
        identity: target.to_string(),
        raw_query: None,
        params: Vec::new(),
    };
    let (base, fragment) = split_fragment(target);
    let Some((path, query)) = base.split_once('?') else {
        return Some(Ok(whole()));
    };
    let greps = query.split('&').any(|segment| raw_key(segment) == "grep");
    let (own, external): (Vec<&str>, Vec<&str>) = query.split('&').partition(|segment| {
        let key = raw_key(segment);
        BODY_MODIFIER_KEYS.contains(&key) || (greps && GREP_MODIFIER_KEYS.contains(&key))
    });
    if own.is_empty() {
        return Some(Ok(whole()));
    }
    let params = own
        .iter()
        .map(|segment| {
            let (key, value) = segment.split_once('=').unwrap_or((segment, ""));
            let value = cairn_uri::percent::decode_component(
                &crate::query::escape_malformed_percents(value),
            )?;
            Ok(QueryParam {
                key: key.to_string(),
                value,
            })
        })
        .collect::<Result<Vec<_>, String>>();
    Some(params.map(|params| SplitTargetQuery {
        identity: if external.is_empty() {
            format!("{path}{fragment}")
        } else {
            format!("{path}?{}{fragment}", external.join("&"))
        },
        raw_query: Some(own.join("&")),
        params,
    }))
}

fn has_scheme(tail: &str) -> bool {
    tail.find([':', '/', '?', '#']).is_some_and(|at| {
        tail[at..].starts_with(':')
            && tail.starts_with(|c: char| c.is_ascii_alphabetic())
            && tail[..at]
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    })
}

fn map_query_keys(uri: &str, rename: impl Fn(&str) -> Option<String>) -> String {
    let (base, fragment) = split_fragment(uri);
    let Some((path, query)) = base.split_once('?') else {
        return uri.to_string();
    };
    let query = query
        .split('&')
        .map(|segment| {
            let key = raw_key(segment);
            rename(key).map_or_else(
                || segment.to_string(),
                |renamed| format!("{renamed}{}", &segment[key.len()..]),
            )
        })
        .collect::<Vec<_>>()
        .join("&");
    format!("{path}?{query}{fragment}")
}

fn names_modifier_once_decoded(key: &str) -> bool {
    let mut key = key.to_string();
    loop {
        if is_modifier(&key) {
            return true;
        }
        match cairn_uri::percent::decode_component(&key) {
            Ok(decoded) if decoded != key => key = decoded,
            _ => return false,
        }
    }
}

fn escape_modifier_key(key: &str) -> Option<String> {
    names_modifier_once_decoded(key).then(|| format!("%{:02X}{}", key.as_bytes()[0], &key[1..]))
}

fn unescape_modifier_key(key: &str) -> Option<String> {
    let first = cairn_uri::percent::decode_component(key.get(..3)?).ok()?;
    let unescaped = format!("{first}{}", &key[3..]);
    (key.starts_with('%') && names_modifier_once_decoded(&unescaped)).then_some(unescaped)
}

pub fn external_uri(server: &str, tail: &str) -> String {
    let restored = map_query_keys(tail, unescape_modifier_key);
    if has_scheme(tail) {
        restored
    } else {
        format!("{server}://{restored}")
    }
}

fn round_trips(server: &str, tail: &str, uri: &str) -> bool {
    let address = format!("{GATEWAY}{server}/{tail}");
    external_uri(server, tail) == uri
        && matches!(split(&address), Some(Ok(split)) if split.identity == address)
}

fn is_printable(uri: &str) -> bool {
    !uri.chars().any(|c| c.is_whitespace() || is_unshowable(c))
}

pub fn is_unshowable(c: char) -> bool {
    c.is_control()
        || matches!(c, '\u{200E}' | '\u{200F}' | '\u{061C}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}')
}

pub fn single_line(text: &str) -> String {
    text.chars()
        .map(|c| if is_unshowable(c) { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn without_server_scheme<'a>(server: &str, uri: &'a str) -> Option<&'a str> {
    uri.strip_prefix(server)?
        .strip_prefix("://")
        .filter(|rest| !rest.starts_with('/'))
}

fn exact_address(server: &str, short: Option<&str>, full: &str, uri: &str) -> Option<String> {
    let tail = short
        .into_iter()
        .chain([full])
        .find(|tail| round_trips(server, tail, uri))?;
    Some(format!("{GATEWAY}{server}/{tail}"))
}

pub fn read_address(server: &str, uri: &str) -> Option<String> {
    if !is_printable(uri) {
        return None;
    }
    let escaped = map_query_keys(uri, escape_modifier_key);
    exact_address(
        server,
        without_server_scheme(server, &escaped),
        &escaped,
        uri,
    )
}

fn first_segment_is_literal(template: &str) -> bool {
    match template.find(['{', '/', '?', '#']) {
        Some(0) => false,
        Some(at) => {
            !template[at..].starts_with('{') || template[at + 1..].starts_with(['/', '?', '#'])
        }
        None => true,
    }
}

pub fn template_read_address(server: &str, template: &str) -> Option<String> {
    if !is_printable(template) {
        return None;
    }
    let escaped = map_query_keys(template, escape_modifier_key);
    if template.starts_with('{') {
        return Some(format!("{GATEWAY}{server}/{escaped}"));
    }
    let short =
        without_server_scheme(server, &escaped).filter(|rest| first_segment_is_literal(rest));
    exact_address(server, short, &escaped, template)
}

pub fn template_names_modifier(template: &str) -> bool {
    template.split('{').skip(1).any(|rest| {
        rest.split('}')
            .next()
            .and_then(|expression| expression.strip_prefix(['?', '&']))
            .is_some_and(|names| {
                names
                    .split(',')
                    .any(|name| is_modifier(name.split([':', '*']).next().unwrap_or(name)))
            })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::{join_target_query, normalize_read_target, split_target_query};

    fn sent(address: &str) -> (String, Vec<(String, String)>) {
        let (normalized, adjustments) = normalize_read_target(address).unwrap();
        assert_eq!(normalized, address);
        assert!(adjustments.is_empty());
        let split = split_target_query(address).unwrap();
        let server = split.identity[GATEWAY.len()..].split('/').next().unwrap();
        (
            external_uri(server, resource_tail(&split.identity).unwrap()),
            split
                .params
                .into_iter()
                .map(|param| (param.key, param.value))
                .collect(),
        )
    }

    #[test]
    fn a_tail_names_its_servers_scheme_only_when_it_has_none() {
        for (tail, uri) in [
            (
                "issues?team=ENG&state=open",
                "linear://issues?team=ENG&state=open",
            ),
            ("issue/ENG:123", "linear://issue/ENG:123"),
            ("issues?filter=a:b", "linear://issues?filter=a:b"),
            ("linear://issues", "linear://issues"),
            ("linear:///x//y", "linear:///x//y"),
            ("https://x.example/a//b", "https://x.example/a//b"),
            ("file:///a", "file:///a"),
            ("urn:a:b", "urn:a:b"),
            ("1a:b", "linear://1a:b"),
        ] {
            assert_eq!(
                sent(&format!("{GATEWAY}linear/{tail}")),
                (uri.to_string(), vec![]),
                "{tail}"
            );
        }
    }

    #[test]
    fn only_read_modifiers_leave_the_external_query() {
        for (query, external, own) in [
            (
                "team=ENG&state=open&grep=a%20b&offset=-3",
                "?team=ENG&state=open",
                vec![("grep", "a b"), ("offset", "-3")],
            ),
            (
                "limit=5&q=a%2Fb+c&q=%zz",
                "?q=a%2Fb+c&q=%zz",
                vec![("limit", "5")],
            ),
            (
                "grep=100%&-i&context=2&x",
                "?x",
                vec![("grep", "100%"), ("-i", ""), ("context", "2")],
            ),
            (
                "context=2&exclude=x&status&format=json",
                "?context=2&exclude=x&status&format=json",
                vec![],
            ),
            ("%6Cimit=10&limit=2", "?limit=10", vec![("limit", "2")]),
            ("grep=x", "", vec![("grep", "x")]),
            (
                "a=1&limit=2#s?limit=10&grep=x",
                "?a=1#s?limit=10&grep=x",
                vec![("limit", "2")],
            ),
            ("limit=2#s", "#s", vec![("limit", "2")]),
            ("l%69mit=1&%256cimit=2", "?l%69mit=1&%6cimit=2", vec![]),
            ("", "?", vec![]),
        ] {
            for form in ["linear://issues", "issues"] {
                let own: Vec<_> = own
                    .iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect();
                assert_eq!(
                    sent(&format!("{GATEWAY}linear/{form}?{query}")),
                    (format!("linear://issues{external}"), own),
                    "{form}?{query}"
                );
            }
        }
    }

    #[test]
    fn rejoining_a_split_address_splits_the_same_way() {
        for address in [
            "cairn://mcp/linear/issues?team=ENG&grep=x",
            "cairn://mcp/linear/issues?grep=x",
            "cairn://mcp/linear/issues?%6Cimit=1&limit=2",
            "cairn://mcp/linear/issues?a=1&limit=2#s?limit=10",
            "cairn://mcp/linear/issues?limit=2#s",
            "cairn://mcp/linear?grep=a/b",
            "cairn://mcp?grep=x",
        ] {
            let split = split_target_query(address).unwrap();
            let joined = join_target_query(&split.identity, split.raw_query.as_deref().unwrap());
            assert_eq!(joined, address);
            assert_eq!(split_target_query(&joined).unwrap(), split);
        }
    }

    #[test]
    fn a_printed_address_always_sends_the_advertised_uri() {
        for (uri, tail) in [
            ("linear://issue/ENG:1", "issue/ENG:1"),
            ("linear://issues?limit=5&a=b", "issues?%6Cimit=5&a=b"),
            ("linear://issues#s?limit=10", "issues#s?limit=10"),
            (
                "linear://issues?limit=1#s&limit=2",
                "issues?%6Cimit=1#s&limit=2",
            ),
            ("linear://issues?%6cimit=10", "issues?%256cimit=10"),
            ("linear://issues?%6Cimit=10", "issues?%256Cimit=10"),
            ("linear://issues?%256Cimit=10", "issues?%25256Cimit=10"),
            ("linear://issues?l%69mit=10", "issues?%6C%69mit=10"),
            ("linear://ENG:123", "linear://ENG:123"),
            ("linear:///x", "linear:///x"),
            ("linear://", "linear://"),
            ("Linear://x", "Linear://x"),
            ("linear:x", "linear:x"),
            ("https://x.example/?grep=1", "https://x.example/?%67rep=1"),
        ] {
            let address = read_address("linear", uri).unwrap();
            assert_eq!(address, format!("{GATEWAY}linear/{tail}"));
            assert_eq!(sent(&address), (uri.to_string(), vec![]));
        }
        for uri in [
            "docs/readme",
            "linear://a b",
            "linear://a\nread: x",
            "linear://a\u{202E}b",
            "",
        ] {
            assert_eq!(read_address("linear", uri), None, "{uri:?}");
        }
    }

    #[test]
    fn a_template_drops_its_scheme_only_when_no_value_can_supply_one() {
        for (template, tail) in [
            ("linear://issue/{id}", Some("issue/{id}")),
            ("linear://issues{?team,state}", Some("issues{?team,state}")),
            ("linear://issues?limit={n}", Some("issues?%6Cimit={n}")),
            ("linear://{id}", Some("linear://{id}")),
            ("linear://team-{id}/x", Some("linear://team-{id}/x")),
            ("https://x.example/{id}", Some("https://x.example/{id}")),
            ("{+url}", Some("{+url}")),
            ("docs/{id}", None),
            ("linear://x/{id}\n", None),
        ] {
            assert_eq!(
                template_read_address("linear", template),
                tail.map(|tail| format!("{GATEWAY}linear/{tail}")),
                "{template:?}"
            );
        }
        assert!(template_names_modifier("linear://issues{?team,limit}"));
        assert!(!template_names_modifier("linear://issues/{limit}{?team}"));
    }
}
