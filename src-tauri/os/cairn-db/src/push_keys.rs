pub const OPERATOR_MESSAGE_KEY_MARKER: &str = ":operator_message:";
pub const INPUT_MESSAGE_KEY_MARKER: &str = ":input_message:";

const REPORTER_KEY_MARKER: &str = ":reporter:";
const PREFIX: &str = "direct:";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DirectTrigger<'a> {
    Operator(&'a str),
    Input(&'a str),
    Reporter(&'a str),
}

pub fn direct_push_key(message_id: &str, trigger: Option<DirectTrigger<'_>>) -> String {
    match trigger {
        Some(DirectTrigger::Operator(id)) => {
            format!("{PREFIX}{message_id}{OPERATOR_MESSAGE_KEY_MARKER}{id}")
        }
        Some(DirectTrigger::Input(id)) => {
            format!("{PREFIX}{message_id}{INPUT_MESSAGE_KEY_MARKER}{id}")
        }
        Some(DirectTrigger::Reporter(uri)) => {
            format!("{PREFIX}{message_id}{REPORTER_KEY_MARKER}{uri}")
        }
        None => format!("{PREFIX}{message_id}"),
    }
}

fn parse(key: &str) -> Option<(&str, Option<DirectTrigger<'_>>)> {
    let rest = key.strip_prefix(PREFIX)?;
    fn named(id: &str) -> Option<&str> {
        (!id.is_empty()).then_some(id)
    }
    if let Some((carrier, id)) = rest.split_once(OPERATOR_MESSAGE_KEY_MARKER) {
        return Some((carrier, named(id).map(DirectTrigger::Operator)));
    }
    if let Some((carrier, id)) = rest.split_once(INPUT_MESSAGE_KEY_MARKER) {
        return Some((carrier, named(id).map(DirectTrigger::Input)));
    }
    if let Some((carrier, uri)) = rest.split_once(REPORTER_KEY_MARKER) {
        return Some((carrier, named(uri).map(DirectTrigger::Reporter)));
    }
    Some((rest, None))
}

pub fn direct_message_id_from_key(key: &str) -> Option<&str> {
    parse(key).map(|(carrier, _)| carrier)
}

pub fn operator_message_id_from_key(key: &str) -> Option<&str> {
    match parse(key)?.1? {
        DirectTrigger::Operator(id) => Some(id),
        DirectTrigger::Input(_) | DirectTrigger::Reporter(_) => None,
    }
}

pub fn input_message_id_from_key(key: &str) -> Option<&str> {
    match parse(key)?.1? {
        DirectTrigger::Operator(id) | DirectTrigger::Input(id) => Some(id),
        DirectTrigger::Reporter(_) => None,
    }
}

pub fn reporter_uri_from_key(key: &str) -> Option<&str> {
    match parse(key)?.1? {
        DirectTrigger::Reporter(uri) => Some(uri),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_markers_keep_the_carrier_and_only_the_operator_marker_is_the_operators() {
        let operator = direct_push_key("carrier", Some(DirectTrigger::Operator("m-op")));
        let input = direct_push_key("carrier", Some(DirectTrigger::Input("m-in")));
        let plain = direct_push_key("carrier", None);
        for key in [&operator, &input, &plain] {
            assert_eq!(direct_message_id_from_key(key), Some("carrier"), "{key}");
        }
        assert_eq!(operator_message_id_from_key(&operator), Some("m-op"));
        assert_eq!(operator_message_id_from_key(&input), None);
        assert_eq!(operator_message_id_from_key(&plain), None);
        assert_eq!(input_message_id_from_key(&operator), Some("m-op"));
        assert_eq!(input_message_id_from_key(&input), Some("m-in"));
        assert_eq!(input_message_id_from_key(&plain), None);
        assert_eq!(input_message_id_from_key("terminal:carrier"), None);
    }
}
