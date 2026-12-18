//! The `direct:` attention push key: the one definition both the push queue
//! and the operator-input ledger read.
//!
//! A direct push is keyed by the carrier message it delivers. When it carries a
//! person's thread message, the key also names that message, under one of two
//! markers: an operator trigger, which makes the carrying turn the operator's
//! (a user event, goal reactivation, an operator launch), or a plain input,
//! which is a person's words nobody verified and changes none of that. Either
//! one lets the ledger record the message once a turn carries it, and lets the
//! later-input check see it while it waits.

pub const OPERATOR_MESSAGE_KEY_MARKER: &str = ":operator_message:";
pub const INPUT_MESSAGE_KEY_MARKER: &str = ":input_message:";

const PREFIX: &str = "direct:";

/// The thread message a direct push carries, and whose words they are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DirectTrigger<'a> {
    /// The operator's own word: the carrying turn is the operator's.
    Operator(&'a str),
    /// A person's word nobody verified: ordered like operator input, never
    /// counted as the operator's.
    Input(&'a str),
}

pub fn direct_push_key(message_id: &str, trigger: Option<DirectTrigger<'_>>) -> String {
    match trigger {
        Some(DirectTrigger::Operator(id)) => {
            format!("{PREFIX}{message_id}{OPERATOR_MESSAGE_KEY_MARKER}{id}")
        }
        Some(DirectTrigger::Input(id)) => {
            format!("{PREFIX}{message_id}{INPUT_MESSAGE_KEY_MARKER}{id}")
        }
        None => format!("{PREFIX}{message_id}"),
    }
}

/// Split a direct key into its carrier message and the thread message it
/// names, if any.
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
    Some((rest, None))
}

/// The carrier message a direct push delivers, under either marker.
pub fn direct_message_id_from_key(key: &str) -> Option<&str> {
    parse(key).map(|(carrier, _)| carrier)
}

/// The operator's message a push carries: only the operator marker counts.
pub fn operator_message_id_from_key(key: &str) -> Option<&str> {
    match parse(key)?.1? {
        DirectTrigger::Operator(id) => Some(id),
        DirectTrigger::Input(_) => None,
    }
}

/// The person's thread message a push carries, verified or not.
pub fn input_message_id_from_key(key: &str) -> Option<&str> {
    match parse(key)?.1? {
        DirectTrigger::Operator(id) | DirectTrigger::Input(id) => Some(id),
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
