pub const KIND: &str = "operator";

const BINDING_PREFIX: &str = "operator:";

pub fn binding_ref(message_id: &str) -> String {
    format!("{BINDING_PREFIX}{message_id}")
}

pub fn message_id(binding_ref: &str) -> Option<&str> {
    binding_ref
        .strip_prefix(BINDING_PREFIX)
        .filter(|id| !id.is_empty())
}

pub fn render(content: &str, default: Option<&str>) -> String {
    match default {
        Some(default) => format!("{content}\n\nIf I don't hear back: {default}"),
        None => content.to_string(),
    }
}

pub fn submit(provider_id: &str, intent_id: &str) {
    super::submit_agent_message(provider_id, intent_id);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binding_ref_round_trips_the_message_id() {
        assert_eq!(message_id(&binding_ref("m-1")), Some("m-1"));
        assert_eq!(message_id("operator:"), None);
        assert_eq!(message_id("message:x:cairn://p/a/b"), None);
    }

    #[test]
    fn the_default_follows_the_claim() {
        assert_eq!(render("Ship it?", None), "Ship it?");
        assert_eq!(
            render("Ship it?", Some("I ship Friday")),
            "Ship it?\n\nIf I don't hear back: I ship Friday"
        );
    }
}
