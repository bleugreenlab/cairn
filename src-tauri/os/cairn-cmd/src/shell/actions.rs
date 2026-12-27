use cairn_common::read::{ActionSpec, AffordanceSpec, KeyInfo};
use serde_json::{Map, Value};

pub(crate) fn verb_slug(label: &str) -> String {
    label
        .split_whitespace()
        .map(|word| {
            word.chars()
                .filter(|c| c.is_alphanumeric())
                .flat_map(char::to_lowercase)
                .collect::<String>()
        })
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join("-")
}

fn alias_words(label: &str) -> Vec<String> {
    label
        .split_whitespace()
        .map(|word| {
            word.chars()
                .filter(|c| c.is_alphanumeric())
                .flat_map(char::to_lowercase)
                .collect::<String>()
        })
        .filter(|word| word.chars().count() >= 3)
        .collect()
}

pub(crate) fn verbs(spec: &AffordanceSpec) -> Vec<String> {
    spec.actions.iter().map(|a| verb_slug(&a.label)).collect()
}

pub(crate) fn shorthand(
    spec: &AffordanceSpec,
    action: &ActionSpec,
    builtins: &[&str],
) -> Option<String> {
    let slug = verb_slug(&action.label);
    alias_words(&action.label).into_iter().find(|alias| {
        *alias != slug
            && !builtins.contains(&alias.as_str())
            && spec
                .actions
                .iter()
                .filter(|candidate| alias_words(&candidate.label).contains(alias))
                .count()
                == 1
    })
}

pub(crate) fn resolve_verb<'a>(
    spec: &'a AffordanceSpec,
    verb: &str,
) -> Result<&'a ActionSpec, String> {
    let verb = verb.trim().to_lowercase();
    if let Some(action) = spec
        .actions
        .iter()
        .find(|action| verb_slug(&action.label) == verb)
    {
        return Ok(action);
    }

    let matched: Vec<&ActionSpec> = spec
        .actions
        .iter()
        .filter(|action| alias_words(&action.label).contains(&verb))
        .collect();
    match matched.len() {
        1 => Ok(matched[0]),
        0 => Err(format!(
            "no action `{verb}` here. {}",
            available(spec, "this resource advertises")
        )),
        _ => Err(format!(
            "`{verb}` is ambiguous here: {}",
            matched
                .iter()
                .map(|action| format!(":{}", verb_slug(&action.label)))
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

fn available(spec: &AffordanceSpec, lead: &str) -> String {
    if spec.actions.is_empty() {
        format!("{lead} no actions")
    } else {
        format!(
            "{lead}: {}",
            verbs(spec)
                .iter()
                .map(|verb| format!(":{verb}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

fn canonical_key<'a>(action: &'a ActionSpec, candidate: &str) -> Option<&'a str> {
    action
        .required
        .iter()
        .chain(action.optional.iter())
        .find(|key| key.key == candidate || key.aliases.iter().any(|alias| alias == candidate))
        .map(|key| key.key.as_str())
}

fn key_info<'a>(action: &'a ActionSpec, key: &str) -> Option<&'a KeyInfo> {
    action
        .required
        .iter()
        .chain(action.optional.iter())
        .find(|info| info.key == key)
}

fn split_key<'a>(action: &'a ActionSpec, word: &'a str) -> Option<(&'a str, &'a str)> {
    let (head, value) = word.split_once('=')?;
    canonical_key(action, head).map(|key| (key, value))
}

fn is_keyed(action: &ActionSpec, args: &str) -> bool {
    args.split_whitespace()
        .any(|word| split_key(action, word).is_some())
}

pub(crate) fn build_payload(action: &ActionSpec, args: &str) -> Result<Value, String> {
    let args = args.trim();
    let mut payload = Map::new();

    if args.is_empty() {
        if !action.required.is_empty() {
            return Err(format!(
                "`{}` needs {}",
                verb_slug(&action.label),
                key_list(&action.required)
            ));
        }
        return Ok(Value::Object(payload));
    }

    if !is_keyed(action, args) {
        return match action.required.as_slice() {
            [only] => {
                payload.insert(only.key.clone(), coerce(&only.ty, args));
                Ok(Value::Object(payload))
            }
            _ => Err(format!(
                "`{}` takes {}; write them as key=value (quote values containing spaces)",
                verb_slug(&action.label),
                key_list(&action.required)
            )),
        };
    }

    for token in &tokenize(args)? {
        let Some((key, value)) = split_key(action, token) else {
            return Err(format!(
                "expected key=value, got `{token}`. `{}` accepts {}",
                verb_slug(&action.label),
                key_list_all(action)
            ));
        };
        let ty = key_info(action, key)
            .map(|info| info.ty.clone())
            .unwrap_or_else(|| "str".to_string());
        payload.insert(key.to_string(), coerce(&ty, value));
    }
    Ok(Value::Object(payload))
}

fn key_list(keys: &[KeyInfo]) -> String {
    if keys.is_empty() {
        return "no keys".to_string();
    }
    keys.iter()
        .map(|key| format!("{}({})", key.key, key.ty))
        .collect::<Vec<_>>()
        .join(", ")
}

fn key_list_all(action: &ActionSpec) -> String {
    let all: Vec<KeyInfo> = action
        .required
        .iter()
        .chain(action.optional.iter())
        .cloned()
        .collect();
    key_list(&all)
}

fn coerce(ty: &str, value: &str) -> Value {
    let trimmed = value.trim();
    match ty {
        "bool" => match trimmed {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            other => Value::String(other.to_string()),
        },
        "int" => trimmed
            .parse::<i64>()
            .map(Value::from)
            .unwrap_or_else(|_| Value::String(trimmed.to_string())),
        "float" => trimmed
            .parse::<f64>()
            .map(Value::from)
            .unwrap_or_else(|_| Value::String(trimmed.to_string())),
        "array" => {
            if trimmed.is_empty() {
                return Value::Array(Vec::new());
            }
            if trimmed.starts_with('[') {
                if let Ok(value @ Value::Array(_)) = serde_json::from_str::<Value>(trimmed) {
                    return value;
                }
            }
            Value::Array(
                trimmed
                    .split(',')
                    .map(|part| Value::String(part.trim().to_string()))
                    .collect(),
            )
        }
        "object" => {
            serde_json::from_str(trimmed).unwrap_or_else(|_| Value::String(trimmed.to_string()))
        }
        "any JSON value" => {
            serde_json::from_str(trimmed).unwrap_or_else(|_| Value::String(trimmed.to_string()))
        }
        _ => Value::String(value.to_string()),
    }
}

fn tokenize(input: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut started = false;
    let mut quote: Option<char> = None;
    let mut chars = input.chars();

    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                started = true;
                match chars.next() {
                    Some(escaped) => current.push(escaped),
                    None => return Err("line ends with a dangling backslash".to_string()),
                }
            }
            '{' | '[' if quote.is_none() && current.ends_with('=') => {
                started = true;
                current.push(c);
                take_json_literal(c, &mut chars, &mut current)?;
            }
            '\'' | '"' if quote.is_none() => {
                started = true;
                quote = Some(c);
            }
            c if Some(c) == quote => quote = None,
            c if c.is_whitespace() && quote.is_none() => {
                if started {
                    tokens.push(std::mem::take(&mut current));
                    started = false;
                }
            }
            c => {
                started = true;
                current.push(c);
            }
        }
    }
    if quote.is_some() {
        return Err("unterminated quote".to_string());
    }
    if started {
        tokens.push(current);
    }
    Ok(tokens)
}

fn take_json_literal(
    open: char,
    chars: &mut std::str::Chars<'_>,
    out: &mut String,
) -> Result<(), String> {
    let close = if open == '{' { '}' } else { ']' };
    let mut depth = 1usize;
    let mut in_string = false;

    while let Some(c) = chars.next() {
        out.push(c);
        if in_string {
            match c {
                '\\' => match chars.next() {
                    Some(escaped) => out.push(escaped),
                    None => return Err("line ends with a dangling backslash".to_string()),
                },
                '"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match c {
            '"' => in_string = true,
            c if c == open => depth += 1,
            c if c == close => {
                depth -= 1;
                if depth == 0 {
                    return Ok(());
                }
            }
            _ => {}
        }
    }
    Err(format!("unterminated `{open}`"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str, ty: &str) -> KeyInfo {
        KeyInfo {
            key: name.to_string(),
            ty: ty.to_string(),
            note: String::new(),
            aliases: Vec::new(),
        }
    }

    fn action(
        label: &str,
        mode: &str,
        required: Vec<KeyInfo>,
        optional: Vec<KeyInfo>,
    ) -> ActionSpec {
        ActionSpec {
            authority: Default::default(),
            label: label.to_string(),
            mode: mode.to_string(),
            uri_template: "cairn://p/{project}/{number}".to_string(),
            uri: Some("cairn://p/cairn/4279".to_string()),
            required,
            optional,
            example: String::new(),
            warning: None,
            guidance: None,
        }
    }

    fn issue_spec() -> AffordanceSpec {
        AffordanceSpec {
            facts: Default::default(),
            kind: "issue".to_string(),
            name: "Issue".to_string(),
            links: Vec::new(),
            filters: Vec::new(),
            actions: vec![
                action(
                    "patch issue",
                    "patch",
                    Vec::new(),
                    vec![key("title", "str"), key("status", "str")],
                ),
                action(
                    "append comment",
                    "append",
                    vec![key("content", "str")],
                    Vec::new(),
                ),
                action("delete issue", "delete", Vec::new(), Vec::new()),
                action(
                    "append message",
                    "append",
                    vec![key("content", "str")],
                    Vec::new(),
                ),
            ],
        }
    }

    #[test]
    fn a_canonical_slug_always_names_its_action() {
        let spec = issue_spec();
        assert_eq!(
            resolve_verb(&spec, "append-comment").unwrap().label,
            "append comment"
        );
    }

    #[test]
    fn an_unambiguous_word_stands_in_for_the_whole_label() {
        let spec = issue_spec();
        assert_eq!(
            resolve_verb(&spec, "comment").unwrap().label,
            "append comment"
        );
        assert_eq!(resolve_verb(&spec, "patch").unwrap().label, "patch issue");
        assert_eq!(
            resolve_verb(&spec, "message").unwrap().label,
            "append message"
        );
    }

    #[test]
    fn a_long_label_offers_its_leading_safe_word_as_shorthand() {
        let action = action(
            "patch project (rename / hide / attach remote / ref-store prune)",
            "patch",
            Vec::new(),
            Vec::new(),
        );
        let spec = AffordanceSpec {
            facts: Default::default(),
            kind: "project".into(),
            name: "Project".into(),
            links: Vec::new(),
            filters: Vec::new(),
            actions: vec![action],
        };
        assert_eq!(
            shorthand(&spec, &spec.actions[0], &["help"]).as_deref(),
            Some("patch")
        );
        assert_eq!(resolve_verb(&spec, "patch").unwrap(), &spec.actions[0]);
    }

    #[test]
    fn shorthand_skips_shared_words_and_builtins_and_never_restates_the_slug() {
        let spec = issue_spec();
        assert_eq!(
            shorthand(&spec, &spec.actions[1], &[]).as_deref(),
            Some("comment")
        );
        let feed = action("read feed page", "patch", Vec::new(), Vec::new());
        let spec = AffordanceSpec {
            actions: vec![feed],
            ..issue_spec()
        };
        assert_eq!(
            shorthand(&spec, &spec.actions[0], &["read"]).as_deref(),
            Some("feed")
        );
        let spec = AffordanceSpec {
            actions: vec![action("comment", "append", Vec::new(), Vec::new())],
            ..issue_spec()
        };
        assert_eq!(shorthand(&spec, &spec.actions[0], &[]), None);
    }

    #[test]
    fn a_word_two_actions_share_names_neither_and_says_so() {
        let spec = issue_spec();
        let error = resolve_verb(&spec, "append").unwrap_err();
        assert!(error.contains("ambiguous"), "{error}");
        assert!(error.contains(":append-comment"), "{error}");
        assert!(error.contains(":append-message"), "{error}");
        assert!(resolve_verb(&spec, "issue")
            .unwrap_err()
            .contains("ambiguous"));
    }

    #[test]
    fn an_unknown_verb_lists_what_this_resource_does_offer() {
        let error = resolve_verb(&issue_spec(), "frobnicate").unwrap_err();
        assert!(error.contains(":append-comment"), "{error}");
        assert!(error.contains(":delete-issue"), "{error}");
    }

    #[test]
    fn one_required_key_absorbs_the_whole_remainder() {
        let spec = issue_spec();
        let comment = resolve_verb(&spec, "comment").unwrap();
        assert_eq!(
            build_payload(comment, "ship it, the tests are green").unwrap(),
            serde_json::json!({"content": "ship it, the tests are green"})
        );
    }

    #[test]
    fn prose_containing_an_equals_sign_stays_prose() {
        let spec = issue_spec();
        let comment = resolve_verb(&spec, "comment").unwrap();
        assert_eq!(
            build_payload(comment, "set status=closed once this lands").unwrap(),
            serde_json::json!({"content": "set status=closed once this lands"})
        );
    }

    #[test]
    fn free_text_never_passes_through_the_quoting_grammar() {
        let spec = issue_spec();
        let comment = resolve_verb(&spec, "comment").unwrap();
        assert_eq!(
            build_payload(comment, "it's green now").unwrap(),
            serde_json::json!({"content": "it's green now"})
        );
        assert_eq!(
            build_payload(comment, "escape it with a trailing \\").unwrap(),
            serde_json::json!({"content": "escape it with a trailing \\"})
        );
        assert_eq!(
            build_payload(comment, "the payload={\"a\": 1 was wrong").unwrap(),
            serde_json::json!({"content": "the payload={\"a\": 1 was wrong"})
        );
    }

    #[test]
    fn a_malformed_keyed_line_is_still_rejected_where_quoting_means_something() {
        let spec = issue_spec();
        let patch = resolve_verb(&spec, "patch").unwrap();
        let error = build_payload(patch, "title=\"unfinished").unwrap_err();
        assert!(error.contains("unterminated quote"), "{error}");

        let typed = action(
            "patch todos",
            "patch",
            Vec::new(),
            vec![key("payload", "object")],
        );
        let error = build_payload(&typed, "payload={\"a\": 1").unwrap_err();
        assert!(error.contains("unterminated"), "{error}");

        assert_eq!(
            build_payload(patch, "title=\"it's done\"").unwrap(),
            serde_json::json!({"title": "it's done"})
        );
    }

    #[test]
    fn key_value_pairs_are_parsed_and_quoted_values_keep_their_spaces() {
        let spec = issue_spec();
        let patch = resolve_verb(&spec, "patch").unwrap();
        assert_eq!(
            build_payload(patch, "status=closed title=\"a longer title\"").unwrap(),
            serde_json::json!({"status": "closed", "title": "a longer title"})
        );
    }

    #[test]
    fn an_action_with_no_required_keys_accepts_a_bare_verb() {
        let spec = issue_spec();
        let delete = resolve_verb(&spec, "delete").unwrap();
        assert_eq!(build_payload(delete, "").unwrap(), serde_json::json!({}));
    }

    #[test]
    fn a_missing_required_key_is_reported_before_anything_is_sent() {
        let spec = issue_spec();
        let comment = resolve_verb(&spec, "comment").unwrap();
        let error = build_payload(comment, "").unwrap_err();
        assert!(error.contains("content(str)"), "{error}");
    }

    #[test]
    fn several_required_keys_with_no_key_tokens_ask_for_the_keyed_form() {
        let create = action(
            "create issue",
            "create",
            vec![key("title", "str"), key("description", "str")],
            Vec::new(),
        );
        let error = build_payload(&create, "just some words").unwrap_err();
        assert!(error.contains("key=value"), "{error}");
        assert!(error.contains("title(str)"), "{error}");
    }

    #[test]
    fn values_are_coerced_to_the_type_the_contract_declares() {
        let typed = action(
            "patch todos",
            "patch",
            Vec::new(),
            vec![
                key("escalate", "bool"),
                key("limit", "int"),
                key("labels", "array"),
                key("payload", "object"),
            ],
        );
        assert_eq!(
            build_payload(
                &typed,
                "escalate=true limit=5 labels=bug,ui payload={\"a\":1}"
            )
            .unwrap(),
            serde_json::json!({
                "escalate": true,
                "limit": 5,
                "labels": ["bug", "ui"],
                "payload": {"a": 1}
            })
        );
    }

    #[test]
    fn an_array_may_be_written_as_a_json_literal_or_a_comma_list() {
        let typed = action("x", "patch", Vec::new(), vec![key("labels", "array")]);
        assert_eq!(
            build_payload(&typed, "labels=[\"bug\", \"ui\"]").unwrap(),
            serde_json::json!({"labels": ["bug", "ui"]})
        );
        assert_eq!(
            build_payload(&typed, "labels=bug,ui").unwrap(),
            serde_json::json!({"labels": ["bug", "ui"]})
        );
    }

    #[test]
    fn an_uncoercible_value_is_forwarded_for_the_write_gate_to_judge() {
        let typed = action("x", "patch", Vec::new(), vec![key("limit", "int")]);
        assert_eq!(
            build_payload(&typed, "limit=soon").unwrap(),
            serde_json::json!({"limit": "soon"})
        );
    }

    #[test]
    fn an_advertised_alias_resolves_to_its_canonical_key() {
        let mut aliased = key("labelIds", "array");
        aliased.aliases = vec!["label_ids".to_string()];
        let patch = action("patch issue", "patch", Vec::new(), vec![aliased]);
        assert_eq!(
            build_payload(&patch, "label_ids=bug").unwrap(),
            serde_json::json!({"labelIds": ["bug"]})
        );
    }

    #[test]
    fn tokenizing_reports_an_unterminated_quote_instead_of_guessing() {
        assert!(tokenize("title=\"unfinished").is_err());
        assert_eq!(tokenize("a  b\t c").unwrap(), ["a", "b", "c"]);
        assert_eq!(tokenize("k=''").unwrap(), ["k="]);
        assert_eq!(tokenize("a\\ b").unwrap(), ["a b"]);
    }

    #[test]
    fn a_json_literal_after_an_equals_keeps_its_own_quotes_and_spaces() {
        assert_eq!(
            tokenize("payload={\"a\": 1, \"b\": [2, 3]}").unwrap(),
            ["payload={\"a\": 1, \"b\": [2, 3]}"]
        );
        assert_eq!(
            tokenize("a={\"x\": {\"y\": \"}\"}} b=1").unwrap(),
            ["a={\"x\": {\"y\": \"}\"}}", "b=1"]
        );
        assert_eq!(tokenize("see [the fix").unwrap(), ["see", "[the", "fix"]);
        assert!(tokenize("payload={\"a\": 1").is_err());
    }
}
