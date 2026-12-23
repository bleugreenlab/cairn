use serde_json::Value;

const VERBS: [&str; 4] = ["read", "search", "write", "run"];

const FUZZY_CUTOFF: f64 = 0.7;

pub fn resolve_tool_name<'a>(
    raw: &str,
    advertised: &'a [crate::ToolDefinition],
) -> Option<&'a str> {
    if advertised.iter().any(|tool| tool.name == raw) {
        return None;
    }
    let verb = normalize_tool_name(raw)?;
    advertised
        .iter()
        .find(|tool| tool.name == verb)
        .map(|tool| tool.name.as_str())
}

pub fn normalize_tool_name(raw: &str) -> Option<&'static str> {
    let cleaned = clean_name(raw);
    if cleaned.is_empty() {
        return None;
    }

    if let Some(verb) = VERBS.iter().find(|verb| **verb == cleaned).copied() {
        return Some(verb);
    }

    let aliased = match cleaned.as_str() {
        "edit" | "writefile" | "strreplace" | "applypatch" | "apply" | "patch" | "multiedit" => {
            Some("write")
        }
        "bash" | "shell" | "exec" | "execute" | "command" | "cmd" | "sh" | "terminal" => {
            Some("run")
        }
        "cat" | "view" | "open" | "readfile" | "fetch" | "get" | "ls" | "list" => Some("read"),
        name if search_field(name).is_some() => Some("search"),
        _ => None,
    };
    if let Some(verb) = aliased {
        return VERBS.iter().find(|v| **v == verb).copied();
    }

    VERBS
        .iter()
        .filter_map(|verb| {
            let max = cleaned.chars().count().max(verb.chars().count());
            if max == 0 {
                return None;
            }
            let ratio = 1.0 - (levenshtein(&cleaned, verb) as f64) / (max as f64);
            (ratio >= FUZZY_CUTOFF).then_some((*verb, ratio))
        })
        .max_by(|a, b| a.1.total_cmp(&b.1))
        .map(|(verb, _)| verb)
}

fn search_field(name: &str) -> Option<&'static str> {
    match name {
        "grep" | "rg" | "ripgrep" | "grepsearch" => Some("pattern"),
        "glob" | "find" | "findfiles" | "globsearch" => Some("glob"),
        "astgrep" => Some("ast"),
        "websearch" => Some("query"),
        _ => None,
    }
}

pub fn shape_search_arguments(raw_name: &str, mut arguments: Value) -> Value {
    if arguments.get("from").is_some() {
        return arguments;
    }
    let name = clean_name(raw_name);
    let Some(meant) = search_field(&name) else {
        return arguments;
    };
    let shape = |item: &mut Value| {
        let Some(item) = item.as_object_mut() else {
            return;
        };
        if !item.contains_key(meant) {
            if let Some(value) = ["pattern", "query", "q"]
                .into_iter()
                .find_map(|key| item.remove(key))
            {
                item.insert(meant.to_string(), value);
            }
        }
        if name == "websearch" {
            item.entry("scope").or_insert_with(|| "web".into());
        }
    };
    match arguments.get_mut("items").and_then(Value::as_array_mut) {
        Some(items) => items.iter_mut().for_each(shape),
        None => shape(&mut arguments),
    }
    arguments
}

fn clean_name(raw: &str) -> String {
    let mut s = raw.trim().to_lowercase();
    if s.starts_with("mcp__") {
        if let Some(idx) = s.rfind("__") {
            s = s[idx + 2..].to_string();
        }
    }
    let mut s: String = s.chars().filter(|c| c.is_alphanumeric()).collect();
    if s.len() > 4 && s.ends_with("tool") {
        s.truncate(s.len() - 4);
    }
    s
}

fn levenshtein(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut curr = vec![0usize; b.len() + 1];
    for (i, &ca) in a.iter().enumerate() {
        curr[0] = i + 1;
        for (j, &cb) in b.iter().enumerate() {
            let cost = usize::from(ca != cb);
            curr[j + 1] = (prev[j + 1] + 1).min(curr[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[b.len()]
}

pub enum ParsedArguments {
    Ready { value: Value, repaired: bool },
    Truncated { value: Value },
    Unrecoverable,
}

impl ParsedArguments {
    pub fn value(&self) -> Value {
        match self {
            ParsedArguments::Ready { value, .. } | ParsedArguments::Truncated { value } => {
                value.clone()
            }
            ParsedArguments::Unrecoverable => Value::Null,
        }
    }
}

pub fn parse_tool_arguments(raw: &str) -> ParsedArguments {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return ParsedArguments::Ready {
            value: Value::Object(Default::default()),
            repaired: false,
        };
    }
    if let Ok(value) = serde_json::from_str::<Value>(trimmed) {
        return ParsedArguments::Ready {
            value,
            repaired: false,
        };
    }
    let cosmetic = strip_trailing_commas(&strip_code_fences(trimmed));
    if let Ok(value) = serde_json::from_str::<Value>(&cosmetic) {
        return ParsedArguments::Ready {
            value,
            repaired: true,
        };
    }
    let structural = repair_json_arguments(trimmed);
    if let Ok(value) = serde_json::from_str::<Value>(&structural) {
        return ParsedArguments::Truncated { value };
    }
    ParsedArguments::Unrecoverable
}

fn repair_json_arguments(raw: &str) -> String {
    let s = strip_code_fences(raw);
    let s = balance_brackets(&s);
    strip_trailing_commas(&s)
}

fn strip_code_fences(s: &str) -> String {
    let t = s.trim();
    if !t.starts_with("```") {
        return s.to_string();
    }
    let t = t.trim_matches('`').trim();
    let t = t.strip_prefix("json").map(str::trim_start).unwrap_or(t);
    t.trim().to_string()
}

fn balance_brackets(s: &str) -> String {
    let mut result = String::with_capacity(s.len() + 8);
    let mut stack: Vec<char> = Vec::new();
    let mut in_string = false;
    let mut escaped = false;
    for c in s.chars() {
        result.push(c);
        if in_string {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
        } else {
            match c {
                '"' => in_string = true,
                '{' => stack.push('}'),
                '[' => stack.push(']'),
                '}' | ']' if stack.last() == Some(&c) => {
                    stack.pop();
                }
                _ => {}
            }
        }
    }
    if in_string {
        if escaped {
            result.pop();
        }
        result.push('"');
    }
    while let Some(closer) = stack.pop() {
        result.push(closer);
    }
    result
}

fn strip_trailing_commas(s: &str) -> String {
    let chars: Vec<char> = s.chars().collect();
    let mut result = String::with_capacity(s.len());
    let mut in_string = false;
    let mut escaped = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if in_string {
            result.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            i += 1;
            continue;
        }
        if c == '"' {
            in_string = true;
            result.push(c);
            i += 1;
            continue;
        }
        if c == ',' {
            let mut j = i + 1;
            while j < chars.len() && chars[j].is_whitespace() {
                j += 1;
            }
            if j < chars.len() && (chars[j] == '}' || chars[j] == ']') {
                i += 1;
                continue;
            }
        }
        result.push(c);
        i += 1;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_advertised_tool_is_ever_the_repair() {
        let cairn = crate::cairn_tool_definitions();
        assert_eq!(resolve_tool_name("mcp__cairn__run", &cairn), Some("run"));
        assert_eq!(resolve_tool_name("read", &cairn), None);
        assert_eq!(resolve_tool_name("bash", &cairn), Some("run"));

        let host = vec![
            crate::ToolDefinition::new("get", "", serde_json::json!({})),
            crate::ToolDefinition::new("echo", "", serde_json::json!({})),
        ];
        assert_eq!(resolve_tool_name("get", &host), None);
    }
    use serde_json::json;

    #[test]
    fn normalize_tool_name_exact_and_casing() {
        assert_eq!(normalize_tool_name("WRITE"), Some("write"));
        assert_eq!(normalize_tool_name("  run  "), Some("run"));
    }

    #[test]
    fn normalize_tool_name_prefix_and_aliases() {
        assert_eq!(normalize_tool_name("mcp__other__write"), Some("write"));
        assert_eq!(normalize_tool_name("write_file"), Some("write"));
        assert_eq!(normalize_tool_name("shell"), Some("run"));
        assert_eq!(normalize_tool_name("cat"), Some("read"));
        assert_eq!(normalize_tool_name("read_tool"), Some("read"));
    }

    #[test]
    fn a_search_familys_name_says_which_search_it_means() {
        for (name, sent, meant) in [
            ("Grep", json!({"pattern": "a"}), json!({"pattern": "a"})),
            ("rg", json!({"query": "a"}), json!({"pattern": "a"})),
            ("Glob", json!({"pattern": "*.rs"}), json!({"glob": "*.rs"})),
            (
                "WebSearch",
                json!({"query": "a"}),
                json!({"query": "a", "scope": "web"}),
            ),
            ("search", json!({"query": "a"}), json!({"query": "a"})),
        ] {
            assert_eq!(normalize_tool_name(name), Some("search"), "{name}");
            assert_eq!(shape_search_arguments(name, sent), meant, "{name}");
        }
        assert_eq!(normalize_tool_name("open"), Some("read"));
        assert_eq!(normalize_tool_name("list"), Some("read"));
    }

    #[test]
    fn normalize_tool_name_fuzzy_typos() {
        assert_eq!(normalize_tool_name("reat"), Some("read"));
    }

    #[test]
    fn normalize_tool_name_rejects_unknown() {
        assert_eq!(normalize_tool_name("frobnicate"), None);
    }

    fn ready(raw: &str) -> Value {
        match parse_tool_arguments(raw) {
            ParsedArguments::Ready { value, .. } => value,
            other => panic!("expected Ready, got {:?}", other.value()),
        }
    }

    #[test]
    fn parse_tool_arguments_empty_is_ready_object() {
        assert_eq!(ready(""), json!({}));
        assert_eq!(ready("   "), json!({}));
        assert!(matches!(
            parse_tool_arguments(""),
            ParsedArguments::Ready {
                repaired: false,
                ..
            }
        ));
    }

    #[test]
    fn parse_tool_arguments_valid_passthrough_not_repaired() {
        assert_eq!(ready(r#"{"command":"ls"}"#), json!({"command": "ls"}));
        assert!(matches!(
            parse_tool_arguments(r#"{"command":"ls"}"#),
            ParsedArguments::Ready {
                repaired: false,
                ..
            }
        ));
    }

    #[test]
    fn parse_tool_arguments_code_fence_is_cosmetic_ready() {
        let fenced = "```json\n{\"command\": \"ls\"}\n```";
        assert_eq!(ready(fenced), json!({"command": "ls"}));
        assert!(matches!(
            parse_tool_arguments(fenced),
            ParsedArguments::Ready { repaired: true, .. }
        ));
    }

    #[test]
    fn parse_tool_arguments_trailing_comma_is_cosmetic_ready() {
        assert_eq!(ready(r#"{"command": "ls",}"#), json!({"command": "ls"}));
        assert_eq!(
            ready(r#"{"paths": ["a", "b",]}"#),
            json!({"paths": ["a", "b"]})
        );
        assert!(matches!(
            parse_tool_arguments(r#"{"command": "ls",}"#),
            ParsedArguments::Ready { repaired: true, .. }
        ));
    }

    #[test]
    fn parse_tool_arguments_truncated_string_is_truncated() {
        let truncated = r#"{"changes": [{"target": "file:x", "content": "abc def ghi"#;
        match parse_tool_arguments(truncated) {
            ParsedArguments::Truncated { value } => {
                assert_eq!(value["changes"][0]["target"], json!("file:x"));
            }
            other => panic!("expected Truncated, got {:?}", other.value()),
        }
    }

    #[test]
    fn parse_tool_arguments_unclosed_object_is_truncated() {
        match parse_tool_arguments(r#"{"command": "ls""#) {
            ParsedArguments::Truncated { value } => {
                assert_eq!(value, json!({"command": "ls"}));
            }
            other => panic!("expected Truncated, got {:?}", other.value()),
        }
    }

    #[test]
    fn parse_tool_arguments_garbage_is_unrecoverable() {
        assert!(matches!(
            parse_tool_arguments("not json at all <<<"),
            ParsedArguments::Unrecoverable
        ));
        assert!(matches!(
            parse_tool_arguments("{\"a\":"),
            ParsedArguments::Unrecoverable
        ));
    }

    #[test]
    fn parse_tool_arguments_never_panics_on_random_bytes() {
        for sample in ["{[}", "\"\\", "[[[[[", "}}}}}", "{,,,}", "\\\\\\"] {
            let _ = parse_tool_arguments(sample).value();
        }
    }
}
