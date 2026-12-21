pub fn slugify(text: &str) -> String {
    text.to_lowercase()
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { '-' })
        .collect::<String>()
        .split('-')
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("-")
        .chars()
        .take(30)
        .collect()
}

pub fn slugify_command(command: &str) -> String {
    let words: Vec<&str> = command.split_whitespace().take(3).collect();

    if words.is_empty() {
        return "term".to_string();
    }

    let result = words
        .iter()
        .map(|w| {
            w.trim_start_matches("./")
                .trim_start_matches("npx")
                .trim_end_matches(".js")
                .trim_end_matches(".sh")
        })
        .filter(|w| !w.is_empty())
        .collect::<Vec<_>>()
        .join("-");

    if result.is_empty() {
        "term".to_string()
    } else {
        slugify(&result)
    }
}
