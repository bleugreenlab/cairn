//! Commit-message trailers Cairn writes and verifies. Two readers:
//! [`trailer_values`] takes a `Key: value` line of its own anywhere in the
//! message (what request-attempt seals check), and [`final_trailer_block`]
//! takes only the message's final trailer block (what a cut's
//! `Cairn-Fork-Commit` provenance is read from).

/// The values of every `key: value` line in `message`. A line counts only
/// when it is the trailer and nothing else, so a sentence that mentions a
/// trailer inline is not one.
pub fn trailer_values<'a>(message: &'a str, key: &'a str) -> impl Iterator<Item = &'a str> + 'a {
    message.lines().filter_map(move |line| {
        let (name, value) = line.trim().split_once(':')?;
        (name == key && !value.trim().is_empty()).then(|| value.trim())
    })
}

/// The message's final trailer block, as git reads one: its last paragraph,
/// when that is not the subject paragraph and every line of it is
/// `Token: value` (`Token` letters, digits and `-`; `value` may be empty).
/// Empty when the message has no such block.
pub fn final_trailer_block(message: &str) -> Vec<(&str, &str)> {
    let mut paragraphs: Vec<Vec<&str>> = Vec::new();
    let mut current: Vec<&str> = Vec::new();
    for line in message.lines() {
        if line.trim().is_empty() {
            if !current.is_empty() {
                paragraphs.push(std::mem::take(&mut current));
            }
        } else {
            current.push(line);
        }
    }
    if !current.is_empty() {
        paragraphs.push(current);
    }
    if paragraphs.len() < 2 {
        return Vec::new();
    }
    let mut block = Vec::new();
    for line in paragraphs.last().into_iter().flatten() {
        let Some((name, value)) = line.trim().split_once(':') else {
            return Vec::new();
        };
        let token = !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
        if !token {
            return Vec::new();
        }
        block.push((name, value.trim()));
    }
    block
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_final_block_is_the_last_all_trailer_paragraph_after_the_subject() {
        assert_eq!(
            final_trailer_block("Port\n\nBody.\n\nCairn-Fork-Commit: a b\nOther: x\nEmpty:\n"),
            vec![("Cairn-Fork-Commit", "a b"), ("Other", "x"), ("Empty", "")]
        );
        assert!(final_trailer_block("Cairn-Fork-Commit: a b\n").is_empty());
        assert!(final_trailer_block("Port\n\nCairn-Fork-Commit: a b\nsee above\n").is_empty());
        assert!(
            final_trailer_block("Port\n\nCairn-Fork-Commit: a b\n\nTrailing prose.\n").is_empty()
        );
    }

    #[test]
    fn only_whole_lines_naming_the_key_are_trailers() {
        let message =
            "Port it\n\nmentions Cairn-Fork-Commit: abc inline\nCairn-Fork-Commit: one two\n\
                       Cairn-Fork-Commits: no\nCairn-Fork-Commit:\n  Cairn-Fork-Commit:  three  \n";
        assert_eq!(
            trailer_values(message, "Cairn-Fork-Commit").collect::<Vec<_>>(),
            vec!["one two", "three"]
        );
    }
}
