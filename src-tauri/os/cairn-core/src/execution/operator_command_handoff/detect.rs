const LANGUAGES: &[&str] = &[
    "sh",
    "bash",
    "zsh",
    "fish",
    "shell",
    "console",
    "shell-session",
    "sh-session",
    "terminal",
];

const CUES: &[&str] = &[
    "run this",
    "run these",
    "run the following",
    "run it in your",
    "in your terminal",
    "in your shell",
    "on your machine",
    "from your terminal",
    "paste this",
    "paste these",
    "paste it",
    "paste into",
    "copy-paste",
    "copy and paste",
    "copy/paste",
    "execute this",
    "execute the following",
    "try running",
    "please run",
    "could you run",
    "can you run",
    "paste the output",
];

const SUPPRESSORS: &[&str] = &[
    "for example",
    "e.g.",
    "for reference",
    "example:",
    "the check runs",
    "ran ",
    "i ran",
    "here is what",
    "output:",
    "this is what",
];

pub(super) struct Handoff {
    pub(super) fence_lang: String,
    pub(super) cue: &'static str,
    pub(super) excerpt: String,
}

fn fence(line: &str) -> Option<(u8, usize, &str)> {
    let line = line.trim_start();
    let marker = *line.as_bytes().first()?;
    if !matches!(marker, b'`' | b'~') {
        return None;
    }
    let count = line.bytes().take_while(|byte| *byte == marker).count();
    (count >= 3).then(|| (marker, count, line[count..].trim()))
}

fn paragraphs<'a>(lines: &'a [&'a str]) -> impl DoubleEndedIterator<Item = &'a [&'a str]> {
    lines
        .split(|line| line.trim().is_empty())
        .filter(|part| !part.is_empty())
}

fn prose(text: &str) -> String {
    static INLINE: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"`+[^`]*`+").unwrap());
    INLINE.replace_all(text, " ").to_lowercase()
}

fn has_cue(text: &str, cue: &str) -> bool {
    let word = |c: char| c.is_alphanumeric() || c == '_';
    text.match_indices(cue).any(|(start, _)| {
        !text[..start].chars().next_back().is_some_and(word)
            && !text[start + cue.len()..].chars().next().is_some_and(word)
    })
}

pub(super) fn detect(final_text: &str) -> Option<Handoff> {
    let lines: Vec<_> = final_text.lines().collect();
    let mut prose_start = 0;
    let mut cursor = 0;
    while cursor < lines.len() {
        let Some((marker, width, info)) = fence(lines[cursor]) else {
            cursor += 1;
            continue;
        };
        let open = cursor;
        let close = (open + 1..lines.len())
            .find(|&i| {
                fence(lines[i])
                    .is_some_and(|(m, n, rest)| m == marker && n >= width && rest.is_empty())
            })
            .unwrap_or(lines.len());
        cursor = (close + 1).min(lines.len());
        let before = &lines[prose_start..open];
        prose_start = cursor;

        let lang = info
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase();
        let body = &lines[open + 1..close];
        if !(LANGUAGES.contains(&lang.as_str())
            || (lang.is_empty() && body.iter().any(|line| line.trim_start().starts_with("$ "))))
        {
            continue;
        }

        let before_prose = paragraphs(before)
            .rev()
            .take(2)
            .map(|part| prose(&part.join(" ")))
            .collect::<Vec<_>>();
        if SUPPRESSORS
            .iter()
            .any(|s| before_prose.iter().any(|p| p.contains(s)))
        {
            continue;
        }
        let after_end = (cursor..lines.len())
            .find(|&i| fence(lines[i]).is_some())
            .unwrap_or(lines.len());
        let after = paragraphs(&lines[cursor..after_end])
            .next()
            .map(|part| prose(&part.join(" ")));
        if let Some(&cue) = CUES.iter().find(|cue| {
            before_prose
                .iter()
                .chain(after.iter())
                .any(|part| has_cue(part, cue))
        }) {
            let lead = paragraphs(before).next_back().unwrap_or_default().join(" ");
            let first = body.first().copied().unwrap_or_default();
            return Some(Handoff {
                fence_lang: lang,
                cue,
                excerpt: format!("{lead}\n{first}")
                    .trim()
                    .chars()
                    .take(300)
                    .collect(),
            });
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::detect;

    #[test]
    fn finds_operator_command_handoff() {
        for (before, lang, body, after) in [
            ("Run this in your terminal:", "bash", "echo hi", ""),
            ("Could you paste this into your shell?", "sh", "echo hi", ""),
            ("Please run:", "", "$ gh auth status", ""),
            ("Try running:", "zsh", "echo hi", ""),
            ("Copy-paste the following:", "console", "echo hi", ""),
            ("", "bash", "echo hi", "Then paste the output here."),
        ] {
            let text = format!("{before}\n~~~{lang}\n{body}\n~~~\n{after}");
            assert!(detect(&text).is_some(), "{text}");
        }
        assert!(detect("Please run:\n````BASH\necho hi\n```").is_some());
    }

    #[test]
    fn ignores_examples_reports_and_distant_or_non_shell_cues() {
        for (before, lang) in [
            ("The check runs `bun run test:rust`", "bash"),
            ("Here is what failed:", "console"),
            ("The command is shown below.", "bash"),
            ("For example, run this:", "bash"),
            ("Run this:", "rust"),
            ("Run this:", "ts"),
            ("Run this:", "json"),
            ("Run this:", "sql"),
            ("Run this:", "text"),
            ("`please run`", "bash"),
            ("Please run.\n\nSecond.\n\nThird.", "bash"),
            ("It was rerun this morning.", "bash"),
        ] {
            let text = format!("{before}\n~~~{lang}\n$ echo hi\n~~~");
            assert!(detect(&text).is_none(), "{text}");
        }
        assert!(detect("Please run echo hi.").is_none());
    }
}
