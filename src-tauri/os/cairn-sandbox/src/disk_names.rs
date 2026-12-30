// WHY: measured by looking every Unicode character up on case-insensitive APFS (macOS 26.4 and
// 27.2). These are all the non-ASCII characters it opens as ASCII ones, and it ignores none.
pub(crate) const LOOKALIKES: [(char, &str); 11] = [
    ('\u{df}', "ss"),
    ('\u{17f}', "s"),
    ('\u{1e9e}', "ss"),
    ('\u{212a}', "k"),
    ('\u{fb00}', "ff"),
    ('\u{fb01}', "fi"),
    ('\u{fb02}', "fl"),
    ('\u{fb03}', "ffi"),
    ('\u{fb04}', "ffl"),
    ('\u{fb05}', "st"),
    ('\u{fb06}', "st"),
];

fn ascii_for(ch: char) -> Option<&'static str> {
    LOOKALIKES
        .iter()
        .find(|(lookalike, _)| *lookalike == ch)
        .map(|(_, ascii)| *ascii)
}

pub(crate) fn case_insensitive_platform() -> bool {
    cfg!(target_os = "macos") || cfg!(target_os = "windows")
}

fn folded(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ascii_for(ch) {
            Some(ascii) => out.push_str(ascii),
            None => out.extend(ch.to_lowercase()),
        }
    }
    out
}

pub(crate) fn same_spelling(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    if !case_insensitive_platform() {
        return false;
    }
    if left.is_ascii() && right.is_ascii() {
        return left.eq_ignore_ascii_case(right);
    }
    folded(left) == folded(right)
}

pub(crate) fn has_prefix_spelling(name: &str, prefix: &str) -> bool {
    if case_insensitive_platform() {
        folded(name).starts_with(&folded(prefix))
    } else {
        name.starts_with(prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_compare_the_way_the_disk_opens_them() {
        for (lookalike, ascii) in LOOKALIKES {
            let (name, typed) = (format!("a{ascii}b"), format!("A{lookalike}B"));
            assert_eq!(same_spelling(&name, &typed), case_insensitive_platform());
            assert_eq!(
                has_prefix_spelling(&format!("{typed}-x"), &name),
                case_insensitive_platform()
            );
        }
        assert!(same_spelling("state", "state"));
        for other in ["sate", "states", "stat\u{e9}"] {
            assert!(!same_spelling("state", other), "{other}");
        }
        assert!(!has_prefix_spelling(".cai", ".cairn"));
    }
}
