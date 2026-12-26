use cairn_core::execution::operator_command_handoff::detect::*;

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
