/// The interpreter backing a REPL session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplLang {
    Python,
    Typescript,
}

impl ReplLang {
    /// Parse the create-payload `interpreter` string. Mirrors the inline-code
    /// interpreter aliases: `python`/`py` → Python, and `typescript`/`ts`/
    /// `javascript`/`js` → Typescript (bun runs both identically, and a session
    /// created as `typescript` must accept a send tagged `javascript`). Returns
    /// `None` for an unknown interpreter so the caller can name the accepted set.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "python" | "py" => Some(Self::Python),
            "typescript" | "ts" | "javascript" | "js" => Some(Self::Typescript),
            _ => None,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Python => "python",
            Self::Typescript => "typescript",
        }
    }
}

#[cfg(test)]
mod lang_tests {
    use super::ReplLang;

    #[test]
    fn parse_aliases_map_to_the_two_languages() {
        for raw in ["python", "py", "PYTHON", " Py "] {
            assert_eq!(ReplLang::parse(raw), Some(ReplLang::Python), "{raw}");
        }
        // typescript, javascript, and their short aliases all resolve to one
        // Typescript session kind (bun runs them identically).
        for raw in ["typescript", "ts", "javascript", "js", "TypeScript", " JS "] {
            assert_eq!(ReplLang::parse(raw), Some(ReplLang::Typescript), "{raw}");
        }
        assert_eq!(ReplLang::parse("ruby"), None);
        assert_eq!(ReplLang::parse(""), None);
    }
}
