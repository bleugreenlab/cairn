#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplLang {
    Python,
    Typescript,
}

impl ReplLang {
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
        for raw in ["typescript", "ts", "javascript", "js", "TypeScript", " JS "] {
            assert_eq!(ReplLang::parse(raw), Some(ReplLang::Typescript), "{raw}");
        }
        assert_eq!(ReplLang::parse("ruby"), None);
        assert_eq!(ReplLang::parse(""), None);
    }
}
