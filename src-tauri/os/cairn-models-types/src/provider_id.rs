use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ApiProvider {
    #[serde(rename = "anthropic")]
    Anthropic,
    #[serde(rename = "openai", alias = "open_ai", alias = "open_a_i")]
    OpenAI,
    #[serde(rename = "google")]
    Google,
    #[serde(rename = "agy")]
    Agy,
    #[serde(rename = "openrouter", alias = "open_router")]
    OpenRouter,
    #[serde(rename = "opencode", alias = "open_code")]
    OpenCode,
    #[serde(rename = "typesafe")]
    TypeSafe,
    #[serde(rename = "ollama")]
    Ollama,
    #[serde(rename = "actual")]
    Actual,
    #[serde(rename = "github", alias = "git_hub")]
    GitHub,
    #[serde(rename = "custom")]
    Custom,
}

impl ApiProvider {
    pub fn as_str(&self) -> &'static str {
        match self {
            ApiProvider::Anthropic => "anthropic",
            ApiProvider::OpenAI => "openai",
            ApiProvider::Google => "google",
            ApiProvider::Agy => "agy",
            ApiProvider::OpenRouter => "openrouter",
            ApiProvider::OpenCode => "opencode",
            ApiProvider::TypeSafe => "typesafe",
            ApiProvider::Ollama => "ollama",
            ApiProvider::Actual => "actual",
            ApiProvider::GitHub => "github",
            ApiProvider::Custom => "custom",
        }
    }

    pub fn all() -> &'static [ApiProvider] {
        &[
            ApiProvider::Anthropic,
            ApiProvider::OpenAI,
            ApiProvider::Google,
            ApiProvider::Agy,
            ApiProvider::OpenRouter,
            ApiProvider::OpenCode,
            ApiProvider::TypeSafe,
            ApiProvider::Ollama,
            ApiProvider::Actual,
            ApiProvider::GitHub,
            ApiProvider::Custom,
        ]
    }
}

impl std::fmt::Display for ApiProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApiProvider::Anthropic => write!(f, "Anthropic"),
            ApiProvider::OpenAI => write!(f, "OpenAI"),
            ApiProvider::Google => write!(f, "Google"),
            ApiProvider::Agy => write!(f, "Antigravity"),
            ApiProvider::OpenRouter => write!(f, "OpenRouter"),
            ApiProvider::OpenCode => write!(f, "OpenCode"),
            ApiProvider::TypeSafe => write!(f, "TypeSafe"),
            ApiProvider::Ollama => write!(f, "Ollama"),
            ApiProvider::Actual => write!(f, "Actual"),
            ApiProvider::GitHub => write!(f, "GitHub"),
            ApiProvider::Custom => write!(f, "Custom"),
        }
    }
}
