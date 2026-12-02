//! File browsing types for the repository file viewer.

use serde::{Deserialize, Serialize};

/// Information about a git branch
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchInfo {
    pub name: String,
    pub is_remote: bool,
    pub is_current: bool,
}

/// Content of a file at a specific git ref
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileContent {
    pub path: String,
    /// The file's text, or only its leading part when `truncated` is set.
    pub content: String,
    pub language: Option<String>,
    /// Whether `content` stops short of the file. A truncated file must never
    /// be edited and saved back, which would replace the file with its prefix.
    pub truncated: bool,
    /// The whole file's size in bytes, whatever `content` carries.
    pub size: u64,
}

/// Map file extensions to language identifiers for syntax highlighting
pub fn detect_language(path: &str) -> Option<String> {
    let ext = path.rsplit('.').next()?.to_lowercase();
    let lang = match ext.as_str() {
        // Rust
        "rs" => "rust",
        // TypeScript/JavaScript
        "ts" => "typescript",
        "tsx" => "tsx",
        "js" => "javascript",
        "jsx" => "jsx",
        "mjs" | "cjs" => "javascript",
        // Web
        "html" | "htm" => "html",
        "css" => "css",
        "scss" => "scss",
        "less" => "less",
        // Data formats
        "json" => "json",
        "yaml" | "yml" => "yaml",
        "toml" => "toml",
        "xml" => "xml",
        // Markdown
        "md" | "mdx" => "markdown",
        // Shell
        "sh" | "bash" | "zsh" => "bash",
        "fish" => "fish",
        "ps1" | "psm1" => "powershell",
        // Python
        "py" | "pyi" => "python",
        // Go
        "go" => "go",
        // C/C++
        "c" | "h" => "c",
        "cpp" | "hpp" | "cc" | "cxx" => "cpp",
        // Java/Kotlin
        "java" => "java",
        "kt" | "kts" => "kotlin",
        // Swift
        "swift" => "swift",
        // Ruby
        "rb" => "ruby",
        // PHP
        "php" => "php",
        // SQL
        "sql" => "sql",
        // Docker
        "dockerfile" => "dockerfile",
        // Config
        "ini" | "conf" | "cfg" => "ini",
        "env" => "dotenv",
        // Other
        "graphql" | "gql" => "graphql",
        "vue" => "vue",
        "svelte" => "svelte",
        "astro" => "astro",
        "prisma" => "prisma",
        _ => return None,
    };
    Some(lang.to_string())
}
