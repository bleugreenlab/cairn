use std::path::{Path, PathBuf};

use cairn_toks::{AddedTokens, Tokenizer};

const USAGE: &str = "usage: count_tokens [--tokenizer tokenizer.json] FILE...";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn count(tokenizer: &Tokenizer, files: &[PathBuf]) -> Result<serde_json::Value, String> {
    let files = files
        .iter()
        .map(|path| {
            let named = |error: String| format!("{}: {error}", path.display());
            let text = std::fs::read_to_string(path).map_err(|error| named(error.to_string()))?;
            let tokens = tokenizer
                .count(&text)
                .map_err(|error| named(error.to_string()))?;
            Ok(serde_json::json!({"path": path, "tokens": tokens}))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(serde_json::json!({
        "tokenizerSha256": hex(&tokenizer.source_sha256()),
        "files": files,
    }))
}

fn load(path: &Path) -> Result<Tokenizer, String> {
    let named = |error: String| format!("{}: {error}", path.display());
    let json = std::fs::read(path).map_err(|error| named(error.to_string()))?;
    Tokenizer::from_json_with(&json, AddedTokens::Ignored).map_err(|error| named(error.to_string()))
}

fn run() -> Result<serde_json::Value, String> {
    let mut tokenizer = None;
    let mut files = Vec::new();
    let mut args = std::env::args_os().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--tokenizer" {
            tokenizer = Some(PathBuf::from(args.next().ok_or(USAGE)?));
        } else if arg.to_string_lossy().starts_with("--") {
            return Err(USAGE.to_string());
        } else {
            files.push(PathBuf::from(arg));
        }
    }
    if files.is_empty() {
        return Err(USAGE.to_string());
    }
    match tokenizer {
        Some(path) => count(&load(&path)?, &files),
        None => count(
            cairn_toks::o200k().map_err(|error| error.to_string())?,
            &files,
        ),
    }
}

fn main() {
    match run() {
        Ok(report) => println!("{report}"),
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(1);
        }
    }
}
