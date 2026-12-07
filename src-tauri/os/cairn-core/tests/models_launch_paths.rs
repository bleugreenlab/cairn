//! One launch path per provider: only the cairn-models facet reaches a provider.
//!
//! Every HTTP token request goes through `cairn_models::interface::complete::Complete`,
//! whose one real implementation (`cairn_models::complete::HttpComplete`) is the only
//! code that names the protocol families' POSTs. A second caller anywhere in the
//! runtime would be a launch path the facet cannot see, so this scans the
//! runtime's source for one.
//!
//! Crates outside `os/` (the transport, the app, the private subscriptions crate)
//! are scanned when present and skipped in the public mirror, where they are not.

use std::path::{Path, PathBuf};

fn os_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("cairn-core lives under os/")
        .to_path_buf()
}

/// Roots under `os/`, present in every checkout including the public mirror.
const REQUIRED_ROOTS: &[&str] = &[
    "cairn-core/src",
    "cairn-resources/src",
    "cairn-session/src",
    "cairn-models/src",
];

/// Roots beside `os/`, absent from the public mirror and so scanned only when
/// present.
const OPTIONAL_ROOTS: &[&str] = &[
    "cairn-transport/src",
    "cairn-models-subscriptions/src",
    "src",
];

/// Source trees that must not open a second launch path.
fn scanned_roots() -> Vec<PathBuf> {
    let os = os_root();
    let beside_os = os.parent().map(Path::to_path_buf).unwrap_or_default();
    REQUIRED_ROOTS
        .iter()
        .map(|root| os.join(root))
        .chain(OPTIONAL_ROOTS.iter().map(|root| beside_os.join(root)))
        .filter(|root| root.is_dir())
        .collect()
}

/// The required roots `roots` is missing. `scanned_roots` silently drops a
/// directory that does not exist, so a moved crate would leave every scan
/// below passing while checking nothing.
fn missing_required_roots(roots: &[PathBuf]) -> Vec<&'static str> {
    REQUIRED_ROOTS
        .iter()
        .copied()
        .filter(|required| !roots.iter().any(|root| root.ends_with(required)))
        .collect()
}

#[test]
fn the_scan_covers_the_runtime() {
    let missing = missing_required_roots(&scanned_roots());
    assert!(
        missing.is_empty(),
        "launch-path scan roots no longer exist under {}; point REQUIRED_ROOTS at \
         where the crates moved: {missing:?}",
        os_root().display()
    );
    // Not vacuous: the facet's own app-server client is what the rule allows.
    assert!(
        !hits(APP_SERVER_SPAWNS, &[]).is_empty(),
        "no app-server spawn found anywhere; the scan or its needles have gone stale"
    );
}

/// Negative control: a renamed root is reported missing.
#[test]
fn a_renamed_scan_root_is_caught() {
    let renamed: Vec<PathBuf> = scanned_roots()
        .into_iter()
        .map(|root| {
            if root.ends_with("cairn-models/src") {
                os_root().join("cairn-models-renamed/src")
            } else {
                root
            }
        })
        .collect();
    assert_eq!(missing_required_roots(&renamed), vec!["cairn-models/src"]);
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("read source dir").flatten() {
        let path = entry.path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

/// Every `(file, line number, line)` whose code (comments stripped) contains
/// one of `needles`, outside `allowed` files.
fn hits(needles: &[&str], allowed: &[&str]) -> Vec<String> {
    let os = os_root();
    let mut found = Vec::new();
    for root in scanned_roots() {
        let mut files = Vec::new();
        rust_files(&root, &mut files);
        for file in files {
            let relative = file
                .strip_prefix(os.parent().unwrap_or(&os))
                .unwrap_or(&file)
                .to_string_lossy()
                .replace('\\', "/");
            if allowed.iter().any(|allowed| relative.ends_with(allowed)) {
                continue;
            }
            let text = std::fs::read_to_string(&file).expect("read source");
            for (index, line) in text.lines().enumerate() {
                let trimmed = line.trim_start();
                if trimmed.starts_with("//") {
                    continue;
                }
                // Comments stripped; `//` inside a string literal (a URL) stays.
                let code = match line.find(" // ") {
                    Some(at) => &line[..at],
                    None => line,
                };
                if needles.iter().any(|needle| contains_word(code, needle)) {
                    found.push(format!("{relative}:{}: {}", index + 1, line.trim()));
                }
            }
        }
    }
    found
}

/// `needle` as a whole identifier: not part of a longer name. A needle that
/// is not itself an identifier (a call or a string literal) matches as text.
fn contains_word(code: &str, needle: &str) -> bool {
    let is_ident = |c: char| c.is_alphanumeric() || c == '_';
    if !needle.chars().all(is_ident) {
        return code.contains(needle);
    }
    code.match_indices(needle).any(|(start, _)| {
        let before = code[..start].chars().next_back();
        let after = code[start + needle.len()..].chars().next();
        !before.is_some_and(is_ident) && !after.is_some_and(is_ident)
    })
}

/// Every place outside the facet allowed to name `needle`, and why. Anything
/// not listed fails.
fn outside_the_facet(needles: &[&str], allowed: &[(&str, &str)]) -> Vec<String> {
    let files: Vec<&str> = allowed.iter().map(|(file, _)| *file).collect();
    hits(needles, &files)
}

/// Starting `codex app-server`.
const APP_SERVER_SPAWNS: &[&str] = &["AppServerClient::spawn", "AppServerClient::launch"];

#[test]
fn only_the_facet_starts_an_app_server_for_a_session() {
    let found = outside_the_facet(
        APP_SERVER_SPAWNS,
        &[
            ("cairn-models/src/codex/app_server.rs", "the client itself"),
            (
                "cairn-models/src/session/codex/server.rs",
                "CodexAppServer::start_server",
            ),
            (
                "cairn-core/src/backends/codex/mod.rs",
                "a test fixture: a scripted app-server process",
            ),
            (
                "cairn-core/src/backends/codex/runtime.rs",
                "a test fixture: an in-memory pipe child exercises response demultiplexing",
            ),
            (
                "cairn-models-subscriptions/src/usage/codex.rs",
                "subscription usage probe, not a session",
            ),
            (
                "cairn-models-subscriptions/src/signin/codex.rs",
                "the sign-in flow, not a session",
            ),
        ],
    );
    assert!(
        found.is_empty(),
        "a Codex app-server started outside the facet; start it through the \
         orchestrator's `models_runtime().codex.start_server` instead:\n  {}",
        found.join("\n  ")
    );
}

/// Asking for the Claude CLI's path. A session's process is spawned only by a
/// provider on its host, so resolving a CLI elsewhere is a mechanics flow that
/// is not a session.
const CLI_RESOLUTION: &[&str] = &["claude_path()"];

#[test]
fn only_the_session_host_resolves_a_cli_to_launch() {
    let found = outside_the_facet(
        CLI_RESOLUTION,
        &[
            (
                "cairn-core/src/orchestrator/identity.rs",
                "ModelHost::claude_path, for subscription mechanics",
            ),
            (
                "cairn-models-subscriptions/src/signin/claude.rs",
                "sign-in flow",
            ),
            (
                "cairn-models/src/subscription.rs",
                "ModelHost::claude_path itself",
            ),
        ],
    );
    assert!(
        found.is_empty(),
        "a CLI resolved outside the session host; launch through the \
         orchestrator's `models_runtime()` providers instead:\n  {}",
        found.join("\n  ")
    );
}

/// A Codex subscription's credential presentation is subscription mechanics:
/// it is built only in the private crate, behind `Subscriptions`.
#[test]
fn only_subscription_support_presents_a_codex_subscription() {
    let found = hits(
        &["\"chatgptAuthTokens\""],
        &["cairn-models-subscriptions/src/codex_refresh.rs"],
    )
    .into_iter()
    .filter(|hit| !hit.starts_with("cairn-models-subscriptions/"))
    .collect::<Vec<_>>();
    assert!(
        found.is_empty(),
        "Codex subscription login params built outside cairn-models-subscriptions; \
         ask `Subscriptions::codex_session_login` instead:\n  {}",
        found.join("\n  ")
    );
}

/// No Codex Cairn launches holds a refresh token. A Codex given an `auth.json`
/// manages that credential itself and spends its refresh token whenever it
/// decides to, and the replacement it mints lands in a home Cairn does not
/// publish from, leaving the stored token already spent and the account
/// unrenewable. So every launch (sessions, pooled servers, usage probes,
/// catalog discovery) signs in through `account/login/start` with the access
/// token alone, and only the sign-in flow, which reads the credential its own
/// scratch `codex login` wrote, names the file.
#[test]
fn no_codex_launch_is_handed_an_auth_file() {
    let found = outside_the_facet(
        &["\"auth.json\""],
        &[(
            "cairn-models-subscriptions/src/signin/codex.rs",
            "sign-in reads what its scratch `codex login` wrote",
        )],
    );
    assert!(
        found.is_empty(),
        "a Codex auth file named outside sign-in; sign the app-server in with \
         `Subscriptions::codex_session_login` instead:\n  {}",
        found.join("\n  ")
    );
}

/// A managed Claude account's refresh token is spent by Cairn's refresh
/// authority alone; the CLIs it launches never hold one. A second caller of the
/// token endpoint would be a second spender, and single-use refresh tokens make
/// two spenders fork or lose the account.
#[test]
fn only_the_claude_refresh_authority_calls_the_token_endpoint() {
    let found = hits(
        &[
            "9d1c250a-e61b-44d9-88ed-5944d1962f5e",
            "platform.claude.com/v1/oauth",
            "console.anthropic.com/v1/oauth",
        ],
        &["cairn-models-subscriptions/src/claude_refresh.rs"],
    );
    assert!(
        found.is_empty(),
        "the Claude OAuth token endpoint named outside the refresh authority; \
         renew through `Subscriptions::renew_claude_credentials` or \
         `claude_credential_rejected` instead:\n  {}",
        found.join("\n  ")
    );
}
