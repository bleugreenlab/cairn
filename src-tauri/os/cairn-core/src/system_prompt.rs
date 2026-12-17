//! Shared Cairn system prompt content.
//!
//! The base system prompt is bundled into the binary and shared across
//! backends (Claude, Codex, future engines). Keep all global guardrails and
//! instructions in `system_prompt.md` so every backend runs with identical
//! containment.

/// Cairn's base system prompt (compiled into the binary).
///
/// Shared across backends as the first system-prompt segment, so every backend
/// receives the same global harness contract.
const CAIRN_SYSTEM_PROMPT: &str = include_str!("agent_process/system_prompt.md");

/// Sentinel line at the end of `system_prompt.md` where the authoring sections
/// are substituted in. The trailing newline is part of the marker so either
/// substitution reproduces the surrounding bytes precisely: the authoring
/// snippet opens with its own blank line and ends in exactly one newline, and
/// the reading variant drops the line outright.
const AUTHORING_MARKER: &str = "<!--TIER:AUTHORING-->\n";

/// The sections only a role that changes files needs: the version-control
/// contract and where to place what it learns.
const AUTHORING_SECTIONS: &str = include_str!("agent_process/authoring.md");

/// Which variant of the shared Cairn segment a session receives.
///
/// Each variant is byte-stable, so each content-addresses and prompt-caches on
/// its own, and the reading variant is a strict prefix of the authoring one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum PromptProfile {
    /// A role that changes files and commits: the full harness contract.
    #[default]
    Authoring,
    /// A role whose agent definition declares `readOnly`: it reads and reports,
    /// so it is told nothing about commits, checks, or where to file findings.
    Reading,
}

impl PromptProfile {
    pub(crate) fn for_agent(read_only: bool) -> Self {
        if read_only {
            Self::Reading
        } else {
            Self::Authoring
        }
    }
}

use cairn_common::contract::{contract_for, KeySpec, KeyType, RESOURCE_CONTRACTS, RUN_TARGETS};

fn format_keys(specs: &[KeySpec]) -> String {
    specs
        .iter()
        .map(KeySpec::display)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Render the resource-mutation reference for the system prompt directly from
/// the `RESOURCE_CONTRACTS` table, so the agent-facing payload schema never
/// drifts from the dispatcher's gate. Each mutable resource lists its modes,
/// required (typed) and optional payload keys, and — where the payload nests
/// (arrays/objects) — a copy-paste example.
fn resource_mutation_reference() -> String {
    let mut out = String::from(
        "## Resource Mutations\n\n\
         `write` mutates a resource by URI. Keys are typed; [optional]. \
         Node-relative `cairn:~/...` targets resolve to your own node; project-relative \
         `cairn:@/...` targets resolve to its project. An \
         unsupported mode or a missing required key is rejected with the \
         resource's valid mutations and an example.\n\n",
    );
    for contract in RESOURCE_CONTRACTS {
        if contract.mutations.is_empty() {
            continue;
        }
        out.push_str(&format!("- `{}`\n", contract.uri_template));
        for spec in contract.mutations {
            let mut line = format!("  - {}: ", spec.mode.as_str());
            if spec.required.is_empty() {
                line.push_str("(no required keys)");
            } else {
                line.push_str(&format_keys(spec.required));
            }
            if !spec.optional.is_empty() {
                line.push_str(&format!(" [{}]", format_keys(spec.optional)));
            }
            out.push_str(&line);
            out.push('\n');
            // Arrays/objects are where agents guess the shape wrong; show the
            // example for those (tasks, questions, todos, ...).
            let nests = spec
                .required
                .iter()
                .chain(spec.optional.iter())
                .any(|k| matches!(k.ty, KeyType::Array(_) | KeyType::Object));
            if nests {
                out.push_str(&format!("    e.g. {}\n", spec.example));
            }
        }
    }
    out.push_str(&resource_run_reference());
    out
}

/// The resources `run` invokes rather than `write` mutates, each with the
/// named arguments its `payload.args_json` takes.
fn resource_run_reference() -> String {
    let mut out = String::from(
        "\n## Run Targets\n\n\
         `run` invokes these resources as host items, passing named arguments in \
         `payload.args_json`. Keys are typed; [optional].\n\n",
    );
    for target in RUN_TARGETS {
        let Some(contract) = contract_for(target.kind) else {
            continue;
        };
        out.push_str(&format!(
            "- `{}` — {}\n  - run: {}",
            contract.uri_template,
            target.label,
            format_keys(target.required)
        ));
        if !target.optional.is_empty() {
            out.push_str(&format!(" [{}]", format_keys(target.optional)));
        }
        out.push_str(&format!("\n    e.g. {}\n", target.example));
    }
    out
}

/// Grammar and cross-cutting mechanics the per-resource table can't express:
/// the URI component glossary, the `cairn:~` vs canonical distinction, and the
/// `write` mechanics (commit_msg, preview/apply, terminals, blocking
/// tasks/questions). Served only by `cairn://help`, on demand: no part of this
/// page, the read catalog, or the mutation matrix is injected into a session's
/// system prompt, which points at `cairn://help` instead.
const HELP_GRAMMAR: &str = r#"# Cairn Resource Reference

Cairn resources are addressed by `cairn://` URIs and reached through three verbs:
`read` (fetch a resource or file), `write` (mutate files and resources), and
`run` (execute shell commands).

## URI grammar

Canonical project-scoped URIs use the explicit `p` namespace token:
`cairn://p/PROJECT/...`. Home-relative URIs (`cairn:~/...`) resolve against your
own node's job — use them to address your own todos, tasks, questions, and
terminals without spelling out the full path.

Components:
- `p` — explicit project-scope namespace token
- PROJECT — project key, uppercase (e.g. `CAIRN`)
- NUMBER — issue number (e.g. `123`)
- EXEC — execution sequence (1, 2, 3, ...); required for all node/task URIs
- NODE — node name (e.g. `Planner`, `builder-1`)
- SLUG — terminal identifier (e.g. `dev-server`)
- NAME — task name; duplicates get a `-N` suffix (`Explore`, `Explore-2`)
- RUN_SEQ / EVENT_SEQ — positive integers identifying a single event; never UUIDs

Legacy root-as-project forms such as `cairn://PROJECT/NUMBER` are invalid; always
use `cairn://p/PROJECT/...`.

## write mechanics

`write` applies an ordered list of file and resource mutations. Behavior that
spans resources rather than belonging to any single one:

- Every item is `{target, mode, payload}`. File-target keys (`content`, `diff`,
  `patch`, `old_string`/`new_string`, `replace_all`) ride under `payload`,
  exactly where resource-target keys live.
- `commit_msg: "Add X"` commits the batch's file-target changes as a new commit.
- `commit_msg: "^"` amends the previous commit (for multi-file atomic changes).
- Your branch is the only durable record. `write` requires a `commit_msg` for
  file-target edits, and a mutating `run` commits to the same branch; without a
  `commit_msg`, a run's changes are undone.
- When the base branch advances, nothing happens to your branch until your next
  commit, a check or run that names it, or a merge needs the current base; then
  Cairn carries it onto the base once. Resolve any reported conflict with
  ordinary file writes; do not rebase or force-push by hand.
- Relative `file:` targets address the project root, and repository commands
  execute through `run`. Your `run` batches, terminals, and REPLs share one
  working directory, so a command validated with `run` behaves identically in a
  terminal. Installed packages and `$TMPDIR` persist there as on any machine —
  convenient, never durable storage; only committed work keeps.
- `preview: true` validates and computes the change report without side effects
  and needs no `commit_msg`, returning an `apply_uri`; land it by re-submitting a
  single item with `mode: "apply"`, that URI, and the `commit_msg` that commits
  the edits (apply is the step that writes). A bare `mode: "rename"` is
  preview-shaped the same way. Apply is same-run only and rejects stale targets.
- Terminals are long-lived resources: `create` starts one, `append` sends input,
  `delete` stops it (see the terminal entries in the mutation matrix).
- Services are project-declared supervised processes at
  `cairn://p/PROJECT/services/<name>`, with `/status` and `/log` beneath each:
  `patch {action}` starts, stops, or restarts one, and `append {method, params}`
  calls it and returns the result in the change report.
- Appending to your node's `cairn:~/tasks` spawns sub-agents; appending to
  `cairn:~/questions` asks the user. Both block until results return and then
  resume your turn, and multiple task appends in one call run in parallel.
  `background: true` returns immediately (task URIs for tasks) without waiting.
  A `cairn://requests` append with `wait` (the default for `fenced_command`)
  blocks the same way until the operator's run returns.
- A write that crosses a named authority boundary raises an operator card
  unless a grant already covers it, and suspends your turn until the operator
  answers: a capability-bearing `cairn://settings` section, a workspace
  `cairn://mcp` server, a queue park, unpark or unpin, a branch's catch-up
  mode, a machine-service selection, an account sign-in or usage reset, a
  served-API client grant, inference records, and a stored object's removal.
  Each such affordance action is tagged `(operator approval)`, and its full
  contract says which payloads wait.
"#;

/// Render the read-side catalog from the contract table: every resource's URI
/// template, name, description, and its read-query projections (`?key=values`).
/// This is the read surface the mutation reference never showed.
fn resource_read_catalog() -> String {
    let mut out = String::from(
        "## Read catalog\n\n\
         Every readable resource and its read-query projections (`?key=values`), \
         fetched with the `read` tool.\n\n",
    );
    for contract in RESOURCE_CONTRACTS {
        out.push_str(&format!(
            "- `{}` — {}: {}\n",
            contract.uri_template, contract.name, contract.description
        ));
        for proj in contract.read_projections {
            out.push_str(&format!("    - `?{}={}`\n", proj.key, proj.values));
        }
    }
    out
}

/// The full self-describing help page: grammar + mechanics, the read catalog,
/// and the mutation matrix. Served by `cairn://help` as the complete on-demand
/// resource reference.
pub fn cairn_help() -> String {
    format!(
        "{}\n{}\n{}",
        HELP_GRAMMAR,
        resource_read_catalog(),
        resource_mutation_reference()
    )
}

/// The Cairn system prompt: the verb model, an address glossary, and, for an
/// authoring role, the version-control contract and the placing ladder. Flag
/// and payload grammar lives in the MCP tool descriptions and the complete
/// resource reference in `cairn://help`; neither is repeated here.
pub(crate) fn cairn_system_prompt(profile: PromptProfile) -> String {
    let sections = match profile {
        PromptProfile::Authoring => AUTHORING_SECTIONS,
        PromptProfile::Reading => "",
    };
    CAIRN_SYSTEM_PROMPT.replace(AUTHORING_MARKER, sections)
}

/// Substrate vocabulary that must never reach agent-facing text.
///
/// The normalcy invariant (`docs/execution-fabric.md`) is that an agent behaving
/// as if its working directory is an ordinary repository checkout must never be
/// wrong. These words are correct internally and wrong in anything an agent
/// reads, because each one names a mechanism the agent cannot act on. Shared by
/// the prompt and orientation-block guards.
#[cfg(test)]
pub(crate) const SUBSTRATE_VOCABULARY: &[&str] = &[
    "cell",
    "cells",
    "lease",
    "leases",
    "coordinate",
    "coordinates",
    "materialization",
    "materializations",
    "occupancy",
    "occupant",
    "epoch",
    "incarnation",
    "residence",
    "residency",
    "residencies",
];

/// Whole-word, case-insensitive containment. Substring matching would flag
/// "please" for `lease` and "excellent" for `cell`.
#[cfg(test)]
pub(crate) fn contains_substrate_word(haystack: &str, word: &str) -> bool {
    let haystack = haystack.to_lowercase();
    let boundary = |c: Option<char>| c.is_none_or(|c| !c.is_alphanumeric());
    haystack.match_indices(word).any(|(at, _)| {
        boundary(haystack[..at].chars().next_back())
            && boundary(haystack[at + word.len()..].chars().next())
    })
}

/// Assert a piece of agent-facing text carries no substrate vocabulary.
#[cfg(test)]
pub(crate) fn assert_no_substrate_vocabulary(label: &str, text: &str) {
    // This skill address names the JavaScript tool form, not an executor cell.
    let prose = text.replace("(cairn://skills/js-cells)", "");
    for word in SUBSTRATE_VOCABULARY {
        assert!(
            !contains_substrate_word(&prose, word),
            "{label} leaks substrate vocabulary `{word}`: an agent cannot act on it"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authoring_prompt_carries_each_contract_once() {
        let authoring = cairn_system_prompt(PromptProfile::Authoring);
        assert!(!authoring.contains("<!--"));
        assert_eq!(authoring.matches("## Version Control").count(), 1);
        assert_eq!(authoring.matches("## Placing What You Learn").count(), 1);
        // Each rule has one home in the shared segment. The check-request
        // recipe lives in Project checks and the artifact rule in the
        // Output artifact section, so neither appears here.
        for (phrase, count) in [
            ("must carry a `commit_msg`", 1),
            ("Relative `file:` targets", 1),
            ("do not call `sleep`", 1),
            ("cairn:~/checks", 0),
            ("last action", 0),
            ("A read's budget", 0),
        ] {
            assert_eq!(authoring.matches(phrase).count(), count, "{phrase}");
        }
        assert!(authoring.ends_with("land.\n"), "one trailing newline");
        assert_no_substrate_vocabulary("authoring system prompt", &authoring);
    }

    #[test]
    fn the_verb_model_offers_the_run_request_before_questions() {
        let prompt = cairn_system_prompt(PromptProfile::Reading);
        let request = prompt
            .find("kind:\"fenced_command\"")
            .expect("the run request's filing");
        let question = prompt
            .find("`cairn:~/questions` append")
            .expect("the question");
        let direct = prompt
            .find("if your own `run` would run the command, Cairn runs it directly")
            .expect("requests that need no approval run directly");
        assert!(
            request < direct && direct < question,
            "a run request is the first move"
        );
        assert!(prompt.contains("Never write the operator a list of shell commands"));
    }

    /// The verb model tells every agent that appending `content` sends a
    /// message at each address kind it names. The write gate routes only what
    /// the resource contracts declare, so each named kind must declare that
    /// append; dropping one from a contract silently turns the instruction into
    /// a refusal.
    #[test]
    fn every_address_the_message_instruction_names_accepts_a_content_append() {
        use cairn_common::contract::ChangeMode;
        use cairn_uri::ResourceKind as K;
        let prompt = cairn_system_prompt(PromptProfile::Reading);
        assert!(prompt.contains(
            "Send a message by appending `content` to a messages, issue, node, or task URI"
        ));
        for kind in [
            K::ProjectMessages,
            K::IssueMessages,
            K::NodeMessages,
            K::TaskMessages,
            K::Issue,
            K::Node,
            K::Task,
        ] {
            let append = contract_for(kind)
                .and_then(|contract| contract.mutation(ChangeMode::Append))
                .unwrap_or_else(|| panic!("{kind:?} declares no append"));
            assert!(
                append.required.iter().any(|key| key.key == "content"),
                "{kind:?}'s append does not take content"
            );
        }
    }

    #[test]
    fn reading_prompt_is_the_shared_prefix_without_authoring_sections() {
        let reading = cairn_system_prompt(PromptProfile::Reading);
        let authoring = cairn_system_prompt(PromptProfile::Authoring);
        assert!(!reading.contains("<!--"));
        for section in [
            "## Version Control",
            "## Placing What You Learn",
            "commit_msg",
        ] {
            assert!(!reading.contains(section), "{section}");
        }
        // Byte-identical up to where the authoring sections begin, so the two
        // variants share their cached prefix.
        assert!(authoring.starts_with(&reading));
        assert!(reading.ends_with("you hit.\n"), "one trailing newline");
        assert_no_substrate_vocabulary("reading system prompt", &reading);
    }
}
