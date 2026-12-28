const CAIRN_SYSTEM_PROMPT: &str = include_str!("agent_process/system_prompt.md");

// WHY: the marker includes its trailing newline because the authoring snippet opens with its own
// blank line and ends in one newline while the reading variant drops the line outright, so both
// substitutions reproduce the surrounding bytes.
const AUTHORING_MARKER: &str = "<!--TIER:AUTHORING-->\n";

const AUTHORING_SECTIONS: &str = include_str!("agent_process/authoring.md");

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub enum PromptProfile {
    #[default]
    Authoring,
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

const HELP_GRAMMAR: &str = r#"# Cairn Resource Reference

Cairn resources are addressed by `cairn://` URIs and reached through four verbs:
`read` (open a resource or file), `search` (find one whose address you do not
hold), `write` (mutate files and resources), and `run` (execute shell commands).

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
  Without one, Cairn writes the message from the targets and reports it.
- `commit_msg: "^"` commits with the previous commit's description. On an agent
  branch it always creates a new commit; the previous one is never rewritten.
- Your branch is the only durable record. A `run` with a `commit_msg` commits to
  the same branch; without one, its tracked changes are discarded.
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

pub fn cairn_help() -> String {
    format!(
        "{}\n{}\n{}",
        HELP_GRAMMAR,
        resource_read_catalog(),
        resource_mutation_reference()
    )
}

#[doc(hidden)]
pub fn cairn_system_prompt(profile: PromptProfile) -> String {
    let sections = match profile {
        PromptProfile::Authoring => AUTHORING_SECTIONS,
        PromptProfile::Reading => "",
    };
    CAIRN_SYSTEM_PROMPT.replace(AUTHORING_MARKER, sections)
}

#[cfg(any(test, feature = "test-utils"))]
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

#[cfg(any(test, feature = "test-utils"))]
pub(crate) fn contains_substrate_word(haystack: &str, word: &str) -> bool {
    let haystack = haystack.to_lowercase();
    let boundary = |c: Option<char>| c.is_none_or(|c| !c.is_alphanumeric());
    haystack.match_indices(word).any(|(at, _)| {
        boundary(haystack[..at].chars().next_back())
            && boundary(haystack[at + word.len()..].chars().next())
    })
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn assert_no_substrate_vocabulary(label: &str, text: &str) {
    // WHY: this skill address names the JavaScript tool form, not an executor cell.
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
        for (phrase, count) in [
            ("the message you pass *is* the commit", 1),
            ("Relative `file:` targets", 1),
            ("do not call `sleep`", 1),
            ("cairn:~/checks", 0),
            ("last action", 0),
            ("A read's budget", 0),
        ] {
            assert_eq!(authoring.matches(phrase).count(), count, "{phrase}");
        }
        assert!(HELP_GRAMMAR.contains("the previous commit's description"));
        for surface in [authoring.as_str(), HELP_GRAMMAR] {
            assert!(!surface.contains("amend"), "{surface}");
        }
        assert!(!cairn_help().contains("symlink[]"));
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
        assert!(authoring.starts_with(&reading));
        assert!(reading.ends_with("you hit.\n"), "one trailing newline");
        assert_no_substrate_vocabulary("reading system prompt", &reading);
    }
}
