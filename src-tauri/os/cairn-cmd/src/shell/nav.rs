use cairn_common::read::AffordanceSpec;
use cairn_uri::{
    build_issue_uri, canonicalize_uri_identity, parse_uri, resolve_relative, ROOT_URI,
};
use serde_json::Value;

use super::actions;

pub(crate) const BUILTINS: &[&str] = &["help", "ls", "pwd", "quit", "exit", "read", "watch"];

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Intent {
    Navigate {
        target: String,
        remember: bool,
    },
    Peek {
        target: String,
    },
    Mutate {
        target: String,
        mode: String,
        payload: Value,
        confirm: Option<String>,
    },
    Print(String),
    Watch {
        uri: String,
    },
    Quit,
    Noop,
}

pub(crate) struct Shell {
    cwd: String,
    back: Vec<String>,
    spec: Option<AffordanceSpec>,
    last_text: String,
}

impl Shell {
    pub(crate) fn new() -> Self {
        Self {
            cwd: ROOT_URI.to_string(),
            back: Vec::new(),
            spec: None,
            last_text: String::new(),
        }
    }

    pub(crate) fn cwd(&self) -> &str {
        &self.cwd
    }

    pub(crate) fn prompt(&self) -> String {
        format!("{} > ", self.cwd)
    }

    pub(crate) fn read_target(&self, target: &str) -> String {
        if target == ROOT_URI {
            "cairn://projects".to_string()
        } else {
            target.to_string()
        }
    }

    pub(crate) fn record(&mut self, text: String, spec: Option<AffordanceSpec>) {
        self.last_text = text;
        self.spec = spec;
    }

    pub(crate) fn record_peek(&mut self, text: String) {
        self.last_text = text;
    }

    pub(crate) fn arrive(&mut self, target: &str, remember: bool) {
        let identity = target.split('?').next().unwrap_or(target).to_string();
        if identity == self.cwd {
            return;
        }
        if remember {
            self.back.push(std::mem::replace(&mut self.cwd, identity));
        } else {
            self.cwd = identity;
        }
    }

    #[allow(clippy::string_slice, reason = "the end comes from find(']')")]
    fn continuation(&self) -> Option<String> {
        let (_, tail) = self.last_text.rsplit_once("continue: ")?;
        let end = tail.find(']')?;
        let target = tail[..end].trim();
        (!target.is_empty()).then(|| target.to_string())
    }

    pub(crate) fn dispatch(&mut self, line: &str) -> Intent {
        let line = line.trim();

        if line.is_empty() {
            return match self.continuation() {
                Some(target) => Intent::Peek { target },
                None => Intent::Noop,
            };
        }
        if line == "?" {
            return self.help();
        }
        if line == "-" {
            return match self.back.pop() {
                Some(previous) => Intent::Navigate {
                    target: previous,
                    remember: false,
                },
                None => Intent::Print("nowhere back to go".to_string()),
            };
        }
        if let Some(rest) = line.strip_prefix(':') {
            return self.colon(rest.trim());
        }
        if line.starts_with("file:") || line.starts_with("http://") || line.starts_with("https://")
        {
            return Intent::Peek {
                target: line.to_string(),
            };
        }

        match resolve_relative(&self.cwd, line) {
            Ok(target) => Intent::Navigate {
                target: canonicalize_uri_identity(&target),
                remember: true,
            },
            Err(message) => Intent::Print(message),
        }
    }

    fn colon(&self, rest: &str) -> Intent {
        let (verb, args) = match rest.split_once(char::is_whitespace) {
            Some((verb, args)) => (verb, args.trim()),
            None => (rest, ""),
        };
        match verb {
            "" => Intent::Print("expected a command after `:` — try `?`".to_string()),
            "help" => self.help(),
            "pwd" => Intent::Print(self.cwd.clone()),
            "quit" | "exit" => Intent::Quit,
            "read" => {
                if args.is_empty() {
                    Intent::Print("usage: :read <target>".to_string())
                } else {
                    Intent::Peek {
                        target: args.to_string(),
                    }
                }
            }
            "watch" => self.watch(),
            "ls" => Intent::Print(self.listing(args)),
            other => self.action(other, args),
        }
    }

    fn listing(&self, prefix: &str) -> String {
        let candidates =
            super::complete::candidates(&self.cwd, &self.last_text, self.spec.as_ref(), prefix);
        if candidates.is_empty() {
            format!("nothing here starts with `{prefix}`")
        } else {
            candidates.join("\n")
        }
    }

    fn watch(&self) -> Intent {
        let issue = parse_uri(&self.cwd).and_then(|resource| {
            let project = resource.project()?;
            let number = resource.issue_number()?;
            Some(build_issue_uri(project, number))
        });
        match issue {
            Some(uri) => Intent::Watch { uri },
            None => Intent::Print(format!(
                "nothing to watch at {} — :watch follows an issue, so stand inside one",
                self.cwd
            )),
        }
    }

    fn action(&self, verb: &str, args: &str) -> Intent {
        let Some(spec) = self.spec.as_ref() else {
            return Intent::Print(
                "no resource is rendered here, so there are no actions yet".to_string(),
            );
        };
        let action = match actions::resolve_verb(spec, verb) {
            Ok(action) => action,
            Err(message) => return Intent::Print(message),
        };
        let Some(target) = action.uri.clone() else {
            return Intent::Print(format!(
                "`{}` acts on {}, which this location does not name",
                actions::verb_slug(&action.label),
                action.uri_template
            ));
        };
        if action.mode == "run" {
            return Intent::Print(format!(
                "`{}` is invoked with run, not written: {}",
                actions::verb_slug(&action.label),
                action.example
            ));
        }
        let payload = match actions::build_payload(action, args) {
            Ok(payload) => payload,
            Err(message) => return Intent::Print(message),
        };
        Intent::Mutate {
            target: target.clone(),
            mode: action.mode.clone(),
            payload,
            confirm: (action.mode == "delete").then(|| format!("delete {target}?")),
        }
    }

    fn help(&self) -> Intent {
        let mut out = String::new();
        match self.spec.as_ref() {
            None => out.push_str("nothing rendered here yet.\n"),
            Some(spec) => {
                out.push_str(&format!("{} — {}\n", self.cwd, spec.name));
                if !spec.actions.is_empty() {
                    out.push_str("\nactions\n");
                    for action in &spec.actions {
                        let keys = [
                            describe_keys("required", &action.required),
                            describe_keys("optional", &action.optional),
                        ]
                        .into_iter()
                        .flatten()
                        .collect::<Vec<_>>()
                        .join("; ");
                        out.push_str(&format!(
                            "  :{:<24} {}{}{}{}\n",
                            actions::verb_slug(&action.label),
                            action.mode,
                            if keys.is_empty() {
                                String::new()
                            } else {
                                format!(" · {keys}")
                            },
                            action.warning.as_deref().unwrap_or_default(),
                            actions::shorthand(spec, action, BUILTINS)
                                .map(|short| format!(" · or :{short}"))
                                .unwrap_or_default()
                        ));
                    }
                }
                if !spec.links.is_empty() {
                    out.push_str("\nlinks\n");
                    for link in &spec.links {
                        out.push_str(&format!(
                            "  {:<24} {}\n",
                            link.label,
                            link.uri.as_deref().unwrap_or(&link.uri_template)
                        ));
                    }
                }
                if !spec.filters.is_empty() {
                    out.push_str("\nfilters (append as ?key=value)\n");
                    for filter in &spec.filters {
                        out.push_str(&format!("  {}={}\n", filter.key, filter.values));
                    }
                }
            }
        }
        out.push_str(
            "\nalways\n  <segment> navigate   .. up   . re-read   - back   <enter> next page\n  \
             :ls [prefix]  :pwd  :read <target>  :watch  :help  :quit\n",
        );
        Intent::Print(out)
    }
}

fn describe_keys(lead: &str, keys: &[cairn_common::read::KeyInfo]) -> Option<String> {
    if keys.is_empty() {
        return None;
    }
    Some(format!(
        "{lead} {}",
        keys.iter()
            .map(|key| format!("{}({})", key.key, key.ty))
            .collect::<Vec<_>>()
            .join(", ")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::read::{ActionSpec, KeyInfo};

    fn key(name: &str) -> KeyInfo {
        KeyInfo {
            key: name.to_string(),
            ty: "str".to_string(),
            note: String::new(),
            aliases: Vec::new(),
        }
    }

    fn action(label: &str, mode: &str, uri: &str, required: Vec<KeyInfo>) -> ActionSpec {
        ActionSpec {
            authority: Default::default(),
            label: label.to_string(),
            mode: mode.to_string(),
            uri_template: "cairn://p/{project}/{number}".to_string(),
            uri: Some(uri.to_string()),
            required,
            optional: Vec::new(),
            example: String::new(),
            warning: None,
            guidance: None,
        }
    }

    // WHY: the affordance projection lives in cairn-core, met only over the wire, so its shape is
    // written out here.
    fn issue_spec() -> AffordanceSpec {
        AffordanceSpec {
            facts: Default::default(),
            kind: "issue".to_string(),
            name: "Issue".to_string(),
            links: Vec::new(),
            filters: Vec::new(),
            actions: vec![
                action("patch issue", "patch", "cairn://p/cairn/4279", Vec::new()),
                action(
                    "append comment",
                    "append",
                    "cairn://p/cairn/4279",
                    vec![key("content")],
                ),
                action("delete issue", "delete", "cairn://p/cairn/4279", Vec::new()),
                action(
                    "append message",
                    "append",
                    "cairn://p/cairn/4279/messages",
                    vec![key("content")],
                ),
            ],
        }
    }

    #[test]
    fn a_run_action_prints_its_invocation_instead_of_writing() {
        let mut shell = Shell::new();
        navigate(&mut shell, "models/decide");
        let mut spec = issue_spec();
        spec.actions[0].label = "answer typed questions".to_string();
        spec.actions[0].mode = "run".to_string();
        spec.actions[0].uri = Some("cairn://models/decide".to_string());
        spec.actions[0].example =
            "run({commands:[{target:\"cairn://models/decide\"}]})".to_string();
        shell.record(String::new(), Some(spec));
        match shell.dispatch(":answer") {
            Intent::Print(text) => assert!(text.contains("invoked with run"), "{text}"),
            other => panic!("expected a printed invocation, got {other:?}"),
        }
    }

    fn navigate(shell: &mut Shell, line: &str) -> String {
        match shell.dispatch(line) {
            Intent::Navigate { target, remember } => {
                shell.arrive(&target, remember);
                target
            }
            other => panic!("expected navigation for {line:?}, got {other:?}"),
        }
    }

    #[test]
    fn the_operators_sketch_walks_and_climbs() {
        let mut shell = Shell::new();
        assert_eq!(shell.cwd(), "cairn://");
        assert_eq!(navigate(&mut shell, "p/cairn"), "cairn://p/cairn");
        assert_eq!(navigate(&mut shell, "4279"), "cairn://p/cairn/4279");
        assert_eq!(
            navigate(&mut shell, "1/builder"),
            "cairn://p/cairn/4279/1/builder"
        );
        assert_eq!(navigate(&mut shell, ".."), "cairn://p/cairn/4279");
    }

    #[test]
    fn back_undoes_each_move_in_turn_then_says_there_is_no_more() {
        let mut shell = Shell::new();
        navigate(&mut shell, "p/cairn");
        navigate(&mut shell, "4279");
        navigate(&mut shell, "..");
        assert_eq!(navigate(&mut shell, "-"), "cairn://p/cairn/4279");
        assert_eq!(navigate(&mut shell, "-"), "cairn://p/cairn");
        assert_eq!(navigate(&mut shell, "-"), "cairn://");
        assert!(matches!(shell.dispatch("-"), Intent::Print(_)));
    }

    #[test]
    fn the_root_is_displayed_bare_and_read_as_the_project_list() {
        let shell = Shell::new();
        assert_eq!(shell.prompt(), "cairn:// > ");
        assert_eq!(shell.read_target("cairn://"), "cairn://projects");
        assert_eq!(shell.read_target("cairn://p/cairn"), "cairn://p/cairn");
    }

    #[test]
    fn a_query_scopes_the_read_without_becoming_the_location() {
        let mut shell = Shell::new();
        navigate(&mut shell, "p/cairn");
        assert_eq!(
            navigate(&mut shell, "4279?grep=Status"),
            "cairn://p/cairn/4279?grep=Status"
        );
        assert_eq!(shell.cwd(), "cairn://p/cairn/4279");
    }

    #[test]
    fn an_unresolvable_line_prints_and_leaves_the_cursor_alone() {
        let mut shell = Shell::new();
        navigate(&mut shell, "p/cairn");
        navigate(&mut shell, "4279");
        assert!(matches!(shell.dispatch("zz/builder"), Intent::Print(_)));
        assert_eq!(shell.cwd(), "cairn://p/cairn/4279");
    }

    #[test]
    fn a_bare_name_under_a_project_is_a_thread_address() {
        let mut shell = Shell::new();
        navigate(&mut shell, "p/cairn");
        assert_eq!(
            shell.dispatch("general"),
            Intent::Navigate {
                target: "cairn://p/cairn/t/general".to_string(),
                remember: true,
            }
        );
    }

    #[test]
    fn files_and_web_pages_are_looked_at_not_stood_on() {
        let mut shell = Shell::new();
        assert_eq!(
            shell.dispatch("file:src/lib.rs"),
            Intent::Peek {
                target: "file:src/lib.rs".to_string()
            }
        );
        assert_eq!(
            shell.dispatch(":read https://example.com"),
            Intent::Peek {
                target: "https://example.com".to_string()
            }
        );
        assert_eq!(shell.cwd(), "cairn://");
    }

    #[test]
    fn a_bare_enter_follows_the_continuation_footer_and_nothing_else() {
        let mut shell = Shell::new();
        assert_eq!(shell.dispatch(""), Intent::Noop);
        shell.record(
            "body\n[lines 1–5 of 90 — continue: cairn://p/cairn/4279?offset=5&limit=5]".to_string(),
            None,
        );
        assert_eq!(
            shell.dispatch(""),
            Intent::Peek {
                target: "cairn://p/cairn/4279?offset=5&limit=5".to_string()
            }
        );
    }

    #[test]
    fn a_comment_is_written_with_no_issue_specific_code_in_the_shell() {
        let mut shell = Shell::new();
        navigate(&mut shell, "p/cairn");
        navigate(&mut shell, "4279");
        shell.record(String::new(), Some(issue_spec()));
        assert_eq!(
            shell.dispatch(":comment ship it"),
            Intent::Mutate {
                target: "cairn://p/cairn/4279".to_string(),
                mode: "append".to_string(),
                payload: serde_json::json!({"content": "ship it"}),
                confirm: None,
            }
        );
        assert_eq!(
            shell.dispatch(":comment it's green now"),
            Intent::Mutate {
                target: "cairn://p/cairn/4279".to_string(),
                mode: "append".to_string(),
                payload: serde_json::json!({"content": "it's green now"}),
                confirm: None,
            }
        );
    }

    #[test]
    fn start_execution_files_on_the_issue_and_help_says_what_it_replaces() {
        let contract =
            cairn_common::contract::contract_for(cairn_uri::ResourceKind::Issue).unwrap();
        let cross = &contract.cross_actions[0];
        let warning = cross.presentation.unwrap().warning.unwrap();
        let mut start = action(
            cross.label,
            cross.mode.as_str(),
            "cairn://p/cairn/4279/executions",
            Vec::new(),
        );
        start.warning = Some(warning.to_string());
        let mut spec = issue_spec();
        spec.actions.push(start);

        let mut shell = Shell::new();
        navigate(&mut shell, "p/cairn");
        navigate(&mut shell, "4279");
        shell.record(String::new(), Some(spec));
        assert_eq!(
            shell.dispatch(":start-execution"),
            Intent::Mutate {
                target: "cairn://p/cairn/4279/executions".to_string(),
                mode: "append".to_string(),
                payload: serde_json::json!({}),
                confirm: None,
            }
        );
        let Intent::Print(help) = shell.dispatch("?") else {
            panic!("expected help")
        };
        assert!(
            help.lines()
                .any(|line| line.contains(":start-execution") && line.contains(warning)),
            "{help}"
        );
    }

    #[test]
    fn an_action_before_anything_is_rendered_says_so() {
        let mut shell = Shell::new();
        assert!(matches!(shell.dispatch(":comment hi"), Intent::Print(_)));
    }

    #[test]
    fn watching_resolves_the_issue_containing_the_cursor() {
        let mut shell = Shell::new();
        navigate(&mut shell, "p/cairn");
        navigate(&mut shell, "4279");
        navigate(&mut shell, "1/builder");
        assert_eq!(
            shell.dispatch(":watch"),
            Intent::Watch {
                uri: "cairn://p/cairn/4279".to_string()
            }
        );
        let mut root = Shell::new();
        assert!(matches!(root.dispatch(":watch"), Intent::Print(_)));
    }

    #[test]
    fn help_lists_the_current_resources_actions_as_commands() {
        let mut shell = Shell::new();
        navigate(&mut shell, "p/cairn");
        navigate(&mut shell, "4279");
        let spec = issue_spec();
        shell.record(String::new(), Some(spec.clone()));
        let Intent::Print(text) = shell.dispatch("?") else {
            panic!("expected help")
        };
        for action in &spec.actions {
            let command = format!(":{}", actions::verb_slug(&action.label));
            assert!(text.contains(&command), "{command} missing from\n{text}");
        }
        assert!(text.contains("content(str)"), "{text}");
        assert!(text.contains("or :comment"), "{text}");
        assert!(!text.contains("or :append"), "{text}");
        assert_eq!(
            actions::resolve_verb(&spec, "comment").unwrap().label,
            "append comment"
        );
        assert!(text.contains(":quit"), "{text}");
    }

    #[test]
    fn listing_narrows_by_prefix_and_switches_to_commands_at_a_colon() {
        let mut shell = Shell::new();
        navigate(&mut shell, "p/cairn");
        navigate(&mut shell, "4279");
        shell.record(
            "cairn://p/cairn/4279/1/builder\ncairn://p/cairn/4279/1/planner".to_string(),
            Some(issue_spec()),
        );
        let Intent::Print(places) = shell.dispatch(":ls 1/") else {
            panic!("expected a listing")
        };
        assert_eq!(places, "1/builder\n1/planner");
        let Intent::Print(commands) = shell.dispatch(":ls :") else {
            panic!("expected a listing")
        };
        assert!(commands.contains(":append-comment"), "{commands}");
    }

    #[test]
    fn quitting_is_recognized_by_both_spellings() {
        let mut shell = Shell::new();
        assert_eq!(shell.dispatch(":quit"), Intent::Quit);
        assert_eq!(shell.dispatch(":exit"), Intent::Quit);
    }
}
