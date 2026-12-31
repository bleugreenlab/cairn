use super::specs::{NO_CROSS_ACTIONS, NO_RELATED};
use super::types::*;
use cairn_uri::ResourceKind;

pub(crate) const REQUESTS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Requests,
    uri_template: "cairn://requests",
    name: "Operator requests",
    description: "Durable requests on this install. Filing returns immediately and joins equal open requests. Origin and wake destination come from the authenticated live run, never the payload. Known kinds without a registered consumer refuse by name before creating work. Acceptance and decline are operator-proven desktop commands, not resource mutations.",
    read_projections: &[
        ProjectionSpec { key: "status", values: "open | accepted | acting | done | failed | declined | withdrawn" },
        ProjectionSpec { key: "kind", values: "rebuild | lift_drain | fenced_command | secret_slot | upstream_contribution | create_thread | search_upgrade | grant | create_bucket | settings_change | project_preferences" },
        ProjectionSpec { key: "requester", values: "canonical requester origin URI" },
        ProjectionSpec { key: "waiting", values: "canonical waiting issue or thread URI" },
        ProjectionSpec { key: "offset", values: "requests skipped in recent update order (default 0)" },
        ProjectionSpec { key: "limit", values: "requests per page, 1–199 (default 25)" },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[
            KeySpec::new("kind", KeyType::Str, "rebuild | lift_drain | fenced_command (run one command once in the operator's shell; Cairn's own logs and this project's pull requests are reads, cairn://logs and cairn://p/PROJECT/pull-requests; a plain gh pr list of this repository is answered with the listing) | secret_slot (the operator stores a named secret for one consumer; you never see the value) | upstream_contribution (only from a job stewarding an upstream PR: the operator accepts one act on it) | grant (a standing grant of reach under a label your project's runs then cite with run's grants:[label]: a host login over ssh, or a signed-in tool such as gh; check cairn://grants?view=reach first, ask when the reach will be needed again). create_thread is filed only by appending {name, jurisdiction} to a threads collection, never here. search_upgrade is filed only by Cairn when a local index upgrade is pending. create_bucket is filed only by Cairn's bucket service for a run acting for the owning thread, never here. settings_change is filed by patching the settings section, never here. project_preferences is filed by a thread writing cairn:@/preferences, never here"),
            KeySpec::new("rationale", KeyType::Str, "nonblank requester rationale; untrusted content"),
        ],
        optional: &[
            KeySpec::new("command", KeyType::Str, "fenced_command: the exact bash command, run once in the operator's shell; its output returns to this call"),
            KeySpec::new("cwd", KeyType::Str, "fenced_command: directory inside your checkout, default its root; a directory elsewhere becomes a leading cd"),
            KeySpec::new("timeout", KeyType::Duration, "fenced_command: duration string (e.g. \"15m\" or \"90s\") or integer milliseconds; default and ceiling are the run batch ceiling"),
            KeySpec::new("executor", KeyType::Str, "fenced_command or grant: executor public name; default the operator's desktop machine"),
            KeySpec::new("sandbox", KeyType::Str, "fenced_command: \"none\" to run with no sandbox, for a tool that refuses inside any sandbox (Apple log, ps, sudo, tccutil). Omitted, Cairn retries once with none if the tool refuses, from the start, so it can take up to twice the timeout"),
            KeySpec::new("declared", KeyType::Str, "fenced_command: a project-declared approved command by name, instead of command"),
            KeySpec::new("params", KeyType::Object, "fenced_command: the declared command's params by name"),
            KeySpec::new("slot", KeyType::Object, "secret_slot: {name, scope?:\"workspace\"|{project}, label, description?, fields:[{name,label}], consumer:{kind:\"storage_backend\"}|{kind:\"mcp_server\",server}, audience?}; never a value"),
            KeySpec::new("suggestedImport", KeyType::Object, "secret_slot: {path, map:{field: ENV_KEY}}, a host env file the operator may import from"),
            KeySpec::new("rotate", KeyType::Bool, "secret_slot: replace a filled slot's value (default false: a filled, matching slot is reported as it is)"),
            KeySpec::new("act", KeyType::Str, "upstream_contribution: \"update\" fast-forwards the upstream PR's head branch on origin to your branch's head and, with `title` or `body`, edits the PR (a title or body alone edits without pushing); \"comment\" replies under the comment `inReplyTo` names. The PR, branch and commits come from your job, never the payload. `open` is filed by Cairn from a cut job's PR step, never by an agent"),
            KeySpec::new("title", KeyType::Str, "upstream_contribution update: the PR's new title; your draft, shown to the operator as agent-written"),
            KeySpec::new("body", KeyType::Str, "upstream_contribution update: the PR's new body (headings the project reserves are written by the operator on the card); comment: the reply"),
            KeySpec::new("inReplyTo", KeyType::Str, "upstream_contribution comment: the GitHub address of the comment you answer, exactly as an activity message gave it"),
            KeySpec::new("label", KeyType::Str, "grant: the name runs cite (`sgpd-rig`): lowercase letters, digits, hyphens"),
            KeySpec::new("reach", KeyType::Array(&KeyType::Object), "grant: what it opens, each {kind:\"host\", account:\"user@host\"} (ssh with the operator's keys) or {kind:\"tool\", tool:\"gh\", account?} (the account is observed on the machine, never taken from you)"),
            KeySpec::new("lifetime", KeyType::Str, "grant: \"always\" (default: every run in your project until the operator revokes it) or \"once\" (this run only); the card says which, and the operator accepts or declines it"),
            KeySpec::new("waiting", KeyType::Array(&KeyType::Str), "canonical issue or thread URIs; defaults to your issue or thread"),
            KeySpec::new("wait", KeyType::Bool, "whether this call holds for the outcome; default true for fenced_command"),
            KeySpec::new("target", KeyType::Str, "lift_drain only: the canonical executor URI (cairn://executors/<name>)"),
            KeySpec::new("requirements", KeyType::Object, "rebuild: {commits:[...]}, up to 100 commits on main the build must contain, each a full id, a unique prefix (the 12-character id Cairn prints), or any revision vcs/* to= accepts (a branch, a node URI); stored as full ids. Omitted, main as it is now")
                .with_nested(&[KeySpec::new("commits", KeyType::Array(&KeyType::Str), "")], true),
        ],
        authority: Authority::Anyone,
        label: "file or join an operator request",
        example: r#"write({changes:[{target:"cairn://requests",mode:"append",payload:{kind:"fenced_command",command:"gh auth status",rationale:"Check which account gh is signed in as",timeout:"90s"}}]})"#,
    }],
};

pub(crate) const REQUEST_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Request,
    uri_template: "cairn://requests/{n}",
    name: "Operator request",
    description: "One durable request identity, addressed by its number, with requester contributions, actor facts and attempt history. A run request (fenced_command) reads first as its command, where it runs, and its latest result. Withdrawing removes only this authenticated origin's open contribution; it cannot cancel an accepted act. No resource mutation can accept, decline, set status, or write actor facts.",
    read_projections: &[
        ProjectionSpec { key: "format", values: "json: complete request record, including exact stored documents and output; omit for text" },
        ProjectionSpec { key: "section", values: "output: a run request's stored output alone" },
        ProjectionSpec { key: "offset", values: "lines skipped" },
        ProjectionSpec { key: "limit", values: "lines shown" },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[KeySpec::new("withdraw", KeyType::Bool, "must be true")],
        optional: &[
            KeySpec::new("origin", KeyType::Str, "canonical filing origin; defaults to your own contribution or your sole eligible child issue"),
            KeySpec::new("reason", KeyType::Str, "nonblank reason relayed to the withdrawn filer"),
        ],
        authority: Authority::Anyone,
        label: "withdraw an open contribution of your origin or a child issue currently routed to your thread",
        example: r#"write({changes:[{target:"cairn://requests/12",mode:"patch",payload:{withdraw:true}}]})"#,
    }],
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::requests::RequestKind;

    #[test]
    fn the_affordance_names_every_kind_and_the_run_request_shape() {
        let projected = REQUESTS_CONTRACT
            .read_projections
            .iter()
            .find(|projection| projection.key == "kind")
            .unwrap()
            .values;
        let append = &REQUESTS_CONTRACT.mutations[0];
        let required = format!("{:?}", append.required);
        for kind in RequestKind::ALL {
            assert!(projected.contains(kind.as_str()), "{projected}");
            assert!(required.contains(kind.as_str()), "{required}");
        }
        assert!(append.optional.iter().any(|key| key.key == "command"));
        assert!(append.optional.iter().any(|key| key.key == "waiting"));
        assert!(append.example.contains("kind:\"fenced_command\",command:"));
        assert!(append.optional.iter().any(|key| key.key == "slot"));
        let act = append.optional.iter().find(|key| key.key == "act").unwrap();
        assert!(format!("{act:?}").contains("update"), "{act:?}");
        for key in ["ref", "head", "headRef", "newHead", "pr", "refspec"] {
            assert!(!append.optional.iter().any(|spec| spec.key == key), "{key}");
        }
    }
}
