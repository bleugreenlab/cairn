use super::specs::{NO_CROSS_ACTIONS, NO_RELATED, REPLACE_ALL};
use super::types::*;
use cairn_uri::ResourceKind;

const CONTENT: KeySpec = KeySpec::new(
    "content",
    KeyType::Str,
    "Markdown; the whole document is at most 4096 UTF-8 bytes",
);
const OLD_STRING: KeySpec = KeySpec::new("old_string", KeyType::Str, "text to match");
const NEW_STRING: KeySpec = KeySpec::new("new_string", KeyType::Str, "replacement text");

pub(crate) const PROJECT_PREFERENCES_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectPreferences,
    uri_template: "cairn://p/{project}/preferences",
    name: "Project preferences",
    description: "How the operator likes to work with agents in this project: when to ask first, what to fix unprompted, how to report. At most 4096 bytes, kept in Cairn's database and never in git, and part of every agent's system prompt from its next launch. A rule about what the system does belongs in a tenet, and a control Cairn enforces belongs in project settings. A thread's write files a proposal and returns at once; the operator's answer wakes the thread. A thread has one open proposal: its next patch or append builds on it, and the new card replaces the old one",
    read_projections: &[ProjectionSpec {
        key: "format",
        values: "json: body, bytes, maxBytes, revision, updatedAt and the open proposals",
    }],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Append,
            required: &[CONTENT],
            optional: &[],
            authority: Authority::Anyone,
            label: "propose adding a line or paragraph at the end (threads only)",
            example: "write({changes:[{target:\"cairn:@/preferences\",mode:\"append\",payload:{content:\"- Bring schema changes to me before starting a builder.\"}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[OLD_STRING, NEW_STRING],
            optional: &[REPLACE_ALL],
            authority: Authority::Anyone,
            label: "propose replacing matching text (threads only)",
            example: "write({changes:[{target:\"cairn:@/preferences\",mode:\"patch\",payload:{old_string:\"schema changes\",new_string:\"schema and UI changes\"}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Replace,
            required: &[CONTENT],
            optional: &[],
            authority: Authority::Anyone,
            label: "propose a whole new text (threads only)",
            example: "write({changes:[{target:\"cairn:@/preferences\",mode:\"replace\",payload:{content:\"- Put large tables in artifacts, not chat.\"}}]})",
        },
    ],
};
