use super::specs::{NO_CROSS_ACTIONS, NO_PROJECTIONS, NO_RELATED, REPLACE_ALL};
use super::types::*;
use cairn_uri::ResourceKind;

const CONTENT: KeySpec = KeySpec::new(
    "content",
    KeyType::Str,
    "file bytes, up to 8 MiB decoded; write larger files to $TMPDIR in a run",
);
const ENCODING: KeySpec = KeySpec::new("encoding", KeyType::Str, "utf8 (default) or base64");
const OLD_STRING: KeySpec = KeySpec::new("old_string", KeyType::Str, "text to match");
const NEW_STRING: KeySpec = KeySpec::new("new_string", KeyType::Str, "replacement text");

const MUTATIONS: &[MutationSpec] = &[
    MutationSpec {
        mode: ChangeMode::Create,
        required: &[CONTENT],
        optional: &[ENCODING],
        authority: Authority::Anyone,
        label: "write a new file",
        example: "write({changes:[{target:\"cairn:~/scratch/log.txt\",mode:\"create\",payload:{content:\"started\"}}]})",
    },
    MutationSpec {
        mode: ChangeMode::Replace,
        required: &[CONTENT],
        optional: &[ENCODING],
        authority: Authority::Anyone,
        label: "overwrite an existing file",
        example: "write({changes:[{target:\"cairn:~/scratch/log.txt\",mode:\"replace\",payload:{content:\"ready\"}}]})",
    },
    MutationSpec {
        mode: ChangeMode::Append,
        required: &[CONTENT],
        optional: &[ENCODING],
        authority: Authority::Anyone,
        label: "append bytes to a file",
        example: "write({changes:[{target:\"cairn:~/scratch/log.txt\",mode:\"append\",payload:{content:\"\\nready\"}}]})",
    },
    MutationSpec {
        mode: ChangeMode::Patch,
        required: &[OLD_STRING, NEW_STRING],
        optional: &[REPLACE_ALL],
        authority: Authority::Anyone,
        label: "replace matching text in an existing UTF-8 file",
        example: "write({changes:[{target:\"cairn:~/scratch/log.txt\",mode:\"patch\",payload:{old_string:\"started\",new_string:\"ready\"}}]})",
    },
    MutationSpec {
        mode: ChangeMode::Delete,
        required: &[],
        optional: &[],
        authority: Authority::Anyone,
        label: "delete a file, not the root or a directory",
        example: "write({changes:[{target:\"cairn:~/scratch/log.txt\",mode:\"delete\"}]})",
    },
];

const DESCRIPTION: &str = "The owner's ephemeral $TMPDIR scratch. Read the last synced head: the root or a directory lists entries; files read at their path, text without its terminal colour codes. Writes need no commit_msg and are limited to the owner, its tasks, and the operator. The address stops answering when the owner closes; a reopened issue starts with empty scratch at the same address. For durable storage, create or replace a thread bucket object with {from: \"cairn:~/scratch/<path>\"}.";

pub(crate) const NODE_SCRATCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeScratch,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/scratch/{path}",
    name: "Node scratch",
    description: DESCRIPTION,
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: MUTATIONS,
};

pub(crate) const THREAD_SCRATCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadScratch,
    uri_template: "cairn://p/{project}/t/{thread}/scratch/{path}",
    name: "Thread scratch",
    ..NODE_SCRATCH_CONTRACT
};
