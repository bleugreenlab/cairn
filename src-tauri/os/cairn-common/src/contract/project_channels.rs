use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

const HANDLER_THREAD: KeySpec = KeySpec::new(
    "handlerThread",
    KeyType::Str,
    "address of an open thread of this project, or null for the default, the project's root thread",
);
const KIND: KeySpec = KeySpec::new(
    "kind",
    KeyType::Str,
    "response (an answer, which completes the session in Linear), elicitation (a question for the person in Linear), thought (a progress note) or action (a step being taken)",
);
const CONTENT: KeySpec = KeySpec::new(
    "content",
    KeyType::Str,
    "Markdown shown in Linear, at most 250,000 characters; required for every kind but action",
);
const ACTION: KeySpec = KeySpec::new(
    "action",
    KeyType::Str,
    "with kind action, required: what is being done, such as Comparing",
);
const PARAMETER: KeySpec = KeySpec::new(
    "parameter",
    KeyType::Str,
    "with kind action, required: what it is done to",
);
const RESULT: KeySpec = KeySpec::new(
    "result",
    KeyType::Str,
    "with kind action: what came of it, in Markdown",
);
const EPHEMERAL: KeySpec = KeySpec::new(
    "ephemeral",
    KeyType::Bool,
    "true shows a thought or action only until the next activity",
);
const ISSUE: KeySpec = KeySpec::new(
    "issue",
    KeyType::Str,
    "address of an issue of this project, or null to detach",
);

pub(crate) const PROJECT_CHANNELS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectChannels,
    uri_template: "cairn://p/{project}/channels",
    name: "Project channels",
    description: "The outside services connected to this one project, each with its live status and the thread that handles what arrives. Linear is the only kind. The operator's own iMessage and Telegram conversations are at cairn://channels",
    read_projections: NO_PROJECTIONS,
    related: &[RelatedSpec {
        label: "Linear",
        kind: ResourceKind::ProjectLinearChannel,
        actions: false,
    }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const PROJECT_LINEAR_CHANNEL_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectLinearChannel,
    uri_template: "cairn://p/{project}/channels/linear",
    name: "Project Linear channel",
    description: "The project's connection to a Linear workspace: its status, webhook endpoint, handler thread, last error and recent sessions. Assigning a Linear issue to Cairn or mentioning it there opens a session and wakes the handler thread. The operator connects, signs in and disconnects in the project's Settings",
    read_projections: NO_PROJECTIONS,
    related: &[RelatedSpec {
        label: "project channels",
        kind: ResourceKind::ProjectChannels,
        actions: false,
    }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[HANDLER_THREAD],
        optional: &[],
        authority: Authority::Anyone,
        label: "choose the thread that new Linear sessions go to",
        example: "write({changes:[{target:\"cairn:@/channels/linear\",mode:\"patch\",payload:{handlerThread:\"cairn://p/PROJECT/t/support\"}}]}) | back to the root thread: payload:{handlerThread:null}",
    }],
};

pub(crate) const PROJECT_LINEAR_SESSION_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectLinearSession,
    uri_template: "cairn://p/{project}/channels/linear/sessions/{session}",
    name: "Linear session",
    description: "One conversation with Cairn on a Linear issue: the Linear issue, who started it, the thread it is bound to, the attached Cairn issue, and the recent activities sent to Linear with their delivery state. An attached issue's milestones, its confirmed report and short previews of its current work are posted to Linear by themselves",
    read_projections: NO_PROJECTIONS,
    related: &[RelatedSpec {
        label: "Linear channel",
        kind: ResourceKind::ProjectLinearChannel,
        actions: false,
    }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Append,
            required: &[KIND],
            optional: &[CONTENT, ACTION, PARAMETER, RESULT, EPHEMERAL],
            authority: Authority::Anyone,
            label: "reply, ask a question or post progress in Linear",
            example: "write({changes:[{target:\"cairn:@/channels/linear/sessions/3\",mode:\"append\",payload:{kind:\"response\",content:\"Fixed; it ships in the next release.\"}}]}) | a step, shown until the next one: payload:{kind:\"action\",action:\"Comparing\",parameter:\"the two checkout flows\",ephemeral:true}",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[ISSUE],
            optional: &[],
            authority: Authority::Anyone,
            label: "attach the Cairn issue whose progress Linear should show, or detach it",
            example: "write({changes:[{target:\"cairn:@/channels/linear/sessions/3\",mode:\"patch\",payload:{issue:\"cairn://p/PROJECT/12\"}}]}) | detach: payload:{issue:null}",
        },
    ],
};
