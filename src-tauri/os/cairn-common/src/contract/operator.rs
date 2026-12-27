use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

const RECENT_MESSAGES: &[ProjectionSpec] = &[ProjectionSpec {
    key: "limit",
    values: "N newest messages",
}];

pub(crate) const OPERATOR_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Operator,
    uri_template: "cairn://operator",
    name: "Operator",
    description: "Whether the operator is at the desk or away, with how long and which source says so when known, then their configured iMessage and Telegram transports, their live health and reachability, and recent message activity. Append to cairn://operator/imessage or cairn://operator/telegram to reach the operator directly. Child threads append here to message their parent thread.",
    read_projections: RECENT_MESSAGES,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[CONTENT],
        optional: &[],
        authority: Authority::Anyone,
        label: "send a message to the parent thread (child threads only)",
        example: "write({changes:[{target:\"cairn://operator\",mode:\"append\",payload:{content:\"...\"}}]})",
    }],
};

pub(crate) const OPERATOR_TRANSPORT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::OperatorTransport,
    uri_template: "cairn://operator/{provider}",
    name: "Operator transport",
    description: "Status and recent messages, including inbound replies, on one operator transport: imessage or telegram. Append plain text to reach the operator directly. The provider's length limit applies: over-limit text is refused, never truncated. Messages from child threads go to their parent thread instead.",
    read_projections: RECENT_MESSAGES,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[CHANNEL_MESSAGE_CONTENT],
        optional: &[],
        authority: Authority::Anyone,
        label: "send a message to the operator",
        example: "write({changes:[{target:\"cairn://operator/imessage\",mode:\"append\",payload:{content:\"...\"}}]})",
    }],
};
