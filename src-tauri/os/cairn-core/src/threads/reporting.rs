pub fn child_section(
    child_uri: &str,
    parent_uri: &str,
    own: Option<&str>,
    parent: Option<&str>,
) -> String {
    format!(
        "\n## Reporting to your parent\n\n\
         You are a child thread of {parent_uri} (tenet 1510): you work inside its charter and report to it, not to the operator.\n\n\
         - Your charter: {own}\n\
         - Your parent's charter: {parent}\n\
         - Your headlines (`cairn:~/db/headlines`) are read by your parent, not the operator. Write them for it. Your parent marks them read, and your Headlines section says how far (\"Parent has read through #N\"); at the ten-line cap the oldest line your parent has read gives way, never one it has not.\n\
         - A question you ask (`cairn:~/questions`, or a background ask) is asked of your parent, which answers it or raises it with the operator itself.\n\
         - A message you append to `cairn://operator`, `cairn://operator/imessage`, or `cairn://operator/telegram`, or a tenet you append to `cairn:@/tenets`, is delivered to your parent instead. Nothing reaches the operator's transports and no tenet is proposed. Your parent decides whether to raise it under its own authority. You may also simply append `{{content}}` to {parent_uri}.\n\
         - If one of your turns fails and nothing automatic restarts it, your parent is told, not the operator, and steers or closes you.\n\
         - The operator may still open {child_uri} and talk to you directly; a message they type there is theirs, as in any thread. Your parent is told that he talked to you, stopped you or closed you, and when.\n\
         - You have no child threads of your own. Repository changes are issues you file, branching from the base, as for any thread.\n",
        own = own.unwrap_or("(none written)"),
        parent = parent.unwrap_or("(none written)"),
    )
}

pub fn top_level_section() -> &'static str {
    "\n## Reporting to the operator\n\n\
     You are a top-level thread now: you report to the operator, not to a parent.\n\n\
     - Your headlines are read by the operator. Write them for him; his cursor on them is the one your Headlines section shows.\n\
     - A question you ask is asked of the operator, and a failed turn of yours is his to see.\n\
     - Append `{content}` to `cairn://operator/imessage` or `cairn://operator/telegram` for urgent or important messages or direct feedback. Read `cairn://operator` for transport status. A tenet you append to `cairn:@/tenets` reaches him directly.\n\
     - You may ask for child threads of your own by appending `{name, jurisdiction}` to your `threads` collection; the operator approves each.\n"
}
