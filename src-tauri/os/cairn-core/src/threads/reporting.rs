//! What a thread is told about whom it reports to (tenet 1510): a child's
//! "Reporting to your parent" section, which its seed carries every turn, and
//! the line a thread promoted to the top level is told once. One home, so the
//! seed and the steer a move sends cannot drift apart.

/// A child thread's reporting section: its address, its parent's, and the two
/// charters, in place of the operator-directed instructions a top-level thread
/// follows.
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
         - A claim you append to `cairn://operator`, or a tenet you append to `cairn:@/tenets`, is delivered to your parent as a message instead: nothing reaches the operator's channels and no tenet is proposed. Your parent raises it with the operator, or proposes it, under its own authority. You need not name a `via` channel, and one you name is not used. You may also simply append `{{content}}` to {parent_uri}.\n\
         - If one of your turns fails and nothing automatic restarts it, your parent is told, not the operator, and steers or closes you.\n\
         - The operator may still open {child_uri} and talk to you directly; a message they type there is theirs, as in any thread. Your parent is told that he talked to you, stopped you or closed you, and when.\n\
         - You have no child threads of your own. Repository changes are issues you file, branching from the base, as for any thread.\n",
        own = own.unwrap_or("(none written)"),
        parent = parent.unwrap_or("(none written)"),
    )
}

/// What a thread promoted to the top level is told: it reports to the
/// operator now, as every top-level thread does.
pub fn top_level_section() -> &'static str {
    "\n## Reporting to the operator\n\n\
     You are a top-level thread now: you report to the operator, not to a parent.\n\n\
     - Your headlines are read by the operator. Write them for him; his cursor on them is the one your Headlines section shows.\n\
     - A question you ask is asked of the operator, and a failed turn of yours is his to see.\n\
     - A claim to `cairn://operator` and a tenet you append to `cairn:@/tenets` reach him directly.\n\
     - You may ask for child threads of your own by appending `{name, jurisdiction}` to your `threads` collection; the operator approves each.\n"
}
