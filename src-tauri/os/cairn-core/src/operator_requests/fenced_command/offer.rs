//! The text a refusal appends when a denied `run` item recovered no path: a
//! `fenced_command` request the agent can file itself, or why that act is not
//! available where the item ran.
//!
//! This only chooses words. It files nothing and authorizes nothing: filing is
//! the agent's own `write`, and only the operator's acceptance runs anything.

use serde_json::json;

/// What a declared check needs instead of an operator request, said by the
/// denial's offer and by a filing of such a command.
pub(crate) const DECLARED_CHECK_RUNS_AS_CHECK: &str =
    "This command is a check the project declares, and declared checks already run \
     unfenced as checks: a check request (append {suite} to cairn:~/checks, or \
     `cairn check run <suite>` from a shell) runs it that way and records the verdict, \
     with no operator request needed.";

/// The offer appended to a no-path denial of `command` on `executor` (its
/// public name).
///
/// `on_desktop` is whether that executor is the operator's desktop machine,
/// the filing's default, so the ready payload can leave it out. `floor` is
/// whether that executor can take a `fenced_command` now, with the sentence
/// that says why not. `declared_check` is whether the canonical project
/// configuration declares the command as a check, which already runs unfenced
/// through the check cadences.
pub(crate) fn offer_for(
    command: &str,
    executor: Option<&str>,
    on_desktop: bool,
    floor: Result<(), String>,
    declared_check: bool,
) -> String {
    let mut offer = String::new();
    if declared_check {
        offer.push_str(DECLARED_CHECK_RUNS_AS_CHECK);
        offer.push('\n');
    }
    let executor = match (executor, floor) {
        (Some(executor), Ok(())) => executor,
        (_, Err(unavailable)) => {
            offer.push_str(&format!(
                "Asking the operator to run this exact command once outside the fence (a \
                 `fenced_command` request) is not available here: {unavailable}"
            ));
            return offer;
        }
        (None, Ok(())) => {
            offer.push_str(
                "Asking the operator to run this exact command once outside the fence (a \
                 `fenced_command` request) needs the executor it runs on, and this denial does \
                 not say which executor ran the item.",
            );
            return offer;
        }
    };
    let mut payload = json!({
        "kind": "fenced_command",
        "command": command,
        "rationale": "<why this work must reach outside the checkout and $TMPDIR>",
    });
    // The desktop machine is the act's default, so only another executor is
    // named.
    if !on_desktop {
        payload["executor"] = json!(executor);
    }
    let request = json!({
        "changes": [{ "target": "cairn://requests", "mode": "append", "payload": payload }],
    });
    offer.push_str(&format!(
        "File this to have the operator run this exact command once in their shell on \
         {executor}, outside the fence but still unable to read Cairn's credentials; the exit \
         status and output return to this same call. Filing runs nothing until the operator \
         accepts. Fill in the rationale, then file it with `write`:\n{request}\n\
         A need that recurs is not a request each time: ask for a declared writable path \
         (cairn/7081) instead."
    ));
    offer
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The payload line of an offer, parsed back as the `write` call it is.
    fn filed(offer: &str) -> serde_json::Value {
        let line = offer
            .lines()
            .find(|line| line.starts_with('{'))
            .unwrap_or_else(|| panic!("no payload in: {offer}"));
        serde_json::from_str(line).unwrap()
    }

    #[test]
    fn an_available_executor_gets_a_ready_to_file_request_for_the_exact_command() {
        let command = "printf '%s\n' \"a b\" > ~/.config/tool/rc && make install";
        let offer = offer_for(command, Some("local"), true, Ok(()), false);
        let request = filed(&offer);
        let payload = &request["changes"][0]["payload"];
        assert_eq!(payload["command"], command);
        assert!(
            payload.get("executor").is_none(),
            "the desktop is the default"
        );
        assert!(payload.get("target").is_none());
        // The payload is exactly what the filing path accepts.
        let parsed = crate::operator_requests::wait::split_filing(payload).unwrap();
        assert!(parsed.wait && parsed.adjustments.is_empty());

        let elsewhere = filed(&offer_for(command, Some("studio"), false, Ok(()), false));
        assert_eq!(elsewhere["changes"][0]["payload"]["executor"], "studio");
    }
}
