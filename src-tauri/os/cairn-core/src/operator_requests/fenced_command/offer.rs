//! The text a refusal appends when a denied `run` item recovered no path, or
//! when a sandbox profile refused a tool that will not run inside any: a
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
/// through the check cadences. `unsandboxed` asks for the act with no sandbox
/// (`sandbox:"none"`), for a tool the item's profile refused.
pub fn offer_for(
    command: &str,
    executor: Option<&str>,
    on_desktop: bool,
    floor: Result<(), String>,
    declared_check: bool,
    unsandboxed: bool,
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
    let rationale = if unsandboxed {
        "<why this command must run with no sandbox>"
    } else {
        "<why this work must reach outside the checkout and $TMPDIR>"
    };
    let mut payload = json!({
        "kind": "fenced_command",
        "command": command,
        "rationale": rationale,
    });
    // The desktop machine is the act's default, so only another executor is
    // named.
    if !on_desktop {
        payload["executor"] = json!(executor);
    }
    if unsandboxed {
        payload["sandbox"] = json!("none");
    }
    let request = json!({
        "changes": [{ "target": "cairn://requests", "mode": "append", "payload": payload }],
    });
    let lead = if unsandboxed {
        format!(
            "File this to have the operator run this exact command once in their shell on \
             {executor} with no sandbox, the one way a tool that refuses every sandbox profile \
             runs; with no profile it can read what any of the operator's own processes can, \
             Cairn's credentials included, so the operator decides. The whole command runs, from \
             the start"
        )
    } else {
        format!(
            "File this to have the operator run this exact command once in their shell on \
             {executor}, outside the fence but still unable to read Cairn's credentials"
        )
    };
    offer.push_str(&format!(
        "{lead}; the exit status and output return to this same call. Filing runs nothing until \
         the operator accepts. Fill in the rationale, then file it with `write`:\n{request}"
    ));
    if !unsandboxed {
        offer.push_str(
            "\nA need that recurs is not a request each time: ask for a declared writable path \
             (cairn/7081) instead.",
        );
    }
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
        let offer = offer_for(command, Some("local"), true, Ok(()), false, false);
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

        let elsewhere = filed(&offer_for(
            command,
            Some("studio"),
            false,
            Ok(()),
            false,
            false,
        ));
        assert_eq!(elsewhere["changes"][0]["payload"]["executor"], "studio");
        assert!(elsewhere["changes"][0]["payload"].get("sandbox").is_none());
    }

    /// A refusal no profile lifts offers the same request with no sandbox,
    /// which the filing path parses as that; an executor that cannot take the
    /// act gets the reason instead of a payload.
    #[test]
    fn an_unsandboxed_offer_files_sandbox_none_or_says_why_not() {
        let command = "echo a; log show --last 1m; echo b";
        let offer = offer_for(command, Some("studio"), false, Ok(()), false, true);
        assert!(offer.contains("with no sandbox"), "{offer}");
        let payload = filed(&offer)["changes"][0]["payload"].clone();
        assert_eq!(payload["sandbox"], "none");
        assert_eq!(payload["command"], command);
        let parsed = crate::operator_requests::wait::split_filing(&payload).unwrap();
        let target = match super::super::parse_target(parsed.input.target.as_ref()).unwrap() {
            super::super::FilingTarget::Raw(target) => target,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            target.sandbox,
            Some(cairn_common::requests::FencedCommandSandbox::Unsandboxed)
        );

        let refused = offer_for(
            command,
            Some("studio"),
            false,
            Err("fenced_command is unavailable on studio: it speaks executor protocol v190".into()),
            false,
            true,
        );
        assert!(refused.contains("v190"), "{refused}");
        assert!(!refused.contains('{'), "{refused}");
    }
}
