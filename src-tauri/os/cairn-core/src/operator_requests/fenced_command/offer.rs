use serde_json::json;

pub(crate) const DECLARED_CHECK_RUNS_AS_CHECK: &str =
    "This command is a check the project declares, and declared checks already run \
     unfenced as checks: a check request (append {suite} to cairn:~/checks, or \
     `cairn check run <suite>` from a shell) runs it that way and records the verdict, \
     with no operator request needed.";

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
