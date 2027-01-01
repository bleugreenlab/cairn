use cairn_core::operator_requests::fenced_command::offer_for;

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
    let parsed = cairn_core::operator_requests::wait::split_filing(payload).unwrap();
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

#[test]
fn an_unsandboxed_offer_files_sandbox_none_or_says_why_not() {
    let command = "echo a; log show --last 1m; echo b";
    let offer = offer_for(command, Some("studio"), false, Ok(()), false, true);
    assert!(offer.contains("with no sandbox"), "{offer}");
    let payload = filed(&offer)["changes"][0]["payload"].clone();
    assert_eq!(payload["sandbox"], "none");
    assert_eq!(payload["command"], command);
    let parsed = cairn_core::operator_requests::wait::split_filing(&payload).unwrap();
    let target = match cairn_core::operator_requests::fenced_command::parse_target(
        parsed.input.target.as_ref(),
    )
    .unwrap()
    {
        cairn_core::operator_requests::fenced_command::FilingTarget::Raw(target) => target,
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
