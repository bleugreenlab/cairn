use cairn_core::config::dev_commands::testing::resolve_carveouts;
use cairn_core::models::TerminalCommand;

fn terminal(command: &str) -> TerminalCommand {
    TerminalCommand {
        name: "dev".to_string(),
        command: command.to_string(),
    }
}

#[test]
fn unaccepted_declared_command_remains_fenced() {
    let result = resolve_carveouts("bun dev", &[terminal("bun dev")], &[]);
    assert!(result.is_empty());
}

#[test]
fn accepted_exact_command_is_unconfined() {
    let command = "bun dev:instance --seed empty";
    let result = resolve_carveouts(command, &[terminal(command)], &[command.to_string()]);
    assert!(!result.is_empty());
}

#[test]
fn whitespace_normalized_matching_is_unconfined() {
    let result = resolve_carveouts(
        " bun   dev:instance   --seed empty ",
        &[terminal("bun dev:instance --seed empty")],
        &["bun	dev:instance --seed   empty".to_string()],
    );
    assert!(!result.is_empty());
}

#[test]
fn similar_or_different_commands_are_not_authorized() {
    let declared = [terminal("bun dev")];
    let accepted = ["bun dev".to_string()];
    for command in ["bun dev --seed empty", "bun"] {
        assert!(resolve_carveouts(command, &declared, &accepted).is_empty());
    }
}

#[test]
fn command_from_another_project_is_not_authorized() {
    let result = resolve_carveouts(
        "bun dev",
        &[terminal("cargo test")],
        &["bun dev".to_string()],
    );
    assert!(result.is_empty());
}
