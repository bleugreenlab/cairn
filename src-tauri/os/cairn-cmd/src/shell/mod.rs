mod actions;
mod complete;
mod nav;
mod view;

use std::io::Write;

use cairn_common::read::SegmentKind;

use crate::cli::{
    build_cli_client, cli_callback_url, ensure_callback_reachable, print_unreachable_callback,
    run_cli_change, run_cli_watch,
};
use cairn_mcp_server::schemas::{ChangeInput, ChangeItemInput};
use cairn_mcp_server::CairnMcpServer;
use nav::{Intent, Shell};

const BANNER: &str =
    "cairn shell — type a segment to go there, `?` for what is here, `:quit` to leave";

pub(crate) async fn run() -> bool {
    let callback_url = cli_callback_url();
    if !ensure_callback_reachable(&callback_url).await {
        print_unreachable_callback(&callback_url);
        return false;
    }
    let client = build_cli_client(callback_url);
    let mut shell = Shell::new();

    println!("{BANNER}");
    let start = shell.cwd().to_string();
    navigate(&client, &mut shell, &start, true).await;

    loop {
        print!("{}", shell.prompt());
        let _ = std::io::stdout().flush();
        let Some(line) = read_line().await else {
            println!();
            return true;
        };

        match shell.dispatch(&line) {
            Intent::Noop => {}
            Intent::Quit => return true,
            Intent::Print(text) => println!("{}", text.trim_end()),
            Intent::Peek { target } => peek(&client, &mut shell, &target).await,
            Intent::Navigate { target, remember } => {
                navigate(&client, &mut shell, &target, remember).await
            }
            Intent::Watch { uri } => watch(uri).await,
            Intent::Mutate {
                target,
                mode,
                payload,
                confirm,
            } => mutate(target, mode, payload, confirm).await,
        }
    }
}

async fn read_line() -> Option<String> {
    tokio::task::spawn_blocking(|| {
        let mut line = String::new();
        match std::io::stdin().read_line(&mut line) {
            Ok(0) | Err(_) => None,
            Ok(_) => Some(line),
        }
    })
    .await
    .ok()
    .flatten()
}

async fn navigate(client: &CairnMcpServer, shell: &mut Shell, target: &str, remember: bool) {
    let Some((text, spec, kind)) = render(client, &shell.read_target(target)).await else {
        return;
    };
    shell.record(text, spec);
    if kind != Some(SegmentKind::Error) {
        shell.arrive(target, remember);
    }
}

async fn peek(client: &CairnMcpServer, shell: &mut Shell, target: &str) {
    if let Some((text, _, _)) = render(client, target).await {
        shell.record_peek(text);
    }
}

async fn render(
    client: &CairnMcpServer,
    target: &str,
) -> Option<(
    String,
    Option<cairn_common::read::AffordanceSpec>,
    Option<SegmentKind>,
)> {
    match client.read_envelope(target).await {
        Ok(envelope) => {
            let text = envelope.text.clone();
            println!(
                "{}",
                view::render(&envelope, view::terminal_width(), view::color_enabled())
            );
            let kind = envelope.segments.first().map(|segment| segment.kind);
            let spec = envelope
                .affordances
                .into_iter()
                .find_map(|affordance| affordance.spec);
            Some((text, spec, kind))
        }
        Err(raw) => {
            eprintln!("{}", raw.trim_end());
            None
        }
    }
}

async fn watch(uri: String) {
    tokio::select! {
        _ = run_cli_watch(uri, None) => {}
        _ = tokio::signal::ctrl_c() => println!("\n(watch interrupted)"),
    }
}

async fn mutate(target: String, mode: String, payload: serde_json::Value, confirm: Option<String>) {
    if let Some(question) = confirm {
        if !ask(&question).await {
            println!("cancelled");
            return;
        }
    }
    let input = ChangeInput {
        changes: Some(vec![ChangeItemInput {
            target: Some(target),
            mode: Some(mode),
            payload: Some(payload),
        }]),
        commit_msg: None,
        preview: None,
        atomic: None,
        conflict_markers_reason: None,
    };
    match serde_json::to_string(&input) {
        Ok(json) => {
            run_cli_change(Some(json), None).await;
        }
        Err(e) => eprintln!("cairn: could not encode the change: {e}"),
    }
}

async fn ask(question: &str) -> bool {
    print!("{question} [y/N] ");
    let _ = std::io::stdout().flush();
    matches!(
        read_line().await.map(|line| line.trim().to_lowercase()),
        Some(answer) if answer == "y" || answer == "yes"
    )
}
