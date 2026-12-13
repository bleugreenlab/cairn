use super::*;

const LOG_DIR: &str = "/Users/op/.cairn/logs";

fn judge(command: &str) -> Option<ReadAlternative> {
    let scope = ReadScope {
        project_key: "cairn",
        repository: Some("bleugreen/cairn"),
        log_dir: Path::new(LOG_DIR),
    };
    read_alternative(command, &scope)
}

fn serves(uri: &str) -> Option<ReadAlternative> {
    Some(ReadAlternative::Serves {
        uri: uri.to_string(),
    })
}

fn covers(uri: &str) -> Option<ReadAlternative> {
    Some(ReadAlternative::Covers {
        uri: uri.to_string(),
    })
}

#[test]
fn a_plain_pr_listing_of_this_repository_is_served() {
    assert_eq!(
        judge("gh pr list --state all --limit 1000"),
        serves("cairn://p/cairn/pull-requests?state=all&limit=1000")
    );
    assert_eq!(
        judge("gh pr list -R bleugreen/cairn"),
        serves("cairn://p/cairn/pull-requests?state=open&limit=30")
    );
}

/// With no GitHub repository established for the project (no remote, a
/// failed lookup, a local-only project), a listing is never answered from
/// Cairn's records; it is only pointed at them.
#[test]
fn a_listing_of_an_unknown_repository_is_only_covered() {
    let scope = ReadScope {
        project_key: "cairn",
        repository: None,
        log_dir: Path::new(LOG_DIR),
    };
    assert_eq!(
        read_alternative("gh pr list", &scope),
        covers("cairn://p/cairn/pull-requests")
    );
    assert_eq!(
        read_alternative("gh pr list --state all --limit 100", &scope),
        covers("cairn://p/cairn/pull-requests")
    );
    assert_eq!(
        read_alternative("gh pr list -R bleugreen/cairn", &scope),
        None
    );
}

#[test]
fn a_listing_one_read_cannot_complete_is_covered() {
    let covered = covers("cairn://p/cairn/pull-requests");
    // Request 205 as filed: a search the listing has no filter for.
    assert_eq!(
        judge("gh pr list --state all --limit 1000 --search 'created:>2026-11-11'"),
        covered
    );
    // More than one read returns.
    assert_eq!(judge("gh pr list --state all --limit 1001"), covered);
    // gh's `closed` includes what Cairn records as merged.
    assert_eq!(judge("gh pr list --state closed"), covered);
    assert_eq!(
        judge("gh pr list --state all --json number | jq length"),
        covered
    );
}

/// The logs read greps rendered lines, never the raw JSON a file grep
/// matches, and stops at a scan budget an orchestrator day exceeds, so no
/// log command is served, however simple.
#[test]
fn every_log_command_is_covered_and_none_is_served() {
    for (command, uri) in [
        (
            "grep -F 'retention pass: end=' ~/.cairn/logs/cairn-orch.2026-12-11.jsonl",
            "cairn://logs?process=orch&date=2026-12-11",
        ),
        // An anchor matches every rendered timestamp and no raw line.
        (
            "grep -E '^2026' ~/.cairn/logs/cairn-orch.2026-12-11.jsonl",
            "cairn://logs?process=orch&date=2026-12-11",
        ),
        (
            "rg -C 2 'Boot resume' $HOME/.cairn/logs/cairn-exec.2026-12-11.jsonl | head -5",
            "cairn://logs?process=exec&date=2026-12-11",
        ),
        (
            "grep 'Runner shutdown' ~/.cairn/logs/cairn-orch.2026-12-11.jsonl | cut -c1-200",
            "cairn://logs?process=orch&date=2026-12-11",
        ),
        (
            "python3 -c 'import json; [json.loads(l) for l in open(\"/Users/op/.cairn/logs/cairn-orch.2026-12-11.jsonl\")]'",
            "cairn://logs?process=orch&date=2026-12-11",
        ),
        (
            "grep -h x ~/.cairn/logs/cairn-orch.*.jsonl",
            "cairn://logs?process=orch",
        ),
        (
            "cat ~/.cairn/logs/cairn-cmd.2026-12-11.jsonl | (grep -c x)",
            "cairn://logs?process=mcp&date=2026-12-11",
        ),
    ] {
        assert_eq!(judge(command), covers(uri), "{command}");
    }
}

#[test]
fn what_no_read_reaches_is_neither() {
    for command in [
        // Only writes beside the logs.
        "sample cairn-orch 5 -file ~/.cairn/logs/cairn-orch-sample.2026-12-11.txt",
        // A dev instance's logs, which cairn://logs does not serve.
        "grep x ~/projects/cairn/.cairn-dev/logs/cairn-orch.2026-12-11.jsonl",
        "gh pr view 12",
        "gh pr list -R other/repo",
        "gh pr list --repo=other/repo --state all",
        "cargo build",
    ] {
        assert_eq!(judge(command), None, "{command}");
    }
}

#[test]
fn the_replies_name_the_read_and_what_it_holds() {
    let line = covered_line("cairn://logs?process=orch", "local");
    assert!(line.contains("`cairn://logs?process=orch`"), "{line}");
    assert!(line.contains("executor:{name:\"local\"}"), "{line}");
    let line = covered_line("cairn://p/cairn/pull-requests", "local");
    assert!(
        line.starts_with("This repository's pull requests are a read"),
        "{line}"
    );
    let reply = served_reply(
        "cairn://p/cairn/pull-requests?state=open&limit=30",
        "| PR |",
    );
    assert!(reply.starts_with("Nothing was filed:"), "{reply}");
    assert!(
        reply.contains("pull requests Cairn opened or bound"),
        "{reply}"
    );
    assert!(reply.ends_with("| PR |"), "{reply}");
}
