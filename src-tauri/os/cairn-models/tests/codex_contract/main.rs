mod cases;
mod env;
mod fake_responses;
#[cfg(unix)]
#[path = "../git_recorder.rs"]
mod git_recorder;
mod pool_probes;
mod proc_tree;
#[cfg(unix)]
mod start_folder;
mod surface;

use env::{CaseResult, ContractEnv, Surface};

fn env() -> ContractEnv {
    ContractEnv::new().unwrap_or_else(|error| panic!("{error}"))
}

fn pass(result: CaseResult) {
    if let Err(failure) = result {
        panic!("{failure}");
    }
}

fn red(case: &str, result: CaseResult) {
    match result {
        Ok(()) => panic!(
            "gate negative: `{case}` passed against a Codex broken for it, so the gate could not catch that break"
        ),
        Err(failure) => {
            assert!(
                !failure.setup,
                "gate negative: `{case}` never reached its assertions, so this proves nothing: {failure}"
            );
            assert_eq!(
                failure.case, case,
                "gate negative: the failure came from another case: {failure}"
            );
        }
    }
}

macro_rules! contract {
    ($($case:ident),* $(,)?) => {$(
        #[test]
        fn $case() {
            pass(cases::$case(&env()));
        }
    )*};
}

contract!(
    managed_install_of_pinned_package,
    handshake_and_thread_start,
    normal_turn_streams_and_completes,
    turn_interrupt_exact,
    interrupt_after_completion_is_success,
    interrupt_mismatch_retries_found_id,
    goal_set_pause_reactivate_clear,
    interrupt_does_not_continue_an_active_goal,
    a_goal_paused_mid_turn_is_not_continued_at_its_end,
    a_goal_set_active_mid_turn_starts_no_second_turn,
    a_prompt_sent_into_a_goal_turn_joins_it,
    pausing_a_budget_limited_goal_answers_budget_limited,
    objectiveless_goal_set_on_goalless_thread,
    resume_unknown_thread_falls_back,
    retention_deletes_only_what_nothing_uses,
    error_notification_fatal,
    error_notification_capacity,
    mcp_tool_call_items,
    cairn_only_thread_offers_only_cairn,
    no_egress_at_startup,
    no_ignored_config_warnings,
    protocol_surface,
    protocol_surface_exemptions_are_narrow,
);

macro_rules! probe {
    ($($case:ident),* $(,)?) => {$(
        #[test]
        fn $case() {
            pass(pool_probes::$case(&env()));
        }
    )*};
}

probe!(
    pool_resume_after_unsubscribe_while_loaded,
    pool_interrupt_during_hung_mcp_call,
    pool_tool_call_thread_id_comes_from_codex,
    pool_thread_brings_its_own_mcp_server,
    pool_goal_on_a_shared_server,
    pool_active_goal_paused_before_resume_after_server_loss,
    pool_load,
);

#[cfg(unix)]
probe!(pool_shim_lifetime);

#[cfg(unix)]
probe!(pool_agent_cannot_spawn_under_the_server);

#[test]
fn first_websocket_overload_retry() {
    pass(cases::first_websocket_overload_retry(
        &env().websocket_overload(),
    ));
}

// WHY: at this pin Codex does not announce a retry when the overload body arrives after the headers.
#[test]
fn negative_first_websocket_overload_split_body() {
    let result = cases::first_websocket_overload_retry(&env().websocket_overload_split_body());
    if let Err(failure) = &result {
        assert_eq!(
            failure.detail, "never observed an overload notice before the 350-second wait",
            "the split body failed for an unrelated reason: {failure}"
        );
    }
    red("first_websocket_overload_retry", result);
}

#[test]
fn error_notification_will_retry() {
    pass(cases::error_notification_will_retry(&env().retries(1)));
}

#[test]
fn refresh_request_does_not_hold_thread_start() {
    pass(cases::refresh_request_does_not_hold_thread_start(
        &env().chatgpt_provider(),
    ));
}

#[test]
fn refresh_request_is_sent_with_expired_token() {
    pass(cases::refresh_request_is_sent_with_expired_token(
        &env().chatgpt_provider(),
    ));
}

macro_rules! on_openai_provider {
    ($($case:ident, $negative:ident under $surface:ident showing $evidence:expr;)*) => {$(
        #[test]
        fn $case() {
            pass(cases::$case(&env().openai_provider()));
        }

        #[test]
        fn $negative() {
            let result = cases::$case(&env().openai_provider().broken(Surface::$surface));
            if let Err(failure) = &result {
                eprintln!("GATE_NEGATIVE {failure}");
                assert!(
                    failure.detail.contains($evidence),
                    "the negative failed for an unrelated reason: {failure}"
                );
            }
            red(stringify!($case), result);
        }
    )*};
}

on_openai_provider! {
    ask_names_the_user_as_reviewer, negative_ask_names_the_user_as_reviewer under ApprovalsReviewerDropped
        showing r#"start=[String("auto_review")] resume=[String("auto_review")] fork=[String("auto_review")]"#;
    ask_approval_prompt_reaches_cairn, negative_ask_approval_prompt_reaches_cairn under ApprovalsReviewerDropped
        showing "item/autoApprovalReview/completed";
    remote_feature_gates_stay_off, negative_remote_feature_gates_stay_off under FeatureGatesUnset
        showing "Codex fetched remote feature gates";
}

macro_rules! negative {
    ($($test:ident: $case:ident under $surface:ident $(with $adjust:ident $(($arg:expr))?)?;)*) => {$(
        #[test]
        fn $test() {
            let env = env()$(.$adjust($($arg)?))?.broken(Surface::$surface);
            red(stringify!($case), cases::$case(&env));
        }
    )*};
}

negative! {
    negative_no_active_turn_text: interrupt_after_completion_is_success under NoActiveTurnText;
    negative_interrupt_mismatch_text: interrupt_mismatch_retries_found_id under InterruptMismatchText;
    negative_missing_rollout_text: resume_unknown_thread_falls_back under MissingRolloutText;
    negative_goal_status_renamed: goal_set_pause_reactivate_clear under GoalStatusRenamed;
    negative_will_retry_dropped: error_notification_will_retry under WillRetryDropped with retries(1);
    negative_capacity_sentence: error_notification_capacity under CapacitySentence;
    negative_turn_status_renamed: error_notification_fatal under TurnStatusRenamed;
    negative_mcp_item_renamed: mcp_tool_call_items under McpItemRenamed;
    negative_unhandled_server_request: mcp_tool_call_items under UnhandledServerRequest;
    negative_thread_start_param_rejected: handshake_and_thread_start under ThreadStartParamRejected;
    negative_egress: no_egress_at_startup under Egress;
    negative_config_warning: no_ignored_config_warnings under ConfigWarning;
    negative_thread_start_awaits_server_request: refresh_request_does_not_hold_thread_start under ThreadStartAwaitsServerRequest with chatgpt_provider;
    negative_refresh_never_sent: refresh_request_is_sent_with_expired_token under RefreshNeverSent with chatgpt_provider;
}

#[test]
fn negative_protocol_surface() {
    red(
        "protocol_surface",
        cases::protocol_surface_with_a_phantom_read(&env()),
    );
}

#[test]
fn project_config_dot_codex() {
    pass(cases::project_config_isolation(&env(), "dot-codex"));
}
#[test]
fn project_config_bare() {
    pass(cases::project_config_isolation(&env(), "bare"));
}
#[test]
fn project_config_without_git() {
    pass(cases::project_config_isolation(&env(), "no-git"));
}
#[test]
fn project_config_parent() {
    pass(cases::project_config_isolation(&env(), "parent"));
}

#[test]
fn project_config_shared_cwds() {
    pass(cases::project_config_shared_cwds(&env()));
}

#[test]
fn project_config_parent_bare() {
    pass(cases::project_config_isolation(&env(), "parent-bare"));
}

#[test]
fn negative_project_config_dot_codex() {
    red(
        "project_config_isolation",
        cases::project_config_isolation(&env().broken(Surface::ProjectTrustRemoved), "dot-codex"),
    );
}
#[test]
fn negative_project_config_without_git() {
    red(
        "project_config_isolation",
        cases::project_config_isolation(&env().broken(Surface::ProjectTrustRemoved), "no-git"),
    );
}
#[test]
fn negative_project_config_parent() {
    red(
        "project_config_isolation",
        cases::project_config_isolation(&env().broken(Surface::ProjectTrustRemoved), "parent"),
    );
}
#[test]
fn project_config_bare_without_hardening() {
    pass(cases::project_config_isolation(
        &env().broken(Surface::ProjectTrustRemoved),
        "bare",
    ));
}
#[test]
fn project_config_parent_bare_without_hardening() {
    pass(cases::project_config_isolation(
        &env().broken(Surface::ProjectTrustRemoved),
        "parent-bare",
    ));
}

#[cfg(unix)]
#[test]
fn project_config_symlink() {
    pass(cases::project_config_isolation(&env(), "symlink"));
}
#[test]
fn negative_project_config_shared_thread_trust() {
    red(
        "project_config_shared_cwds",
        cases::project_config_shared_cwds(&env().broken(Surface::ThreadProjectTrustRemoved)),
    );
}

#[cfg(unix)]
#[test]
fn planted_git_filter_never_runs() {
    pass(cases::planted_git_filter_never_runs(&env()));
}

#[cfg(unix)]
#[test]
fn negative_planted_git_filter_without_git_dir() {
    let result = cases::planted_git_filter_never_runs(&env().broken(Surface::GitDirUnset));
    assert!(
        result
            .as_ref()
            .is_err_and(|failure| failure.detail.starts_with("Codex ran a filter program")),
        "without GIT_DIR the planted filter must run, or the case proves nothing: {result:?}"
    );
    red("planted_git_filter_never_runs", result);
}

#[cfg(unix)]
#[test]
fn a_thread_from_another_folder_continues_in_the_start_folder() {
    pass(start_folder::a_thread_continues(&env()));
}

// WHY: the folder alone must hold, because GIT_DIR is only a second layer.
#[cfg(unix)]
#[test]
fn a_thread_from_another_folder_continues_in_the_start_folder_without_git_dir() {
    pass(start_folder::a_thread_continues(
        &env().broken(Surface::GitDirUnset),
    ));
}

#[cfg(unix)]
#[test]
fn a_thread_is_rewound_only_if_it_was_recorded_in_the_start_folder() {
    pass(start_folder::rewinds(&env()));
}

#[cfg(unix)]
#[test]
fn nothing_planted_around_the_start_folder_is_read_or_run() {
    pass(start_folder::nothing_planted_is_read_or_run(
        &env().broken(Surface::GitDirUnset),
    ));
}

#[test]
fn snapshot_of_an_idle_thread() {
    pass(cases::snapshot_of_an_idle_thread(&env()));
}

#[test]
fn snapshot_beside_a_running_turn() {
    pass(cases::snapshot_beside_a_running_turn(&env(), true));
}

#[test]
fn negative_snapshot_without_its_pin() {
    let result = cases::snapshot_beside_a_running_turn(&env(), false);
    assert!(
        result
            .as_ref()
            .is_err_and(|failure| failure.detail.starts_with("the snapshot carries turn B")),
        "the unpinned snapshot must fail by carrying turn B: {result:?}"
    );
    red("snapshot_beside_a_running_turn", result);
}

#[test]
fn replacement_exclusion() {
    pass(cases::replacement_exclusion(&env(), false));
}

#[test]
fn a_forked_thread_reverts_its_own_turn() {
    pass(cases::a_forked_thread_reverts_its_own_turn(&env()));
}

#[test]
fn negative_replacement_exclusion_revert_omitted() {
    let result = cases::replacement_exclusion(&env(), true);
    assert!(
        result.as_ref().is_err_and(|failure| failure
            .detail
            .contains("replacement input exclusion failed")),
        "negative must reach the outbound exclusion oracle, not fail during setup: {result:?}"
    );
    red("replacement_exclusion", result);
}
