mod session_reseed_fallback_tests {
    use cairn_core::internal::orchestrator::lifecycle::finalize::testing::{
        claim_reseed_fallback, should_fall_back_to_digest_reseed,
    };
    use cairn_core::models::RunStatus;
    use std::collections::HashSet;
    use std::sync::Mutex;

    #[test]
    fn a_fresh_start_never_falls_back() {
        assert!(!should_fall_back_to_digest_reseed(
            &RunStatus::Crashed,
            Some("fresh"),
            Some("session_unresolvable")
        ));
        assert!(!should_fall_back_to_digest_reseed(
            &RunStatus::Crashed,
            None,
            Some("session_unresolvable")
        ));
    }

    #[test]
    fn a_resume_or_fork_whose_conversation_is_gone_falls_back() {
        for mode in ["resume", "fork"] {
            assert!(
                should_fall_back_to_digest_reseed(
                    &RunStatus::Crashed,
                    Some(mode),
                    Some("session_unresolvable")
                ),
                "{mode}"
            );
        }
    }

    #[test]
    fn a_clean_exit_never_falls_back() {
        assert!(!should_fall_back_to_digest_reseed(
            &RunStatus::Exited,
            Some("resume"),
            Some("session_unresolvable")
        ));
    }

    #[test]
    fn other_crash_reasons_never_fall_back() {
        for reason in [
            None,
            Some("capacity_retry"),
            Some("turn_failed"),
            Some("crash"),
            Some("session_start_rejected"),
            Some("session_id_in_use"),
        ] {
            assert!(
                !should_fall_back_to_digest_reseed(&RunStatus::Crashed, Some("resume"), reason),
                "exit reason {reason:?} must not trigger the fallback"
            );
        }
    }

    #[test]
    fn a_session_is_claimed_exactly_once() {
        let attempted = Mutex::new(HashSet::new());
        assert!(claim_reseed_fallback(&attempted, "session-a"));
        assert!(!claim_reseed_fallback(&attempted, "session-a"));
        assert!(claim_reseed_fallback(&attempted, "session-b"));
    }
}

mod ordering_tests {
    const SOURCE: &str = include_str!("../../../src/orchestrator/lifecycle/finalize.rs");

    fn function_source(func_signature: &str) -> &str {
        let start = SOURCE
            .find(func_signature)
            .unwrap_or_else(|| panic!("caller {func_signature} present in source"));
        SOURCE[start..]
            .split_once("\n}")
            .expect("top-level function has a closing brace")
            .0
    }

    fn assert_settled_edge_after_spawn(func_signature: &str) {
        let body = function_source(func_signature);
        let spawn = body
            .find("spawn_turn_end_checks(orch")
            .expect("spawn_turn_end_checks call present");
        let settled = body
            .find("spawn_checks_settled_edge(orch")
            .expect("spawn_checks_settled_edge call present");
        assert!(
            spawn < settled,
            "{func_signature}: spawn_checks_settled_edge must follow spawn_turn_end_checks (cairn-3437)"
        );
    }

    #[test]
    fn the_tail_wakes_parents_after_its_recompute() {
        let body = function_source("fn run_turn_end_tail(");
        let at = |step: &str| {
            body.find(&format!("\"{step}\""))
                .unwrap_or_else(|| panic!("{step} step present"))
        };
        assert!(at("recompute") < at("parent_resume"));
        assert!(at("parent_resume") < at("completion_broadcast"));
    }

    #[test]
    fn turn_end_callers_evaluate_settlement_after_arming_the_wave() {
        assert_settled_edge_after_spawn("fn run_turn_end_tail(");
        assert_settled_edge_after_spawn("fn finalize_run_inner(");
    }

    #[test]
    fn reseed_fallback_is_spawned_after_recompute() {
        let body = function_source("fn finalize_run_inner(");
        let recompute = body
            .find("recompute_job(orch")
            .expect("recompute_job call present");
        let fallback = body
            .find("spawn_digest_reseed_fallback(orch")
            .expect("spawn_digest_reseed_fallback call present");
        assert!(
            recompute < fallback,
            "finalize_run: the reseed fallback must be spawned after recompute_job (cairn-3104)"
        );
    }
}
