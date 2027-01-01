use cairn_core::execution::delegation::{
    create_or_reuse_task_packet, resolve_delegated_output_contract, CreateDelegatedPacketInput,
};
use cairn_core::models::{DelegatedSessionStrategy, DelegatedStatus, DelegatedWorkPacket};

fn task_input<'a>(prompt: &'a str) -> CreateDelegatedPacketInput<'a> {
    CreateDelegatedPacketInput {
        parent_job_id: "parent",
        parent_turn_id: Some("T1"),
        parent_tool_use_id: Some("tool-1"),
        title: "task",
        problem_statement: prompt,
        agent_config_id: "Explore",
        cwd: "/tmp",
        fence: None,
        read_only: false,
        acceptance: vec![],
        output_contract: resolve_delegated_output_contract(None).unwrap(),
        session: DelegatedSessionStrategy::default(),
        requested_skills: None,
        task_index: Some(0),
        models: None,
        background: false,
    }
}

#[test]
fn a_retried_task_cannot_change_its_frozen_selection() {
    use cairn_domain::TaskSkillSelection;
    let mut first = task_input("do it");
    first.requested_skills = Some(&[]);
    first.read_only = true;
    let (packet, _) =
        create_or_reuse_task_packet(&[], first, || Ok(TaskSkillSelection::ExplicitEmpty)).unwrap();
    let names = ["different".to_string()];
    let mut retry = task_input("do it");
    retry.requested_skills = Some(&names);
    let existing = [packet];
    assert!(
        create_or_reuse_task_packet(&existing, retry, || panic!("retry recaptured"))
            .unwrap_err()
            .contains("Cannot change")
    );
    assert_eq!(existing[0].task_skills, TaskSkillSelection::ExplicitEmpty);
    let (reused, created) = create_or_reuse_task_packet(&existing, task_input("do it"), || {
        panic!("retry recaptured")
    })
    .unwrap();
    assert!(!created);
    assert_eq!(reused.read_only, Some(true));
}

#[test]
fn a_retried_task_matches_its_packet_by_prompt_or_digest() {
    let (pending, created) =
        create_or_reuse_task_packet(&[], task_input("do it"), || Ok(Default::default())).unwrap();
    assert!(created);

    let past_pending = DelegatedWorkPacket {
        problem_statement: None,
        status: DelegatedStatus::Running,
        ..pending.clone()
    };
    let legacy = DelegatedWorkPacket {
        prompt_digest: None,
        ..pending.clone()
    };
    for existing in [pending.clone(), past_pending, legacy] {
        let (reused, created) = create_or_reuse_task_packet(
            std::slice::from_ref(&existing),
            task_input("do it"),
            || panic!("reattach must not capture"),
        )
        .unwrap();
        assert!(!created);
        assert_eq!(reused.id, existing.id);
    }
    let (_, created) =
        create_or_reuse_task_packet(&[pending], task_input("do else"), || Ok(Default::default()))
            .unwrap();
    assert!(created, "a different prompt is a different task");
}
