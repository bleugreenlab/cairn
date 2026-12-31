use super::wire::*;

#[test]
fn sealed_review_runner_inputs_replace_only_the_runner_input_key() {
    let key = cairn_fleet::check_declaration::CHECK_RUNNER_INPUTS_ENV;
    let configured = vec![
        ("CAIRN_CHECK_MEMORY_CLASS".into(), "heavy".into()),
        ("CUSTOM".into(), "value".into()),
    ];
    let mut env = configured.clone();
    env.push((key.into(), "stale".into()));
    bind_runner_inputs(&mut env, Some("sealed"));
    assert_eq!(
        env,
        [configured, vec![(key.into(), "sealed".into())]].concat()
    );
}
