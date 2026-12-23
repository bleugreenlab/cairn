use super::*;

#[test]
fn a_task_wakes_address_is_refused_with_what_to_do_instead() {
    let refusal =
        task_home_refusal("cairn://p/cairn/8430/1/builder/task/implement-project/wakes?limit=20")
            .expect("a task has no wakes");
    assert!(refusal.contains("run waitFor"), "{refusal}");
    assert!(
        refusal.contains("cairn://p/cairn/8430/1/builder/wakes"),
        "names the owning node's wakes: {refusal}"
    );
}

#[test]
fn a_nested_task_names_the_owning_node_and_its_own_path() {
    let refusal = task_home_refusal("cairn://p/cairn/1/1/builder/task/a/task/b/eras")
        .expect("a task has no eras");
    assert!(
        refusal.contains("cairn://p/cairn/1/1/builder/task/a/task/b/chat"),
        "{refusal}"
    );
    let refusal = task_home_refusal("cairn://p/cairn/1/1/builder/task/a/task/b/symbols/Foo")
        .expect("symbols are the branch's");
    assert!(
        refusal.contains("cairn://p/cairn/1/1/builder/symbols/Foo"),
        "{refusal}"
    );
}

#[test]
fn segments_a_task_has_and_other_shapes_are_left_alone() {
    for uri in [
        "cairn://p/cairn/1/1/builder/task/a/todos",
        "cairn://p/cairn/1/1/builder/wakes",
        "cairn://p/cairn/design-review/task/a/wakes",
        "cairn://p/cairn/0/1/builder/task/a/wakes",
        "cairn://p/cairn/1/1/builder/task/a",
    ] {
        assert_eq!(task_home_refusal(uri), None, "{uri}");
    }
}

#[test]
fn a_tasks_impact_names_the_owning_node() {
    let refusal = task_home_refusal("cairn://p/cairn/1/1/builder/task/a/impact?limit=5")
        .expect("impact is the branch's");
    assert!(
        refusal.contains("cairn://p/cairn/1/1/builder/impact"),
        "{refusal}"
    );
}
