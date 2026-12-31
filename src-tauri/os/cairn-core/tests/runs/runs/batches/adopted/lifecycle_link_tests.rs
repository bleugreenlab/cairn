use super::*;

#[test]
fn every_restart_answer_links_its_request_lifecycle() {
    let placed = PlacedOn {
        executor_id: "exec".into(),
        name: "machine".into(),
    };
    for commits in [false, true] {
        for machines in [vec![], vec!["one".into()], vec!["one".into(), "two".into()]] {
            let handle = "cairn:~/batches/4";
            let answers = [
                host_restart_text(handle),
                local_restart_text(handle, commits),
                lost_text(handle, None, commits),
                lost_text(handle, Some(&placed), commits),
                release_text(handle, &machines, commits),
                loading_release_text(handle, commits),
            ];
            for text in answers {
                assert!(text.contains("`cairn:~/batches/4`"), "{text}");
                assert!(!text.contains("request"), "{text}");
            }
        }
    }
}
