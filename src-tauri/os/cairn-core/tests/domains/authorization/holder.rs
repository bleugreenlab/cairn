mod tests {
    use cairn_core::models::IssueStatus;

    fn every_status() -> Vec<IssueStatus> {
        use IssueStatus::*;
        let all = vec![
            Backlog, Queued, Parked, Active, Waiting, Complete, Failed, Merged, Closed, Done,
        ];
        for status in &all {
            match status {
                Backlog | Queued | Parked | Active | Waiting | Complete | Failed | Merged
                | Closed | Done => {}
            }
        }
        all
    }

    #[test]
    fn resolution_is_one_predicate_in_rust_and_sql() {
        let sql = cairn_db::resolved_issue_statuses_sql!();
        for status in every_status() {
            let quoted = format!("'{status}'");
            assert_eq!(
                status.is_finished(),
                sql.split(',').any(|listed| listed == quoted),
                "{status}"
            );
        }
    }
}
