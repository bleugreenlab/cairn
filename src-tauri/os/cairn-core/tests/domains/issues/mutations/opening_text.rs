use cairn_core::issues::mutations::testing::update_issue_row;
use cairn_core::issues::mutations::{IssuePatchFields, IssueTextEdit, IssueTextField};
use cairn_core_base::storage::RowExt;

#[tokio::test]
async fn issue_opening_text_provenance_clears_for_structured_edits_and_appends() {
    let db = cairn_core_base::storage::migrated_test_db("issue-opening-text.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1);
         INSERT INTO issues(id, project_id, number, title, description, created_at, updated_at, opening_text_is_operator)
         VALUES ('structured', 'p', 1, 'Original title', 'Original body', 1, 1, 1),
                ('append', 'p', 2, 'Original title', 'Original body', 1, 1, 1);",
    )
    .await
    .unwrap();
    for (number, text_edit, description_section) in [
        (
            1,
            Some(IssueTextEdit {
                field: Some(IssueTextField::Title),
                old: "Original".into(),
                new: "Rewritten".into(),
                replace_all: false,
            }),
            None,
        ),
        (2, None, Some("Additional material".into())),
    ] {
        let updated = update_issue_row(
            &db,
            "p",
            number,
            IssuePatchFields {
                title: None,
                description: None,
                labels: None,
                description_section,
                status: None,
                duplicate_of: None,
                parent: None,
                text_edit,
            },
            false,
        )
        .await
        .unwrap();
        assert!(updated);
        let provenance = db
            .query_opt(
                "SELECT opening_text_is_operator FROM issues WHERE project_id = 'p' AND number = ?1",
                (number,),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(provenance, Some(0));
    }
}
