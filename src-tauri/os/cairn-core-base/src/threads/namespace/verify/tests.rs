use super::*;

#[test]
fn refuses_unscoped_printed_reads_and_writes_without_running_them() {
    let objects = [
        Object {
            n: 1,
            name: "notes".into(),
            kind: ObjectKind::Table,
            of_table: None,
        },
        Object {
            n: 2,
            name: "capture".into(),
            kind: ObjectKind::Trigger,
            of_table: Some(1),
        },
    ];
    let projection = "SELECT id,ts,kind,note,refs,resolution,resolved_at
                           FROM main.thread_journal WHERE thread_id='owner'";
    assert!(verify(
        &format!("SELECT * FROM ({projection}) AS journal JOIN main.thread_obj_1 AS notes"),
        Mode::Read,
        "owner",
        &objects,
    )
    .is_ok());
    for sql in [
        format!("SELECT * FROM ({projection}) AS journal; SELECT 1"),
        format!("SELECT * FROM ({projection}) AS journal, main.unowned_fixture"),
        format!(
            "SELECT * FROM ({}) AS journal",
            projection.replace("'owner'", "'other'")
        ),
        format!(
            "SELECT * FROM ({}) AS journal",
            projection.replace("SELECT id,", "SELECT thread_id,id,")
        ),
        format!("SELECT * FROM ({projection} OR 1) AS journal"),
        "WITH local AS (SELECT * FROM main.thread_journal) SELECT 1 FROM local".into(),
        "SELECT (SELECT 1 FROM main.thread_obj_2) FROM main.thread_obj_1".into(),
    ] {
        assert!(
            verify(&sql, Mode::Read, "owner", &objects).is_err(),
            "{sql}"
        );
    }
    let guarded = "UPDATE main.thread_journal AS journal SET note='x'
                       WHERE journal.thread_id='owner' AND (id=1) RETURNING id";
    assert!(verify(guarded, Mode::Write, "owner", &objects).is_ok());
    for sql in [
        guarded.replace(" AND (id=1)", " OR (id=1)"),
        guarded.replace("AND (id=1)", "AND id=1"),
        guarded.replace("SET note='x'", "SET thread_id='other'"),
        guarded.replace("RETURNING id", "RETURNING *"),
        guarded.replace("RETURNING id", "RETURNING rowid"),
        guarded.replace("RETURNING id", "RETURNING text_written_at"),
        guarded.replace("(id=1)", "(journal.text_written_at IS NULL)"),
        guarded.replace(
            "RETURNING id",
            "RETURNING (SELECT id FROM main.thread_journal)",
        ),
    ] {
        assert!(
            verify(&sql, Mode::Write, "owner", &objects).is_err(),
            "{sql}"
        );
    }
    assert!(verify(guarded, Mode::Read, "owner", &objects).is_err());

    let trigger = "CREATE TRIGGER main.thread_obj_2 AFTER UPDATE ON thread_obj_1 BEGIN
                           DELETE FROM thread_journal
                           WHERE thread_journal.thread_id='owner' AND (id=NEW.id);
                       END";
    assert!(verify(trigger, Mode::Schema, "owner", &objects).is_ok());
    for sql in [
        trigger.replace("thread_journal.thread_id='owner' AND", ""),
        trigger.replace("'owner'", "'another'"),
        trigger.replace("ON thread_obj_1", "ON unrelated_fixture"),
    ] {
        assert!(
            verify(&sql, Mode::Schema, "owner", &objects).is_err(),
            "{sql}"
        );
    }
}
