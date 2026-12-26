use cairn_core::execution::placement::context::*;

mod tests {
    use super::*;
    #[test]
    fn only_fifteen_newest_statements_render_with_identity_tiebreak() {
        let tenets = (0..20)
            .map(|i| ContextTenet {
                id: format!("{i:02}"),
                statement: format!("statement {i}"),
                approved_at: i / 2,
            })
            .collect();
        let snapshot = ContextSnapshot::new("s".into(), "intent".into(), tenets);
        assert_eq!(snapshot.tenets.len(), 15);
        assert_eq!(snapshot.tenets[0].id, "18");
        assert_eq!(snapshot.tenets[1].id, "19");
        assert_eq!(snapshot.tenets[14].id, "04");
        let mut changed = snapshot.tenets.clone();
        changed[0].statement.push('!');
        assert_ne!(
            snapshot.version,
            ContextSnapshot::new("s".into(), "intent".into(), changed).version
        );
    }
    #[test]
    fn version_tracks_direction_and_ordered_statements() {
        let c = ContextSnapshot::new(
            "source".into(),
            "direction".into(),
            vec![
                ContextTenet {
                    id: "b".into(),
                    statement: "older".into(),
                    approved_at: 1,
                },
                ContextTenet {
                    id: "a".into(),
                    statement: "newer".into(),
                    approved_at: 2,
                },
            ],
        );
        assert_eq!(c.tenets[0].id, "a");
        assert_ne!(
            c.version,
            ContextSnapshot::new("source".into(), "changed".into(), c.tenets.clone()).version
        );
        assert_eq!(
            c.version,
            ContextSnapshot::new("source".into(), "direction".into(), c.tenets.clone()).version
        );
    }
}
