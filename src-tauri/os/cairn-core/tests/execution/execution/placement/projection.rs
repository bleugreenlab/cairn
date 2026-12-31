use cairn_core::execution::placement::projection::*;

mod tests {
    use super::*;
    fn owner(project: &str, thread: Option<&str>) -> Owner {
        Owner {
            project_id: project.into(),
            thread_id: thread.map(str::to_owned),
        }
    }
    fn entry(id: &str, owner: Owner) -> Entry {
        Entry {
            execution_id: id.into(),
            membership_id: format!("{id}-membership"),
            owner,
            tier: FactTier::default(),
            known: true,
            seated: false,
            parked: false,
            pinned: false,
            text_version: "v1".into(),
        }
    }
    #[test]
    fn permutation_preserves_other_owners_seats_pins_unknowns_and_tiers() {
        let a = owner("p", Some("a"));
        let b = owner("p", Some("b"));
        let mut entries = vec![
            entry("seat", a.clone()),
            entry("a1", a.clone()),
            entry("b1", b),
            entry("pin", a.clone()),
            entry("a2", a.clone()),
            entry("unknown", a.clone()),
            entry("parked", a.clone()),
            entry("tier", a.clone()),
            entry("new", a.clone()),
        ];
        entries[0].seated = true;
        entries[3].pinned = true;
        entries[5].known = false;
        entries[6].parked = true;
        entries[7].tier = FactTier {
            head: Default::default(),
            demand: 1,
            support: Default::default(),
        };
        let p = Projection { entries, cap: 1 };
        let out = p
            .permute(
                &a,
                FactTier {
                    head: Default::default(),
                    demand: 0,
                    support: Default::default(),
                },
                &["new".into(), "a1".into(), "a2".into()],
            )
            .unwrap();
        assert_eq!(
            out.iter()
                .map(|e| e.execution_id.as_str())
                .collect::<Vec<_>>(),
            ["seat", "new", "b1", "pin", "a1", "unknown", "parked", "tier", "a2"]
        );
        for at in [0, 2, 3, 5, 6, 7] {
            assert_eq!(out[at], p.entries[at]);
        }
        assert!(p
            .permute(
                &a,
                FactTier {
                    head: Default::default(),
                    demand: 0,
                    support: Default::default()
                },
                &["new".into(), "new".into(), "a2".into()]
            )
            .is_err());
    }
    #[test]
    fn an_owner_wide_order_applies_band_by_band() {
        let a = owner("p", None);
        let mut entries = vec![
            entry("hi1", a.clone()),
            entry("hi2", a.clone()),
            entry("lo1", a.clone()),
            entry("lo2", a.clone()),
        ];
        entries[0].tier = FactTier {
            head: Default::default(),
            demand: 0,
            support: "1/3".parse().unwrap(),
        };
        entries[1].tier = FactTier {
            head: Default::default(),
            demand: 0,
            support: "1/3".parse().unwrap(),
        };
        let p = Projection { entries, cap: 0 };
        let out = p
            .permute_bands(
                &a,
                &["lo2".into(), "hi2".into(), "lo1".into(), "hi1".into()],
            )
            .unwrap();
        assert_eq!(
            out.iter()
                .map(|e| e.execution_id.as_str())
                .collect::<Vec<_>>(),
            ["hi2", "hi1", "lo2", "lo1"]
        );
        assert!(p.permute_bands(&a, &["hi1".into(), "hi2".into()]).is_err());
        assert_eq!(
            p.lease_tier(Some("hi1")),
            FactTier {
                head: Default::default(),
                demand: 0,
                support: "1/3".parse().unwrap()
            }
        );
        assert_eq!(
            p.lease_tier(None),
            FactTier {
                head: Default::default(),
                demand: 0,
                support: Default::default()
            }
        );
    }

    #[test]
    fn unthreaded_owners_are_project_local_and_stale_brackets_differ() {
        let a = owner("a", None);
        let b = owner("b", None);
        assert_ne!(a.key(), b.key());
        let p = Projection {
            entries: vec![entry("a", a.clone()), entry("b", b)],
            cap: 0,
        };
        assert_eq!(
            p.movable_positions(
                &a,
                FactTier {
                    head: Default::default(),
                    demand: 0,
                    support: Default::default()
                }
            ),
            [0]
        );
        let mut next = p.clone();
        next.entries[0].membership_id = "rejoined".into();
        assert_ne!(p, next);
        next = p.clone();
        next.cap = 1;
        assert_ne!(p, next);
    }
}
