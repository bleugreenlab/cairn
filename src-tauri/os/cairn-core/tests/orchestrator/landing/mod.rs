mod batch_facts;
mod batch_seal;
mod bind;
mod file_history;
mod head_seal;
mod lost_merge;
mod repair;
mod store_merge;
mod structural_merge;

mod tests {
    use cairn_core::config::project_settings::LandingMergeRule;
    use cairn_core::config::project_settings::{
        LandingMergeKind, LandingRegenerateRule, LandingSettings,
    };
    use cairn_core::internal::orchestrator::landing::*;

    #[test]
    fn regenerate_rules_group_paths_by_their_first_rule_and_refuse_strays() {
        let rule = |paths: &[&str], command: &str| LandingRegenerateRule {
            paths: paths.iter().map(|path| path.to_string()).collect(),
            regenerate: command.into(),
            check: format!("{command} --check"),
            executor: None,
            timeout: None,
            lane: None,
        };
        let rules = RegenerateRules::from_settings(&LandingSettings {
            regenerate: vec![
                rule(&["packages/ui/src/uri-wasm/**"], "wasm"),
                rule(&["packages/**", "Cargo.lock"], "other"),
            ],
            ..LandingSettings::default()
        });
        let grouped = rules
            .group([
                "packages/ui/src/uri-wasm/build.json",
                "Cargo.lock",
                "packages/ui/src/uri-wasm/cairn_uri_bg.wasm",
            ])
            .unwrap();
        assert_eq!(grouped.len(), 2);
        assert_eq!(grouped[0].0.regenerate, "wasm");
        assert_eq!(
            grouped[0].1,
            [
                "packages/ui/src/uri-wasm/build.json",
                "packages/ui/src/uri-wasm/cairn_uri_bg.wasm"
            ]
        );
        assert_eq!(grouped[1].1, ["Cargo.lock"]);
        assert!(rules.group(["Cargo.lock", "src/lib.rs"]).is_none());
        assert!(!rules.covers("lockfile/Cargo.lock"), "globs are anchored");
    }

    #[test]
    fn the_first_declared_rule_naming_a_path_decides_it() {
        let rules = MergeRules::from_settings(&LandingSettings {
            merge: vec![
                LandingMergeRule {
                    paths: vec!["src/registry.rs".into(), "src/**/mod.rs".into()],
                    kind: "ordered-set".into(),
                    anchor: None,
                },
                LandingMergeRule {
                    paths: vec!["src/*.rs".into()],
                    kind: "from-the-future".into(),
                    anchor: None,
                },
            ],
            ..LandingSettings::default()
        });
        assert_eq!(
            rules.kind_for("src/registry.rs"),
            Some(LandingMergeKind::OrderedSet)
        );
        assert_eq!(
            rules.kind_for("src/a/b/mod.rs"),
            Some(LandingMergeKind::OrderedSet)
        );
        assert_eq!(rules.kind_for("src/other.rs"), None, "unknown kind");
        assert_eq!(
            rules.kind_for("src/a/other.rs"),
            None,
            "`*` stays in a segment"
        );
    }

    #[test]
    fn a_version_paragraphs_rule_without_an_anchor_keeps_the_line_merge() {
        let rules = MergeRules::from_settings(&LandingSettings {
            merge: vec![LandingMergeRule {
                paths: vec!["src/protocol.rs".into()],
                kind: "version-paragraphs".into(),
                anchor: None,
            }],
            ..LandingSettings::default()
        });
        let base = "/// Version 1 a.\npub const V: u32 = 1;\n";
        let ours = "/// Version 1 a.\n///\n/// Version NEXT b.\npub const V: u32 = 1;\n";
        let theirs = "/// Version 1 a.\n///\n/// Version 2 c.\npub const V: u32 = 1;\n";
        assert_eq!(rules.merge("src/protocol.rs", base, ours, theirs), None);
    }
}
