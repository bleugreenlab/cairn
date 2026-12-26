use cairn_core::internal::orchestrator::weight_peers::*;
use cairn_fleet::model_room::{Holdings, PeerHolder};
use cairn_inference::InferenceProfile;
use std::collections::BTreeSet;

mod tests {
    use super::*;
    use cairn_common::executor_protocol::{HeldWeight, HeldWeightRef};
    use std::sync::Arc;

    fn file(path: &str) -> Wanted {
        Wanted {
            sha256: format!("{path}-sha"),
            repo: "org/model".into(),
            revision: "main".into(),
            path: path.into(),
            size: 100,
        }
    }

    fn holder(name: &str, paths: &[&str], reported_at_ms: u64) -> PeerHolder {
        PeerHolder {
            name: name.into(),
            holdings: Arc::new(Holdings {
                files: paths
                    .iter()
                    .map(|path| HeldWeight {
                        repo: "org/model".into(),
                        revision: "c1".into(),
                        path: (*path).into(),
                        size: 100,
                    })
                    .collect(),
                refs: vec![HeldWeightRef {
                    repo: "org/model".into(),
                    name: "main".into(),
                    revision: "c1".into(),
                }],
                reported_at_ms,
                ..Holdings::default()
            }),
        }
    }

    fn names(holders: &[PeerHolder], chosen: &[(usize, Vec<(usize, String)>)]) -> Vec<Vec<String>> {
        chosen
            .iter()
            .map(|(_, offered)| {
                offered
                    .iter()
                    .map(|(holder, _)| holders[*holder].name.clone())
                    .collect()
            })
            .collect()
    }

    #[test]
    fn a_draft_model_s_files_are_wanted_beside_its_target_s() {
        let sha = "0".repeat(64);
        let pin = |repo: &str, path: &str| serde_json::json!({"repo": repo, "revision": "r", "path": path, "sha256": sha, "size": 1});
        let profile: InferenceProfile = serde_json::from_value(serde_json::json!({
            "id": "p",
            "model": {
                "name": "org/model",
                "weights": [pin("org/model", "a")],
                "draft": {
                    "weights": [pin("org/draft", "b")],
                    "configFiles": [pin("org/draft", "config.json")],
                },
            },
            "servedName": "m",
            "engine": {"kind": "command", "start": "./start.sh"},
            "requirements": {"machines": 1},
        }))
        .unwrap();
        let files: Vec<(String, String)> = wanted(&profile)
            .into_iter()
            .map(|file| (file.repo, file.path))
            .collect();
        assert_eq!(
            files,
            [
                ("org/draft".into(), "config.json".into()),
                ("org/model".into(), "a".into()),
                ("org/draft".into(), "b".into()),
            ]
        );
    }

    #[test]
    fn the_holder_with_the_most_files_is_offered_first_and_a_ref_matches_its_commit() {
        let wanted = [file("a"), file("b"), file("c")];
        let holders = [
            holder("few", &["a"], 9),
            holder("most", &["a", "b", "c"], 1),
            holder("some", &["a", "b"], 5),
        ];
        let chosen = choose(&wanted, None, &holders, &BTreeSet::new());
        assert_eq!(
            names(&holders, &chosen),
            [vec!["most", "some"], vec!["most", "some"], vec!["most"],]
        );
        assert_eq!(
            chosen[0].1[0].1, "models--org--model/snapshots/c1/a",
            "main resolves to the commit the files are held under"
        );
    }

    #[test]
    fn what_the_target_holds_a_busy_holder_and_another_size_are_left_out() {
        let wanted = [file("a"), file("b")];
        let own = holder("target", &["a"], 0);
        let mut resized = holder("resized", &["b"], 0);
        Arc::make_mut(&mut resized.holdings).files[0].size = 99;
        let holders = [holder("starting", &["b"], 0), resized];
        let busy = BTreeSet::from(["starting".to_string()]);
        assert!(choose(&wanted, Some(&own.holdings), &holders, &busy).is_empty());
        let chosen = choose(&wanted, Some(&own.holdings), &holders, &BTreeSet::new());
        assert_eq!(names(&holders, &chosen), [vec!["starting"]]);
        assert_eq!(chosen[0].0, 1, "only the file the target lacks");
    }
}
