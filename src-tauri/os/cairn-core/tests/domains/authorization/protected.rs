mod tests {
    use cairn_core::internal::authorization::protected::*;

    #[test]
    fn rebuild_writes_are_non_grantable_including_patch_envelopes() {
        use cairn_common::contract::ChangeItem;
        use cairn_core::internal::callback::types::ChangeMode;
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("override-home");
        let root = config.join("rebuilds");
        std::fs::create_dir_all(&root).unwrap();
        let target = root.join("id/responses/intent.json");
        for mode in [
            ChangeMode::Create,
            ChangeMode::Replace,
            ChangeMode::Append,
            ChangeMode::Patch,
            ChangeMode::Delete,
        ] {
            let item = ChangeItem {
                target: format!("file:{}", target.display()),
                mode,
                payload: Some(serde_json::json!({"content": "forged"})),
            };
            assert_eq!(
                structured_change_refusal(&config, dir.path(), &item).as_deref(),
                Some(REBUILD_STATE_REFUSAL)
            );
        }
        let item = ChangeItem {
            target: "file:".into(),
            mode: ChangeMode::UnifiedPatch,
            payload: Some(serde_json::json!({"patch": format!(
                "*** Begin Patch\n*** Add File: {}\n+forged\n*** End Patch\n", target.display()
            )})),
        };
        assert_eq!(
            structured_change_refusal(&config, dir.path(), &item).as_deref(),
            Some(REBUILD_STATE_REFUSAL)
        );
        assert_eq!(read_refusal(&config, &target), None);
        assert_eq!(
            denied_path_refusal(&config, &config.join("rebuilds-other/spec.json")),
            None
        );
        let fence = config.join("state/move.json");
        assert_eq!(
            denied_path_refusal(&config, &fence),
            Some(START_STATE_REFUSAL)
        );
        assert_eq!(read_refusal(&config, &fence), None);
        #[cfg(unix)]
        {
            let alias = dir.path().join("alias");
            std::os::unix::fs::symlink(&root, &alias).unwrap();
            assert_eq!(
                denied_path_refusal(&config, &alias.join("absent.json")),
                Some(REBUILD_STATE_REFUSAL)
            );
        }
    }

    #[test]
    fn agys_folders_are_refused_in_every_home_and_ordinary_edits_are_not() {
        use cairn_common::contract::ChangeItem;
        use cairn_core::internal::callback::types::ChangeMode;
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("override-home");
        let job = config.join("scratch/job");
        std::fs::create_dir_all(&job).unwrap();
        let os_home = cairn_common::paths::os_home_dir().expect("an OS home");
        let refusal = |target: String, mode: ChangeMode| {
            let item = ChangeItem {
                target,
                mode,
                payload: Some(serde_json::json!({"content": "x"})),
            };
            structured_change_refusal(&config, &job, &item)
        };
        for home in [
            config.clone(),
            os_home.join(".cairn"),
            os_home.join(".cairn-dev-agent-cairn-1-builder-0"),
        ] {
            for (path, expected) in [
                ("agent-start/empty/.git/config", AGENT_START_REFUSAL),
                ("agent-start/empty/.git/hooks/new", AGENT_START_REFUSAL),
                (
                    "agy-sessions/job/.agents/mcp_config.json",
                    AGY_STATE_REFUSAL,
                ),
                ("agy-home/.gemini/config/hooks.json", AGY_STATE_REFUSAL),
                (
                    "agy-profiles/acc/.gemini/config/mcp_config.json",
                    AGY_STATE_REFUSAL,
                ),
            ] {
                for mode in [
                    ChangeMode::Create,
                    ChangeMode::Replace,
                    ChangeMode::Append,
                    ChangeMode::Patch,
                    ChangeMode::Delete,
                ] {
                    let target = format!("file:{}", home.join(path).display());
                    assert_eq!(
                        refusal(target.clone(), mode).as_deref(),
                        Some(expected),
                        "{target}"
                    );
                }
            }
        }
        #[cfg(unix)]
        {
            for (folder, expected) in [
                ("agy-sessions/job", AGY_STATE_REFUSAL),
                ("agent-start/empty", AGENT_START_REFUSAL),
            ] {
                let folder = config.join(folder);
                std::fs::create_dir_all(&folder).unwrap();
                std::os::unix::fs::symlink(&folder, job.join("alias")).unwrap();
                assert_eq!(
                    refusal(
                        format!("file:{}", job.join("alias/new.json").display()),
                        ChangeMode::Create
                    )
                    .as_deref(),
                    Some(expected)
                );
                std::fs::remove_file(job.join("alias")).unwrap();
            }
        }
        assert_eq!(
            refusal(
                "file:../../agy-sessions/job/new.json".to_string(),
                ChangeMode::Create
            )
            .as_deref(),
            Some(AGY_STATE_REFUSAL),
            "a relative path that climbs out of the job's directory"
        );
        for ordinary in [
            "file:src/lib.rs".to_string(),
            format!("file:{}", job.join("notes.md").display()),
        ] {
            assert_eq!(refusal(ordinary, ChangeMode::Create), None);
        }
    }

    #[test]
    fn nothing_inside_an_installed_pack_is_writable_however_it_is_spelled() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        let agent = config.join("packs/core/agents/build.md");
        std::fs::create_dir_all(agent.parent().unwrap()).unwrap();
        std::fs::write(&agent, "---\nname: build\n---\n").unwrap();

        for path in [
            agent.clone(),
            config.join("packs/core/agents/new.md"),
            config.join("agents/../packs/core/agents/build.md"),
            config.join("packs"),
        ] {
            assert_eq!(
                denied_path_refusal(&config, &path),
                Some(INSTALLED_PACK_REFUSAL),
                "{}",
                path.display()
            );
        }
        assert_eq!(
            denied_path_refusal(&config, &config.join("agents/build.md")),
            None
        );
        assert_eq!(
            denied_path_refusal(&config, &config.join("packs-notes.md")),
            None
        );
    }

    #[test]
    fn the_document_itself_is_protected_however_it_is_spelled() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();
        let settings = config.join("settings.yaml");
        std::fs::write(&settings, "logLevel: verbose\n").unwrap();

        assert!(is_workspace_settings_path(&settings, &config));
        assert!(is_workspace_settings_path(
            &config.join("agents").join("..").join("settings.yaml"),
            &config
        ));
        assert!(is_workspace_settings_path(
            &dir.path().join(".cairn/./settings.yaml"),
            &config
        ));
    }

    #[test]
    fn a_symlink_to_the_document_is_the_document() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();
        let settings = config.join("settings.yaml");
        std::fs::write(&settings, "logLevel: verbose\n").unwrap();

        let link = dir.path().join("innocuous.yaml");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&settings, &link).unwrap();
        #[cfg(not(unix))]
        std::fs::copy(&settings, &link).unwrap();

        #[cfg(unix)]
        assert!(
            is_workspace_settings_path(&link, &config),
            "a symlink pointing at the document must resolve to it, or the rule is about \
             spelling rather than about the file"
        );
    }

    #[test]
    fn an_absent_document_is_still_protected() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();
        assert!(is_workspace_settings_path(
            &config.join("settings.yaml"),
            &config
        ));
    }

    #[test]
    fn ordinary_neighbours_are_not_protected() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(config.join("build-slots")).unwrap();
        for ordinary in [
            config.join("settings.yaml.bak"),
            config.join("agents/build.md"),
            config.join("build-slots/cairn/slot-1/src/lib.rs"),
            dir.path().join("project/settings.yaml"),
            dir.path().join("project/.cairn/config.yaml"),
        ] {
            assert!(
                !is_workspace_settings_path(&ordinary, &config),
                "{} must stay directly writable",
                ordinary.display()
            );
        }
    }

    #[test]
    fn reading_the_configuration_document_stays_ordinary_work() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();

        assert_eq!(read_refusal(&config, &config.join("settings.yaml")), None);
        assert_eq!(
            denied_path_refusal(&config, &config.join("settings.yaml")),
            Some(BROKERED_ONLY_REFUSAL)
        );
    }

    #[test]
    fn an_ordinary_neighbour_of_the_credential_is_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join(".cairn");
        std::fs::create_dir_all(&config).unwrap();

        for ordinary in [
            config.join("operator_auth_secret.bak"),
            dir.path().join("project/operator_auth_secret"),
        ] {
            assert_eq!(
                read_refusal(&config, &ordinary),
                None,
                "{} must stay readable",
                ordinary.display()
            );
        }
    }

    #[test]
    fn a_project_settings_file_of_the_same_name_is_not_the_workspace_one() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("home/.cairn");
        let elsewhere = dir.path().join("elsewhere/.cairn");
        std::fs::create_dir_all(&config).unwrap();
        std::fs::create_dir_all(&elsewhere).unwrap();
        assert!(!is_workspace_settings_path(
            &elsewhere.join("settings.yaml"),
            &config
        ));
    }
}
