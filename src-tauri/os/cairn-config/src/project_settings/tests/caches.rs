use super::*;

#[test]
fn pinned_project_caches_do_not_read_live_config() {
    struct Reader;

    impl crate::project_source::TreeReader for Reader {
        fn file_at(&self, commit: &str, path: &str) -> Result<Option<Vec<u8>>, String> {
            assert_eq!(path, ".cairn/config.yaml");
            match commit {
                "pinned" => Ok(Some(b"caches:\n  packages: {mode: cow, path: .lake/packages, key: [lake-manifest.json, lean-toolchain]}\n".to_vec())),
                "missing" => Ok(None),
                _ => Err("unexpected commit".into()),
            }
        }
    }

    let temp = TempDir::new().unwrap();
    let path = crate::project_source::live_config_path(temp.path());
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "caches: {live: {mode: rw}}").unwrap();
    let caches = load_project_caches_at(temp.path(), "pinned", &Reader).unwrap();
    assert_eq!(
        caches["packages"].key,
        ["lake-manifest.json", "lean-toolchain"]
    );
    assert!(load_project_caches_at(temp.path(), "missing", &Reader)
        .unwrap()
        .is_empty());
    assert!(load_project_caches_at(temp.path(), "unknown", &Reader).is_err());
}

#[test]
fn project_cache_resolution_uses_only_verified_scopes() {
    use cairn_common::executor_protocol::ProjectCacheScope;

    let declarations = |path: &str| {
        parse_project_settings(&format!(
            "caches: {{packages: {{mode: cow, path: {path}, key: [lock]}}}}"
        ))
        .unwrap()
        .0
        .caches
    };
    let base = declarations(".lake/packages");
    let changed = declarations(".lake/other");
    let scope = |id: &str| ProjectCacheScope::Branch { id: id.into() };
    let resolve = |checkout: &ProjectCaches, id, ancestry: &[String], on_base| {
        resolve_project_cache_declarations(&base, checkout, id, ancestry, on_base)
    };
    let inherited = resolve(&base, "child", &["parent".into()], false).unwrap();
    assert_eq!(inherited[0].producer, scope("child"));
    assert_eq!(
        inherited[0].lookup,
        [scope("child"), scope("parent"), ProjectCacheScope::Base]
    );
    let sibling = resolve(&changed, "sibling", &[], false).unwrap();
    assert_eq!(sibling[0].lookup, [scope("sibling")]);
    let changed_child = resolve(&changed, "child", &["parent".into()], false).unwrap();
    assert_eq!(changed_child[0].lookup, [scope("child"), scope("parent")]);
    let base_dispatch = resolve(&base, "base", &[], true).unwrap();
    assert_eq!(base_dispatch[0].producer, ProjectCacheScope::Base);
    assert_eq!(base_dispatch[0].lookup, [ProjectCacheScope::Base]);
    assert!(resolve(&changed, "base", &[], true).is_err());
}

#[test]
fn project_cache_parser_rejects_unsupported_exposures() {
    let (settings, _) = parse_project_settings(
        "caches: {toolchain: {mode: ro, env: ELAN_HOME, key: [lean-toolchain]}}",
    )
    .unwrap();
    assert_eq!(
        settings.caches["toolchain"].env.as_deref(),
        Some("ELAN_HOME")
    );

    for (declaration, reason) in [
        (
            "{mode: cow, path: packages/AUX.log, key: [lock]}",
            "repository-relative path",
        ),
        (
            "{mode: cow, path: GIT~1/hooks, key: [lock]}",
            "repository-relative path",
        ),
        (
            "{mode: cow, path: .jj/repo, key: [lock]}",
            "repository-relative path",
        ),
        (
            "{mode: rw, key: [lock]}",
            "Shared writable caches are not yet supported; use mode: cow or mode: ro.",
        ),
        (
            "{mode: ro, path: .lake/packages, key: [lock]}",
            "requires env",
        ),
        (
            "{mode: ro, env: XDG_CACHE_HOME, key: [lock]}",
            "executor variable",
        ),
        (
            "{mode: cow, path: /var/cache, key: [lock]}",
            "repository-relative path",
        ),
        (
            "{mode: cow, path: ~/.elan, key: [lock]}",
            "repository-relative path",
        ),
        (
            "{mode: cow, path: .lake, key: [../lock]}",
            "repository-relative files",
        ),
        (
            "{mode: cow, path: .git/hooks, key: [lock]}",
            "repository-relative path",
        ),
    ] {
        let err = parse_project_settings(&format!("caches: {{test: {declaration}}}")).unwrap_err();
        assert!(err.contains(reason), "{err}");
    }
}
