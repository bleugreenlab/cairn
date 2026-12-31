use super::*;

#[test]
fn a_managed_program_resolves_only_to_a_marked_install() {
    let home = tempfile::tempdir().unwrap();
    let program = ManagedProgram {
        pack: "axon".into(),
        service: "axon".into(),
        sha256: "5748ce7e08ee1e521fb4044ffa30577acf588a02d368a2f3d2bb459264d9c141".into(),
        executable: "Axon.app/Contents/Resources/bin/axon".into(),
    };
    assert_eq!(
        ManagedProgram::parse(&program.intent()),
        Some(program.clone())
    );
    let missing = managed_program_path(home.path(), &program).unwrap_err();
    assert!(
        missing.starts_with("not installed: axon/axon 5748ce7e08ee1e52"),
        "{missing}"
    );

    let dir = home.path().join("tools/axon-axon-5748ce7e08ee1e52");
    std::fs::create_dir_all(dir.join("Axon.app/Contents/Resources/bin")).unwrap();
    std::fs::write(dir.join("Axon.app/Contents/Resources/bin/axon"), b"x").unwrap();
    assert!(
        managed_program_path(home.path(), &program).is_err(),
        "an unmarked directory is an interrupted install, not an install"
    );
    std::fs::write(dir.join(MACHINE_SERVICE_MARKER), &program.sha256).unwrap();
    assert_eq!(
        managed_program_path(home.path(), &program).unwrap(),
        dir.join("Axon.app/Contents/Resources/bin/axon")
    );
    for bad in [
        "cairn:managed-program:axon/axon@short:bin/axon",
        "cairn:managed-program:axon/axon@5748ce7e08ee1e521fb4044ffa30577acf588a02d368a2f3d2bb459264d9c141:../axon",
        "cairn:managed-program:axon@5748ce7e08ee1e521fb4044ffa30577acf588a02d368a2f3d2bb459264d9c141:axon",
    ] {
        assert_eq!(ManagedProgram::parse(bad), None, "{bad}");
    }
}
