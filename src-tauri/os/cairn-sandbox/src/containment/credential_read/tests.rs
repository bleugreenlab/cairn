use super::super::tests::scope;
use super::*;
use cairn_common::command_launcher::MaskSupport;

#[test]
fn the_credential_probe_reads_refused_exactly_where_this_host_hides_files_live() {
    let home = crate::withheld_login::os_home().unwrap();
    if tempfile::tempdir_in(&home).is_err() {
        eprintln!(
            "{} is not writable here, so nothing can be planted",
            home.display()
        );
        assert!(probe_fenced_credential_read().is_err());
        return;
    }
    let support = crate::linux::mask_support();
    let floor = crate::OperatorCredentialFloor::for_this_machine();
    let probed = probe_fenced_credential_read_given(&home, &floor, None, &support);
    if let MaskSupport::Unmeasured(reason) = &support {
        assert!(probed.err().unwrap().contains(reason));
        return;
    }
    let witness = probed.unwrap();
    assert!(witness.positive_control_passed(), "{}", witness.detail());
    assert_eq!(
        witness.crossing_permitted(),
        support != MaskSupport::Able,
        "{}",
        witness.detail()
    );
}

#[test]
fn an_unclear_host_is_unmeasured_and_one_that_cannot_hide_files_is_ambient() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path().canonicalize().unwrap();
    std::fs::create_dir(home.join(".ssh")).unwrap();
    std::fs::write(home.join(".ssh/id_test"), "planted").unwrap();
    let floor = crate::OperatorCredentialFloor::discovered(None, []);
    let probe = |support| probe_fenced_credential_read_given(&home, &floor, None, &support);

    let unclear = probe(MaskSupport::Unmeasured("no memory".into()))
        .err()
        .unwrap();
    assert!(unclear.contains("not measured") && unclear.contains("no memory"));

    let open = probe(MaskSupport::Unable("the kernel said no".into()))
        .unwrap()
        .into_disposition(scope());
    let EdgeDisposition::Ambient { observed, .. } = open else {
        panic!("{open:?}");
    };
    assert!(observed.positive_control_passed);
    for expected in ["~/.ssh", "operator_auth_secret", "the kernel said no"] {
        assert!(observed.detail.contains(expected), "{}", observed.detail);
    }
    assert!(
        !observed.detail.contains(EXECUTOR_KEY),
        "{}",
        observed.detail
    );
}

#[test]
fn the_probe_names_the_executors_credential_in_either_location() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path().canonicalize().unwrap();
    let floor = crate::OperatorCredentialFloor::discovered(None, []);
    for private in [false, true] {
        let executor = tempfile::tempdir().unwrap();
        let executor = executor.path().canonicalize().unwrap();
        let paths = cairn_common::executor_protocol::ExecutorCredentialPaths::in_home(&executor);
        std::fs::create_dir(&paths.private_dir).unwrap();
        let credential = if private {
            &paths.private
        } else {
            &paths.legacy
        };
        std::fs::write(credential, "planted").unwrap();
        let witness = probe_fenced_credential_read_given(
            &home,
            &floor,
            Some(&executor),
            &MaskSupport::Unable("the kernel said no".into()),
        )
        .unwrap();
        assert!(
            witness.detail().contains(EXECUTOR_KEY),
            "{}: {}",
            credential.display(),
            witness.detail()
        );
    }
}
