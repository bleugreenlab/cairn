use cairn_common::scratch::scratch_root;
use cairn_core::scratch::*;

#[test]
fn scratch_dir_is_stable_and_under_the_cairn_scratch_root() {
    let a = job_scratch_dir("job-abc");
    let b = job_scratch_dir("job-abc");
    assert_eq!(a, b);
    assert_eq!(a.parent(), Some(scratch_root().as_path()));
    assert!(a.ends_with("job-abc"));
    assert_ne!(job_scratch_dir("job-abc"), job_scratch_dir("job-xyz"));
}

#[test]
fn node_uri_produces_a_readable_registered_name() {
    let job_id = format!("test-{}", uuid::Uuid::new_v4());
    let dir = ensure_job_scratch_dir(&job_id, Some("cairn://p/cairn/2695/1/builder/task/review"));
    assert_eq!(
        dir.file_name().and_then(|name| name.to_str()),
        Some("cairn.2695.1.builder.task.review")
    );
    assert_eq!(job_scratch_dir(&job_id), dir);
    remove_job_scratch_dir(&job_id);
    assert!(!dir.exists());
    assert!(!scratch_map_path(&job_id).exists());
}

#[cfg(unix)]
#[test]
fn a_failed_deletion_keeps_the_residence_registered() {
    use std::os::unix::fs::PermissionsExt;
    let job_id = format!("test-{}", uuid::Uuid::new_v4());
    let dir = ensure_job_scratch_dir(&job_id, Some("cairn://p/cairn/9183/1/builder"));
    let held = dir.join("held");
    std::fs::create_dir_all(held.join("inner")).unwrap();
    std::fs::set_permissions(&held, std::fs::Permissions::from_mode(0o555)).unwrap();
    let removed = remove_job_scratch_dir(&job_id);
    std::fs::set_permissions(&held, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(!removed, "the deletion failed and says so");
    assert_eq!(job_scratch_dir(&job_id), dir, "its registration is kept");
    assert!(
        remove_job_scratch_dir(&job_id),
        "the next attempt removes it"
    );
    assert!(!dir.exists());
    assert!(!scratch_map_path(&job_id).exists());
}

#[test]
fn naming_a_started_job_carries_its_contents_across() {
    let job_id = format!("test-{}", uuid::Uuid::new_v4());
    let unnamed = ensure_job_scratch_dir(&job_id, None);
    std::fs::write(unnamed.join("report.pdf"), b"fixture").unwrap();

    let named = ensure_job_scratch_dir(&job_id, Some("cairn://p/cairn/2695/1/builder"));

    assert_ne!(named, unnamed);
    assert!(!unnamed.exists());
    assert_eq!(std::fs::read(named.join("report.pdf")).unwrap(), b"fixture");
    remove_job_scratch_dir(&job_id);
}

#[test]
fn a_named_job_keeps_its_directory_when_its_address_moves() {
    let job_id = format!("test-{}", uuid::Uuid::new_v4());
    let first = ensure_job_scratch_dir(&job_id, Some("cairn://p/cairn/t/bug-monitor"));
    std::fs::write(first.join("notes.md"), b"kept").unwrap();

    let after = ensure_job_scratch_dir(&job_id, Some("cairn://p/cairn/t/general/bug-monitor"));

    assert_eq!(after, first);
    assert_eq!(std::fs::read(after.join("notes.md")).unwrap(), b"kept");
    remove_job_scratch_dir(&job_id);
}

#[test]
fn an_encoded_component_decodes_to_what_was_encoded() {
    for value in [
        "team-a~5e4c1f8a-0b8e-4b3c-9d0f-2a1b3c4d5e6f",
        "cairn/2695/1/a b/%2F._2F",
        "",
    ] {
        assert_eq!(
            decode_component(&encode_component(value)).as_deref(),
            Some(value)
        );
    }
    for foreign in ["tm81_merge", "has space", "trailing_4"] {
        assert_eq!(decode_component(foreign), None, "{foreign}");
    }
}

#[test]
fn uri_structure_remains_visible_and_stable_without_a_hash() {
    let top_level = "cairn://p/cairn/2695/1/builder-task-review";
    let task = "cairn://p/cairn/2695/1/builder/task/review";

    let top_level_name = node_scratch_name("job-top", top_level);
    let task_name = node_scratch_name("job-task", task);
    assert_ne!(top_level_name, task_name);
    assert_eq!(node_scratch_name("another-job", top_level), top_level_name);
    assert_eq!(node_scratch_name("another-job", task), task_name);
}

#[test]
fn unsafe_uri_bytes_are_encoded_into_one_path_component() {
    let name = node_scratch_name("job-abc", "cairn://p/cairn/1/1/a b/%2F._2F");
    assert_eq!(std::path::Path::new(&name).components().count(), 1);
    assert_ne!(encode_component("a/b"), encode_component("a.b"));
    assert_ne!(encode_component("_2F"), encode_component("/"));
}

#[test]
fn a_registered_name_can_only_address_one_directory_under_the_root() {
    for rejected in ["", ".", "..", "../elsewhere", "a/b", ".jobs"] {
        assert!(
            !is_job_dir_name_for_test(rejected),
            "must reject {rejected:?}"
        );
    }
    assert!(is_job_dir_name_for_test("cairn.2695.1.builder"));
    assert_eq!(node_scratch_name("job-abc", "cairn://p/"), "job-abc");
}

#[test]
fn ensure_creates_and_remove_is_idempotent() {
    let job_id = format!("test-{}", uuid::Uuid::new_v4());
    let dir = ensure_job_scratch_dir(&job_id, None);
    assert!(dir.exists(), "ensure should create the dir");
    std::fs::write(dir.join("scratch.log"), b"x").unwrap();
    remove_job_scratch_dir(&job_id);
    assert!(!dir.exists(), "remove should delete the dir tree");
    remove_job_scratch_dir(&job_id);
}

#[test]
fn legacy_terminal_log_path_is_under_scratch_and_sanitizes_slug() {
    let evil = legacy_terminal_log_path("job-abc", "../../etc/passwd");
    assert_eq!(
        evil,
        job_scratch_dir("job-abc")
            .join("terminals")
            .join("______etc_passwd.log")
    );
}
