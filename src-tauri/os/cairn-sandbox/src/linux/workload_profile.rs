use std::fs::{self, OpenOptions};
use std::io::{self, Write as _};

const LABEL: &str = "/proc/thread-self/attr/apparmor/current";
const LAUNCHER_PROFILE: &str = "cairn-command-launcher";
const WORKLOAD_PROFILE: &str = "cairn-command-workload";

// WHY: an AppArmor label survives exec, so without this every workload would keep the launcher's
// permission to create user namespaces. The workload profile is stacked because no_new_privs, which
// is already set, refuses a switch to another profile. It is stacked now rather than at exec because
// the at-exec form sets AT_SECURE, and the loader then ignores variables such as LD_LIBRARY_PATH.
pub(super) fn confine_workload() -> io::Result<()> {
    let Some(label) = current_label()? else {
        return Ok(());
    };
    if !names(&label, LAUNCHER_PROFILE) {
        return Ok(());
    }
    OpenOptions::new()
        .write(true)
        .open(LABEL)
        .and_then(|mut file| file.write_all(format!("stack {WORKLOAD_PROFILE}").as_bytes()))
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("could not add the AppArmor profile {WORKLOAD_PROFILE}: {error}"),
            )
        })?;
    let confined = current_label()?.unwrap_or_default();
    if !enforces_workload(&confined) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("the AppArmor profile {WORKLOAD_PROFILE} is not enforced: {confined}"),
        ));
    }
    Ok(())
}

fn current_label() -> io::Result<Option<String>> {
    match fs::read_to_string(LABEL) {
        Ok(label) => Ok(Some(label.trim_end_matches(['\n', '\0']).to_owned())),
        // WHY: a kernel without AppArmor has no such file, and one with it built but off answers EINVAL.
        Err(error)
            if error.kind() == io::ErrorKind::NotFound
                || error.raw_os_error() == Some(libc::EINVAL) =>
        {
            Ok(None)
        }
        Err(error) => Err(io::Error::new(
            error.kind(),
            format!("could not read this process's AppArmor profile: {error}"),
        )),
    }
}

fn split(label: &str) -> (&str, Option<&str>) {
    match label.rsplit_once(" (") {
        Some((names, mode)) => (names, mode.strip_suffix(')')),
        None => (label, None),
    }
}

fn names(label: &str, profile: &str) -> bool {
    split(label).0.split("//&").any(|name| name == profile)
}

// WHY: a stack has one mode, which is `enforce` only when every profile in it enforces.
fn enforces_workload(label: &str) -> bool {
    names(label, WORKLOAD_PROFILE) && split(label).1 == Some("enforce")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_launcher_profile_is_recognised_in_any_mode_and_only_by_its_whole_name() {
        for label in [
            "cairn-command-launcher (enforce)",
            "cairn-command-launcher (complain)",
            "cairn-command-launcher//&unconfined (enforce)",
        ] {
            assert!(names(label, LAUNCHER_PROFILE), "{label}");
        }
        for label in [
            "unconfined",
            "podman (unconfined)",
            "cairn-command-launcher-old (enforce)",
            "",
        ] {
            assert!(!names(label, LAUNCHER_PROFILE), "{label}");
        }
    }

    #[test]
    fn a_workload_starts_only_under_an_enforced_workload_profile() {
        assert!(enforces_workload(
            "cairn-command-launcher//&cairn-command-workload (enforce)"
        ));
        for label in [
            "cairn-command-launcher//&cairn-command-workload (mixed)",
            "cairn-command-launcher//&cairn-command-workload (complain)",
            "cairn-command-launcher//&cairn-command-workload",
            "cairn-command-launcher (enforce)",
            "unconfined",
            "",
        ] {
            assert!(!enforces_workload(label), "{label}");
        }
    }
}
