use std::path::Path;

pub fn refusal(path: &Path) -> Option<String> {
    check(path, true)
}

// WHY: whoever can write the folder a missing file belongs in can add that file.
pub fn refusal_even_if_missing(path: &Path) -> Option<String> {
    let nearest = path
        .ancestors()
        .find(|place| std::fs::symlink_metadata(place).is_ok());
    refusal(nearest.unwrap_or(path))
}

// WHY: tools that search upwards read a file another account adds beside a folder, and a sticky
// folder allows that.
pub fn refusal_searched_upwards(path: &Path) -> Option<String> {
    check(path, false)
}

#[cfg(unix)]
fn check(path: &Path, sticky_is_enough: bool) -> Option<String> {
    check_beneath(path, sticky_is_enough, trusted_base().as_deref())
}

#[cfg(all(unix, not(any(test, feature = "test-utils"))))]
fn trusted_base() -> Option<std::path::PathBuf> {
    None
}

// WHY: a fixture controls only what it creates, and the machine's temp folder may sit beneath a
// folder other accounts can write.
#[cfg(all(unix, any(test, feature = "test-utils")))]
fn trusted_base() -> Option<std::path::PathBuf> {
    if !crate::test_seal::SECURITY_SWITCHES {
        return None;
    }
    std::env::temp_dir().canonicalize().ok()
}

#[cfg(unix)]
fn check_beneath(
    path: &Path,
    sticky_is_enough: bool,
    trusted_base: Option<&Path>,
) -> Option<String> {
    use std::os::unix::fs::MetadataExt;

    let resolved = match path.canonicalize() {
        Ok(resolved) => resolved,
        Err(error) => return Some(format!("{} could not be examined: {error}", path.display())),
    };
    let trusted_base = trusted_base.filter(|base| resolved != *base && resolved.starts_with(base));
    let examined = resolved
        .ancestors()
        .take_while(|place| Some(*place) != trusted_base);
    for (depth, place) in examined.enumerate() {
        let metadata = match std::fs::symlink_metadata(place) {
            Ok(metadata) => metadata,
            Err(error) => {
                return Some(format!(
                    "{} could not be examined: {error}",
                    place.display()
                ))
            }
        };
        let owner = metadata.uid();
        if owner != 0 && owner != unsafe { libc::geteuid() } {
            return Some(format!("{} belongs to another account", place.display()));
        }
        // WHY: in a sticky folder another account can add entries but not replace this one.
        if sticky_is_enough && depth > 0 && metadata.is_dir() && metadata.mode() & 0o1000 != 0 {
            continue;
        }
        if metadata.mode() & 0o002 != 0 {
            return Some(format!(
                "{} can be written by every account",
                place.display()
            ));
        }
        if metadata.mode() & 0o020 != 0 && metadata.gid() != 0 {
            // WHY: with an access list, the group bits show the list's mask, not the group's rights.
            if has_access_list(place) {
                return Some(format!(
                    "{} has an access list that lets another account write it",
                    place.display()
                ));
            }
            if !group_is_private(metadata.gid()) {
                return Some(format!(
                    "{} can be written by other members of its group",
                    place.display()
                ));
            }
        }
    }
    None
}

#[cfg(not(unix))]
fn check(_path: &Path, _sticky_is_enough: bool) -> Option<String> {
    None
}

#[cfg(target_os = "linux")]
fn has_access_list(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
        return true;
    };
    let size = unsafe {
        libc::getxattr(
            path.as_ptr(),
            c"system.posix_acl_access".as_ptr(),
            std::ptr::null_mut(),
            0,
        )
    };
    size >= 0
        || !matches!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ENODATA | libc::ENOTSUP)
        )
}

#[cfg(all(unix, not(target_os = "linux")))]
fn has_access_list(_path: &Path) -> bool {
    false
}

#[cfg(unix)]
fn group_is_private(gid: u32) -> bool {
    let (Ok(groups), Ok(users)) = (
        std::fs::read_to_string("/etc/group"),
        std::fs::read_to_string("/etc/passwd"),
    ) else {
        return false;
    };
    private_group(gid, unsafe { libc::geteuid() }, &groups, &users)
}

#[cfg(unix)]
fn private_group(gid: u32, uid: u32, groups: &str, users: &str) -> bool {
    let mut names = Vec::new();
    let mut primary = false;
    for user in users.lines() {
        let fields: Vec<&str> = user.split(':').collect();
        let [name, _, user_id, group_id, ..] = fields[..] else {
            continue;
        };
        let ours = user_id.parse() == Ok(uid);
        if ours {
            names.push(name);
        }
        if group_id.parse() == Ok(gid) {
            if !ours {
                return false;
            }
            primary = true;
        }
    }
    // WHY: a group kept in a directory service is absent from the file, and its members unknown.
    let mut listed = false;
    for group in groups.lines() {
        let fields: Vec<&str> = group.split(':').collect();
        let [_, _, group_id, members] = fields[..] else {
            continue;
        };
        if group_id.parse() != Ok(gid) {
            continue;
        }
        listed = true;
        if members
            .split(',')
            .any(|member| !member.is_empty() && !names.contains(&member))
        {
            return false;
        }
    }
    primary && listed
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    const USERS: &str = "root:x:0:0::/root:/bin/sh\norch:x:1000:1000::/home/orch:/bin/sh\nwork:x:1001:1001::/home/work:/bin/sh\n";

    #[test]
    fn only_a_group_with_no_other_member_is_private() {
        assert!(private_group(1000, 1000, "orch:x:1000:\n", USERS));
        assert!(private_group(1000, 1000, "orch:x:1000:orch\n", USERS));
        assert!(!private_group(1000, 1000, "orch:x:1000:work\n", USERS));
        assert!(!private_group(1001, 1000, "work:x:1001:\n", USERS));
        assert!(!private_group(1000, 1000, "other:x:5:\n", USERS));
        let shared = format!("{USERS}guest:x:1002:1000::/home/guest:/bin/sh\n");
        assert!(!private_group(1000, 1000, "orch:x:1000:\n", &shared));
    }

    #[test]
    fn a_file_or_folder_every_account_can_write_is_refused() {
        let home = tempfile::tempdir().unwrap();
        let folder = home.path().join("repo");
        let file = folder.join("config");
        std::fs::create_dir(&folder).unwrap();
        std::fs::write(&file, "").unwrap();
        let mode = |path: &Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        mode(&folder, 0o755);
        mode(&file, 0o644);
        assert_eq!(refusal(&file), None);
        mode(&file, 0o666);
        assert!(refusal(&file).unwrap().contains("every account"));
        mode(&file, 0o644);
        mode(&folder, 0o777);
        assert!(refusal(&file).unwrap().contains("every account"));
    }

    #[test]
    fn only_places_strictly_inside_the_trusted_base_are_spared_the_folders_above_it() {
        let home = tempfile::tempdir().unwrap();
        let shared = home.path().canonicalize().unwrap().join("shared");
        let base = shared.join("base");
        let beside = shared.join("base-other");
        let (inside, outside) = (base.join("config"), beside.join("config"));
        let link = base.join("link");
        let mode = |path: &Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        for folder in [&shared, &base, &beside] {
            std::fs::create_dir(folder).unwrap();
            mode(folder, 0o755);
        }
        for file in [&inside, &outside] {
            std::fs::write(file, "").unwrap();
            mode(file, 0o644);
        }
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        mode(&shared, 0o777);
        let refused = |place: &Path| {
            Some(format!(
                "{} can be written by every account",
                place.display()
            ))
        };

        assert_eq!(check_beneath(&inside, true, None), refused(&shared));
        assert_eq!(check_beneath(&inside, true, Some(&base)), None);
        for path in [&base, &outside, &link] {
            assert_eq!(
                check_beneath(path, true, Some(&base)),
                refused(&shared),
                "{}",
                path.display()
            );
        }

        mode(&inside, 0o666);
        assert_eq!(check_beneath(&inside, true, Some(&base)), refused(&inside));
        mode(&inside, 0o644);
        let folder = base.join("folder");
        let nested = folder.join("config");
        std::fs::create_dir(&folder).unwrap();
        std::fs::write(&nested, "").unwrap();
        mode(&nested, 0o644);
        mode(&folder, 0o777);
        assert_eq!(check_beneath(&nested, true, Some(&base)), refused(&folder));
    }
}
