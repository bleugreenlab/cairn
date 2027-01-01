use super::*;

fn hidden(home: &Path, relative: &str) -> bool {
    default_deny_read_in(home).contains(&home.join(relative))
}

fn write(home: &Path, relative: &str, text: impl AsRef<[u8]>) -> PathBuf {
    let path = home.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, text).unwrap();
    path
}

fn judged() -> impl Iterator<Item = &'static str> {
    SENSITIVE_HOME_READS
        .iter()
        .filter(|(_, when)| matches!(when, HoldsSecret(_)))
        .map(|(relative, _)| *relative)
}

#[test]
fn a_home_without_config_files_lists_only_the_unconditional_paths() {
    let home = tempfile::tempdir().unwrap();
    let listed = default_deny_read_in(home.path());
    for (relative, when) in SENSITIVE_HOME_READS {
        assert_eq!(
            listed.contains(&home.path().join(relative)),
            matches!(when, Always),
            "{relative}"
        );
    }
    assert_eq!(judged().count(), 4);
}

#[test]
fn an_npmrc_is_judged_by_the_secrets_it_holds() {
    for secret in [
        "//registry.npmjs.org/:_authToken=abc",
        "registry=http://cache.lan/npm/\n//cache.lan/npm/:_authToken = \"abc\"\n",
        "_auth=dXNlcjpwYXNz",
        "//host/:_password=cGFzcw==",
        "key=\"-----BEGIN PRIVATE KEY-----\\nabc\"",
        "; //registry.npmjs.org/:_authToken=abc",
        "# _auth=abc",
        "\u{feff}_authToken=abc",
        "save-exact=true\r_authToken=abc",
        "registry=https://user:pass@host/npm/",
        "_authToken=${NPM_TOKEN:-abc}",
        "_authToken=${NPM_TOKEN}abc",
        "note=npm_0123456789abcdefghijklmnopqrstuvwxyz",
    ] {
        assert!(npmrc(secret), "{secret:?}");
    }
    for plain in [
        "",
        "registry=http://cache.lan/npm/\n",
        "registry=http://cache.lan:8080/npm/\n@corp:registry=https://npm.corp/\nsave-exact=true\n",
        "//registry.npmjs.org/:_authToken=${NPM_TOKEN}",
        "//registry.npmjs.org/:_authToken=\"${NPM_TOKEN?}\"",
        "registry=https://user:${PASSWORD}@host/npm/",
        "_authToken=",
        "keyfile=/etc/ssl/client.key\nalways-auth=true",
    ] {
        assert!(!npmrc(plain), "{plain:?}");
    }
}

#[test]
fn a_pypirc_is_judged_by_the_secrets_it_holds() {
    for secret in [
        "[pypi]\nusername = __token__\npassword = abc\n",
        "[pypi]\npassword: abc\n",
        "[pypi]\nPassword=abc\n",
        "[pypi]\n# password = abc\n",
        "[pypi]\npassword =\n\n    abc\n",
        "note = pypi-AgEIcHlwaS5vcmcCJDAwMDAwMDAwLTAwMDAtMDAwMA",
        "[internal]\nrepository = https://user:pass@host/simple\n",
    ] {
        assert!(pypirc(secret), "{secret:?}");
    }
    for plain in [
        "",
        "[distutils]\nindex-servers =\n    pypi\n    pypi-internal\n",
        "[pypi]\nrepository = https://upload.pypi.org/legacy/\nusername = __token__\n",
        "[pypi]\npassword =\nusername = me\n",
    ] {
        assert!(!pypirc(plain), "{plain:?}");
    }
}

#[test]
fn a_registry_config_is_judged_by_the_logins_it_holds() {
    for secret in [
        r#"{"auths":{"ghcr.io":{"auth":"dTpw"}}}"#,
        r#"{"Auths":{"ghcr.io":{"IdentityToken":"abc"}}}"#,
        r#"{"auths":{"ghcr.io":{"registrytoken":"abc"}}}"#,
        r#"{"auths":{"ghcr.io":{"username":"u","password":"p"}}}"#,
        r#"{"auths":"unexpected"}"#,
        r#"{"HttpHeaders":{"X-Registry-Auth":"abc"}}"#,
        r#"{"proxies":{"default":{"httpProxy":"http://user:pass@proxy:3128"}}}"#,
        "{\"auths\":",
        "[]",
        r#"{"auths":{"ghcr.io":{"auth":"dTpw"}},"auths":{}}"#,
        r#"{"auths":{"ghcr.io":{"auth":"dTpw"},"ghcr.io":{}}}"#,
        r#"{"auths":{"ghcr.io":{"auth":"dTpw","auth":""}}}"#,
        r#"{"auths":{"ghcr.io":{"auth":"dTpw","\u0061uth":""}}}"#,
        r#"{"HttpHeaders":{"X-Auth":"abc"},"HttpHeaders":null}"#,
    ] {
        assert!(registry_logins(secret), "{secret}");
    }
    for plain in [
        "",
        "{}",
        r#"{"auths":{"ghcr.io":{}},"credsStore":"desktop","currentContext":"desktop-linux"}"#,
        r#"{"auths":{"ghcr.io":{"auth":""}},"credHelpers":{"ghcr.io":"gh"}}"#,
        r#"{"HttpHeaders":{"User-Agent":"Docker-Client"},"auths":null}"#,
        r#"{"proxies":{"default":{"httpProxy":"http://proxy:3128"}}}"#,
        r#"{"psFormat":"a \" b: \\","auths":{"localhost:5000":{}},"list":[{"a:b":1},{"a:b":2}]}"#,
    ] {
        assert!(!registry_logins(plain), "{plain}");
    }
}

#[test]
fn the_listed_file_is_judged_afresh_each_time() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path();
    write(home, ".npmrc", "registry=http://cache.lan/npm/\n");
    assert!(!hidden(home, ".npmrc"));
    write(home, ".npmrc", "//cache.lan/npm/:_authToken=abc\n");
    assert!(hidden(home, ".npmrc"));
    write(
        home,
        ".config/containers/auth.json",
        r#"{"auths":{"quay.io":{"auth":"dTpw"}}}"#,
    );
    assert!(hidden(home, ".config/containers/auth.json"));
}

#[test]
fn a_file_that_cannot_be_judged_is_hidden() {
    for relative in judged() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        write(home, relative, [0xff, 0xfe]);
        assert!(hidden(home, relative), "{relative}: not text");
        write(home, relative, vec![b' '; MAX_JUDGED_BYTES as usize]);
        assert!(!hidden(home, relative), "{relative}: at the limit");
        let path = write(home, relative, vec![b' '; MAX_JUDGED_BYTES as usize + 1]);
        assert!(hidden(home, relative), "{relative}: over the limit");
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(hidden(home, relative), "{relative}: a directory");
    }
}

#[cfg(unix)]
mod unix {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};

    #[test]
    fn an_unreadable_file_is_hidden() {
        let home = tempfile::tempdir().unwrap();
        let path = write(home.path(), ".npmrc", "save-exact=true\n");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        let unreadable = std::fs::read(&path).is_err();
        assert_eq!(hidden(home.path(), ".npmrc"), unreadable);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    #[test]
    fn a_link_is_judged_by_its_target() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        let target = write(home, "dotfiles/npmrc", "_authToken=abc\n");
        symlink(&target, home.join(".npmrc")).unwrap();
        assert!(hidden(home, ".npmrc"));
        std::fs::write(&target, "save-exact=true\n").unwrap();
        assert!(!hidden(home, ".npmrc"));
        std::fs::remove_file(&target).unwrap();
        assert!(!hidden(home, ".npmrc"), "a dangling link is a missing file");
    }

    #[test]
    fn a_named_pipe_is_hidden_without_waiting_for_a_writer() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path().to_path_buf();
        let pipe = home.join(".npmrc");
        let c_path = std::ffi::CString::new(pipe.to_str().unwrap()).unwrap();
        // SAFETY: mkfifo reads one NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        symlink(&pipe, home.join(".pypirc")).unwrap();

        let (done, judged) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = done.send((
                hidden(&home, ".npmrc"),
                hidden(&home, ".pypirc"),
                read_judged(&pipe).is_none(),
            ));
        });
        assert_eq!(
            judged.recv_timeout(std::time::Duration::from_secs(20)),
            Ok((true, true, true)),
            "judging a named pipe must return"
        );
    }
}

#[test]
fn a_sent_list_is_refused_in_this_accounts_home_and_a_changed_list_stays_changed() {
    let (runner, here) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (runner, here) = (runner.path(), here.path());
    write(runner, ".npmrc", "_authToken=planted");
    write(here, ".npmrc", "registry=https://registry.example");
    write(here, ".pypirc", "password = planted");

    let default = deny_read_in(here, &default_deny_read_in(runner));
    for hidden in [".ssh", ".aws", ".pypirc"] {
        assert!(default.contains(&here.join(hidden)), "{hidden}");
    }
    assert!(!default.contains(&here.join(".npmrc")));

    let changed = deny_read_in(here, &[runner.join(".ssh"), runner.join("notes")]);
    assert_eq!(
        changed,
        [runner.join(".ssh"), runner.join("notes"), here.join(".ssh")]
    );
    assert!(deny_read_in(here, &[]).is_empty());
}

mod hugging_face {
    use super::*;
    use crate::SandboxPolicy;
    use std::process::Command;

    fn command(home: &Path) -> Command {
        let mut command = Command::new("true");
        command.env("HOME", home);
        for name in [HF_TOKEN_PATH, "HF_HOME", "XDG_CACHE_HOME"] {
            command.env_remove(name);
        }
        command
    }

    fn policy(home: &Path) -> SandboxPolicy {
        let mut policy =
            SandboxPolicy::for_run(Path::new("/work/wt"), &[], default_deny_read_in(home));
        // WHY: the account temp directory holds this fixture and is writable, hence readable.
        policy.writable_extra.clear();
        policy
    }

    #[test]
    fn a_run_is_pointed_past_the_token_only_while_it_would_meet_the_hidden_file() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        let policy = policy(home);
        assert!(
            !hugging_face_token_is_hidden(&command(home), &policy),
            "no token"
        );
        let token = write(home, HUGGING_FACE_TOKEN, "hf_fake");
        assert!(hugging_face_token_is_hidden(&command(home), &policy));

        let mut named = command(home);
        named.env("HF_HOME", home.join(".cache/huggingface"));
        assert!(hugging_face_token_is_hidden(&named, &policy));

        for (name, value) in [
            (HF_TOKEN_PATH, token.clone()),
            ("HF_HOME", home.join("own")),
            ("XDG_CACHE_HOME", home.join("spawn-cache")),
        ] {
            write(home, "own/token", "hf_own");
            write(home, "spawn-cache/huggingface/token", "hf_own");
            let mut own = command(home);
            own.env(name, value);
            assert!(!hugging_face_token_is_hidden(&own, &policy), "{name}");
        }

        let mut approved = policy.clone();
        approved.readable_extra.push(token);
        assert!(!hugging_face_token_is_hidden(&command(home), &approved));
    }

    #[test]
    fn the_spawn_carries_the_variable_where_the_fence_hides_the_token() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        write(home, HUGGING_FACE_TOKEN, "hf_fake");
        let mut command = command(home);
        skip_hidden_hugging_face_token(&mut command, &policy(home));
        let set = command
            .get_envs()
            .any(|(name, value)| name == HF_TOKEN_PATH && value.is_some());
        #[cfg(target_os = "linux")]
        let enforced = crate::linux::hides_credentials();
        #[cfg(not(target_os = "linux"))]
        let enforced = cfg!(target_os = "macos");
        assert_eq!(set, enforced);
    }
}
