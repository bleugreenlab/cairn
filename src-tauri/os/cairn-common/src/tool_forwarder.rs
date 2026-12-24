use std::path::Path;
#[cfg(any(windows, test))]
use std::path::PathBuf;

pub const CAIRN_SHIM_MARKER: &str = "cairn-managed-shim";

// WHY: packages/sdk/src/buckets.ts reads this exact format.
pub fn cmd_forwarder(target: &Path) -> String {
    format!(
        "@echo off\r\nrem {CAIRN_SHIM_MARKER}\r\n\"{}\" %*\r\n",
        target.display()
    )
}

// WHY: Git Bash does not apply PATHEXT, so a bare name never finds the `.cmd`.
pub fn sh_forwarder(target: &Path) -> String {
    let target = target
        .to_string_lossy()
        .replace('\\', "/")
        .replace('\'', r"'\''");
    format!("#!/bin/sh\n# {CAIRN_SHIM_MARKER}\nexec '{target}' \"$@\"\n")
}

pub fn cmd_forwarder_target(body: &str) -> Option<&str> {
    let lines: Vec<&str> = body.lines().collect();
    let call = match lines.as_slice() {
        [echo, call] if *echo == "@echo off" => call,
        [echo, marker, call]
            if *echo == "@echo off" && marker.strip_prefix("rem ") == Some(CAIRN_SHIM_MARKER) =>
        {
            call
        }
        _ => return None,
    };
    let target = call.strip_prefix('"')?.strip_suffix("\" %*")?;
    (!target.is_empty() && !target.contains(['"', '%'])).then_some(target)
}

// WHY: arguments to a `.cmd` pass through cmd.exe, which expands `%NAME%`, and
// std refuses to send it a newline at all.
#[cfg(any(windows, test))]
pub(crate) fn behind_cmd_forwarder(program: PathBuf) -> PathBuf {
    if !program
        .extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("cmd"))
    {
        return program;
    }
    std::fs::read_to_string(&program)
        .ok()
        .and_then(|body| cmd_forwarder_target(&body).map(PathBuf::from))
        .filter(|target| target.is_absolute() && target.is_file())
        .unwrap_or(program)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_forwarder_names_its_target_with_or_without_the_marker() {
        let target = r"C:\Program Files\cairn\bun.exe";
        assert_eq!(
            cmd_forwarder_target(&cmd_forwarder(Path::new(target))),
            Some(target)
        );
        assert_eq!(
            cmd_forwarder_target(&format!("@echo off\r\n\"{target}\" %*\r\n")),
            Some(target)
        );
    }

    #[test]
    fn a_script_that_does_more_than_forward_has_no_target() {
        for body in [
            "",
            "@echo off\r\n",
            "@echo off\r\necho hello\r\n",
            "@echo off\r\nset X=1\r\n\"C:\\bun.exe\" %*\r\n",
            "@echo off\r\nrem cairn-managed-shim (jj)\r\n\"C:\\jj.exe\" %*\r\n",
            "@echo off\r\n\"C:\\bun.exe\" run %*\r\n",
            "@echo off\r\n\"C:\\a.exe\" \"C:\\b.exe\" %*\r\n",
            "@echo off\r\n\"%BUN%\" %*\r\n",
            "@echo off\r\n\"C:\\bun.exe\" %*\r\nexit /b 0\r\n",
        ] {
            assert_eq!(cmd_forwarder_target(body), None, "{body:?}");
        }
    }

    #[test]
    fn only_a_forwarder_to_an_existing_program_is_looked_through() {
        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("bun.exe");
        let shim = temp.path().join("bun.cmd");
        std::fs::write(&shim, cmd_forwarder(&target)).unwrap();
        assert_eq!(behind_cmd_forwarder(shim.clone()), shim);

        std::fs::write(&target, b"").unwrap();
        assert_eq!(behind_cmd_forwarder(shim.clone()), target);
        assert_eq!(behind_cmd_forwarder(target.clone()), target);

        std::fs::write(&shim, b"@echo off\r\nnode npm.js %*\r\n").unwrap();
        assert_eq!(behind_cmd_forwarder(shim.clone()), shim);
    }

    #[test]
    fn the_sh_forwarder_quotes_its_target() {
        assert_eq!(
            sh_forwarder(Path::new(r"C:\Users\o'neil\bun.exe")),
            "#!/bin/sh\n# cairn-managed-shim\nexec 'C:/Users/o'\\''neil/bun.exe' \"$@\"\n"
        );
    }
}
