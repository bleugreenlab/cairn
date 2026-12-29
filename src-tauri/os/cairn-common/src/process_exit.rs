const SIGTERM: i32 = 15;
const SIGTERM_EXIT_CODE: i32 = 128 + SIGTERM;

pub fn describe_exit(code: Option<i32>, signal: Option<i32>) -> String {
    if let Some(code) = code {
        return format!("exited with code {code}");
    }
    let Some(signal) = signal else {
        return "ended without an exit code".to_string();
    };
    let name = match signal {
        1 => " (SIGHUP)",
        2 => " (SIGINT)",
        6 => " (SIGABRT)",
        9 => " (SIGKILL)",
        11 => " (SIGSEGV)",
        13 => " (SIGPIPE)",
        SIGTERM => " (SIGTERM)",
        _ => "",
    };
    format!("killed by signal {signal}{name}")
}

// WHY: A wrapper or a handler can turn the signal into the shell's 128 + n exit code.
pub fn ended_by_sigterm(code: Option<i32>, signal: Option<i32>) -> bool {
    signal == Some(SIGTERM) || code == Some(SIGTERM_EXIT_CODE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_sigterm_and_its_shell_code_read_as_a_stop() {
        assert!(ended_by_sigterm(None, Some(15)));
        assert!(ended_by_sigterm(Some(143), None));
        for (code, signal) in [
            (None, Some(9)),
            (None, None),
            (Some(137), None),
            (Some(1), None),
        ] {
            assert!(!ended_by_sigterm(code, signal), "{code:?} {signal:?}");
        }
    }
}
