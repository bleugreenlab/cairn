// WHY: Thirty seconds admits a ten-second-plus SSH handshake over a ~1 s RTT relayed tailnet.
pub const CONNECT_TIMEOUT_SECONDS: u32 = 30;
// WHY: Six missed 30 s probes tolerate three minutes of disruption before a stalled session ends.
pub const SERVER_ALIVE_INTERVAL_SECONDS: u32 = 30;
pub const SERVER_ALIVE_COUNT_MAX: u32 = 6;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostKeyPolicy {
    Default,
    Strict,
}

pub fn posix_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

pub fn ssh_option_args(policy: HostKeyPolicy) -> Vec<String> {
    let mut options = vec![
        "BatchMode=yes".to_string(),
        format!("ConnectTimeout={CONNECT_TIMEOUT_SECONDS}"),
        format!("ServerAliveInterval={SERVER_ALIVE_INTERVAL_SECONDS}"),
        format!("ServerAliveCountMax={SERVER_ALIVE_COUNT_MAX}"),
        "ExitOnForwardFailure=yes".to_string(),
    ];
    if policy == HostKeyPolicy::Strict {
        options.push("StrictHostKeyChecking=yes".to_string());
    }
    options
        .into_iter()
        .flat_map(|option| ["-o".to_string(), option])
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn posix_quote_survives_embedded_single_quotes() {
        assert_eq!(posix_quote("it's"), r#"'it'\''s'"#);
        assert_eq!(posix_quote(""), "''");
    }

    #[test]
    fn only_the_strict_policy_pins_host_keys() {
        let default = ssh_option_args(HostKeyPolicy::Default);
        assert!(default.contains(&"BatchMode=yes".to_string()));
        assert!(!default
            .iter()
            .any(|arg| arg.starts_with("StrictHostKeyChecking")));
        assert!(ssh_option_args(HostKeyPolicy::Strict)
            .contains(&"StrictHostKeyChecking=yes".to_string()));
    }
}
