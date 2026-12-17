#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StartKey(pub u64, pub u64);

impl StartKey {
    pub fn token(self) -> String {
        if cfg!(target_os = "macos") {
            format!("{}:{}", self.0, self.1)
        } else {
            self.0.to_string()
        }
    }

    pub fn parse(token: &str) -> Option<Self> {
        match token.split_once(':') {
            Some((seconds, micros)) => Some(Self(seconds.parse().ok()?, micros.parse().ok()?)),
            None => Some(Self(token.parse().ok()?, 0)),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct KernelProcess {
    pub pid: u32,
    pub parent_pid: u32,
    pub process_group_id: u32,
    pub session_id: Option<u32>,
    pub start: StartKey,
}

impl KernelProcess {
    pub fn identity(&self) -> ProcessIdentity {
        ProcessIdentity {
            pid: self.pid,
            start_time: self.start,
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ProcessIdentity {
    pub pid: u32,
    pub start_time: StartKey,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KernelRead {
    Live(KernelProcess),
    Gone,
    Unreadable,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn start_key_round_trip() {
        let key = if cfg!(target_os = "macos") {
            StartKey(1700000000, 123456)
        } else {
            StartKey(1700000000, 0)
        };
        assert_eq!(StartKey::parse(&key.token()), Some(key));
        assert_eq!(StartKey::parse("not-a-time"), None);
        assert_eq!(StartKey::parse("1:2:3"), None);
        assert_eq!(StartKey::parse(""), None);
    }
}
