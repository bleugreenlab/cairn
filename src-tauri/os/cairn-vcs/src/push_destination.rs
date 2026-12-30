// WHY: since Git 2.98 a push to a URL that `origin` is configured with moves
// `refs/remotes/origin/*`, as a push to `origin` does. A remote with no fetch refspec has no
// tracking ref to move. Its name is unique because git pushes to every URL a remote has, so a
// repository that already configured the name would receive the push as well.
pub(crate) struct PushDestination {
    name: String,
    setting: String,
}

impl PushDestination {
    pub(crate) fn unrecorded(url: &str) -> Self {
        let name = format!("cairn-push-{}", uuid::Uuid::new_v4());
        let setting = format!("remote.{name}.url={url}");
        Self { name, setting }
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn global_options(&self) -> [&str; 2] {
        ["-c", &self.setting]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_push_gets_its_own_remote_holding_only_the_url() {
        let url = "https://example.invalid/o/r.git?a=b";
        let first = PushDestination::unrecorded(url);
        let second = PushDestination::unrecorded(url);
        assert_ne!(first.name(), second.name());
        let setting = format!("remote.{}.url={url}", first.name());
        assert_eq!(first.global_options(), ["-c", setting.as_str()]);
    }
}
