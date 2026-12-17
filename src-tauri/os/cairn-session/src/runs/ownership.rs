pub fn run_began_at(started_at: Option<i64>, created_at: i64) -> i64 {
    started_at.unwrap_or(created_at)
}

pub fn predates_host_boot(started_at: Option<i64>, created_at: i64, boot_at: i64) -> bool {
    run_began_at(started_at, created_at) < boot_at
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_from_before_boot_is_a_predecessors() {
        assert!(predates_host_boot(Some(100), 99, 200));
    }

    #[test]
    fn a_run_from_the_boot_second_onward_is_ours() {
        assert!(!predates_host_boot(Some(200), 199, 200));
    }

    #[test]
    fn a_starting_run_falls_back_to_created_at() {
        assert!(predates_host_boot(None, 100, 200));
        assert!(!predates_host_boot(None, 250, 200));
    }
}
