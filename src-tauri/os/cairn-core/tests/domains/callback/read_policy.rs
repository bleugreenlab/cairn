mod run_less_read_tests {
    use cairn_core::internal::callback::read_policy::is_run_less_readable;

    #[test]
    fn a_run_less_read_stays_inside_cairn() {
        for target in ["cairn://help", "cairn://mcp", "cairn:@/issues"] {
            assert!(is_run_less_readable(target), "{target}");
        }
        for target in [
            "file:/etc/passwd",
            "cairn://search/web?q=anything",
            "cairn://mcp/turso",
        ] {
            assert!(!is_run_less_readable(target), "{target}");
        }
    }
}
