mod tests {
    use cairn_core::internal::callback::image_fit::{unseen_summary, SUMMARY_ADDRESS_BYTES};

    #[test]
    fn a_summary_stays_bounded_and_counts_what_it_could_not_list() {
        let addresses: Vec<String> = (0..4_000)
            .map(|number| format!("cairn://p/x/1/images/{}", number * 2))
            .collect();
        let mut unseen: Vec<Option<&str>> =
            addresses.iter().map(|one| Some(one.as_str())).collect();
        unseen.push(None);
        let summary = unseen_summary(&unseen, 4_009, 8);
        assert!(
            summary.len() < SUMMARY_ADDRESS_BYTES + 600,
            "{}",
            summary.len()
        );
        let listed = summary
            .split_once("N = ")
            .and_then(|(_, rest)| rest.split_once('.'))
            .map(|(numbers, _)| numbers.split(", ").count())
            .unwrap();
        assert!(
            summary.contains(&format!("{} more addresses do not fit", 4_000 - listed)),
            "{summary}"
        );
        assert!(summary.contains("1 of them were not stored"), "{summary}");
    }
}
