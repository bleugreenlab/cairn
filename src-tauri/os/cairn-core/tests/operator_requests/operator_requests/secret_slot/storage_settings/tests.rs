use cairn_common::secret_slot::valid_slot_name;
use cairn_core::operator_requests::secret_slot::storage_settings::*;

#[test]
fn a_bucket_always_names_a_valid_slot_with_room_for_its_suffixes() {
    for (bucket, expected) in [
        ("cairn", "s3.cairn"),
        ("cairn.archive", "s3.cairn.archive"),
        ("cairn-archive", "s3.cairn-archive"),
        ("Cairn.Archive_2026", "s3.cairn-archive-2026"),
        ("123data", "s3.b123data"),
        ("", "s3.b"),
        (
            "a-bucket-name-that-runs-well-past-thirty-two-characters",
            "s3.a-bucket-name-that-runs-well",
        ),
    ] {
        let base = slot_base(bucket);
        assert_eq!(base, expected, "{bucket}");
        assert!(valid_slot_name(&base), "{base}");
        assert!(valid_slot_name(&format!("{base}-{LAST_SUFFIX}")), "{base}");
    }
}
