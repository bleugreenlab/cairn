use super::*;

#[test]
fn traversal_and_ambiguous_spellings_are_refused() {
    for raw in [
        "..", "a/..", ".", "a/./b", "a//b", "%2e%2e", "%2E", "a%2Fb", "a%5Cb", "a\\b", "%4", "a%4",
        "%zz", "a%00b", "a\u{0}b", "a\nb", "a?b", "a#b", "/a",
    ] {
        assert!(canonical_segments(raw).is_err(), "{raw:?} must be refused");
    }
}

#[test]
fn segments_decode_exactly_once() {
    assert_eq!(canonical_segments("%61/b").unwrap(), vec!["a", "b"]);
    assert_eq!(canonical_segments("%252e%252e").unwrap(), vec!["%2e%2e"]);
    assert_eq!(canonical_segments("a%25b").unwrap(), vec!["a%b"]);
    assert_eq!(canonical_segments("a/b/").unwrap(), vec!["a", "b"]);
    assert!(canonical_segments("").unwrap().is_empty());
    assert!(canonical_segments("/").unwrap().is_empty());
    assert_eq!(canonical_segments("caf%C3%A9").unwrap(), vec!["café"]);
}

#[test]
fn length_bounds_hold() {
    let many = vec!["a"; MAX_SEGMENTS + 1].join("/");
    assert!(canonical_segments(&many).is_err());
    let long = "a".repeat(MAX_ENCODED_BYTES + 1);
    assert!(canonical_segments(&long).is_err());
    assert!(canonical_segments(&vec!["a"; MAX_SEGMENTS].join("/")).is_ok());
    assert!(validate_segments(&["a".repeat(MAX_ENCODED_BYTES + 1)]).is_err());
}

#[test]
fn a_name_is_one_decoded_segment() {
    assert_eq!(
        parse_bucket_segments("exp%201", &["a", "b%2Ec"]).unwrap(),
        (
            "exp 1".to_string(),
            vec!["a".to_string(), "b.c".to_string()]
        )
    );
    for bad in ["..", "a%2Fb", "%zz"] {
        assert!(parse_bucket_segments(bad, &[]).is_err(), "{bad}");
    }
}
