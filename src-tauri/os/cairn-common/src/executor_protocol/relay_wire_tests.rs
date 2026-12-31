use super::relay_wire_len;

#[test]
fn relay_wire_len_matches_two_json_encodings() {
    let text = "plain \"quoted\" back\\slash\nnew\rline\ttab\u{8}\u{c}\u{1}\u{1f} café ✓";
    let once = serde_json::to_string(text).unwrap();
    let twice = serde_json::to_string(&once).unwrap();
    assert_eq!(twice.len(), relay_wire_len(text) + 6);
}
