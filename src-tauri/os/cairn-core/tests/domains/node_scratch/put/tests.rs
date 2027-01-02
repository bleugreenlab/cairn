use base64::Engine;
use cairn_common::contract::ChangeMode;
use cairn_common::executor_protocol::ScratchBlob;
use cairn_core::internal::node_scratch::put::testing::{checked, mutation};
use cairn_core::internal::node_scratch::put::{
    decode_mutation, stage, CheckedPutFile, Mutation, INLINE_LIMIT, INLINE_MAX_BYTES,
};
use cairn_core_base::node_scratch::merge;
use serde_json::Value;

fn file(path: &str, size: usize, mode: fn(Vec<u8>) -> Mutation) -> CheckedPutFile {
    checked(path, mode(vec![0; size]))
}

#[test]
fn staged_writes_are_ordered_and_atomic_failure_discards_prior_items() {
    use Mutation::{Create, Replace};
    let head = merge::Tree::from([
        (
            b"exec".to_vec(),
            ScratchBlob {
                oid: String::new(),
                mode: 0o100755,
                size: 2,
                private: true,
            },
        ),
        (
            b"link".to_vec(),
            ScratchBlob {
                oid: String::new(),
                mode: 0o120000,
                size: 2,
                private: false,
            },
        ),
    ]);
    let (files, results) = stage(
        &head,
        4,
        8,
        "node",
        vec![
            file("exec", 1, Replace),
            file("scripts/x", 2, Create),
            file("scripts/x", 1, Create),
            file("scripts", 1, Replace),
            file("Link/x", 1, Create),
            file("link", 1, Replace),
            file(".GIT/x", 1, Create),
            file("a/../x", 1, Create),
            file("a/LPT¹.txt", 1, Create),
            file("large", 5, Create),
            file("scripts/x", 3, Replace),
            file("missing", 2, Replace),
        ],
        false,
        |_| unreachable!(),
    );
    assert_eq!(
        results.iter().map(Result::is_ok).collect::<Vec<_>>(),
        [true, true, false, false, false, false, false, false, false, false, true, true]
    );
    assert_eq!(files.len(), 3);
    let exec = files[b"exec".as_slice()].as_ref().unwrap();
    assert_eq!(exec.mode, 0o100755);
    assert!(exec.private);
    assert_eq!(
        files[b"scripts/x".as_slice()].as_ref().unwrap().bytes.len(),
        3
    );

    let (files, results) = stage(
        &head,
        4,
        8,
        "node",
        vec![
            file("scripts/x", 1, Create),
            file("scripts/x", 1, Create),
            file("after", 1, Create),
        ],
        true,
        |_| unreachable!(),
    );
    assert!(files.is_empty());
    assert!(results[0].as_ref().unwrap_err().contains("rolled back"));
    assert!(results[1].as_ref().unwrap_err().contains("already exists"));
    assert!(results[2].as_ref().unwrap_err().contains("not attempted"));

    let (files, results) = stage(
        &head,
        4,
        8,
        "node",
        vec![file("scripts/x", 6, Create), file("scripts/x", 4, Replace)],
        true,
        |_| unreachable!(),
    );
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(
        files[b"scripts/x".as_slice()].as_ref().unwrap().bytes.len(),
        4
    );

    let (files, results) = stage(
        &head,
        4,
        8,
        "node",
        vec![file("scripts/x", 1, Create), file("scripts/y", 4, Create)],
        true,
        |_| unreachable!(),
    );
    assert!(files.is_empty());
    assert!(results[0].as_ref().unwrap_err().contains("rolled back"));
    assert!(results[1].as_ref().unwrap_err().contains("ceiling"));
}
#[test]
fn scratch_decoder_checks_encoding_and_decoded_limit() {
    use serde_json::json;
    let decode = |mode, value| decode_mutation("file".into(), mode, Some(&value));
    let decoded = decode(
        ChangeMode::Append,
        json!({"content": "AP8=", "encoding": "base64"}),
    )
    .unwrap();
    assert!(matches!(mutation(decoded), Mutation::Append(bytes) if bytes == [0, 255]));
    let oversized = base64::engine::general_purpose::STANDARD.encode(vec![0; INLINE_MAX_BYTES + 1]);
    assert_eq!(
        decode(
            ChangeMode::Replace,
            json!({"content": oversized, "encoding": "base64"})
        )
        .unwrap_err(),
        INLINE_LIMIT,
    );
    assert!(decode(
        ChangeMode::Append,
        json!({"content": "a", "encoding": "hex"})
    )
    .is_err());
    assert!(matches!(
        mutation(decode(ChangeMode::Delete, json!({})).unwrap()),
        Mutation::Delete
    ));
    assert!(decode(ChangeMode::Delete, json!({"content": "a"})).is_err());
    assert!(decode(
        ChangeMode::Patch,
        json!({"old_string": "a", "new_string": "x", "replace_all": "yes"})
    )
    .is_err());
}

#[test]
fn staged_patches_share_gap_and_escaped_marker_semantics_and_bound_expansion() {
    use serde_json::json;

    let decode =
        |mode, payload: Value| decode_mutation("file".into(), mode, Some(&payload)).unwrap();
    let (staged, results) = stage(
        &merge::Tree::new(),
        0,
        1024,
        "node",
        vec![
            decode(
                ChangeMode::Create,
                json!({"content": format!("fn a() {{ {{nested}} }} ~~*~~ {}", "x".repeat(600))}),
            ),
            decode(
                ChangeMode::Patch,
                json!({"old_string": "fn a() {~~*~~}", "new_string": "done"}),
            ),
            decode(
                ChangeMode::Patch,
                json!({"old_string": r"\~~*~~", "new_string": "literal"}),
            ),
            decode(
                ChangeMode::Patch,
                json!({"old_string": "x", "new_string": "y".repeat(1024 * 1024), "replace_all": true}),
            ),
        ],
        false,
        |_| unreachable!(),
    );
    assert!(results[..3].iter().all(Result::is_ok), "{results:?}");
    assert!(results[3]
        .as_ref()
        .unwrap_err()
        .contains("larger than one transfer"));
    assert_eq!(
        staged[b"file".as_slice()].as_ref().unwrap().bytes,
        format!("done literal {}", "x".repeat(600)).into_bytes(),
    );
}

#[test]
fn a_staged_wildcard_balances_by_the_scratch_path_and_refuses_a_repeated_head() {
    use serde_json::json;

    let decode =
        |mode, payload: Value| decode_mutation("notes.py".into(), mode, Some(&payload)).unwrap();
    let (staged, results) = stage(
        &merge::Tree::new(),
        0,
        1024,
        "node",
        vec![
            decode(
                ChangeMode::Create,
                json!({"content": "d = {\n  # }\n}\nx = 1\nx = 2\n"}),
            ),
            decode(
                ChangeMode::Patch,
                json!({"old_string": "d = {~~*~~}", "new_string": "d = {}"}),
            ),
            decode(
                ChangeMode::Patch,
                json!({"old_string": "x =~~*~~2", "new_string": "lost"}),
            ),
        ],
        false,
        |_| unreachable!(),
    );
    assert!(results[..2].iter().all(Result::is_ok), "{results:?}");
    assert!(results[2]
        .as_ref()
        .unwrap_err()
        .contains("Head anchor matched 2 times"));
    assert_eq!(
        staged[b"notes.py".as_slice()].as_ref().unwrap().bytes,
        b"d = {}\nx = 1\nx = 2\n",
    );
}

#[test]
fn staged_edits_preserve_metadata_and_delete_releases_only_the_exact_path() {
    use serde_json::json;
    let head = merge::Tree::from([(
        b"exec".to_vec(),
        ScratchBlob {
            oid: "original".into(),
            mode: 0o100755,
            size: 3,
            private: true,
        },
    )]);
    let decode = |path: &str, mode, payload: Option<Value>| {
        decode_mutation(path.into(), mode, payload.as_ref()).unwrap()
    };
    let read = |oid: &str| {
        assert_eq!(oid, "original");
        Ok(b"A A".to_vec())
    };
    let (staged, results) = stage(
        &head,
        3,
        10,
        "node",
        vec![
            decode("exec", ChangeMode::Append, Some(json!({"content": "!"}))),
            decode(
                "exec",
                ChangeMode::Patch,
                Some(json!({"old_string": "A", "new_string": "B"})),
            ),
            decode(
                "exec",
                ChangeMode::Patch,
                Some(json!({"old_string": "A", "new_string": "B", "replace_all": true})),
            ),
            decode("EXEC", ChangeMode::Delete, None),
        ],
        false,
        read,
    );
    assert_eq!(
        results.iter().map(Result::is_ok).collect::<Vec<_>>(),
        [true, false, true, false]
    );
    let file = staged[b"exec".as_slice()].as_ref().unwrap();
    assert_eq!(file.bytes, b"B B!");
    assert_eq!(file.mode, 0o100755);
    assert!(file.private);

    let (staged, results) = stage(
        &head,
        3,
        10,
        "node",
        vec![
            decode("exec", ChangeMode::Delete, None),
            decode(
                "exec/child",
                ChangeMode::Append,
                Some(json!({"content": "new"})),
            ),
            decode("exec", ChangeMode::Delete, None),
        ],
        false,
        read,
    );
    assert_eq!(
        results.iter().map(Result::is_ok).collect::<Vec<_>>(),
        [true, true, false]
    );
    assert!(staged[b"exec".as_slice()].is_none());
    assert_eq!(
        staged[b"exec/child".as_slice()].as_ref().unwrap().bytes,
        b"new"
    );
}
