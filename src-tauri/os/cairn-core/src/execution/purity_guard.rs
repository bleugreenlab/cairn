//! The check planner is a pure function of the sealed tree and its arguments.
//!
//! Selection, batch planning and the wire builder run on the orchestrator
//! between a sealed commit and an agent's tool result, where there may be no
//! checkout of that commit anywhere. A process spawned from them reads
//! whatever filesystem the orchestrator happens to have (a `cargo metadata` in
//! the jj store once keyed one tree's verdicts under another tree's graph), and
//! check work that genuinely needs a process belongs to an executor cell.
//! This holds that line in the source itself, test code excepted.

const GUARDED: &[(&str, &str)] = &[
    ("execution/selection.rs", include_str!("selection.rs")),
    (
        "execution/checks/planning.rs",
        include_str!("checks/planning.rs"),
    ),
    ("execution/wire.rs", include_str!("wire.rs")),
];

const FORBIDDEN: &[&str] = &[
    "std::process::Command",
    "process::Command",
    "tokio::process",
    "Command::new",
    ".spawn(",
    "expected_toolchain_identity_in",
];

const TEST_ATTRIBUTE: &str = "#[cfg(test)]";

/// `source` with every `#[cfg(test)]` item removed: the attribute and the
/// item, statement or field it governs, up to the `;` or `,` that ends it at
/// its own depth or the `}` that closes its body.
fn without_test_code(source: &str) -> String {
    let mut kept = String::with_capacity(source.len());
    let mut rest = source;
    while let Some(at) = rest.find(TEST_ATTRIBUTE) {
        kept.push_str(&rest[..at]);
        let item = &rest[at + TEST_ATTRIBUTE.len()..];
        let mut depth = 0i32;
        let mut end = item.len();
        for (index, c) in item.char_indices() {
            match c {
                '{' | '(' | '[' => depth += 1,
                '}' | ')' | ']' => {
                    depth -= 1;
                    if depth < 0 {
                        end = index;
                        break;
                    }
                    if depth == 0 && c == '}' {
                        end = index + 1;
                        break;
                    }
                }
                ';' | ',' if depth == 0 => {
                    end = index + 1;
                    break;
                }
                _ => {}
            }
        }
        rest = &item[end..];
    }
    kept.push_str(rest);
    kept
}

#[test]
fn the_planner_spawns_no_process() {
    for (path, source) in GUARDED {
        let production = without_test_code(source);
        for forbidden in FORBIDDEN {
            assert!(
                !production.contains(forbidden),
                "{path} contains `{forbidden}` outside test code; the planner takes what a \
                 process would tell it as an argument (module docs, execution/purity_guard.rs)"
            );
        }
    }
}

#[test]
fn stripping_removes_test_items_and_keeps_the_rest() {
    let source = "fn keep() {}\n\
                  #[cfg(test)]\nmod tests { fn a() { Command::new(\"x\"); } }\n\
                  fn also_kept() { #[cfg(test)]\nlet probe = Command::new(\"y\");\nlet z = 1; }\n\
                  struct S { #[cfg(test)] probe: Command::new, kept: u8 }\n";
    let stripped = without_test_code(source);
    assert!(!stripped.contains("Command::new"), "{stripped}");
    for kept in ["fn keep()", "fn also_kept()", "let z = 1;", "kept: u8 }"] {
        assert!(stripped.contains(kept), "{kept} in {stripped}");
    }
}
