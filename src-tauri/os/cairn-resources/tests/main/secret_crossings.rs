//! The secret_crossings tests that reach the resource surface; the rest stay in
//! cairn-core's `tests/main/secret_crossings.rs`.

use crate::secret_crossings_fixtures::*;
use cairn_core::internal::dispatch::dispatch_tool;

/// The control for the rejection tests above.
///
/// Without this, `!target.exists()` would pass for the boring reason that this
/// fixture's writes never reach the filesystem at all, and the rejection tests
/// would prove nothing. Here the *same* payload shape, differing only in that it
/// carries no registered value, reaches the write handler and gets its change
/// report back — so the gate, not the fixture, is what stopped the other calls.
#[tokio::test(flavor = "current_thread")]
async fn credential_shaped_content_that_is_not_registered_reaches_the_handler() {
    const SECRET: &str = "unrelated-Bn9Fj3Xq7Mc5Ht";
    let _guard = register("crossing-control", SECRET);
    let (_temp, orch, cursors) = fixture().await;

    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("config.yaml");
    // Every structural heuristic fires on this, and none of them may block a
    // legitimate authored write.
    let content = "api_key: ${LINEAR_KEY}\nAuthorization: Bearer abcdefghijklmnop\n";
    let request = write_request(&format!("file:{}", target.display()), content);

    let output = dispatch_tool(&orch, &request, &cursors).await.into_inner();
    assert!(
        !output.content.contains("was refused"),
        "structural shapes must never reject an authored write: {}",
        output.content
    );
    // The handler derives the commit message the write omitted, then stops at
    // its commit-posture check because this fixture's run has no job behind
    // it. Reaching that check is the point: it runs after the secret gate, so
    // the gate let the content through. Whether authored content survives the
    // final-response guard unredacted is covered directly by
    // `security::sanitize::tests::exact_mode_leaves_ordinary_content_alone`.
    assert!(
        output.content.contains("Refusing to commit"),
        "the write handler must have run as far as its commit posture: {}",
        output.content
    );
    assert!(output.content.contains(&target.display().to_string()));
}
