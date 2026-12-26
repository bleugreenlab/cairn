use super::*;

fn child_request(callback_id: Option<&str>) -> cairn_common::protocol::CallbackRequest {
    cairn_common::protocol::CallbackRequest {
        tool: "run".into(),
        callback_id: callback_id.map(str::to_owned),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_mark_lives_as_long_as_its_last_holder_and_names_the_earliest_deadline() {
    let now = tokio::time::Instant::now();
    let request = child_request(Some(&cairn_common::protocol::mint_callback_id()));
    assert_eq!(marked_child(&request), None);
    let late = InlineChild::new(now + std::time::Duration::from_secs(9));
    let early = InlineChild::new(now + std::time::Duration::from_secs(3));
    let first = late.mark(&request).unwrap();
    let second = early.mark(&request).unwrap();
    assert_eq!(marked_child(&request), Some(early));
    drop(first);
    assert_eq!(marked_child(&request), Some(early));
    drop(second);
    assert_eq!(marked_child(&request), None);
    assert!(late.mark(&child_request(None)).is_err());
}

#[tokio::test]
async fn a_marked_request_is_served_as_an_inline_child_and_an_unmarked_one_is_not() {
    let request = child_request(Some(&cairn_common::protocol::mint_callback_id()));
    let child = InlineChild::new(tokio::time::Instant::now() + std::time::Duration::from_secs(5));
    assert!(
        !serve_marked(&request, async {
            cairn_core::internal::callback::delivery::serving_inline_child()
        })
        .await
    );
    let _mark = child.mark(&request).unwrap();
    assert!(
        serve_marked(&request, async {
            cairn_core::internal::callback::delivery::serving_inline_child()
        })
        .await
    );
}
