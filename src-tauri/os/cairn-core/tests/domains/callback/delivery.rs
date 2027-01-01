mod tests {
    use cairn_core::internal::callback::delivery::*;

    #[tokio::test]
    async fn a_landed_effect_marks_its_dispatched_items_and_stays_applied() {
        let delivery = Delivery::new();
        delivery.note_items(4);
        delivery.note_dispatched(&[1, 3]);
        serve_delivery(delivery.clone(), async {
            note_effect_landed(Some(&[1]), Some("abc123"));
        })
        .await;
        let snapshot = delivery.snapshot();
        assert_eq!(
            snapshot.items,
            [
                ItemState::NotStarted,
                ItemState::Running,
                ItemState::NotStarted,
                ItemState::Applied
            ]
        );
        assert_eq!(snapshot.commit.as_deref(), Some("abc123"));

        delivery.note_item(3, ItemState::Failed);
        delivery.note_item(3, ItemState::Unconfirmed);
        delivery.note_returned();
        let snapshot = delivery.snapshot();
        assert_eq!(snapshot.items[3], ItemState::Applied);
        assert!(snapshot.in_flight.is_empty());

        delivery.note_dispatched(&[0]);
        serve_delivery(delivery.clone(), async {
            note_effect_landed(None, Some("later"));
        })
        .await;
        let snapshot = delivery.snapshot();
        assert_eq!(snapshot.items[0], ItemState::Applied);
        assert_eq!(snapshot.commit.as_deref(), Some("abc123"));

        note_effect_landed(None, None);

        delivery.note_dispatched(&[2]);
        serve_delivery(delivery.clone(), async { note_effect_unconfirmed() }).await;
        delivery.note_item(2, ItemState::Failed);
        assert_eq!(delivery.snapshot().items[2], ItemState::Unconfirmed);
    }
}

mod delivery_tests {
    use cairn_core::internal::callback::delivery::testing::{is_applying, raise};
    use cairn_core::internal::callback::delivery::{Delivery, DropAction, ReplyOwner};

    #[test]
    fn a_delivery_dropped_before_its_first_effect_is_aborted_and_takes_none() {
        let delivery = Delivery::default();
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Abort);
        assert!(!delivery.begin_effect());
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Abort);
        assert!(!delivery.stop_requested());
    }

    #[test]
    fn a_delivery_taking_effect_is_asked_to_stop_and_left_to_finish() {
        let delivery = Delivery::default();
        assert!(delivery.begin_effect());
        assert!(delivery.begin_effect(), "a second effect of the same write");
        assert!(!delivery.stop_requested());
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
        assert!(delivery.stop_requested());
    }

    #[test]
    fn twin_deliveries_of_one_tool_use_id_are_stopped_and_released_apart() {
        let stops = std::sync::Arc::new(
            cairn_core::internal::callback::write_replay::WriteStops::default(),
        );
        let (first, twin) = (Delivery::new(), Delivery::new());
        let first_registration = stops.enter("run", "toolu", first.clone());
        let twin_registration = stops.enter("run", "toolu", twin.clone());
        assert!(first.begin_effect() && twin.begin_effect());

        assert_eq!(first.on_unanswered_drop(), DropAction::Finish);
        assert!(first.stop_requested());
        assert!(!twin.stop_requested(), "the twin keeps running");

        drop(first_registration);
        assert!(
            is_applying(&stops, "run", "toolu"),
            "the twin is still served"
        );
        assert_eq!(raise(&stops, "run"), 1);
        assert!(twin.stop_requested());
        assert_eq!(raise(&stops, "other-run"), 0);
        drop(twin_registration);
        assert!(!is_applying(&stops, "run", "toolu"));
    }

    #[test]
    fn a_drop_after_the_inline_claim_leaves_the_answer_inline() {
        let delivery = Delivery::new();
        assert!(delivery.begin_effect());
        assert!(delivery.claim_inline());
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
        assert_eq!(delivery.reply_owner(), ReplyOwner::InlineClaimed);
        assert!(delivery.claim_inline());
    }

    #[test]
    fn a_claim_after_the_drop_fails_and_the_answer_stays_disconnected() {
        let delivery = Delivery::new();
        assert!(delivery.begin_effect());
        assert_eq!(delivery.on_unanswered_drop(), DropAction::Finish);
        assert!(!delivery.claim_inline());
        assert_eq!(delivery.reply_owner(), ReplyOwner::Disconnected);
        assert!(!delivery.claim_inline());
        assert_eq!(delivery.reply_owner(), ReplyOwner::Disconnected);
    }

    #[test]
    fn completion_racing_a_drop_has_exactly_one_owner() {
        const RACERS: usize = 4;
        for _ in 0..500 {
            let delivery = Delivery::new();
            assert!(delivery.begin_effect());
            let start = std::sync::Arc::new(std::sync::Barrier::new(RACERS * 2));
            let mut claims = Vec::new();
            let mut drops = Vec::new();
            for _ in 0..RACERS {
                let (work, ready) = (delivery.clone(), start.clone());
                claims.push(std::thread::spawn(move || {
                    ready.wait();
                    work.claim_inline()
                }));
                let (transport, ready) = (delivery.clone(), start.clone());
                drops.push(std::thread::spawn(move || {
                    ready.wait();
                    transport.on_unanswered_drop()
                }));
            }
            let claimed: Vec<bool> = claims.into_iter().map(|t| t.join().unwrap()).collect();
            for dropped in drops {
                assert_eq!(dropped.join().unwrap(), DropAction::Finish);
            }
            let owner = delivery.reply_owner();
            assert_ne!(owner, ReplyOwner::Pending);
            let inline = owner == ReplyOwner::InlineClaimed;
            assert!(
                claimed.iter().all(|&claim| claim == inline),
                "{owner:?} with claims {claimed:?}"
            );
        }
    }
}
