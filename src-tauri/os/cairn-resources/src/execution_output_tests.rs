use super::*;

const VIEW_KEYS: &[&str] = &["grep", "offset", "limit", "head_limit", "char_offset"];

fn param(key: &str, value: &str) -> QueryParam {
    QueryParam {
        key: key.into(),
        value: value.into(),
    }
}

fn view(state: OutputState, bytes: &[u8]) -> OutputView {
    OutputView {
        state,
        generation: "g1".into(),
        committed_offset: bytes.len() as u64,
        dropped_bytes: 0,
        start_offset: 0,
        bytes: bytes.to_vec(),
        exit_code: None,
        exit_reason: None,
        capture: "capturing".into(),
        capture_note: None,
    }
}

const URI: &str = "cairn://p/cairn/42/1/builder/batches/7/items/0/output";

#[test]
fn the_query_takes_json_with_tail_or_text_with_the_view_grammar() {
    let parse = |params: &[QueryParam]| parse_request(params, VIEW_KEYS);
    assert_eq!(
        parse(&[param("format", "json"), param("tail", "true")]),
        Ok(OutputRequest {
            json: true,
            tail: true,
            range: None,
            series: false,
        })
    );
    assert_eq!(
        parse(&[param("grep", "error"), param("offset", "-20")]),
        Ok(OutputRequest {
            json: false,
            tail: false,
            range: None,
            series: false,
        })
    );
    assert_eq!(
        parse(&[param("format", "json"), param("series", "true")]),
        Ok(OutputRequest {
            json: true,
            tail: false,
            range: None,
            series: true,
        })
    );
    assert!(parse(&[param("series", "true")])
        .unwrap_err()
        .contains("`series` applies to format=json"));
    assert!(parse(&[param("tail", "true")])
        .unwrap_err()
        .contains("offset=-N"));
    assert!(parse(&[param("format", "json"), param("grep", "x")])
        .unwrap_err()
        .contains("`grep` pages or searches the text form"));
    assert!(parse(&[param("format", "yaml")]).is_err());
    assert!(parse(&[param("tail", "maybe"), param("format", "json")]).is_err());
    assert!(parse(&[param("output", "abc")])
        .unwrap_err()
        .starts_with("Unsupported query parameter `output`"));
}

#[test]
fn a_range_is_json_only_bounded_and_never_beside_tail() {
    let parse = |params: &[QueryParam]| parse_request(params, VIEW_KEYS);
    let range = |from, max| {
        Ok(OutputRequest {
            json: true,
            tail: false,
            range: Some(ByteRange { from, max }),
            series: false,
        })
    };
    assert_eq!(
        parse(&[
            param("format", "json"),
            param("from", "120"),
            param("max", "4096")
        ]),
        range(120, 4096)
    );
    assert_eq!(
        parse(&[param("format", "json"), param("from", "0")]),
        range(0, RANGE_MAX_BYTES)
    );
    for (params, says) in [
        (
            vec![
                param("format", "json"),
                param("from", "0"),
                param("tail", "true"),
            ],
            "use one",
        ),
        (
            vec![param("format", "json"), param("max", "10")],
            "add from=",
        ),
        (vec![param("from", "0")], "format=json"),
        (
            vec![
                param("format", "json"),
                param("from", "0"),
                param("max", "1048577"),
            ],
            "1 to 1048576",
        ),
        (vec![param("format", "json"), param("from", "-1")], "`from`"),
    ] {
        let error = parse(&params).unwrap_err();
        assert!(error.contains(says), "{params:?}: {error}");
    }
}

#[test]
fn a_range_says_whether_more_follows_and_holds_back_a_cut_character() {
    // Bytes 4..8 of a settled 13-byte capture.
    let mut middle = view(OutputState::Settled, b"two\n");
    middle.start_offset = 4;
    middle.committed_offset = 13;
    let json: serde_json::Value =
        serde_json::from_str(&render_json(URI, &middle, JsonText::Range)).unwrap();
    assert_eq!(json["text"], "two\n");
    assert_eq!(
        (json["startOffset"].as_u64(), json["endOffset"].as_u64()),
        (Some(4), Some(8))
    );
    assert_eq!(json["truncated"], true);

    // A range cut two bytes into "€" stops before it, even once settled, so
    // the next range starts on the whole character.
    let mut split = view(OutputState::Settled, &[b'a', 0xE2, 0x82]);
    split.committed_offset = 10;
    let json: serde_json::Value =
        serde_json::from_str(&render_json(URI, &split, JsonText::Range)).unwrap();
    assert_eq!(
        (json["text"].as_str(), json["endOffset"].as_u64()),
        (Some("a"), Some(1))
    );

    // The last range of a settled capture is not truncated.
    let end = view(OutputState::Settled, b"done\n");
    let json: serde_json::Value =
        serde_json::from_str(&render_json(URI, &end, JsonText::Range)).unwrap();
    assert_eq!(json["truncated"], false);

    // An evicted capture carries no range text either.
    let evicted = view(OutputState::Evicted { at_secs: None }, b"");
    let json: serde_json::Value =
        serde_json::from_str(&render_json(URI, &evicted, JsonText::Range)).unwrap();
    assert!(json.get("text").is_none());
}

#[test]
fn decoding_starts_on_a_whole_character_and_a_live_capture_holds_back_a_split_one() {
    // "é" is C3 A9 and "€" is E2 82 AC; the slice opens on é's second byte and
    // ends two bytes into €.
    let bytes = [0xA9, b'a', b'\n', 0xE2, 0x82];
    let live = decode(&bytes, 100, true);
    assert_eq!(
        live,
        Decoded {
            text: "a\n".into(),
            start: 101,
            end: 103
        }
    );

    // A settled capture never finishes that character, so it decodes as U+FFFD
    // and the end offset covers every byte.
    let settled = decode(&bytes, 100, false);
    assert_eq!(settled.text, "a\n\u{FFFD}");
    assert_eq!((settled.start, settled.end), (101, 105));

    // A complete four-byte character at the end is not held back.
    let whole = decode("x🦀".as_bytes(), 0, true);
    assert_eq!((whole.text.as_str(), whole.end), ("x🦀", 5));
}

#[test]
fn the_tail_opens_on_a_whole_line_within_both_caps() {
    let bytes = b"one\ntwo\nthree\nfour\n";
    // A byte cut mid-line advances to the next line.
    let (kept, start, cut) = tail_window(bytes, 10, 8, 100);
    assert_eq!((kept, start, cut), (&b"four\n"[..], 24, true));
    // The line cap keeps the last N lines; the final newline opens none.
    let (kept, start, cut) = tail_window(bytes, 0, 1024, 2);
    assert_eq!((kept, start, cut), (&b"three\nfour\n"[..], 8, true));
    // An unterminated last line counts as a line.
    let (kept, _, _) = tail_window(b"a\nb\nc", 0, 1024, 2);
    assert_eq!(kept, b"b\nc");
    // Under both caps nothing is cut.
    assert_eq!(tail_window(bytes, 0, 1024, 100), (&bytes[..], 0, false));
    // One line longer than the byte cap keeps its end rather than nothing.
    let (kept, start, cut) = tail_window(b"abcdefghij", 0, 4, 100);
    assert_eq!((kept, start, cut), (&b"ghij"[..], 6, true));
    // A cut that lands just after a newline is already on a whole line.
    let (kept, _, _) = tail_window(b"ab\ncd\n", 0, 3, 100);
    assert_eq!(kept, b"cd\n");
}

#[test]
fn json_is_one_flat_object_whose_tail_appears_only_when_asked() {
    let mut live = view(OutputState::Live, b"building\n");
    live.committed_offset = 109;
    live.dropped_bytes = 100;
    live.start_offset = 100;
    let bare: serde_json::Value =
        serde_json::from_str(&render_json(URI, &live, JsonText::None)).unwrap();
    assert_eq!(
        bare,
        serde_json::json!({
            "uri": URI, "state": "live", "generation": "g1",
            "committedOffset": 109, "droppedBytes": 100, "retainedBytes": 9,
            "exitCode": null, "exitReason": null,
            "capture": "capturing", "captureNote": null,
        })
    );
    let tailed: serde_json::Value =
        serde_json::from_str(&render_json(URI, &live, JsonText::Tail)).unwrap();
    assert_eq!(tailed["text"], "building\n");
    assert_eq!(
        (tailed["startOffset"].as_u64(), tailed["endOffset"].as_u64()),
        (Some(100), Some(109))
    );
    assert_eq!(
        tailed["truncated"], true,
        "compacted bytes precede the text"
    );

    // An empty pending capture still carries a tail: there is nothing yet,
    // and that is a fact about the process, not a failed read.
    let pending: serde_json::Value = serde_json::from_str(&render_json(
        URI,
        &view(OutputState::Pending, b""),
        JsonText::Tail,
    ))
    .unwrap();
    assert_eq!(
        (pending["state"].as_str(), pending["text"].as_str()),
        (Some("pending"), Some(""))
    );
    assert_eq!(pending["truncated"], false);
}

#[test]
fn evicted_and_unmounted_captures_report_their_state_and_no_text() {
    let mut evicted = view(
        OutputState::Evicted {
            at_secs: Some(1_765_800_000),
        },
        b"",
    );
    evicted.committed_offset = 4096;
    evicted.exit_code = Some(0);
    evicted.capture = "complete".into();
    let json: serde_json::Value =
        serde_json::from_str(&render_json(URI, &evicted, JsonText::Tail)).unwrap();
    assert_eq!(json["state"], "evicted");
    assert_eq!(json["evictedAt"], "2025-12-15T12:00:00Z");
    assert_eq!(json["retainedBytes"], 0);
    assert_eq!(json["exitCode"], 0);
    assert!(
        json.get("text").is_none(),
        "evicted output has no text, not an empty one"
    );

    // A file found missing without a recorded eviction names no time.
    let gap = view(OutputState::Evicted { at_secs: None }, b"");
    let json: serde_json::Value =
        serde_json::from_str(&render_json(URI, &gap, JsonText::None)).unwrap();
    assert_eq!(json["state"], "evicted");
    assert!(json.get("evictedAt").is_none());

    let unmounted = view(
        OutputState::VolumeUnavailable {
            root: "/Volumes/CairnBuild/execution-outputs".into(),
        },
        b"",
    );
    let json: serde_json::Value =
        serde_json::from_str(&render_json(URI, &unmounted, JsonText::Tail)).unwrap();
    assert_eq!(json["state"], "volumeUnavailable");
    assert_eq!(json["root"], "/Volumes/CairnBuild/execution-outputs");
    assert!(json.get("text").is_none());
}

#[test]
fn the_text_body_is_captured_output_alone_and_state_rides_in_notes() {
    let mut settled = view(OutputState::Settled, b"ok\n");
    settled.exit_code = Some(1);
    settled.capture = "incomplete".into();
    settled.capture_note = Some("the relay disconnected before the stream ended".into());
    let (body, notes) = text_projection(&settled);
    assert_eq!(body, "ok\n");
    assert_eq!(
        notes,
        vec![
            "Output: settled, exit code 1; 3 bytes.".to_string(),
            "Capture: incomplete: the relay disconnected before the stream ended".to_string(),
        ]
    );

    // Each state with no lines still says which state it is.
    let states = [
        (OutputState::Pending, "Output: pending"),
        (OutputState::Live, "Output: live"),
        (
            OutputState::Evicted { at_secs: Some(0) },
            "Output: evicted at 1970-01-01T00:00:00Z",
        ),
        (
            OutputState::VolumeUnavailable {
                root: "/Volumes/B".into(),
            },
            "Output: unavailable",
        ),
    ];
    for (state, lead) in states {
        let (body, notes) = text_projection(&view(state, b""));
        assert_eq!(body, "");
        assert!(notes[0].starts_with(lead), "{notes:?}");
        assert_eq!(notes.len(), 1, "a capturing stream is healthy: {notes:?}");
    }
}

#[test]
fn compacted_text_says_where_it_begins() {
    let mut live = view(OutputState::Live, b"tail\n");
    live.dropped_bytes = 8_388_608;
    live.start_offset = 8_388_608;
    live.committed_offset = 8_388_613;
    let (_, notes) = text_projection(&live);
    assert_eq!(
        notes[1],
        "The first 8388608 bytes were compacted away; the text begins at byte 8388608."
    );
}

/// Through the dispatcher and the real store: a capture of item 0 of batch 7
/// on node `builder`, issue 1, of project `prj`, whose live run is `run-1`.
mod through_the_store {
    use super::super::{patch_pins, patch_pins_as_operator};
    use crate::read::produce_cairn_resource;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::orchestrator::Orchestrator;
    use cairn_core_base::execution_outputs as store;
    use cairn_uri::OutputOwner;

    const ITEM: &str = "cairn://p/prj/1/1/builder/batches/7/items/0/output";
    const BYTES: &[u8] = b"compiling\nerror: boom\n\x1b[31mred\x1b[0m\n";

    fn owner(project: &str, item: u32) -> OutputOwner {
        OutputOwner::NodeBatchItem {
            project: project.into(),
            number: 1,
            exec_seq: 1,
            node_id: "builder".into(),
            request_id: "7".into(),
            item,
        }
    }

    async fn live_capture() -> Orchestrator {
        capture_with_events().await.0
    }

    async fn capture_with_events() -> (
        Orchestrator,
        std::sync::Arc<cairn_core_base::services::testing::CapturingEmitter>,
    ) {
        let (orch, emitter) = cairn_core::internal::runs::batches::testing::env_capturing().await;
        let owner = owner("prj", 0);
        assert_eq!(owner.uri(), ITEM);
        let registration = store::BatchCapture::prepare(
            &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
            &owner,
            "p",
            "job-1",
        );
        orch.db
            .local
            .write(move |conn| {
                let registration = registration.clone();
                Box::pin(async move {
                    cairn_core::internal::execution::resolution_cleanups::register_output_capture(
                        conn,
                        &registration,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        assert!(
            store::accept_batch_attempt(orch.output_access(), &owner, "a1")
                .await
                .unwrap()
        );
        store::append_batch(orch.output_access(), &owner, "a1", BYTES)
            .await
            .unwrap();
        (orch, emitter)
    }

    fn desktop() -> McpCallbackRequest {
        McpCallbackRequest::default()
    }

    #[tokio::test]
    async fn text_reads_the_screen_and_grep_never_matches_the_state_notes() {
        let orch = live_capture().await;
        let text = produce_cairn_resource(&orch, &desktop(), ITEM).await;
        assert!(!text.failed, "{}", text.content);
        assert!(text.content.contains("error: boom"), "{}", text.content);
        assert!(text.content.contains("red") && !text.content.contains('\x1b'));
        assert!(
            text.notes[0].starts_with("Output: live"),
            "{:?}",
            text.notes
        );

        let found = produce_cairn_resource(&orch, &desktop(), &format!("{ITEM}?grep=boom")).await;
        assert_eq!(found.match_count, Some(1), "{}", found.content);
        assert!(found.notes[0].starts_with("Output: live"));
        let notes_only =
            produce_cairn_resource(&orch, &desktop(), &format!("{ITEM}?grep=Output")).await;
        assert_eq!(notes_only.total_units, Some(0), "{}", notes_only.content);

        // The view layer windows a line resource; the producer hands it the
        // whole text and the requested window, notes kept apart.
        let last = produce_cairn_resource(&orch, &desktop(), &format!("{ITEM}?offset=-1")).await;
        assert!(!last.failed, "{}", last.content);
        assert_eq!((last.offset, last.limit), (Some(-1), None));
        assert!(last.content.contains("boom") && !last.content.contains("Output:"));
        assert!(last.notes[0].starts_with("Output: live"));
    }

    #[tokio::test]
    async fn json_tail_carries_raw_bytes_and_settlement_keeps_capture_health_apart() {
        let orch = live_capture().await;
        let read = |orch: &Orchestrator| {
            let orch = orch.clone();
            async move {
                let rendered = produce_cairn_resource(
                    &orch,
                    &desktop(),
                    &format!("{ITEM}?format=json&tail=true"),
                )
                .await;
                assert!(!rendered.failed, "{}", rendered.content);
                assert!(rendered.affordance.is_none(), "JSON is the whole body");
                serde_json::from_str::<serde_json::Value>(&rendered.content).unwrap()
            }
        };
        let live = read(&orch).await;
        assert_eq!(live["state"], "live");
        assert_eq!(live["uri"], ITEM);
        assert_eq!(live["committedOffset"], BYTES.len());
        assert_eq!(live["text"], String::from_utf8_lossy(BYTES).as_ref());
        assert_eq!(live["endOffset"], BYTES.len());

        // Settled without its live stream summary: exit 1, capture incomplete.
        let end = store::CaptureEnd {
            exit_code: Some(1),
            exit_reason: None,
            summary: None,
        };
        assert!(
            store::finish_batch(orch.output_access(), &owner("prj", 0), Some("a1"), end)
                .await
                .unwrap()
        );
        let settled = read(&orch).await;
        assert_eq!(settled["state"], "settled");
        assert_eq!(settled["exitCode"], 1);
        assert_eq!(settled["capture"], "incomplete");
        assert!(settled["text"].as_str().unwrap().contains("error: boom"));
    }

    #[tokio::test]
    async fn a_json_read_without_text_loads_no_bytes() {
        let orch = live_capture().await;
        let asked = |tail: bool| super::super::OutputRequest {
            json: true,
            tail,
            range: None,
            series: true,
        };
        let bare = super::super::load(&orch, &owner("prj", 0), asked(false))
            .await
            .unwrap()
            .unwrap();
        assert!(bare.bytes.is_empty());
        assert_eq!(bare.committed_offset, BYTES.len() as u64);
        let tailed = super::super::load(&orch, &owner("prj", 0), asked(true))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(tailed.bytes, BYTES);

        let rendered = produce_cairn_resource(
            &orch,
            &desktop(),
            &format!("{ITEM}?format=json&series=true"),
        )
        .await;
        let json = serde_json::from_str::<serde_json::Value>(&rendered.content).unwrap();
        assert_eq!(json["state"], "live");
        assert_eq!(json["committedOffset"], BYTES.len());
        assert!(json.get("text").is_none(), "{json}");
    }

    #[tokio::test]
    async fn a_range_read_appends_from_a_previous_end_offset() {
        let orch = live_capture().await;
        let range = |query: &str| {
            let orch = orch.clone();
            let uri = format!("{ITEM}?format=json&{query}");
            async move {
                let rendered = produce_cairn_resource(&orch, &desktop(), &uri).await;
                assert!(!rendered.failed, "{uri}: {}", rendered.content);
                serde_json::from_str::<serde_json::Value>(&rendered.content).unwrap()
            }
        };
        let first = range("from=0&max=10").await;
        assert_eq!(first["text"], "compiling\n");
        assert_eq!(
            (first["endOffset"].as_u64(), first["truncated"].as_bool()),
            (Some(10), Some(true))
        );
        let next = range("from=10&max=12").await;
        assert_eq!(next["text"], "error: boom\n");
        let past = range(&format!("from={}", BYTES.len() + 50)).await;
        assert_eq!(past["text"], "");
        assert_eq!(past["startOffset"].as_u64(), Some(BYTES.len() as u64));
        assert_eq!(past["truncated"], false);
    }

    fn metered_progress(
        live: bool,
    ) -> Vec<cairn_core::internal::runs::batches::progress::ItemProgress> {
        serde_json::from_value(serde_json::json!([{
            "item": 0, "live": live, "receivedAtMs": 1_000,
            "snapshot": {"current": 2, "unit": "mb", "metrics": {"loss": 0.5},
                         "writtenAtUnixMs": 9_000, "sampledAtUnixMs": 9_500},
            "series": {"originUnixMs": 1_000, "seq": 2, "stride": 1, "t": [0, 5],
                       "n": [1, 2], "y": {"loss": [0.9, 0.5]}}
        }]))
        .unwrap()
    }

    #[tokio::test]
    async fn a_series_read_carries_the_live_series_then_the_stored_one() {
        use cairn_core::internal::runs::batches::{ledger::testing as seed, testing};
        let (orch, emitter) = capture_with_events().await;
        let json = |query: &'static str| {
            let orch = orch.clone();
            async move {
                let rendered =
                    produce_cairn_resource(&orch, &desktop(), &format!("{ITEM}?{query}")).await;
                assert!(!rendered.failed, "{query}: {}", rendered.content);
                serde_json::from_str::<serde_json::Value>(&rendered.content).unwrap()
            }
        };
        let before = json("format=json&series=true").await;
        assert!(before.get("series").is_none());
        assert_eq!(before.get("pinnedMetrics"), Some(&serde_json::Value::Null));

        seed::seed(&orch.db.local, "7", "tool", "job-1", "run-1", "p", 100).await;
        testing::publish_progress_for_test("7", metered_progress(true));
        let live = json("format=json&series=true").await;
        assert_eq!(live["series"]["axis"], "step");
        assert_eq!(live["series"]["unit"], "mb");
        assert_eq!(live["series"]["x"], serde_json::json!([1, 2]));
        assert_eq!(
            live["series"]["metrics"]["loss"],
            serde_json::json!([0.9, 0.5])
        );
        assert_eq!(live["series"]["latest"]["values"]["loss"], 0.5);
        let plain = json("format=json&tail=true").await;
        assert!(plain.get("series").is_none(), "{plain}");
        assert!(plain.get("progress").is_some(), "{plain}");

        let edit = serde_json::json!({"action":"toggle", "key":"loss"});
        let readback = patch_pins_as_operator(&orch, ITEM, edit.clone())
            .await
            .unwrap();
        assert_eq!(readback["pinnedMetrics"], serde_json::json!([]));
        assert_eq!(
            emitter.events_named("execution-output-pins-changed"),
            vec![serde_json::json!({ "uri": ITEM })]
        );
        assert_eq!(
            json("format=json&series=true").await["pinnedMetrics"],
            readback["pinnedMetrics"]
        );

        orch.db
            .local
            .execute(
                "UPDATE run_batch_requests SET progress_json=?1 WHERE request_id='7'",
                (serde_json::to_string(&metered_progress(false)).unwrap(),),
            )
            .await
            .unwrap();
        testing::publish_progress_for_test("7", Vec::new());
        store::finish_batch(
            orch.output_access(),
            &owner("prj", 0),
            Some("a1"),
            store::CaptureEnd {
                exit_code: Some(0),
                exit_reason: None,
                summary: None,
            },
        )
        .await
        .unwrap();
        let settled = json("format=json&series=true").await;
        assert_eq!(settled["state"], "settled");
        assert!(settled.get("progress").is_none());
        assert_eq!(settled["series"]["x"], serde_json::json!([1, 2]));
        assert_eq!(settled["pinnedMetrics"], serde_json::json!([]));
        let readback = patch_pins_as_operator(&orch, ITEM, edit).await.unwrap();
        assert_eq!(readback["pinnedMetrics"], serde_json::json!(["loss"]));

        let mut stored = serde_json::to_value(metered_progress(false)).unwrap();
        stored[0]["series"]["y"]["rate"] = serde_json::json!([1.0, 2.0]);
        orch.db
            .local
            .execute(
                "UPDATE run_batch_requests SET progress_json=?1, pinned_metrics_json=?2 WHERE request_id='7'",
                (stored.to_string(), r#"{"0":["loss","future"],"1":["sibling"]}"#),
            )
            .await
            .unwrap();
        let replaced = patch_pins_as_operator(
            &orch,
            ITEM,
            serde_json::json!({"action":"replace","slot":0,"key":"rate"}),
        )
        .await
        .unwrap();
        assert_eq!(
            replaced["pinnedMetrics"],
            serde_json::json!(["rate", "future"])
        );
        let (_, sibling) = super::super::item_chart_snapshot(&orch, "7", 1).await;
        assert_eq!(sibling, Some(vec!["sibling".into()]));
    }

    #[tokio::test]
    async fn an_unregistered_owner_is_refused_not_read_as_empty() {
        let orch = live_capture().await;
        let other_item = owner("prj", 1).uri();
        for uri in [
            other_item.clone(),
            format!("{other_item}?format=json&tail=true"),
        ] {
            let read = produce_cairn_resource(&orch, &desktop(), &uri).await;
            assert!(read.failed, "{uri}: {}", read.content);
            assert!(read
                .content
                .starts_with("No execution output is registered"));
        }
    }

    #[tokio::test]
    async fn a_run_reads_output_only_in_its_own_project() {
        let orch = live_capture().await;
        let run = McpCallbackRequest {
            run_id: Some("run-1".into()),
            ..Default::default()
        };
        let own = produce_cairn_resource(&orch, &run, ITEM).await;
        assert!(!own.failed, "{}", own.content);
        let refused = patch_pins(
            &orch,
            &run,
            &owner("elsewhere", 0),
            serde_json::json!({"action":"toggle","key":"loss"}),
            false,
        )
        .await
        .unwrap_err();
        assert!(refused.contains("does not belong"), "{refused}");
        let foreign = produce_cairn_resource(&orch, &run, &owner("elsewhere", 0).uri()).await;
        assert!(foreign.failed);
        assert!(
            foreign.content.contains("does not belong"),
            "{}",
            foreign.content
        );
    }

    #[tokio::test]
    async fn the_query_is_validated_before_the_store_is_read() {
        let orch = live_capture().await;
        for (query, says) in [
            ("tail=true", "offset=-N"),
            ("format=json&grep=boom", "format=json returns one object"),
            ("output=0b1c", "Unsupported query parameter `output`"),
        ] {
            let read = produce_cairn_resource(&orch, &desktop(), &format!("{ITEM}?{query}")).await;
            assert!(read.failed, "{query}");
            assert!(read.content.contains(says), "{query}: {}", read.content);
        }
    }
}
