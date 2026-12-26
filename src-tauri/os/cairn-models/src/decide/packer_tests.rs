use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::Duration;

use cairn_domain::decision::SegmentSource;
use serde_json::{json, Value};

use super::segments::{
    ensure_segments, warm_segments, SegmentIds, SegmentMount, SegmentStats, SegmentTarget,
};
use crate::interface::complete::{
    Complete, CompletionCall, CompletionError, CompletionReply, CompletionWire, Delivery,
};
use crate::wire::decisions::http::DecisionsEndpoint;

const LONG: Duration = Duration::from_secs(20);

type Answer<'a> =
    dyn Fn(&str, &Value) -> Result<CompletionReply, CompletionError> + Send + Sync + 'a;

struct Request {
    host: String,
    body: Value,
    timeout: Duration,
}

struct Fleet<'a> {
    requests: Mutex<Vec<Request>>,
    answer: Box<Answer<'a>>,
}

impl<'a> Fleet<'a> {
    fn new(
        answer: impl Fn(&str, &Value) -> Result<CompletionReply, CompletionError> + Send + Sync + 'a,
    ) -> Self {
        Self {
            requests: Mutex::default(),
            answer: Box::new(answer),
        }
    }

    fn builds(&self) -> Vec<(String, String)> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter_map(|request| {
                Some((
                    request.host.clone(),
                    request.body["path"].as_str()?.to_string(),
                ))
            })
            .collect()
    }

    fn asked(&self, host: &str) -> usize {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request.host == host)
            .count()
    }
}

impl Complete for Fleet<'_> {
    fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
        let (CompletionWire::Segments(endpoint) | CompletionWire::SegmentCheck(endpoint)) =
            call.wire
        else {
            panic!("only segment requests are expected");
        };
        let Delivery::Whole { timeout } = call.delivery else {
            panic!("a segment request is never streamed");
        };
        self.requests.lock().unwrap().push(Request {
            host: endpoint.provider_name.clone(),
            body: call.body.clone(),
            timeout,
        });
        (self.answer)(&endpoint.provider_name, &call.body)
    }
}

fn endpoint(name: &str) -> DecisionsEndpoint {
    DecisionsEndpoint {
        provider_name: name.into(),
        backend_key: "inference".into(),
        url: format!("http://{name}:8010/v1/systemone"),
        headers: Vec::new(),
        context_limits: None,
        connect_timeout: None,
        extras: Default::default(),
        withdrawal: None,
    }
}

fn target<'a>(
    engine: &'a DecisionsEndpoint,
    packers: &'a [DecisionsEndpoint],
) -> SegmentTarget<'a> {
    SegmentTarget {
        endpoint: engine,
        packers,
        model: "m",
        codec: Some("codec-a"),
        frame: Some("frame/1"),
    }
}

fn files(count: usize) -> Vec<SegmentSource> {
    (0..count)
        .map(|index| SegmentSource {
            path: format!("src/{index}.rs"),
            content: format!("fn f{index}() {{}}"),
        })
        .collect()
}

fn paths(sources: &[SegmentSource]) -> Vec<String> {
    sources.iter().map(|source| source.path.clone()).collect()
}

fn segment(body: &Value) -> Result<CompletionReply, CompletionError> {
    Ok(CompletionReply::Segment(
        serde_json::from_value(json!({"segment": body["path"], "built": true})).unwrap(),
    ))
}

fn check(body: &Value, holds: &[&str]) -> Result<CompletionReply, CompletionError> {
    let (present, missing): (Vec<&str>, Vec<&str>) = body["segments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| id.as_str().unwrap())
        .partition(|id| holds.contains(id));
    Ok(CompletionReply::SegmentCheck(
        serde_json::from_value(json!({
            "present": present, "missing": missing,
            "hits": present.len(), "total": present.len() + missing.len()
        }))
        .unwrap(),
    ))
}

fn upstream() -> CompletionError {
    CompletionError::Upstream("segment build returned HTTP 503".into())
}

fn assignment(
    packers: &[DecisionsEndpoint],
    sources: &[SegmentSource],
) -> BTreeMap<String, String> {
    let engine = endpoint("engine");
    let fleet = Fleet::new(|_, body| segment(body));
    ensure_segments(
        &fleet,
        target(&engine, packers),
        sources,
        &SegmentIds::default(),
        &|| Ok(LONG),
    )
    .unwrap();
    fleet
        .builds()
        .into_iter()
        .map(|(host, path)| (path, host))
        .collect()
}

#[test]
fn cold_segments_are_built_on_both_packers_at_once_and_returned_in_order() {
    let engine = endpoint("engine");
    let packers = [endpoint("sp1"), endpoint("sp2")];
    let sources = files(16);
    let building = Mutex::new(BTreeSet::new());
    let changed = Condvar::new();
    let fleet = Fleet::new(|host, body| {
        let mut hosts = building.lock().unwrap();
        hosts.insert(host.to_string());
        changed.notify_all();
        let (hosts, _) = changed
            .wait_timeout_while(hosts, LONG, |hosts| hosts.len() < 2)
            .unwrap();
        assert_eq!(hosts.len(), 2, "the packers never built at the same time");
        drop(hosts);
        segment(body)
    });
    let (built, stats) = ensure_segments(
        &fleet,
        target(&engine, &packers),
        &sources,
        &SegmentIds::default(),
        &|| Ok(LONG),
    )
    .unwrap();
    assert_eq!(built, paths(&sources));
    assert_eq!((stats.built, stats.checked_hits), (16, 0));
    assert_eq!(fleet.builds().len(), 16);
    assert_eq!(fleet.asked("engine"), 0);
}

#[test]
fn a_segment_keeps_its_packer_when_another_leaves() {
    let all = [endpoint("sp1"), endpoint("sp2"), endpoint("sp3")];
    let sources = files(48);
    let before = assignment(&all, &sources);
    assert_eq!(
        before.values().collect::<BTreeSet<_>>().len(),
        3,
        "every packer has a share"
    );
    let reordered = [all[2].clone(), all[0].clone(), all[1].clone()];
    assert_eq!(assignment(&reordered, &sources), before);
    let after = assignment(&all[..2], &sources);
    for (path, host) in &before {
        if host != "sp3" {
            assert_eq!(&after[path], host, "{path} moved");
        }
    }
}

#[test]
fn a_failing_packers_segments_go_to_the_survivor_one_at_a_time() {
    for hangs in [false, true] {
        let engine = endpoint("engine");
        let packers = [endpoint("sp1"), endpoint("sp2")];
        let sources = files(12);
        let share = assignment(&packers, &sources)
            .into_values()
            .filter(|host| host == "sp1")
            .count();
        assert!(share > 1);
        let busy = Mutex::new(BTreeSet::new());
        let fleet = Fleet::new(|host, body| {
            assert!(
                busy.lock().unwrap().insert(host.to_string()),
                "{host} was sent two builds at once"
            );
            thread::sleep(Duration::from_millis(2));
            busy.lock().unwrap().remove(host);
            match host {
                "sp1" if hangs => Err(CompletionError::Timeout),
                "sp1" => Err(upstream()),
                _ => segment(body),
            }
        });
        let (built, stats) = ensure_segments(
            &fleet,
            target(&engine, &packers),
            &sources,
            &SegmentIds::default(),
            &|| Ok(LONG),
        )
        .unwrap();
        assert_eq!(built, paths(&sources));
        assert_eq!(stats.built, 12);
        assert_eq!(fleet.asked("sp1"), if hangs { 1 } else { share });
        assert_eq!(fleet.asked("sp2"), 12);
        assert_eq!(fleet.asked("engine"), 0);
        for request in fleet.requests.lock().unwrap().iter() {
            assert!(request.timeout < LONG, "failover is left no time");
        }
    }
}

#[test]
fn the_serving_engine_builds_when_every_packer_fails() {
    let engine = endpoint("engine");
    let packers = [endpoint("sp1"), endpoint("sp2")];
    let sources = files(6);
    let ids = SegmentIds::default();
    let fleet = Fleet::new(|host, body| match host {
        "engine" => segment(body),
        host => Err(CompletionError::Unreachable(host.into())),
    });
    let ensure = |sources: &[SegmentSource]| {
        ensure_segments(&fleet, target(&engine, &packers), sources, &ids, &|| {
            Ok(LONG)
        })
        .unwrap()
    };
    assert_eq!(ensure(&sources[..5]).0, paths(&sources[..5]));
    assert_eq!(fleet.asked("engine"), 5);
    assert_eq!((fleet.asked("sp1"), fleet.asked("sp2")), (1, 1));

    ensure(&sources);
    assert_eq!(fleet.asked("engine"), 6);
    assert_eq!(
        (fleet.asked("sp1"), fleet.asked("sp2")),
        (1, 1),
        "a later call does not wait on a packer just found unreachable"
    );
}

#[test]
fn a_failure_everywhere_is_returned_and_leaves_nothing_in_flight() {
    let engine = endpoint("engine");
    let packers = [endpoint("sp1"), endpoint("sp2")];
    let sources = files(8);
    let ids = SegmentIds::default();
    let down = Fleet::new(|_, _| Err(upstream()));
    let ensure = |fleet: &Fleet<'_>| {
        ensure_segments(fleet, target(&engine, &packers), &sources, &ids, &|| {
            Ok(LONG)
        })
    };
    assert_eq!(ensure(&down).unwrap_err(), upstream());
    assert!(ids.is_empty());
    let up = Fleet::new(|_, body| segment(body));
    assert_eq!(ensure(&up).unwrap().1.built, 8);
}

#[test]
fn an_id_held_by_a_packer_is_a_hit_and_one_held_nowhere_is_rebuilt() {
    let engine = endpoint("engine");
    let packers = [endpoint("sp1"), endpoint("sp2"), endpoint("sp3")];
    let sources = files(3);
    let ids = SegmentIds::default().with_confirmation_window(Duration::ZERO);
    let fleet = Fleet::new(|host, body| {
        if body.get("segments").is_none() {
            return segment(body);
        }
        match host {
            "engine" => check(body, &["src/0.rs"]),
            "sp1" => check(body, &["src/1.rs"]),
            "sp2" => Err(CompletionError::Unreachable("sp2".into())),
            _ => Ok(CompletionReply::SegmentCheck(
                serde_json::from_value(
                    json!({"present": ["src/2.rs"], "missing": [], "hits": 1, "total": 1}),
                )
                .unwrap(),
            )),
        }
    });
    let ensure = || {
        ensure_segments(&fleet, target(&engine, &packers), &sources, &ids, &|| {
            Ok(LONG)
        })
        .unwrap()
    };
    ensure();
    fleet.requests.lock().unwrap().clear();

    let (mounted, stats) = ensure();
    assert_eq!(mounted, paths(&sources));
    assert_eq!(
        stats,
        SegmentStats {
            checked_hits: 2,
            server_hits: 0,
            built: 1
        }
    );
    let builds = fleet.builds();
    assert_eq!(builds.len(), 1);
    assert_eq!(builds[0].1, "src/2.rs");
    let requests = fleet.requests.lock().unwrap();
    assert_eq!(requests[0].host, "engine");
    let at_packer = requests
        .iter()
        .find(|request| request.host == "sp1" && request.body.get("segments").is_some())
        .unwrap();
    assert_eq!(
        at_packer.body,
        json!({"model": "m", "segments": ["src/1.rs", "src/2.rs"], "frame": "frame/1"})
    );
}

#[test]
fn concurrent_calls_share_builds_across_packers_and_confirmed_ids_are_not_checked() {
    let engine = endpoint("engine");
    let packers = [endpoint("sp1"), endpoint("sp2")];
    let sources = files(10);
    let reversed: Vec<_> = sources.iter().rev().cloned().collect();
    let ids = SegmentIds::default();
    let fleet = Fleet::new(|_, body| {
        thread::sleep(Duration::from_millis(2));
        segment(body)
    });
    let mut total = SegmentStats::default();
    thread::scope(|scope| {
        let callers: Vec<_> = [&sources, &reversed, &sources, &reversed]
            .into_iter()
            .map(|sources| {
                let (fleet, engine, packers, ids) = (&fleet, &engine, &packers, &ids);
                scope.spawn(move || {
                    let (built, stats) =
                        ensure_segments(fleet, target(engine, packers), sources, ids, &|| Ok(LONG))
                            .unwrap();
                    assert_eq!(built, paths(sources));
                    stats
                })
            })
            .collect();
        for caller in callers {
            total.add(caller.join().unwrap());
        }
    });
    assert_eq!(fleet.requests.lock().unwrap().len(), 10);
    assert_eq!((total.built, total.checked_hits), (10, 30));
}

#[test]
fn the_last_rebuild_after_an_eviction_is_built_on_the_serving_engine() {
    for (max_rebuilds, expected) in [
        (1, vec!["sp1", "engine"]),
        (2, vec!["sp1", "sp1", "engine"]),
    ] {
        let engine = endpoint("engine");
        let packers = [endpoint("sp1")];
        let sources = files(1);
        let ids = SegmentIds::default();
        let fleet = Fleet::new(|_, body| segment(body));
        let mut sends = 0;
        let mounted = SegmentMount {
            target: target(&engine, &packers),
            sources: &sources,
            ids: &ids,
            max_rebuilds,
        }
        .send(
            &fleet,
            &|| Ok(LONG),
            |_| {},
            |_| {},
            |mounted| {
                sends += 1;
                if sends <= max_rebuilds {
                    return Err(CompletionError::SegmentsMissing {
                        missing: mounted.to_vec(),
                        usage: None,
                    });
                }
                Ok(mounted.to_vec())
            },
        )
        .unwrap();
        assert_eq!(mounted, paths(&sources));
        let hosts: Vec<_> = fleet.builds().into_iter().map(|(host, _)| host).collect();
        assert_eq!(hosts, expected);
    }
}

#[test]
fn warming_goes_on_past_a_file_no_server_can_pack() {
    let engine = endpoint("engine");
    let packers = [endpoint("sp1"), endpoint("sp2")];
    let sources = files(8);
    let ids = SegmentIds::default();
    let fleet = Fleet::new(|_, body| match body["path"].as_str() {
        Some("src/3.rs") => Err(upstream()),
        _ => segment(body),
    });
    let failures = Mutex::new(Vec::new());
    warm_segments(
        &fleet,
        target(&engine, &packers),
        &sources,
        &ids,
        &|| Ok(LONG),
        &|error| failures.lock().unwrap().push(error),
    );
    assert_eq!(*failures.lock().unwrap(), [upstream()]);
    assert_eq!(ids.len(), 7);
    assert_eq!(fleet.asked("engine"), 0);
}

fn warm(
    fleet: &Fleet<'_>,
    packers: &[DecisionsEndpoint],
    sources: &[SegmentSource],
    ids: &SegmentIds,
    timeout: Option<Duration>,
) -> Vec<CompletionError> {
    let failures = Mutex::new(Vec::new());
    warm_segments(
        fleet,
        target(&endpoint("engine"), packers),
        sources,
        ids,
        &|| timeout.ok_or(CompletionError::Timeout),
        &|error| failures.lock().unwrap().push(error),
    );
    failures.into_inner().unwrap()
}

#[test]
fn warming_leaves_the_engine_alone_and_stops_once_no_packer_answers() {
    let packers = [endpoint("sp1"), endpoint("sp2")];
    for hangs in [false, true] {
        let ids = SegmentIds::default();
        let fleet = Fleet::new(|host, body| match host {
            "engine" => segment(body),
            _ if hangs => Err(CompletionError::Timeout),
            host => Err(CompletionError::Unreachable(host.into())),
        });
        let failures = warm(&fleet, &packers, &files(12), &ids, Some(LONG));
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert_eq!(fleet.asked("engine"), 0);
        assert!(fleet.asked("sp1") <= 1 && fleet.asked("sp2") <= 1);
        assert!(ids.is_empty());
    }
}

#[test]
fn a_warming_timeout_ends_the_wave_without_trying_a_healthy_packer() {
    let packers = [endpoint("sp1"), endpoint("sp2")];
    let sources = files(12);
    let share = assignment(&packers, &sources);
    let ids = SegmentIds::default();
    let fleet = Fleet::new(|host, body| match host {
        "sp1" => Err(CompletionError::Timeout),
        _ => segment(body),
    });
    assert_eq!(
        warm(&fleet, &packers, &sources, &ids, Some(LONG)),
        [CompletionError::Timeout]
    );
    assert_eq!((fleet.asked("sp1"), fleet.asked("engine")), (1, 0));
    for (host, path) in fleet.builds() {
        assert_eq!(share[&path], host, "{path} moved after the timeout");
    }
}

#[test]
fn a_shard_waiting_for_a_packer_sends_nothing_after_that_packer_times_out() {
    let packers = [endpoint("sp1"), endpoint("sp2")];
    let ids = SegmentIds::default();
    let refused = Mutex::new(false);
    let changed = Condvar::new();
    let fleet = Fleet::new(|host, _| {
        if host == "sp1" {
            *refused.lock().unwrap() = true;
            changed.notify_all();
            return Err(upstream());
        }
        let (refused, _) = changed
            .wait_timeout_while(refused.lock().unwrap(), LONG, |refused| !*refused)
            .unwrap();
        assert!(*refused, "sp1 was never asked");
        drop(refused);
        thread::sleep(Duration::from_millis(20));
        Err(CompletionError::Timeout)
    });
    assert_eq!(
        warm(&fleet, &packers, &files(12), &ids, Some(LONG)),
        [CompletionError::Timeout]
    );
    assert_eq!(
        (
            fleet.asked("sp1"),
            fleet.asked("sp2"),
            fleet.asked("engine")
        ),
        (1, 1, 0)
    );
}

#[test]
fn warming_without_packers_builds_on_the_engine_until_it_times_out() {
    let ids = SegmentIds::default();
    let up = Fleet::new(|_, body| segment(body));
    assert_eq!(warm(&up, &[], &files(4), &ids, Some(LONG)), []);
    assert_eq!((up.asked("engine"), ids.len()), (4, 4));

    let ids = SegmentIds::default();
    let slow = Fleet::new(|_, body| match body["path"].as_str() {
        Some("src/1.rs") => Err(CompletionError::Timeout),
        _ => segment(body),
    });
    assert_eq!(
        warm(&slow, &[], &files(4), &ids, Some(LONG)),
        [CompletionError::Timeout]
    );
    assert_eq!((slow.asked("engine"), ids.len()), (2, 1));
}

#[test]
fn warming_past_its_deadline_reports_once_and_sends_nothing() {
    let two = [endpoint("sp1"), endpoint("sp2")];
    let sources = files(12);
    for packers in [&two[..], &[]] {
        for stale in [false, true] {
            let ids = SegmentIds::default().with_confirmation_window(Duration::ZERO);
            let fleet = Fleet::new(|_, body| segment(body));
            if stale {
                assert_eq!(warm(&fleet, packers, &sources[..1], &ids, Some(LONG)), []);
                fleet.requests.lock().unwrap().clear();
            }
            assert_eq!(
                warm(&fleet, packers, &sources, &ids, None),
                [CompletionError::Timeout]
            );
            assert!(fleet.requests.lock().unwrap().is_empty());
        }
    }
}

#[test]
fn a_mount_still_falls_back_to_the_engine_when_packers_fail() {
    let engine = endpoint("engine");
    let packers = [endpoint("sp1"), endpoint("sp2")];
    let sources = files(3);
    let ids = SegmentIds::default();
    let fleet = Fleet::new(|host, body| match host {
        "engine" => segment(body),
        _ => Err(CompletionError::Timeout),
    });
    let mounted = SegmentMount {
        target: target(&engine, &packers),
        sources: &sources,
        ids: &ids,
        max_rebuilds: 1,
    }
    .send(
        &fleet,
        &|| Ok(LONG),
        |_| {},
        |_| {},
        |mounted| Ok(mounted.to_vec()),
    )
    .unwrap();
    assert_eq!(mounted, paths(&sources));
    assert_eq!(fleet.asked("engine"), 3);
}

#[test]
fn a_failed_check_leaves_known_ids_alone_and_still_warms_cold_files() {
    let engine = endpoint("engine");
    let two = [endpoint("sp1"), endpoint("sp2")];
    let sources = files(4);
    for packers in [&two[..], &[]] {
        for malformed in [false, true] {
            let ids = SegmentIds::default().with_confirmation_window(Duration::ZERO);
            let up = Fleet::new(|_, body| segment(body));
            ensure_segments(&up, target(&engine, packers), &sources[..1], &ids, &|| {
                Ok(LONG)
            })
            .unwrap();

            let fleet = Fleet::new(|_, body| {
                if body.get("segments").is_none() {
                    segment(body)
                } else if malformed {
                    check(&json!({"segments": []}), &[])
                } else {
                    Err(upstream())
                }
            });
            let failures = Mutex::new(0);
            warm_segments(
                &fleet,
                target(&engine, packers),
                &sources,
                &ids,
                &|| Ok(LONG),
                &|_| *failures.lock().unwrap() += 1,
            );
            assert_eq!(*failures.lock().unwrap(), 1);
            let mut warmed: Vec<_> = fleet.builds().into_iter().map(|(_, path)| path).collect();
            warmed.sort_unstable();
            assert_eq!(warmed, paths(&sources[1..]));
            assert_eq!(ids.len(), 4);
        }
    }
}
