use cairn_core::internal::orchestrator::agent_summary::{vibe_mood, AgentSummary, FleetSummary};
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::services::Clock;
use cairn_core_base::storage::{migrated_test_db, LocalDb, SearchIndex};
use cairn_db::storage::TEST_PROJECT_SQL;
use cairn_db::stored_status::jobs::{set_head_turn, HeadTurn};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

const GREEN: usize = 0;
const TEAL: usize = 1;
const BLUE: usize = 2;
const PURPLE: usize = 3;
const GRAY: usize = 4;
const YELLOW: usize = 5;
const ORANGE: usize = 6;
const RED: usize = 7;
const FAILED: usize = 8;
const BLOCKED: usize = 9;

struct Fleet {
    db: LocalDb,
    summary: AgentSummary,
    now_ms: i64,
    sequence: i64,
}

impl Fleet {
    async fn new() -> Self {
        let db = migrated_test_db("agent-summary").await;
        db.execute_script(TEST_PROJECT_SQL).await.unwrap();
        Self {
            db,
            summary: AgentSummary::default(),
            now_ms: 1_800_000_000_000,
            sequence: 0,
        }
    }

    fn now(&self) -> i64 {
        self.now_ms / 1_000
    }

    async fn sql(&self, sql: impl Into<String>) {
        self.db.execute_script(sql).await.unwrap();
    }

    async fn read(&self) -> FleetSummary {
        self.summary.read(&self.db, self.now_ms).await.unwrap()
    }

    async fn job(&self, id: &str, assignments: &str) {
        let now = self.now();
        self.sql(format!(
            "INSERT INTO jobs(id, project_id, status, head_turn, current_session_id, activity_at, created_at, updated_at)
               VALUES('{id}', 'project', 'running', 'running', 'session-{id}', {now}, {now}, {now});
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
               VALUES('run-{id}', 'project', '{id}', 'live', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
               VALUES('turn-{id}', 'session-{id}', 'run-{id}', '{id}', 1, 'running', 1, 1);
             UPDATE jobs SET current_turn_id = 'turn-{id}'{comma}{assignments} WHERE id = '{id}';",
            comma = if assignments.is_empty() { "" } else { ", " },
        ))
        .await;
        self.session(&format!("session-{id}"), id, 1).await;
    }

    async fn head_turn(&self, job: &str, head: HeadTurn) {
        let (job, now) = (job.to_string(), self.now());
        let _ = self
            .db
            .write(|conn| {
                let job = job.clone();
                Box::pin(async move { set_head_turn(conn, &job, head, now).await })
            })
            .await
            .unwrap();
    }

    async fn session(&self, id: &str, job: &str, revision: i64) {
        self.sql(format!(
            "INSERT INTO sessions(id, job_id, created_at, updated_at) VALUES('{id}', '{job}', 1, 1);
             INSERT INTO session_skyline_watermarks(session_id, event_revision) VALUES('{id}', {revision});"
        ))
        .await;
    }

    async fn rotate(&self, job: &str) {
        self.session("session-next", job, 0).await;
        self.sql(format!(
            "UPDATE sessions SET replaced_by_id = 'session-next' WHERE id = 'session-{job}';
             UPDATE jobs SET current_session_id = 'session-next' WHERE id = '{job}';"
        ))
        .await;
    }

    async fn insert_event(&mut self, job: &str, session: &str) -> i64 {
        self.sequence += 1;
        let (sequence, now) = (self.sequence, self.now());
        self.sql(format!(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
               VALUES('event-{sequence}', 'run-{job}', '{session}', {sequence}, {now}, 'assistant', '{{}}', {now});"
        ))
        .await;
        sequence
    }

    async fn event(&mut self, job: &str, session: &str) {
        let sequence = self.insert_event(job, session).await;
        self.sql(format!(
            "UPDATE session_skyline_watermarks
                SET event_revision = event_revision + 1, edge_present = 1,
                    edge_event_rowid = (SELECT rowid FROM events WHERE id = 'event-{sequence}')
              WHERE session_id = '{session}';"
        ))
        .await;
    }

    async fn vibe(&mut self, job: &str, session: &str, color: &str) {
        let sequence = self.insert_event(job, session).await;
        self.sql(format!(
            "INSERT INTO event_vibes(event_id, session_id, css_color, phase, friction, model, created_at, revision)
               VALUES('event-{sequence}', '{session}', '{color}', 0, 0, 'm', 1, {sequence});"
        ))
        .await;
    }

    async fn wait(&self, job: &str, kind: &str, created_ms: i64) {
        self.sql(format!(
            "INSERT INTO agent_waits(id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, kind, created_at)
               VALUES('wait-{job}', '{job}', 'run-{job}', 'session-{job}', 'turn-{job}', 'tool', '{{}}', '{kind}', {created_ms});"
        ))
        .await;
    }

    async fn prompt(&self, job: &str, assignments: &str, created: i64) {
        self.sql(format!(
            "INSERT INTO prompts(id, run_id, job_id, turn_id, questions, created_at)
               VALUES('prompt-{job}', 'run-{job}', '{job}', 'turn-{job}', '[]', {created});
             {}",
            if assignments.is_empty() {
                String::new()
            } else {
                format!("UPDATE prompts SET {assignments} WHERE id = 'prompt-{job}';")
            }
        ))
        .await;
    }

    async fn permission(&self, job: &str, input: &str, created: i64) {
        self.sql(format!(
            "INSERT INTO permission_requests(id, run_id, tool_use_id, tool_name, tool_input, created_at)
               VALUES('permission-{job}', 'run-{job}', 'tool', 'write', '{input}', {created});"
        ))
        .await;
    }

    async fn end(&self, job: &str, status: &str) {
        let now = self.now();
        self.sql(format!(
            "UPDATE jobs SET status = '{status}', completed_at = {now}, updated_at = {now}
              WHERE id = '{job}';"
        ))
        .await;
        self.head_turn(job, HeadTurn::Idle).await;
    }
}

enum Arrange {
    Nothing,
    Prompt(&'static str),
    Permission(&'static str),
    Wait(&'static str),
}

#[tokio::test]
async fn only_working_and_person_blocked_agents_stay_quiet() {
    use Arrange::*;
    use HeadTurn::{Idle, ResumeOwed, Running};
    let fleet = Fleet::new().await;
    let queue_move = r#"{"kind":"authority_request","queue_move_ask":true}"#;
    let (mut working, mut blocked) = (0, 0);
    for (id, head, assignments, arrange, mood) in [
        ("turn", Running, "", Nothing, Some(GRAY)),
        ("owed", ResumeOwed, "", Nothing, Some(GRAY)),
        (
            "background",
            Running,
            "",
            Prompt("background = 1"),
            Some(GRAY),
        ),
        ("idle", Idle, "status = 'idle'", Nothing, None),
        ("between", Idle, "", Nothing, None),
        ("dependency", Idle, "status = 'blocked'", Nothing, None),
        ("question", Idle, "", Prompt(""), Some(BLOCKED)),
        ("answered", Idle, "", Prompt("response = 'yes'"), None),
        (
            "thread",
            Idle,
            "",
            Prompt("asked_recipient_kind = 'thread'"),
            None,
        ),
        ("other turn", Idle, "", Prompt("turn_id = NULL"), None),
        ("permission", Idle, "", Permission("{}"), Some(BLOCKED)),
        ("queue", Idle, "", Permission(queue_move), None),
        ("gate", Idle, "", Wait("artifact_gate"), Some(BLOCKED)),
        ("request", Idle, "", Wait("operator_request"), Some(BLOCKED)),
        ("batch", Idle, "", Wait("run_batch"), None),
        (
            "service",
            Running,
            "agent_config_id = 'service'",
            Nothing,
            None,
        ),
        (
            "action",
            Running,
            "agent_config_id = 'action'",
            Nothing,
            None,
        ),
    ] {
        fleet.job(id, assignments).await;
        fleet.head_turn(id, head).await;
        match arrange {
            Nothing => {}
            Prompt(assignments) => fleet.prompt(id, assignments, fleet.now()).await,
            Permission(input) => fleet.permission(id, input, fleet.now()).await,
            Wait(kind) => fleet.wait(id, kind, fleet.now_ms).await,
        }
        match mood {
            Some(GRAY) => working += 1,
            Some(_) => blocked += 1,
            None => {}
        }
        let summary = AgentSummary::default()
            .read(&fleet.db, fleet.now_ms + 100_000)
            .await
            .unwrap();
        assert_eq!(summary.m[GRAY], [0, 0, 0, 0, working, 0], "{id}");
        assert_eq!(summary.m[BLOCKED], [0, 0, 0, 0, blocked, 0], "{id}");
        assert_eq!(summary.next_boundary_ms, None, "{id}");
    }

    fleet.end("question", "complete").await;
    fleet.end("gate", "cancelled").await;
    fleet.end("request", "failed").await;
    let summary = AgentSummary::default()
        .read(&fleet.db, fleet.now_ms)
        .await
        .unwrap();
    assert_eq!(summary.m[BLOCKED], [1, 0, 0, 0, 0, 0]);
    assert_eq!(summary.m[FAILED], [1, 0, 0, 0, 0, 0]);
}

#[tokio::test]
async fn agents_age_through_the_buckets_and_ended_ones_leave_after_a_minute() {
    let mut fleet = Fleet::new().await;
    fleet.job("old", "").await;
    fleet.end("old", "failed").await;
    fleet.now_ms += 61_000;
    fleet.job("working", "").await;
    fleet.job("recent", "").await;
    fleet.end("recent", "failed").await;
    let start = fleet.now_ms;
    for (age, slot, next) in [
        (0, Some(0), Some(5_000)),
        (4_999, Some(0), Some(1)),
        (5_000, Some(1), Some(10_000)),
        (15_000, Some(2), Some(15_000)),
        (30_000, Some(3), Some(30_000)),
        (59_999, Some(3), Some(1)),
        (60_000, None, None),
    ] {
        fleet.now_ms = start + age;
        let summary = fleet.read().await;
        let mut ended = [0; 6];
        let mut working = [0; 6];
        if let Some(slot) = slot {
            ended[slot] = 1;
        }
        working[slot.unwrap_or(4)] = 1;
        assert_eq!(summary.m[FAILED], ended, "{age}");
        assert_eq!(summary.m[GRAY], working, "{age}");
        assert_eq!(summary.next_boundary_ms, next, "{age}");
    }

    fleet.job("brief", "").await;
    fleet.end("brief", "complete").await;
    fleet
        .sql("UPDATE jobs SET status = 'running' WHERE id = 'recent';")
        .await;
    fleet.head_turn("recent", HeadTurn::Running).await;
    fleet.now_ms += 1_000;
    let summary = fleet.read().await;
    assert_eq!(summary.m[GRAY], [2, 0, 0, 0, 1, 0]);
    assert_eq!(summary.m[FAILED], [0; 6]);
}

struct MillisClock(Arc<AtomicI64>);

impl Clock for MillisClock {
    fn now(&self) -> i64 {
        self.now_ms() / 1_000
    }

    fn now_u64(&self) -> u64 {
        self.now() as u64
    }

    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[tokio::test]
async fn the_orchestrator_ages_agents_on_its_own_clock_to_the_millisecond() {
    let fleet = Fleet::new().await;
    fleet.job("agent", "").await;
    let now = Arc::new(AtomicI64::new(fleet.now_ms + 4_750));
    let scratch = tempfile::tempdir().unwrap().keep();
    let search = SearchIndex::open_or_create(scratch.join("search")).unwrap();
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(fleet.db), Arc::new(search))),
        Arc::new(
            TestServicesBuilder::new()
                .with_clock(MillisClock(now.clone()))
                .build(),
        ),
        scratch.join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();

    let summary = orch.fleet_summary().await.unwrap();
    assert_eq!(summary.m[GRAY], [1, 0, 0, 0, 0, 0]);
    assert_eq!(summary.next_boundary_ms, Some(250));
    now.fetch_add(250, Ordering::SeqCst);
    let summary = orch.fleet_summary().await.unwrap();
    assert_eq!(summary.m[GRAY], [0, 1, 0, 0, 0, 0]);
    assert_eq!(summary.next_boundary_ms, Some(10_000));
}

#[tokio::test]
async fn event_deltas_accrue_to_the_mood_observed_and_never_fall() {
    let mut fleet = Fleet::new().await;
    let session = "session-agent";
    fleet.job("agent", "").await;
    fleet.vibe("agent", session, "oklch(0.72 0.060 265)").await;
    assert_eq!(fleet.read().await.m[BLUE], [1, 0, 0, 0, 0, 0]);

    fleet.now_ms += 20_000;
    fleet.event("agent", session).await;
    assert_eq!(fleet.read().await.m[BLUE], [1, 0, 0, 0, 0, 1]);
    assert_eq!(fleet.read().await.m[BLUE], [1, 0, 0, 0, 0, 1]);

    fleet.event("agent", session).await;
    fleet.event("agent", session).await;
    fleet.vibe("agent", session, "oklch(0.72 0.060 150)").await;
    fleet.job("new", "").await;
    let summary = fleet.read().await;
    assert_eq!(summary.m[GREEN], [1, 0, 0, 0, 0, 2]);
    assert_eq!(summary.m[BLUE], [0, 0, 0, 0, 0, 1]);
    assert_eq!(summary.m[GRAY], [1, 0, 0, 0, 0, 0]);

    fleet.rotate("agent").await;
    assert_eq!(fleet.read().await.m[GREEN], [1, 0, 0, 0, 0, 2]);
    fleet.event("agent", "session-next").await;
    assert_eq!(fleet.read().await.m[GREEN], [1, 0, 0, 0, 0, 3]);
    fleet
        .sql(format!(
            "DELETE FROM session_skyline_watermarks WHERE session_id = '{session}';"
        ))
        .await;
    fleet.now_ms += 30_000;
    assert_eq!(fleet.read().await.m[GREEN][5], 3);

    fleet.end("agent", "complete").await;
    fleet.read().await;
    fleet.now_ms += 61_000;
    let summary = fleet.read().await;
    assert_eq!(summary.m[GREEN], [0, 0, 0, 0, 0, 3]);
    assert_eq!(summary.m[BLUE], [0, 0, 0, 0, 0, 1]);
}

#[tokio::test]
async fn blocked_issues_list_the_oldest_eight_waits_once_each() {
    let fleet = Fleet::new().await;
    let now = fleet.now();
    for i in 0..10 {
        fleet
            .sql(format!(
                "INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
                   VALUES('issue-{i}', 'project', {}, 'title', 1, 1);",
                1234 + i
            ))
            .await;
        let id = format!("blocked-{i}");
        fleet.job(&id, &format!("issue_id = 'issue-{i}'")).await;
        fleet.prompt(&id, "", now - i).await;
    }
    fleet.job("task", "parent_job_id = 'blocked-0'").await;
    fleet.job("child", "parent_job_id = 'task'").await;
    fleet.permission("child", "{}", now - 30).await;
    fleet
        .wait("blocked-1", "operator_request", (now - 20) * 1_000)
        .await;
    assert_eq!(
        fleet.read().await.b,
        ["1234", "1235", "1243", "1242", "1241", "1240", "1239", "1238"]
    );
}

#[test]
fn moods_partition_the_hue_wheel_and_leave_colourless_vibes_gray() {
    let color = |hue: i32, chroma: f32| format!("oklch(0.72 {chroma:.3} {hue})");
    for (start, end, mood) in [
        (0, 45, RED),
        (45, 80, ORANGE),
        (80, 115, YELLOW),
        (115, 170, GREEN),
        (170, 225, TEAL),
        (225, 285, BLUE),
        (285, 345, PURPLE),
        (345, 361, RED),
        (-95, -94, BLUE),
    ] {
        for hue in start..end {
            assert_eq!(vibe_mood(Some(&color(hue, 0.06))), mood, "hue {hue}");
        }
    }
    assert_eq!(vibe_mood(Some(&color(150, 0.02))), GREEN);
    assert_eq!(vibe_mood(Some(&color(150, 0.019))), GRAY);
    assert_eq!(vibe_mood(Some("oklch(1.2 0.06 150)")), GRAY);
    assert_eq!(vibe_mood(Some("orchid")), GRAY);
    assert_eq!(vibe_mood(None), GRAY);
}
