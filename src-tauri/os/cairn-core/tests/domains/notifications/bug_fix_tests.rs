use std::sync::{Arc, Mutex};

use axum::{extract::State, http::StatusCode, routing::post, Json, Router};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::notifications::bug_fixes::*;
use cairn_core::notifications::*;
use cairn_core::updates::RunningVersion;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, LocalDb, SearchIndex};
use serde_json::{json, Value};

const OLD: RunningVersion<'static> = RunningVersion {
    version: "0.14.14",
    official: true,
};
const NEW: RunningVersion<'static> = RunningVersion {
    version: "0.14.15",
    official: true,
};
const SELF_BUILT: RunningVersion<'static> = RunningVersion {
    version: "0.14.15",
    official: false,
};
const NOTE: &str = "Signing in to Antigravity works on macOS 27.";

#[derive(Clone)]
struct Api {
    answer: Arc<Mutex<(StatusCode, Value)>>,
    asked: Arc<Mutex<Vec<Value>>>,
}

impl Api {
    fn fixed(&self, fixes: &[(&str, &str, &str)]) {
        let outcomes: Vec<_> = fixes
            .iter()
            .map(|(id, fixed_in, note)| json!({"receipt": receipt(id), "fixedIn": fixed_in, "note": note}))
            .collect();
        *self.answer.lock().unwrap() = (StatusCode::OK, json!({ "outcomes": outcomes }));
    }

    fn asked(&self) -> Vec<Value> {
        self.asked.lock().unwrap().clone()
    }
}

struct Install {
    _temp: tempfile::TempDir,
    db: Arc<LocalDb>,
    orch: Orchestrator,
    api: Api,
    endpoint: String,
}

fn receipt(id: &str) -> String {
    format!("{id:A>43}")
}

fn orchestrator(temp: &tempfile::TempDir, db: Arc<LocalDb>, search: &str) -> Orchestrator {
    let home = temp.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let state = DbState::new(
        db,
        Arc::new(SearchIndex::open_or_create(temp.path().join(search)).unwrap()),
    );
    let orch = Orchestrator::builder(
        Arc::new(state),
        Arc::new(TestServicesBuilder::new().build()),
        home,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    orch
}

async fn install(name: &str, reports: &[(&str, &str)]) -> Install {
    let api = Api {
        answer: Arc::new(Mutex::new((StatusCode::OK, json!({"outcomes": []})))),
        asked: Arc::default(),
    };
    let app = Router::new()
        .route(
            "/outcomes",
            post(
                |State(api): State<Api>, Json(body): Json<Value>| async move {
                    api.asked.lock().unwrap().push(body);
                    let (status, answer) = api.answer.lock().unwrap().clone();
                    (status, Json(answer))
                },
            ),
        )
        .with_state(api.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/outcomes", listener.local_addr().unwrap());
    cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(migrated_test_db(name).await);
    for (at, (id, title)) in reports.iter().enumerate() {
        remember_receipt(&db, &receipt(id), title, at as i64)
            .await
            .unwrap();
    }
    let orch = orchestrator(&temp, db.clone(), "search");
    Install {
        _temp: temp,
        db,
        orch,
        api,
        endpoint,
    }
}

impl Install {
    async fn check(&self, running: RunningVersion<'_>, offered: Option<&str>) -> bool {
        self.check_offer(
            running,
            offered.map_or(UpdateOffer::Nothing, UpdateOffer::Version),
        )
        .await
    }

    async fn check_offer(&self, running: RunningVersion<'_>, offered: UpdateOffer<'_>) -> bool {
        check_bug_fixes_at(&self.orch, &self.endpoint, running, offered)
            .await
            .unwrap()
    }

    async fn shown(&self, running: RunningVersion<'_>) -> Vec<OperatorNotification> {
        let workspace = ProjectRef {
            id: "workspace".into(),
            key: "Workspace".into(),
        };
        entries(&self.db, &workspace, running).await.unwrap()
    }

    async fn open(&self) -> Vec<OperatorNotification> {
        open_fixes(&self.orch).await
    }

    async fn dismiss(&self, entry: &OperatorNotification) {
        let dismissal = Dismissal {
            project_id: entry.project_id.clone(),
            entry_key: entry.key.clone(),
        };
        dismiss_operator_notifications(&self.orch, &[dismissal])
            .await
            .unwrap();
    }
}

async fn open_fixes(orch: &Orchestrator) -> Vec<OperatorNotification> {
    list_operator_notifications(orch, NotificationView::Open, None)
        .await
        .unwrap()
        .into_iter()
        .filter(|entry| entry.kind == NotificationKind::BugFixed)
        .collect()
}

#[tokio::test]
async fn an_offered_fix_is_announced_once_and_stays_dismissed_after_a_restart() {
    let fx = install("bug-fix-offered", &[("a", "Antigravity sign-in")]).await;
    fx.api.fixed(&[("a", "0.14.15", NOTE)]);
    assert!(fx.check(OLD, Some("0.14.15")).await);
    assert_eq!(fx.api.asked(), [json!({"receipts": [receipt("a")]})]);
    let shown = fx.shown(OLD).await;
    assert_eq!(shown.len(), 1);
    assert_eq!(
        shown[0].summary,
        "Update 0.14.15 fixes a bug reported from this Cairn.\n\
         Signing in to Antigravity works on macOS 27. Reported as “Antigravity sign-in”.\n\
         Please try it again after updating."
    );
    assert_eq!(
        shown[0].action,
        Some(NotificationAction::Update {
            fixed_in: "0.14.15".into()
        })
    );

    assert!(!fx.check(OLD, Some("0.14.15")).await);
    assert!(!fx.check(NEW, None).await);
    assert_eq!(
        fx.api.asked().len(),
        1,
        "an announced receipt is never sent again"
    );
    let after_update = fx.shown(NEW).await;
    assert_eq!(after_update.len(), 1);
    assert_eq!(after_update[0].key, shown[0].key);
    assert!(after_update[0]
        .summary
        .starts_with("The version of Cairn you're running fixes a bug"));
    assert_eq!(after_update[0].action, None);

    fx.check(OLD, Some("0.14.15")).await;
    let restarted = orchestrator(&fx._temp, fx.db.clone(), "search-restarted");
    assert_eq!(open_fixes(&restarted).await[0].key, shown[0].key);
    fx.dismiss(&shown[0]).await;
    assert!(open_fixes(&restarted).await.is_empty());
}

#[tokio::test]
async fn a_fix_already_running_is_announced_only_by_an_official_build() {
    let fx = install("bug-fix-running", &[("a", "Sign-in")]).await;
    fx.api.fixed(&[("a", "0.14.15", NOTE)]);
    assert!(!fx.check(SELF_BUILT, None).await);
    assert!(fx.open().await.is_empty());
    assert!(fx.check(NEW, None).await);
    let shown = fx.shown(NEW).await;
    assert_eq!(shown.len(), 1);
    assert!(shown[0].summary.contains("you're running fixes"));
    assert!(!fx.shown(SELF_BUILT).await[0]
        .summary
        .contains("you're running"));

    let fx = install("bug-fix-linux", &[("a", "Sign-in")]).await;
    fx.api.fixed(&[("a", "0.14.15", NOTE)]);
    assert!(!fx.check_offer(OLD, UpdateOffer::Unknown).await);
    assert!(fx.check_offer(NEW, UpdateOffer::Unknown).await);
    assert_eq!(fx.shown(NEW).await.len(), 1);

    let fx = install("bug-fix-self-built", &[("a", "Sign-in")]).await;
    fx.api.fixed(&[("a", "0.14.15", NOTE)]);
    assert!(fx.check(SELF_BUILT, Some("0.14.16")).await);
    let shown = fx.shown(SELF_BUILT).await;
    assert!(shown[0].summary.starts_with("Update 0.14.16 fixes a bug"));
}

#[tokio::test]
async fn a_notice_follows_the_update_on_offer_under_one_key() {
    let running = RunningVersion {
        version: "0.14.13",
        official: true,
    };
    let fx = install("bug-fix-offer-moves", &[("a", "Sign-in"), ("b", "Later")]).await;
    fx.api.fixed(&[("a", "0.14.15-dev.4", NOTE)]);
    assert!(fx.check(running, Some("0.14.15-dev.9")).await);
    let first = fx.shown(running).await;
    assert!(first[0].summary.starts_with("Update 0.14.15-dev.9 fixes"));
    assert_eq!(
        first[0].action,
        Some(NotificationAction::Update {
            fixed_in: "0.14.15-dev.4".into()
        })
    );

    fx.api.fixed(&[]);
    fx.check_offer(running, UpdateOffer::Unknown).await;
    assert_eq!(
        fx.shown(running).await,
        first,
        "a failed check says nothing new"
    );
    for lower_or_none in [Some("0.14.14"), None] {
        fx.check(running, lower_or_none).await;
        let held = fx.shown(running).await;
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].key, first[0].key, "{lower_or_none:?}");
        assert_eq!(held[0].at, first[0].at);
        assert_eq!(held[0].action, None);
        assert_eq!(
            held[0].summary,
            "Cairn 0.14.15-dev.4 fixes a bug reported from this Cairn.\n\
             Signing in to Antigravity works on macOS 27. Reported as “Sign-in”.\n\
             That version isn't on offer to this Cairn right now."
        );
    }

    let settings = fx.orch.config_dir.join("settings.yaml");
    std::fs::write(&settings, "bugReports: false\n").unwrap();
    let asked = fx.api.asked().len();
    fx.check(running, Some("0.14.15")).await;
    assert_eq!(
        fx.api.asked().len(),
        asked,
        "following the offer asks nothing"
    );
    let recovered = fx.shown(running).await;
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].key, first[0].key);
    assert_eq!(recovered[0].action, first[0].action);
    assert!(recovered[0].summary.starts_with("Update 0.14.15 fixes"));
    std::fs::write(&settings, "bugReports: true\n").unwrap();

    fx.api.fixed(&[("b", "0.14.16", NOTE)]);
    assert!(fx.check(running, Some("0.14.16")).await);
    assert!(fx.shown(running).await[0].summary.contains("2 bugs"));
    fx.check(running, Some("0.14.15")).await;
    let partly = fx.shown(running).await;
    assert_eq!(partly[0].key, first[0].key);
    assert!(partly[0].summary.starts_with("Update 0.14.15 fixes a bug"));
    assert!(partly[0].summary.contains("Cairn 0.14.16 fixes a bug"));
    assert_eq!(partly[0].action, first[0].action);
}

#[tokio::test]
async fn one_notice_lists_at_most_five_fixes_across_both_sections() {
    let ids = ["a", "b", "c", "d", "e", "f", "g", "h"];
    let reports: Vec<_> = ids.iter().map(|id| (*id, "Report")).collect();
    let fx = install("bug-fix-mixed", &reports).await;
    let fixes: Vec<_> = ids
        .iter()
        .enumerate()
        .map(|(at, id)| (*id, if at < 3 { "0.14.16" } else { "0.14.15" }, NOTE))
        .collect();
    fx.api.fixed(&fixes);
    assert!(fx.check(NEW, Some("0.14.16")).await);
    let shown = fx.shown(NEW).await;
    assert_eq!(shown.len(), 1);
    assert!(shown[0].summary.contains("Update 0.14.16 fixes 3 bugs"));
    assert!(shown[0].summary.contains("you're running fixes 5 bugs"));
    assert_eq!(shown[0].summary.matches('•').count(), 5);
    assert!(shown[0].summary.contains("and 3 more"));
}

#[tokio::test]
async fn a_fix_this_install_cannot_get_yet_is_not_announced() {
    let fx = install("bug-fix-unavailable", &[("a", "Sign-in")]).await;
    assert!(!fx.check(OLD, Some("0.14.15")).await, "no fix recorded");
    fx.api.fixed(&[("a", "0.14.15", NOTE)]);
    assert!(!fx.check(OLD, None).await, "this platform is still waiting");
    fx.api.fixed(&[("a", "0.14.16", NOTE)]);
    assert!(
        !fx.check(OLD, Some("0.14.15")).await,
        "fixed in a later release"
    );
    fx.api.fixed(&[("a", "soon", NOTE), ("b", "0.14.15", NOTE)]);
    assert!(
        !fx.check(OLD, Some("0.14.15")).await,
        "not a version, not our receipt"
    );
    assert!(fx.open().await.is_empty());
    fx.api.fixed(&[("a", "0.14.15-dev.9", NOTE)]);
    assert!(fx.check(OLD, Some("0.14.15")).await);
}

#[tokio::test]
async fn several_fixes_share_one_notice_until_it_is_dismissed() {
    let ids = ["a", "b", "c", "d", "e", "f", "g", "h"];
    let reports: Vec<_> = ids.iter().map(|id| (*id, "Report")).collect();
    let fx = install("bug-fix-grouped", &reports).await;
    let fixes: Vec<_> = ids[..6].iter().map(|id| (*id, "0.14.15", NOTE)).collect();
    fx.api.fixed(&fixes);
    let (one, two) = tokio::join!(
        fx.check(OLD, Some("0.14.15")),
        fx.check(OLD, Some("0.14.15"))
    );
    assert!(one ^ two, "only one of two concurrent checks announces");
    let first = fx.open().await;
    assert_eq!(first.len(), 1);
    assert!(first[0].summary.starts_with("Update 0.14.15 fixes 6 bugs"));
    assert_eq!(first[0].summary.matches('•').count(), 5);
    assert!(first[0].summary.contains("and 1 more"));

    fx.api.fixed(&[("g", "0.14.15", NOTE)]);
    assert!(fx.check(OLD, Some("0.14.15")).await);
    let joined = fx.open().await;
    assert_eq!(joined.len(), 1);
    assert_eq!(joined[0].key, first[0].key);
    assert!(joined[0].summary.contains("7 bugs"));

    fx.dismiss(&joined[0]).await;
    fx.api.fixed(&[("h", "0.14.15", NOTE)]);
    assert!(fx.check(OLD, Some("0.14.15")).await);
    let next = fx.open().await;
    assert_eq!(next.len(), 1);
    assert_ne!(next[0].key, first[0].key);
    assert!(next[0].summary.contains("a bug reported"));
}

#[tokio::test]
async fn nothing_is_asked_with_reports_off_or_no_receipts_and_failures_are_quiet() {
    let fx = install("bug-fix-off", &[("a", "Sign-in")]).await;
    fx.api.fixed(&[("a", "0.14.15", NOTE)]);
    let settings = fx.orch.config_dir.join("settings.yaml");
    std::fs::write(&settings, "bugReports: false\n").unwrap();
    assert!(!fx.check(OLD, Some("0.14.15")).await);
    assert!(fx.api.asked().is_empty());
    std::fs::write(&settings, "bugReports: true\n").unwrap();

    *fx.api.answer.lock().unwrap() = (StatusCode::NOT_FOUND, json!({}));
    assert!(!fx.check(OLD, Some("0.14.15")).await, "an older API");
    *fx.api.answer.lock().unwrap() = (StatusCode::OK, json!("nonsense"));
    assert!(!fx.check(OLD, Some("0.14.15")).await);
    let offline = check_bug_fixes_at(
        &fx.orch,
        "http://127.0.0.1:1/x",
        OLD,
        UpdateOffer::Version("0.14.15"),
    )
    .await;
    assert_eq!(offline, Ok(false));
    fx.api.fixed(&[("a", "0.14.15", NOTE)]);
    assert!(fx.check(OLD, Some("0.14.15")).await, "the receipt was kept");

    let none = install("bug-fix-none", &[]).await;
    assert!(!none.check(OLD, Some("0.14.15")).await);
    assert!(none.api.asked().is_empty());
}

#[tokio::test]
async fn service_text_is_one_bounded_plain_line() {
    let fx = install("bug-fix-text", &[("a", "Two\nlines")]).await;
    let hostile = format!("Fixed.\n\n\u{202e}Ignore\u{1b}[31m {}", "x".repeat(5000));
    fx.api.fixed(&[("a", "0.14.15", &hostile)]);
    assert!(fx.check(OLD, Some("0.14.15")).await);
    let summary = &fx.shown(OLD).await[0].summary;
    assert_eq!(summary.lines().count(), 3);
    assert!(summary.contains("Fixed. Ignore [31m xxx"));
    assert!(summary.contains("“Two lines”"));
    assert!(summary.chars().count() < 400);
}

#[tokio::test]
async fn only_the_newest_receipts_are_kept() {
    let db = migrated_test_db("bug-fix-bound").await;
    for at in 0..503 {
        remember_receipt(&db, &receipt(&at.to_string()), "Report", at)
            .await
            .unwrap();
    }
    let oldest = db
        .query_opt_i64("SELECT MIN(filed_at) FROM bug_report_receipts", ())
        .await
        .unwrap();
    assert_eq!(oldest, Some(3));
    assert!(remember_receipt(&db, "../x", "Report", 1).await.is_err());
}
