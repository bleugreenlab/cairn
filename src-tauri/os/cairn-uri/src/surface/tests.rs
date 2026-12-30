use super::{LibrarySurfaceKind, Surface};
use crate::samples::every_resource_variant;
use crate::{delegate_thread_descendant, parse_uri, ThreadHome};

fn surface(uri: &str) -> Surface {
    parse_uri(uri)
        .and_then(|resource| delegate_thread_descendant(resource).ok())
        .unwrap_or_else(|| panic!("{uri} must resolve"))
        .surface()
}

fn read(uri: &str) -> Surface {
    Surface::Read {
        uri: uri.to_string(),
    }
}

fn node_chat() -> Surface {
    Surface::NodeChat {
        project: "cairn".into(),
        number: 42,
        exec: 1,
        node: "builder".into(),
    }
}

#[test]
fn each_address_opens_the_view_the_app_has_for_it() {
    let p = || "cairn".to_string();
    let thread = |name: &str| Surface::ThreadChat {
        project: p(),
        home: ThreadHome::top(name),
    };
    for (uri, expected) in [
        ("cairn://p/cairn", Surface::ProjectIssues { project: p() }),
        (
            "cairn://p/cairn/metrics",
            Surface::ProjectMetrics { project: p() },
        ),
        (
            "cairn://p/cairn/metrics/write%2Estalls",
            Surface::ProjectMetric {
                project: p(),
                name: "write.stalls".into(),
            },
        ),
        (
            "cairn://p/cairn/roadmaps",
            Surface::ProjectRoadmaps { project: p() },
        ),
        (
            "cairn://p/cairn/roadmaps/device%20pairing",
            Surface::ProjectRoadmap {
                project: p(),
                slug: "device pairing".into(),
            },
        ),
        (
            "cairn://p/cairn/messages",
            Surface::ProjectIssues { project: p() },
        ),
        (
            "cairn://p/cairn/threads",
            Surface::ProjectThreads { project: p() },
        ),
        (
            "cairn://p/cairn/t/root",
            Surface::ProjectHome { project: p() },
        ),
        (
            "cairn://p/cairn/t/root/chat",
            Surface::ProjectHome { project: p() },
        ),
        (
            "cairn://p/cairn/t/root/chat/turn/3",
            Surface::ProjectHome { project: p() },
        ),
        (
            "cairn://p/cairn/t/root/task/review/chat",
            Surface::ProjectHome { project: p() },
        ),
        (
            "cairn://p/ws/t/root",
            Surface::ProjectHome {
                project: "ws".into(),
            },
        ),
        (
            "cairn://p/cairn/t/root/tenets",
            Surface::ThreadTenets {
                project: p(),
                home: ThreadHome::top("root"),
            },
        ),
        (
            "cairn://p/cairn/t/root/pages/board",
            Surface::ThreadPage {
                project: p(),
                home: ThreadHome::top("root"),
                page: "board".into(),
            },
        ),
        ("cairn://p/cairn/home", read("cairn://p/cairn/home")),
        (
            "cairn://p/cairn/headlines",
            read("cairn://p/cairn/headlines"),
        ),
        (
            "cairn://p/cairn/tenets",
            Surface::ProjectTenets { project: p() },
        ),
        (
            "cairn://p/cairn/tenets/12",
            Surface::ProjectTenets { project: p() },
        ),
        (
            "cairn://p/cairn/pages",
            Surface::ProjectPages { project: p() },
        ),
        (
            "cairn://p/cairn/posts",
            Surface::Posts {
                project: Some(p()),
                post: None,
            },
        ),
        (
            "cairn://posts",
            Surface::Posts {
                project: None,
                post: None,
            },
        ),
        (
            "cairn://posts/25",
            Surface::Posts {
                project: None,
                post: Some(25),
            },
        ),
        (
            "cairn://p/cairn/terminal/dev",
            Surface::ProjectTerminal {
                project: p(),
                slug: "dev".into(),
            },
        ),
        ("cairn://p/cairn/images/7", Surface::Inline),
        ("cairn://p/cairn/3242/images/1", Surface::Inline),
        (
            "cairn://p/cairn/42",
            Surface::IssueOverview {
                project: p(),
                number: 42,
            },
        ),
        (
            "cairn://p/cairn/42/changed",
            Surface::IssueOverview {
                project: p(),
                number: 42,
            },
        ),
        ("cairn://p/cairn/42/1/builder", node_chat()),
        ("cairn://p/cairn/42/1/builder/chat", node_chat()),
        ("cairn://p/cairn/42/1/builder/chat/turn/3", node_chat()),
        (
            "cairn://p/cairn/42/1/builder/diff",
            Surface::NodeDiff {
                project: p(),
                number: 42,
                exec: 1,
                node: "builder".into(),
            },
        ),
        (
            "cairn://p/cairn/42/1/builder/plan",
            Surface::NodeArtifact {
                project: p(),
                number: 42,
                exec: 1,
                node: "builder".into(),
                name: Some("plan".into()),
            },
        ),
        (
            "cairn://p/cairn/42/1/builder/terminal/smoke",
            Surface::NodeTerminal {
                project: p(),
                number: 42,
                exec: 1,
                node: "builder".into(),
                slug: "smoke".into(),
            },
        ),
        (
            "cairn://p/cairn/42/1/builder/task/review/chat",
            Surface::TaskChat {
                project: p(),
                number: 42,
                exec: 1,
                node: "builder".into(),
                task: "review".into(),
            },
        ),
        (
            "cairn://p/cairn/42/1/builder/questions/q-1",
            read("cairn://p/cairn/42/1/builder/questions/q-1"),
        ),
        (
            "cairn://p/cairn/42/1/builder/permissions/perm-1",
            read("cairn://p/cairn/42/1/builder/permissions/perm-1"),
        ),
        (
            "cairn://p/cairn/42/1/builder/batches",
            read("cairn://p/cairn/42/1/builder/batches"),
        ),
        ("cairn://p/cairn/t/general", thread("general")),
        ("cairn://p/cairn/t/general/chat", thread("general")),
        (
            "cairn://p/cairn/t/general/task/review/chat",
            thread("general"),
        ),
        (
            "cairn://p/cairn/t/general/tenets",
            Surface::ThreadTenets {
                project: p(),
                home: ThreadHome::top("general"),
            },
        ),
        (
            "cairn://p/cairn/t/general/pages/board",
            Surface::ThreadPage {
                project: p(),
                home: ThreadHome::top("general"),
                page: "board".into(),
            },
        ),
        (
            "cairn://p/cairn/t/general/questions",
            read("cairn://p/cairn/t/general/questions"),
        ),
        (
            "cairn://p/cairn/t/general/todos",
            read("cairn://p/cairn/t/general/todos"),
        ),
        ("cairn://requests", Surface::Requests { request: None }),
        (
            "cairn://requests/request_1-abc",
            Surface::Requests {
                request: Some("request_1-abc".into()),
            },
        ),
        ("cairn://rebuilds", Surface::Builds { rebuild: None }),
        (
            "cairn://rebuilds/req-1",
            Surface::Builds {
                rebuild: Some("req-1".into()),
            },
        ),
        ("cairn://executors", Surface::Fleet { machine: None }),
        (
            "cairn://executors/bbs",
            Surface::Fleet {
                machine: Some("bbs".into()),
            },
        ),
        (
            "cairn://settings",
            Surface::Settings {
                project: None,
                section: None,
            },
        ),
        (
            "cairn://inference",
            Surface::Settings {
                project: None,
                section: Some(crate::SettingsSection::Inference),
            },
        ),
        (
            "cairn://models/accounts",
            Surface::Settings {
                project: None,
                section: Some(crate::SettingsSection::Accounts),
            },
        ),
        (
            "cairn://models/accounts/account-1",
            Surface::Settings {
                project: None,
                section: Some(crate::SettingsSection::Accounts),
            },
        ),
        ("cairn://db", Surface::Database),
        ("cairn://logs", Surface::Logs),
        ("cairn://models", read("cairn://models")),
    ] {
        assert_eq!(surface(uri), expected, "{uri}");
    }
}

#[test]
fn library_addresses_open_the_effective_collection_or_item() {
    for (collection, kind) in [
        ("actions", LibrarySurfaceKind::Action),
        ("addons", LibrarySurfaceKind::Addon),
        ("agents", LibrarySurfaceKind::Agent),
        ("responses", LibrarySurfaceKind::Response),
        ("routes", LibrarySurfaceKind::Route),
        ("skills", LibrarySurfaceKind::Skill),
        ("workflows", LibrarySurfaceKind::Workflow),
    ] {
        for project in [None, Some("cairn")] {
            let base = match project {
                Some(project) => format!("cairn://p/{project}/{collection}"),
                None => format!("cairn://{collection}"),
            };
            for name in [None, Some("example.id")] {
                let uri = match name {
                    Some(name) => format!("{base}/{name}"),
                    None => base.clone(),
                };
                assert_eq!(
                    surface(&uri),
                    Surface::Library {
                        kind,
                        name: name.map(str::to_owned),
                        project: project.map(str::to_owned),
                    },
                    "{uri}"
                );
            }
        }
    }
}

#[test]
fn library_opening_preserves_exact_source_addresses() {
    for uri in [
        "cairn://skills/example/references/guide.md",
        "cairn://p/cairn/skills/example/references/guide.md",
        "cairn://routes/example/history",
        "cairn://routes/example/history/1",
        "cairn://p/cairn/responses/example/history",
        "cairn://p/cairn/responses/example/history/1",
        "cairn://packs/core/agents/agent",
    ] {
        assert_eq!(surface(uri), read(uri), "{uri}");
    }
    assert_eq!(surface("cairn://packs"), Surface::Packs { pack: None });
    assert_eq!(
        surface("cairn://packs/core"),
        Surface::Packs {
            pack: Some("core".into())
        }
    );
}

#[test]
fn a_read_surface_names_its_own_resource() {
    for sample in every_resource_variant() {
        if let Surface::Read { uri } = sample.resource.surface() {
            assert_eq!(uri, sample.resource.to_uri());
        }
    }
}
