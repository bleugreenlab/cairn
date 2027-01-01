use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::callback::write_report::AppliedChange;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::home::is_home_relative_target;
use cairn_core_base::resource_support::home::resolve_change_target_against_home;
use cairn_uri::{canonicalize_uri_identity, parse_uri};

#[derive(Clone)]
struct HomeRename {
    index: usize,
    new_name: String,
}

fn rename_dependency(shorthand: &str, rename: &Option<HomeRename>) -> Option<HomeRename> {
    cairn_uri::home_relative_suffix(shorthand)
        .is_some()
        .then(|| rename.clone())
        .flatten()
}

enum Origin {
    Resolved {
        shorthand: String,
        resolved: String,
        via_rename: Option<HomeRename>,
    },
    Unresolved {
        shorthand: String,
        error: String,
    },
}

struct RenamedHome {
    home_uri: String,
    new_name: String,
}

#[derive(Default)]
pub(super) struct HomeTargets {
    origins: Vec<Option<Origin>>,
}

pub(super) async fn resolve(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    changes: &mut [ChangeItem],
) -> HomeTargets {
    if !changes
        .iter()
        .any(|item| is_home_relative_target(&item.target))
    {
        return HomeTargets::default();
    }

    let home = cairn_core_base::run_context::deictic_home_uri(&orch.db, request).await;
    let mut home_uri = home.clone().unwrap_or_default();
    let mut rename: Option<HomeRename> = None;
    let mut origins = Vec::with_capacity(changes.len());

    for (index, item) in changes.iter_mut().enumerate() {
        let origin = match (&home, is_home_relative_target(&item.target)) {
            (_, false) => None,
            (Err(error), true) => Some(Origin::Unresolved {
                shorthand: item.target.clone(),
                error: error.clone(),
            }),
            (Ok(_), true) => {
                let shorthand = std::mem::take(&mut item.target);
                let resolved = resolve_change_target_against_home(&home_uri, &shorthand)
                    .expect("a home-relative target joins onto a home URI");
                item.target = resolved.clone();
                let via_rename = rename_dependency(&shorthand, &rename);
                Some(Origin::Resolved {
                    shorthand,
                    resolved,
                    via_rename,
                })
            }
        };
        origins.push(origin);

        if home.is_ok() {
            if let Some(renamed) = renamed_home(&home_uri, item) {
                home_uri = renamed.home_uri;
                rename = Some(HomeRename {
                    index,
                    new_name: renamed.new_name,
                });
            }
        }
    }

    HomeTargets { origins }
}

fn renamed_home(home_uri: &str, item: &ChangeItem) -> Option<RenamedHome> {
    if item.mode != ChangeMode::Patch {
        return None;
    }
    let parsed = parse_uri(home_uri)?;
    let (project, home, _) = cairn_uri::thread_home_path(&parsed)?;
    let thread_uri = cairn_uri::build_thread_uri(&project, &home);
    let home_uri = canonicalize_uri_identity(home_uri);
    let beneath = home_uri.strip_prefix(&thread_uri)?;
    if canonicalize_uri_identity(&item.target) != thread_uri {
        return None;
    }
    let new_name = item.payload.as_ref()?.get("name")?.as_str()?.trim();
    if new_name.is_empty() || new_name == home.own_name() {
        return None;
    }
    let renamed = match home.parts() {
        (_, None) => cairn_uri::ThreadHome::top(new_name),
        (parent, Some(_)) => cairn_uri::ThreadHome::nested(parent, new_name),
    };
    Some(RenamedHome {
        home_uri: format!(
            "{}{beneath}",
            cairn_uri::build_thread_uri(&project, &renamed)
        ),
        new_name: new_name.to_string(),
    })
}

impl HomeTargets {
    pub(super) fn blocked(&self, index: usize, applied: &[AppliedChange]) -> Option<String> {
        match self.origins.get(index)?.as_ref()? {
            Origin::Unresolved { shorthand, error } => Some(format!(
                "`{shorthand}` names the calling run's home, which could not be resolved: {error}"
            )),
            Origin::Resolved {
                shorthand,
                resolved,
                via_rename: Some(rename),
            } => {
                let landed = applied.iter().any(|change| change.index == rename.index);
                (!landed).then(|| {
                    format!(
                        "item {index}'s `{shorthand}` resolves through item {}'s rename of this \
                         run's thread to '{}', which did not apply — so `{resolved}` names \
                         nothing. Nothing was written for this item; re-send it once the rename \
                         lands.",
                        rename.index, rename.new_name
                    )
                })
            }
            Origin::Resolved { .. } => None,
        }
    }

    pub(super) fn annotate(&self, index: usize, error: String) -> String {
        match self.origins.get(index).and_then(Option::as_ref) {
            Some(Origin::Resolved {
                shorthand,
                resolved,
                ..
            }) => format!("{error} (`{shorthand}` resolved to `{resolved}`)"),
            _ => error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn patch(target: &str, payload: serde_json::Value) -> ChangeItem {
        ChangeItem {
            target: target.to_string(),
            mode: ChangeMode::Patch,
            payload: Some(payload),
        }
    }

    #[test]
    fn only_node_relative_targets_depend_on_a_preceding_home_rename() {
        let rename = Some(HomeRename {
            index: 0,
            new_name: "execution".to_string(),
        });
        assert!(rename_dependency("cairn:~/db/intent/1", &rename).is_some());
        assert!(rename_dependency("cairn:~?status=active", &rename).is_some());
        assert!(rename_dependency("cairn:@/messages", &rename).is_none());
    }

    #[test]
    fn a_thread_session_moves_its_own_home() {
        let renamed = renamed_home(
            "cairn://p/cairn/t/thread-7",
            &patch("cairn://p/cairn/t/thread-7", json!({"name": "execution"})),
        )
        .expect("the run's own thread was renamed");
        assert_eq!(renamed.home_uri, "cairn://p/cairn/t/execution");
        assert_eq!(renamed.new_name, "execution");
    }

    #[test]
    fn a_task_beneath_the_thread_moves_with_it() {
        let renamed = renamed_home(
            "cairn://p/cairn/t/thread-7/task/probe",
            &patch("cairn://p/cairn/t/thread-7", json!({"name": "execution"})),
        )
        .expect("the task's own thread was renamed");
        assert_eq!(renamed.home_uri, "cairn://p/cairn/t/execution/task/probe");
    }

    #[test]
    fn either_spelling_of_the_thread_moves_the_home() {
        for (home, target, expected) in [
            (
                "cairn://p/cairn/t/thread-7/task/probe",
                "cairn://p/cairn/thread-7",
                "cairn://p/cairn/t/execution/task/probe",
            ),
            (
                "cairn://p/cairn/t/thread-7/task/probe",
                "cairn://p/cairn/t/thread-7",
                "cairn://p/cairn/t/execution/task/probe",
            ),
            (
                "cairn://p/cairn/t/harness/thread-7",
                "cairn://p/cairn/t/harness/thread-7",
                "cairn://p/cairn/t/harness/execution",
            ),
        ] {
            let renamed = renamed_home(home, &patch(target, json!({"name": "execution"})))
                .expect("a spelling is not identity");
            assert_eq!(renamed.home_uri, expected);
        }
    }

    #[test]
    fn an_uppercase_project_key_still_recognizes_its_own_rename() {
        let renamed = renamed_home(
            "cairn://p/MCP/t/thread-7",
            &patch("cairn://p/MCP/t/thread-7", json!({"name": "execution"})),
        )
        .expect("case is not identity");
        assert_eq!(renamed.home_uri, "cairn://p/mcp/t/execution");
        assert!(renamed_home(
            "cairn://p/MCP/t/thread-7",
            &patch("cairn://p/mcp/t/thread-7", json!({"name": "execution"})),
        )
        .is_some());
    }

    #[test]
    fn nothing_else_moves_the_home() {
        assert!(renamed_home(
            "cairn://p/cairn/t/thread-7",
            &patch(
                "cairn://p/cairn/t/thread-7/db/intent/1",
                json!({"name": "execution"}),
            ),
        )
        .is_none());
        assert!(renamed_home(
            "cairn://p/cairn/t/thread-7",
            &patch("cairn://p/cairn/t/thread-7", json!({"status": "closed"})),
        )
        .is_none());
        assert!(renamed_home(
            "cairn://p/cairn/t/thread-7",
            &patch("cairn://p/cairn/t/thread-7", json!({"name": "thread-7"})),
        )
        .is_none());
        assert!(renamed_home(
            "cairn://p/cairn/4403/1/builder",
            &patch(
                "cairn://p/cairn/4403/1/builder",
                json!({"name": "execution"})
            ),
        )
        .is_none());
    }
}
