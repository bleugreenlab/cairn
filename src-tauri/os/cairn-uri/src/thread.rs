use crate::{is_reserved_node_segment, CairnResource, ThreadHome, DEFAULT_BROWSER_SLUG};

pub const RESERVED_TABLE_SEGMENT: &str = "schema";

pub fn reserved_table_segment_refusal(db_root: &str) -> String {
    format!(
        "`{RESERVED_TABLE_SEGMENT}` is a reserved segment under {db_root} and never names a table. \
         Read a table called `{RESERVED_TABLE_SEGMENT}` with {db_root}?sql=SELECT * FROM \"{RESERVED_TABLE_SEGMENT}\" \
         or {db_root}?table={RESERVED_TABLE_SEGMENT}."
    )
}

fn retired_surface_refusal(project: &str, home: &ThreadHome, surface: &str) -> String {
    let services = format!("{}/services", crate::build_thread_uri(project, home));
    let shape = "write({changes:[{target:\"cairn:~/services/<name>\",mode:\"create\",\
         payload:{files:{\"main.ts\":\"import { serve } from '@cairn/sdk/service'; \
         serve({methods:{refresh: async (params, ctx) => { /* ctx.cairn.run([...]), \
         ctx.cairn.write([...]) */ }}});\"}, manifest:{schedule:[{every:\"15m\",\
         method:\"refresh\"}]}}}]})";
    let lead = if surface == "automations" {
        "Thread automations are retired (tenet 1313): scheduled thread code is a `schedule` \
         entry in a service's manifest. The runner calls the method every interval as this \
         thread, with no turn, and wakes the thread only when a failure streak begins."
    } else {
        "Thread procedures are retired (tenet 1313): thread code that runs without a turn is a \
         method of a service, in its `main.ts` under `serve({methods})`. A former procedure's \
         batch runs inside the method as `ctx.cairn.run([...])`; call the method with \
         write({changes:[{target:\"cairn:~/services/<name>\",mode:\"append\",payload:{method:\
         \"refresh\"}}]}), or schedule it with `manifest.schedule`."
    };
    format!(
        "{lead} Write a service at {services}/<name>: {shape}. Its next due time and last \
         outcome are on {services}/<name>/status. See cairn://skills/pages (Services) and \
         docs/services.md."
    )
}

fn one_level_refusal(project: &str, home: &ThreadHome, segment: &str) -> String {
    format!(
        "'{segment}' is not a sub-address of child thread {}: child threads are one level deep, so a child thread has no child threads of its own, and a thread keeps no artifacts. Its sub-addresses are the ones every thread has (chat, db, tasks, wakes, ...).",
        crate::build_thread_uri(project, home)
    )
}

fn split_child(
    project: &str,
    home: ThreadHome,
    path: Vec<String>,
) -> Result<(ThreadHome, Vec<String>), String> {
    let Some(parent) = home.top_level() else {
        return Ok((home, path));
    };
    match path.first() {
        Some(first) if !crate::thread_name::RESERVED_THREAD_SEGMENTS.contains(&first.as_str()) => {
            let child = ThreadHome::parse_child(parent, first).map_err(|error| {
                format!(
                    "'{first}' under {} is neither a thread sub-address nor a child thread: {error}",
                    crate::build_thread_uri(project, &home)
                )
            })?;
            Ok((child, path[1..].to_vec()))
        }
        _ => Ok((home, path)),
    }
}

pub fn thread_root(resource: &CairnResource) -> Option<(String, ThreadHome)> {
    let CairnResource::Thread {
        project,
        home,
        path,
    } = resource
    else {
        return None;
    };
    let (home, rest) = split_child(project, home.clone(), path.clone()).ok()?;
    rest.is_empty().then(|| (project.clone(), home))
}

pub fn thread_home_path(resource: &CairnResource) -> Option<(String, ThreadHome, Vec<String>)> {
    let CairnResource::Thread {
        project,
        home,
        path,
    } = resource
    else {
        return None;
    };
    let (home, rest) = split_child(project, home.clone(), path.clone()).ok()?;
    Some((project.clone(), home, rest))
}

pub fn owning_thread_home(resource: &CairnResource) -> Option<ThreadHome> {
    let reparsed;
    let thread = match resource {
        CairnResource::Thread { .. } => resource,
        _ => {
            reparsed = crate::parse_uri(&resource.to_uri())?;
            &reparsed
        }
    };
    thread_home_path(thread).map(|(_, home, _)| home)
}

pub fn retired_surface(resource: &CairnResource) -> Option<String> {
    let CairnResource::Thread {
        project,
        home,
        path,
    } = resource
    else {
        return None;
    };
    let (home, path) = split_child(project, home.clone(), path.clone()).ok()?;
    let home = &home;
    let segments: Vec<&str> = path.iter().map(String::as_str).collect();
    match segments.as_slice() {
        [surface @ ("procedures" | "automations"), ..]
        | ["task", _, surface @ ("procedures" | "automations"), ..] => {
            Some(retired_surface_refusal(project, home, surface))
        }
        _ => None,
    }
}

fn branchless_refusal(project: &str, home: &ThreadHome, segment: &str) -> String {
    let name = home.path();
    let instead = if segment == "impact" {
        let impact = crate::build_project_impact_uri(project);
        format!(
            "To rank what a change affects from a thread, read {impact}?files=PATH,PATH or \
             {impact}?to=BRANCH."
        )
    } else {
        format!(
            "To judge a revision from a thread, file a check request naming it: append \
             {{suite, revision}} to {}/checks.",
            crate::build_thread_uri(project, home)
        )
    };
    format!(
        "A thread session has no branch, so '{segment}' does not apply to thread '{name}'. \
         Branch-shaped resources (diff, changed, rebase) belong to an execution node \
         working on an issue. {instead}"
    )
}

fn parse_seq(kind: &str, value: &str) -> Result<i32, String> {
    value
        .parse()
        .map_err(|_| format!("Invalid thread {kind}: {value}"))
}

fn decode_db_segment(kind: &str, value: &str) -> Result<String, String> {
    crate::decode_path_segment(value)
        .map_err(|error| format!("Invalid thread database {kind} segment '{value}': {error}"))
}

fn call_number(segment: &str) -> Result<i32, String> {
    crate::parse::parse_positive_i32(segment)
        .ok_or_else(|| format!("`calls/{segment}` names no call: a call is addressed by its number, such as `calls/12`"))
}

pub fn delegate_thread_descendant(resource: CairnResource) -> Result<CairnResource, String> {
    if let Some(refusal) = retired_surface(&resource) {
        return Err(refusal);
    }
    let CairnResource::Thread {
        project,
        home,
        path,
    } = resource
    else {
        return Ok(resource);
    };
    let (home, path) = split_child(&project, home, path)?;

    macro_rules! at_thread {
        (output $variant:ident $(, $field:ident : $value:expr)* $(,)?) => {
            CairnResource::ExecutionOutput {
                owner: crate::OutputOwner::$variant {
                    project: project.clone(),
                    number: 0,
                    exec_seq: 0,
                    node_id: home.session_coordinate(),
                    $($field: $value,)*
                },
            }
        };
        ($variant:ident $(, $field:ident : $value:expr)* $(,)?) => {
            CairnResource::$variant {
                project: project.clone(),
                number: 0,
                exec_seq: 0,
                node_id: home.session_coordinate(),
                $($field: $value,)*
            }
        };
    }

    let segments: Vec<&str> = path.iter().map(String::as_str).collect();
    let nested_task = match segments.as_slice() {
        ["task", _, "task", _, ..] => crate::types::fold_task_path(&segments, 1),
        _ => None,
    };
    let segments: Vec<&str> = match &nested_task {
        Some((task_path, rest)) => ["task", task_path.as_str()]
            .into_iter()
            .chain(segments[*rest..].iter().copied())
            .collect(),
        None => segments,
    };
    let delegated = match segments.as_slice() {
        [] => {
            return Ok(CairnResource::Thread {
                project,
                home,
                path,
            })
        }
        ["queue"] => CairnResource::ThreadQueue { project, home },
        ["threads"] if home.is_child() => {
            return Err(format!(
                "{} is a child thread, and child threads are one level deep: it cannot have child threads of its own. Create the thread under its parent, {}/threads, or as a top-level thread at cairn://p/{project}/threads.",
                crate::build_thread_uri(&project, &home),
                crate::build_thread_uri(
                    &project,
                    &home.parent_home().expect("a child home has a parent")
                ),
            ));
        }
        ["threads"] => CairnResource::ThreadChildren { project, home },

        ["db"] | ["task", _, "db"] => {
            return Ok(CairnResource::ThreadDb { project, home });
        }
        ["db", table] | ["task", _, "db", table] => {
            let table = decode_db_segment("table", table)?;
            if table == RESERVED_TABLE_SEGMENT {
                return Ok(CairnResource::ThreadDbSchema { project, home });
            }
            return Ok(CairnResource::ThreadDbTable {
                project,
                home,
                table,
            });
        }
        ["db", table, pk] | ["task", _, "db", table, pk] => {
            let table = decode_db_segment("table", table)?;
            if table == RESERVED_TABLE_SEGMENT {
                return Err(reserved_table_segment_refusal(&format!(
                    "{}/db",
                    crate::build_thread_uri(&project, &home)
                )));
            }
            return Ok(CairnResource::ThreadDbRow {
                project,
                home,
                table,
                pk: decode_db_segment("primary key", pk)?,
            });
        }
        ["tools"] => return Ok(CairnResource::ThreadTools { project, home }),
        ["tools", tool] => {
            return Ok(CairnResource::ThreadTool {
                project,
                home,
                tool: crate::parse::decode_tool_name(tool)?,
            });
        }
        ["tools", _, _, ..] => return Err("Unknown tool address; use tools/<name>".into()),
        ["services"] | ["task", _, "services"] => {
            return Ok(CairnResource::ThreadServices { project, home });
        }
        ["metrics"] | ["task", _, "metrics"] => {
            return Ok(CairnResource::ThreadMetrics { project, home });
        }
        ["services", service] | ["task", _, "services", service] => {
            return Ok(CairnResource::ThreadService {
                project,
                home,
                service: (*service).to_string(),
            });
        }
        ["services", service, "status"] | ["task", _, "services", service, "status"] => {
            return Ok(CairnResource::ThreadServiceStatus {
                project,
                home,
                service: (*service).to_string(),
            });
        }
        ["services", service, "log"] | ["task", _, "services", service, "log"] => {
            return Ok(CairnResource::ThreadServiceLog {
                project,
                home,
                service: (*service).to_string(),
            });
        }

        ["scratch", rest @ ..] => {
            return Ok(CairnResource::ThreadScratch {
                project,
                home,
                path: crate::scratch::parse_segments(rest)?,
            });
        }
        ["buckets"] => return Ok(CairnResource::ThreadBuckets { project, home }),
        ["buckets", name, rest @ ..] => {
            let (bucket, path) =
                crate::bucket::parse_bucket_segments(name, rest).map_err(|error| {
                    format!(
                        "{} names no bucket path: {error}",
                        crate::build_thread_buckets_uri(&project, &home)
                    )
                })?;
            return Ok(CairnResource::ThreadBucket {
                project,
                home,
                bucket,
                path,
            });
        }

        [segment @ "upstream-sync"] | ["task", _, segment @ "upstream-sync"] => {
            return Err(branchless_refusal(&project, &home, segment));
        }

        [segment @ ("diff" | "changed" | "impact" | "rebase" | "preview")]
        | ["task", _, segment @ ("diff" | "changed" | "impact" | "rebase" | "preview")] => {
            return Err(branchless_refusal(&project, &home, segment))
        }

        ["chat"] => at_thread!(NodeChat),
        ["chat", "raw"] => at_thread!(NodeChatRaw),
        ["chat", "turn", turn] => {
            at_thread!(NodeChatTurn, turn_seq: parse_seq("chat turn", turn)?)
        }
        ["chat", run, event] => at_thread!(
            NodeChatEvent,
            run_seq: parse_seq("chat run", run)?,
            event_seq: parse_seq("chat event", event)?,
        ),
        ["artifact"] => at_thread!(NodeArtifact, name: None),
        [name @ ("tenets" | "arc")] => {
            at_thread!(NodeArtifact, name: Some((*name).to_string()))
        }
        ["symbols"] => at_thread!(NodeSymbols, symbol: None),
        ["symbols", symbol] => at_thread!(NodeSymbols, symbol: Some((*symbol).to_string())),
        ["todos"] => at_thread!(JobTodos, task_name: None),
        ["search"] => at_thread!(JobSearch, task_name: None),
        ["searches"] => at_thread!(NodeSearches, task_name: None),
        ["feed"] => at_thread!(HomeFeed, task_name: None),
        ["relevant"] => at_thread!(NodeRelevant, task_name: None),
        ["tasks"] => at_thread!(NodeTasks, task_name: None),
        ["checks"] => at_thread!(NodeChecks),
        ["checks", "requests"] => at_thread!(NodeCheckRequests),
        ["agent-calls"] => at_thread!(NodeAgentCalls),
        ["batches"] => at_thread!(NodeBatches),
        ["batches", request_id, "items", item, "output"] => at_thread!(
            output NodeBatchItem,
            request_id: (*request_id).to_string(),
            item: crate::parse::parse_item_index(item).ok_or_else(|| format!("Invalid batch item index: {item}"))?,
        ),
        ["batches", request_id] => at_thread!(NodeBatch, request_id: (*request_id).to_string()),
        ["calls"] => at_thread!(NodeCalls),
        ["calls", call, "items", item, "output"] => at_thread!(
            output NodeCallItem,
            call: call_number(call)?,
            item: crate::parse::parse_item_index(item).ok_or_else(|| format!("Invalid call item index: {item}"))?,
        ),
        ["calls", call] => at_thread!(NodeCall, call: call_number(call)?),
        ["writes", write_id] if crate::is_valid_write_id(write_id) => {
            at_thread!(NodeWrite, write_id: (*write_id).to_string())
        }
        ["wakes"] => at_thread!(NodeWakes),
        ["questions"] => return Ok(CairnResource::ThreadQuestions { project, home }),
        ["questions", segment] => {
            return Ok(CairnResource::ThreadQuestion {
                project,
                home,
                segment: (*segment).to_string(),
            })
        }
        ["permissions"] => at_thread!(NodePermissions),
        ["permissions", segment] => at_thread!(NodePermission, segment: (*segment).to_string()),
        ["messages"] => at_thread!(NodeMessages),
        ["progress"] => at_thread!(NodeProgress),
        ["eras"] => at_thread!(NodeEras),
        ["eras", seq] => at_thread!(NodeEra, era_seq: parse_seq("era sequence", seq)?),
        ["pages"] => at_thread!(NodePages),
        ["pages", page] => at_thread!(NodePage, name: (*page).to_string()),
        ["pages", page, "log"] => at_thread!(NodePageLog, name: (*page).to_string()),
        ["terminal", slug, "output"] => at_thread!(
            output NodeTerminal,
            slug: (*slug).to_string(),
        ),
        ["terminal", slug] => at_thread!(NodeTerminal, slug: (*slug).to_string()),
        ["repl", slug] => at_thread!(NodeRepl, slug: (*slug).to_string()),
        ["browser"] => at_thread!(NodeBrowser, slug: DEFAULT_BROWSER_SLUG.to_string()),
        ["browser", slug] => at_thread!(NodeBrowser, slug: (*slug).to_string()),
        ["browser", slug, "network", request_id] => at_thread!(
            NodeBrowserNetworkRequest,
            slug: (*slug).to_string(),
            request_id: (*request_id).to_string(),
        ),
        [segment, ..] if !is_reserved_node_segment(segment) && *segment != "queue" => {
            return Err(one_level_refusal(&project, &home, segment));
        }

        ["task", task] => at_thread!(Task, task_name: (*task).to_string()),
        ["task", task, "todos"] => at_thread!(
            JobTodos,
            task_name: Some((*task).to_string()),
        ),
        ["task", task, "search"] => at_thread!(
            JobSearch,
            task_name: Some((*task).to_string()),
        ),
        ["task", task, "searches"] => at_thread!(
            NodeSearches,
            task_name: Some((*task).to_string()),
        ),
        ["task", task, "feed"] => at_thread!(
            HomeFeed,
            task_name: Some((*task).to_string()),
        ),
        ["task", task, "relevant"] => at_thread!(
            NodeRelevant,
            task_name: Some((*task).to_string()),
        ),
        ["task", task, "tasks"] => at_thread!(
            NodeTasks,
            task_name: Some((*task).to_string()),
        ),
        ["task", task, "messages"] => at_thread!(TaskMessages, task_name: (*task).to_string()),
        ["task", task, "checks"] => at_thread!(TaskChecks, task_name: (*task).to_string()),
        ["task", task, "checks", "requests"] => {
            at_thread!(TaskCheckRequests, task_name: (*task).to_string())
        }
        ["task", task, "batches"] => at_thread!(TaskBatches, task_name: (*task).to_string()),
        ["task", task, "batches", request_id, "items", item, "output"] => at_thread!(
            output TaskBatchItem,
            task_name: (*task).to_string(),
            request_id: (*request_id).to_string(),
            item: crate::parse::parse_item_index(item).ok_or_else(|| format!("Invalid batch item index: {item}"))?,
        ),
        ["task", task, "batches", request_id] => at_thread!(
            TaskBatch,
            task_name: (*task).to_string(),
            request_id: (*request_id).to_string(),
        ),
        ["task", task, "calls"] => at_thread!(TaskCalls, task_name: (*task).to_string()),
        ["task", task, "calls", call, "items", item, "output"] => at_thread!(
            output TaskCallItem,
            task_name: (*task).to_string(),
            call: call_number(call)?,
            item: crate::parse::parse_item_index(item).ok_or_else(|| format!("Invalid call item index: {item}"))?,
        ),
        ["task", task, "calls", call] => at_thread!(
            TaskCall,
            task_name: (*task).to_string(),
            call: call_number(call)?,
        ),
        ["task", task, "writes", write_id] if crate::is_valid_write_id(write_id) => at_thread!(
            TaskWrite,
            task_name: (*task).to_string(),
            write_id: (*write_id).to_string(),
        ),
        ["task", task, "artifact"] => at_thread!(
            TaskArtifact,
            task_name: (*task).to_string(),
            name: None,
        ),
        ["task", task, "permissions"] => {
            at_thread!(TaskPermissions, task_name: (*task).to_string())
        }
        ["task", task, "permissions", segment] => at_thread!(
            TaskPermission,
            task_name: (*task).to_string(),
            segment: (*segment).to_string(),
        ),
        ["task", task, "questions"] => at_thread!(TaskQuestions, task_name: (*task).to_string()),
        ["task", task, "questions", segment] => at_thread!(
            TaskQuestion,
            task_name: (*task).to_string(),
            segment: (*segment).to_string(),
        ),
        ["task", task, "chat"] => at_thread!(TaskChat, task_name: (*task).to_string()),
        ["task", task, "chat", "raw"] => at_thread!(TaskChatRaw, task_name: (*task).to_string()),
        ["task", task, "chat", "turn", turn] => at_thread!(
            TaskChatTurn,
            task_name: (*task).to_string(),
            turn_seq: parse_seq("task chat turn", turn)?,
        ),
        ["task", task, "chat", run, event] => at_thread!(
            TaskChatEvent,
            task_name: (*task).to_string(),
            run_seq: parse_seq("task chat run", run)?,
            event_seq: parse_seq("task chat event", event)?,
        ),
        ["task", task, "terminal", slug, "output"] => at_thread!(
            output TaskTerminal,
            task_name: (*task).to_string(),
            slug: (*slug).to_string(),
        ),
        ["task", task, "terminal", slug] => at_thread!(
            TaskTerminal,
            task_name: (*task).to_string(),
            slug: (*slug).to_string(),
        ),
        ["task", task, "browser"] => at_thread!(
            TaskBrowser,
            task_name: (*task).to_string(),
            slug: DEFAULT_BROWSER_SLUG.to_string(),
        ),
        ["task", task, "browser", slug] => at_thread!(
            TaskBrowser,
            task_name: (*task).to_string(),
            slug: (*slug).to_string(),
        ),
        ["task", task, "browser", slug, "network", request_id] => at_thread!(
            TaskBrowserNetworkRequest,
            task_name: (*task).to_string(),
            slug: (*slug).to_string(),
            request_id: (*request_id).to_string(),
        ),
        ["task", task, segment, rest @ ..] if crate::TASK_ABSENT_SEGMENTS.contains(segment) => {
            let owner = crate::build_thread_uri(&project, &home);
            let task_uri = format!("{owner}/task/{task}");
            let rest: String = rest.iter().map(|part| format!("/{part}")).collect();
            return Err(
                crate::task_absent_refusal(&owner, &task_uri, segment, &rest)
                    .expect("every TASK_ABSENT_SEGMENTS entry has a refusal"),
            );
        }
        ["task", task, artifact] if !is_reserved_node_segment(artifact) => at_thread!(
            TaskArtifact,
            task_name: (*task).to_string(),
            name: Some((*artifact).to_string()),
        ),

        ["terminal" | "batches" | "calls", _, _, ..]
        | ["task", _, "terminal" | "batches" | "calls", _, _, ..] => {
            return Err("Unknown terminal, batch or call resource".to_string());
        }
        _ => {
            return Ok(CairnResource::Thread {
                project,
                home,
                path,
            })
        }
    };
    Ok(delegated)
}

#[cfg(test)]
mod tests;
