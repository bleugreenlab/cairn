use super::types::{McpRoute, RunSpec};
use cairn_common::executor_protocol::{executor_names_match, ExecutorSelector};
use cairn_common::wire_vocabulary::canonical_arch;
use cairn_config::fleet::MachineServiceKey;
use cairn_core::config::machine_services::MachineCandidate;
use cairn_fleet::project_services::machine::{InstanceState, MachineServiceInstance};
use std::collections::BTreeMap;

pub(crate) fn serves(instance: &MachineServiceInstance) -> bool {
    instance.serves_mcp
        && matches!(
            instance.state,
            InstanceState::Ready | InstanceState::Degraded { .. }
        )
}

pub(crate) fn takes_named_call(instance: &MachineServiceInstance) -> bool {
    serves(instance)
        || (instance.serves_mcp
            && matches!(instance.state, InstanceState::WaitingForOperator { .. }))
}

fn waiting_note<'a>(
    server: &str,
    instances: impl IntoIterator<Item = &'a MachineServiceInstance>,
) -> String {
    let waiting: Vec<&str> = instances
        .into_iter()
        .filter(|instance| takes_named_call(instance) && !serves(instance))
        .map(|instance| instance.machine.as_str())
        .collect();
    match waiting.first() {
        None => String::new(),
        Some(first) => format!(
            " A machine waiting for its operator still takes a call that names it, for example \
             to ask for the grant it waits on: {}.",
            example(server, "permit", first)
        ),
    }
}

fn os_of_target(target: &str) -> Option<&'static str> {
    if target.contains("apple-darwin") {
        Some("macos")
    } else if target.contains("windows") {
        Some("windows")
    } else if target.contains("linux") {
        Some("linux")
    } else {
        None
    }
}

pub(crate) fn machine_os(machine: &str, machines: &[MachineCandidate]) -> Option<&'static str> {
    machines
        .iter()
        .find(|candidate| executor_names_match(&candidate.name, machine))
        .and_then(|candidate| candidate.target.as_deref())
        .and_then(os_of_target)
}

fn machine_admits(
    machine: &str,
    machines: &[MachineCandidate],
    selector: &ExecutorSelector,
) -> bool {
    let target = machines
        .iter()
        .find(|candidate| executor_names_match(&candidate.name, machine))
        .and_then(|candidate| candidate.target.as_deref());
    target.is_some_and(|target| {
        let arch = target.split('-').next().and_then(canonical_arch);
        os_of_target(target)
            .is_some_and(|os| selector.admits_platform(os, arch.unwrap_or_default()))
    })
}

fn describe(instance: &MachineServiceInstance, machines: &[MachineCandidate]) -> String {
    match machine_os(&instance.machine, machines) {
        Some(os) => format!("{} ({os}, {})", instance.machine, instance.state.sentence()),
        None => format!("{} ({})", instance.machine, instance.state.sentence()),
    }
}

fn listing<'a>(
    instances: impl IntoIterator<Item = &'a MachineServiceInstance>,
    machines: &[MachineCandidate],
) -> String {
    instances
        .into_iter()
        .map(|instance| describe(instance, machines))
        .collect::<Vec<_>>()
        .join(", ")
}

fn example(server: &str, tool: &str, machine: &str) -> String {
    format!(
        "run({{executor:{{name:\"{machine}\"}}, commands:[{{target:\"cairn://mcp/{server}/{tool}\", payload:{{args_json:{{}}}}}}]}})"
    )
}

fn placement_only_key(selector: &ExecutorSelector) -> Option<&'static str> {
    if !selector.required_toolchains.is_empty() {
        Some("requiredToolchains")
    } else if selector.requires_macos_nested_sandbox_write {
        Some("requiresMacosNestedSandboxWrite")
    } else if selector.containment.is_some() {
        Some("containment")
    } else if !selector.page_call_programs.is_empty() {
        Some("pageCallPrograms")
    } else {
        None
    }
}

pub(crate) fn route<'a>(
    server: &str,
    tool: &str,
    key: &MachineServiceKey,
    instances: &'a [MachineServiceInstance],
    machines: &[MachineCandidate],
    selector: Option<&ExecutorSelector>,
) -> Result<&'a MachineServiceInstance, String> {
    let selector = selector.filter(|selector| !selector.is_empty());
    if let Some(selector) = selector {
        if let Some(key_name) = placement_only_key(selector) {
            return Err(format!(
                "`executor.{key_name}` places tree-bound work and does not choose which machine \
                 serves `{server}`; a machine-service call takes `executor:{{name}}` or \
                 `executor:{{os}}`, optionally with `arch`."
            ));
        }
        if selector.name.is_some() && selector.os.is_some() {
            return Err(
                "an executor selector states name or os, never both: naming a machine already \
                 settles its platform"
                    .to_string(),
            );
        }
        selector.validate_platform()?;
    }
    if instances.is_empty() {
        return Err(format!(
            "`{server}` is not installed on any machine. The operator selects it per machine \
             from Library › Browse (`cairn://packs/{pack}`).",
            pack = key.pack
        ));
    }

    let chosen = match (
        selector.and_then(|selector| selector.name.as_deref()),
        selector.and_then(|selector| Some((selector, selector.platform_label()?))),
    ) {
        (Some(name), _) => {
            let Some(named) = instances
                .iter()
                .find(|instance| executor_names_match(&instance.machine, name))
            else {
                let serving: Vec<&MachineServiceInstance> = instances
                    .iter()
                    .filter(|instance| serves(instance))
                    .collect();
                let on = if serving.is_empty() {
                    format!(
                        "no machine serves it now; it is selected on {}",
                        listing(instances, machines)
                    )
                } else {
                    format!("it serves on {}", listing(serving, machines))
                };
                return Err(format!("`{server}` is not served by `{name}`; {on}."));
            };
            if !takes_named_call(named) {
                return Err(format!(
                    "{} on `{}` is {}.",
                    named.key,
                    named.machine,
                    named.state.sentence()
                ));
            }
            named
        }
        (None, platform) => {
            let candidates: Vec<&MachineServiceInstance> = match &platform {
                Some((selector, _)) => instances
                    .iter()
                    .filter(|instance| machine_admits(&instance.machine, machines, selector))
                    .collect(),
                None => instances.iter().collect(),
            };
            let os = platform.map(|(_, label)| label);
            let serving: Vec<&MachineServiceInstance> = candidates
                .iter()
                .copied()
                .filter(|instance| serves(instance))
                .collect();
            match (serving.as_slice(), &os) {
                ([only], _) => *only,
                ([], Some(os)) if candidates.is_empty() => {
                    return Err(format!(
                        "`{server}` is selected on no {os} machine; it is selected on {}.",
                        listing(instances, machines)
                    ))
                }
                ([], Some(os)) => {
                    return Err(format!(
                        "`{server}` is served by no {os} machine now: {}.{}",
                        listing(candidates.iter().copied(), machines),
                        waiting_note(server, candidates.iter().copied())
                    ))
                }
                ([], None) => {
                    return Err(format!(
                        "`{server}` is served by no machine now: {}.{}",
                        listing(instances, machines),
                        waiting_note(server, instances)
                    ))
                }
                ([first, ..], _) => {
                    let narrowed = os.as_ref().map(|os| format!(" {os}")).unwrap_or_default();
                    let mut refusal = format!(
                        "`{server}` is served by several{narrowed} machines, and a call drives \
                         exactly one: {}. Name one with the batch's `executor`, for example \
                         {}. A node's placement default does not choose this.",
                        listing(serving.iter().copied(), machines),
                        example(server, tool, &first.machine)
                    );
                    let idle: Vec<&MachineServiceInstance> = instances
                        .iter()
                        .filter(|instance| !serves(instance))
                        .collect();
                    if !idle.is_empty() {
                        refusal.push_str(&format!(
                            " Selected but not serving: {}.",
                            listing(idle, machines)
                        ));
                    }
                    return Err(refusal);
                }
            }
        }
    };

    if !chosen.catalog.is_empty() && !chosen.catalog.iter().any(|item| item.name == tool) {
        let mut tools: Vec<&str> = chosen
            .catalog
            .iter()
            .map(|item| item.name.as_str())
            .collect();
        tools.sort_unstable();
        return Err(format!(
            "`{}` does not advertise `{tool}` for `{server}`; its tools are: {}. Read \
             cairn://mcp/{server} for each machine's catalog.",
            chosen.machine,
            tools.join(", ")
        ));
    }
    Ok(chosen)
}

pub(crate) fn route_batch(
    resolved: &mut [(String, Result<RunSpec, String>)],
    selector: Option<&ExecutorSelector>,
    instances_for: impl Fn(&MachineServiceKey) -> Vec<MachineServiceInstance>,
    machines: &[MachineCandidate],
) -> Result<(), String> {
    let mut sets: BTreeMap<MachineServiceKey, Vec<MachineServiceInstance>> = BTreeMap::new();
    let mut refusals = Vec::new();
    for (index, (header, spec)) in resolved.iter_mut().enumerate() {
        let Ok(RunSpec::McpCall(call)) = spec else {
            continue;
        };
        let McpRoute::MachineService { key, machine } = &mut call.route else {
            continue;
        };
        let instances = sets
            .entry(key.clone())
            .or_insert_with(|| instances_for(key));
        match route(&call.server, &call.tool, key, instances, machines, selector) {
            Ok(chosen) => {
                *header = format!("{header} on {}", chosen.machine);
                *machine = Some(chosen.machine.clone());
            }
            Err(refusal) => refusals.push(format!("commands[{index}] ({header}): {refusal}")),
        }
    }
    if refusals.is_empty() {
        Ok(())
    } else {
        Err(refusals.join("\n"))
    }
}

pub(crate) fn host_selector_refusal(
    resolved: &[(String, Result<RunSpec, String>)],
) -> Option<String> {
    let offending: Vec<String> = resolved
        .iter()
        .enumerate()
        .filter(|(_, (_, spec))| match spec {
            Ok(RunSpec::McpCall(call)) => !matches!(call.route, McpRoute::MachineService { .. }),
            Ok(_) => true,
            Err(_) => false,
        })
        .map(|(index, (header, _))| format!("commands[{index}] ({header})"))
        .collect();
    (!offending.is_empty()).then(|| {
        format!(
            "The executor option places tree-bound shell or script batches, and chooses which \
             machine serves a machine-service MCP call such as `cairn://mcp/axon/<tool>`. These \
             items take no machine from it: {}. Split them into a run call without executor. A \
             stdio MCP server's machine is set by `executor` in that server's own configuration.",
            offending.join(", ")
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::runs::batches::types::McpCallSpec;
    use cairn_fleet::project_services::machine::McpToolDef;

    fn key() -> MachineServiceKey {
        "axon/axon".parse().unwrap()
    }

    fn tool(name: &str) -> McpToolDef {
        McpToolDef {
            name: name.into(),
            description: None,
            input_schema: serde_json::json!({}),
        }
    }

    fn instance(machine: &str, state: InstanceState, tools: &[&str]) -> MachineServiceInstance {
        MachineServiceInstance {
            key: key(),
            machine: machine.into(),
            state,
            provenance: "installed 0.3.6 (pack)".into(),
            installed_version: Some("0.3.6".into()),
            override_command: None,
            set_by: None,
            catalog: tools.iter().map(|name| tool(name)).collect(),
            probed_at_ms: None,
            serves_mcp: true,
            facade: None,
            fleet: false,
            launch: None,
        }
    }

    fn waiting() -> InstanceState {
        InstanceState::WaitingForOperator {
            reason: "accessibility-permission-denied".into(),
        }
    }

    fn machines() -> Vec<MachineCandidate> {
        [
            ("local", "aarch64-apple-darwin"),
            ("bgsrv-mac", "aarch64-apple-darwin"),
            ("bglab-ub", "x86_64-unknown-linux-gnu"),
        ]
        .into_iter()
        .map(|(name, target)| MachineCandidate {
            name: name.into(),
            target: Some(target.into()),
            attached: true,
        })
        .collect()
    }

    fn named(name: &str) -> ExecutorSelector {
        ExecutorSelector {
            name: Some(name.into()),
            ..ExecutorSelector::default()
        }
    }

    fn on_os(os: &str) -> ExecutorSelector {
        ExecutorSelector {
            os: Some(os.into()),
            ..ExecutorSelector::default()
        }
    }

    #[test]
    fn an_architecture_chooses_the_machine_whose_target_has_it() {
        let instances = [
            instance("bgsrv-mac", InstanceState::Ready, &["look"]),
            instance("bglab-ub", InstanceState::Ready, &["look"]),
        ];
        let on = |os: Option<&str>, arch: &str| ExecutorSelector {
            os: os.map(str::to_string),
            arch: Some(arch.into()),
            ..ExecutorSelector::default()
        };
        assert_eq!(
            routed(&instances, Some(&on(None, "x86_64"))),
            Ok("bglab-ub")
        );
        assert_eq!(
            routed(&instances, Some(&on(None, "aarch64"))),
            Ok("bgsrv-mac")
        );
        let refusal = routed(&instances, Some(&on(Some("linux"), "aarch64"))).unwrap_err();
        assert!(refusal.contains("no linux/aarch64 machine"), "{refusal}");
        let both = ExecutorSelector {
            arch: Some("x86_64".into()),
            ..named("bglab-ub")
        };
        assert!(routed(&instances, Some(&both))
            .unwrap_err()
            .contains("name or arch"));
    }

    fn routed<'a>(
        instances: &'a [MachineServiceInstance],
        selector: Option<&ExecutorSelector>,
    ) -> Result<&'a str, String> {
        route("axon", "look", &key(), instances, &machines(), selector)
            .map(|instance| instance.machine.as_str())
    }

    #[test]
    fn one_serving_machine_takes_a_call_with_no_selector() {
        let instances = [
            instance("local", InstanceState::Ready, &["look"]),
            instance("bgsrv-mac", waiting(), &[]),
        ];
        assert_eq!(routed(&instances, None), Ok("local"));
        let degraded = [instance(
            "local",
            InstanceState::Degraded {
                reason: "probe timed out".into(),
            },
            &[],
        )];
        assert_eq!(routed(&degraded, None), Ok("local"));
    }

    #[test]
    fn several_serving_machines_and_no_selector_are_refused_naming_each() {
        let instances = [
            instance("local", InstanceState::Ready, &["look"]),
            instance("bgsrv-mac", InstanceState::Ready, &["look"]),
            instance("bglab-ub", waiting(), &[]),
        ];
        routed(&instances, None).unwrap_err();
    }

    #[test]
    fn no_serving_machine_names_each_machine_with_its_state() {
        let instances = [
            instance("local", waiting(), &[]),
            instance("bgsrv-mac", InstanceState::Starting, &[]),
        ];
        routed(&instances, None).unwrap_err();
    }

    #[test]
    fn a_name_that_does_not_serve_is_refused_naming_the_machines_that_do() {
        let instances = [
            instance("local", InstanceState::Ready, &["look"]),
            instance("bgsrv-mac", waiting(), &[]),
        ];
        routed(&instances, Some(&named("bglab-ub"))).unwrap_err();
        assert_eq!(
            routed(&instances, Some(&named("BGSRV-Mac"))),
            Ok("bgsrv-mac")
        );
        let starting = [instance("bgsrv-mac", InstanceState::Starting, &[])];
        assert_eq!(
            routed(&starting, Some(&named("bgsrv-mac"))).unwrap_err(),
            "axon/axon on `bgsrv-mac` is starting."
        );
        assert_eq!(
            routed(&instances, Some(&named("local"))),
            Ok("local"),
            "a named serving machine is taken"
        );
    }

    #[test]
    fn an_os_selector_narrows_then_takes_one_or_refuses() {
        let instances = [
            instance("local", InstanceState::Ready, &["look"]),
            instance("bgsrv-mac", InstanceState::Ready, &["look"]),
            instance("bglab-ub", InstanceState::Ready, &["look"]),
        ];
        assert_eq!(routed(&instances, Some(&on_os("Linux"))), Ok("bglab-ub"));
        routed(&instances, Some(&on_os("macos"))).unwrap_err();
        routed(&instances, Some(&on_os("windows"))).unwrap_err();
    }

    #[test]
    fn a_placement_only_key_is_refused_by_name() {
        let instances = [instance("local", InstanceState::Ready, &["look"])];
        let selector = ExecutorSelector {
            required_toolchains: vec!["bun".into()],
            ..ExecutorSelector::default()
        };
        routed(&instances, Some(&selector)).unwrap_err();
    }

    #[test]
    fn only_a_catalog_that_came_back_refutes_a_tool() {
        let listed = [instance("local", InstanceState::Ready, &["click", "look"])];
        route("axon", "permit", &key(), &listed, &machines(), None).unwrap_err();
        let unprobed = [instance("local", InstanceState::Ready, &[])];
        assert!(route("axon", "permit", &key(), &unprobed, &machines(), None).is_ok());
    }

    fn axon_item(tool: &str) -> (String, Result<RunSpec, String>) {
        (
            format!("cairn://mcp/axon/{tool}"),
            Ok(RunSpec::McpCall(Box::new(McpCallSpec {
                server: "axon".into(),
                tool: tool.into(),
                args: serde_json::json!({}),
                timeout: None,
                background: None,
                route: McpRoute::MachineService {
                    key: key(),
                    machine: None,
                },
            }))),
        )
    }

    fn routed_machine(item: &(String, Result<RunSpec, String>)) -> Option<&str> {
        match &item.1 {
            Ok(RunSpec::McpCall(call)) => match &call.route {
                McpRoute::MachineService { machine, .. } => machine.as_deref(),
                McpRoute::Gateway { .. } => None,
            },
            _ => None,
        }
    }

    #[test]
    fn a_batch_refusal_names_every_item_that_could_not_be_routed() {
        let reads = std::cell::Cell::new(0);
        let instances_for = |_: &MachineServiceKey| {
            reads.set(reads.get() + 1);
            vec![
                instance("local", InstanceState::Ready, &["look", "click"]),
                instance("bgsrv-mac", InstanceState::Ready, &["look", "click"]),
            ]
        };
        let mut batch = vec![
            axon_item("look"),
            ("echo".into(), Err("bad item".into())),
            axon_item("click"),
        ];
        route_batch(&mut batch, None, instances_for, &machines()).unwrap_err();
        assert_eq!(routed_machine(&batch[0]), None, "nothing was routed");
    }

    #[test]
    fn a_routed_batch_sets_each_items_machine_and_names_it_in_the_header() {
        let instances_for = |_: &MachineServiceKey| {
            vec![
                instance("local", InstanceState::Ready, &[]),
                instance("bgsrv-mac", InstanceState::Ready, &[]),
            ]
        };
        let mut batch = vec![axon_item("look"), axon_item("click")];
        route_batch(
            &mut batch,
            Some(&named("bgsrv-mac")),
            instances_for,
            &machines(),
        )
        .unwrap();
        for item in &batch {
            assert_eq!(routed_machine(item), Some("bgsrv-mac"));
        }
    }

    #[test]
    fn the_selector_on_a_host_batch_is_refused_naming_each_item_it_cannot_place() {
        let gateway = (
            "cairn://mcp/github/search".to_string(),
            Ok(RunSpec::McpCall(Box::new(McpCallSpec {
                server: "github".into(),
                tool: "search".into(),
                args: serde_json::json!({}),
                timeout: None,
                background: None,
                route: McpRoute::Gateway {
                    credential_key: "github".into(),
                    config: Box::new(serde_json::from_value(serde_json::json!({})).unwrap()),
                },
            }))),
        );
        assert_eq!(host_selector_refusal(&[axon_item("look")]), None);
        host_selector_refusal(&[axon_item("look"), gateway]).unwrap();
    }
}
