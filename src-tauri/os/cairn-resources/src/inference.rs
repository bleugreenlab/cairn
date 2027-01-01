use cairn_fleet::models::records::VerificationRow;
use cairn_fleet::models::settings::LoadRow;
use std::fmt::Write as _;

use cairn_common::query::QueryParam;
use cairn_inference::{Engine, InferenceProfile, MachineName, MemoryPerMachine, Requirements};
use cairn_inference_host::inference_wording::{duration, startup_phrase};

use cairn_core_base::resource_support::query::find_query_value;
use cairn_fleet::models::requests::RequestState;
use cairn_fleet::models::store::ANSWERED_KEPT_MS;
use cairn_fleet::models::{ModelsView, PoolView, ResidentView};
use cairn_inference::control::{gib, Phase as DeploymentPhase};
use cairn_inference::{unknown_address, Addresses, Deployment, DeploymentId};
use cairn_inference_host::inference_view::InferenceView;

const INDEX: &[(&str, &str)] = &[
    (
        "cairn://inference/profiles",
        "how each model is run: weights, engine, served name, and what the hardware must provide",
    ),
    (
        "cairn://inference/deployments",
        "profiles placed on named machines, with the API base and health URL derived from the head's address",
    ),
    (
        "cairn://inference/pools",
        "the pools placement detects from the executors' links, the models resident on each, its warm model, idle window and pins; patch it to set them",
    ),
    (
        "cairn://inference/requests",
        "placement's model requests: append a model to ask for it, and read what each request waits on",
    ),
];

fn when_ms(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|at| at.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| ms.to_string())
}

fn age(seconds: i64) -> String {
    let seconds = seconds.max(0);
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3_600 {
        format!("{}m", seconds / 60)
    } else if seconds < 86_400 {
        format!("{}h", seconds / 3_600)
    } else {
        format!("{}d", seconds / 86_400)
    }
}

fn age_since(view: &InferenceView, ms: i64) -> String {
    age((view.now_ms - ms) / 1_000)
}

fn head_lines(out: &mut String, view: &InferenceView, deployment: &Deployment) {
    match Addresses::new(&view.inventory, &view.network).from_orch(&deployment.head) {
        Some(head) => {
            let _ = writeln!(out, "- head address: {head}");
            let _ = writeln!(out, "- API base: {}", deployment.api_base(&head.address));
            let _ = writeln!(out, "- health: {}", deployment.health_url(&head.address));
        }
        None => {
            let _ = writeln!(
                out,
                "- API base and health: unknown, so Cairn cannot start or probe it (port {}, API path {}, health path {}): the head {}",
                deployment.api_port,
                deployment.api_path,
                deployment.health_path,
                unknown_address(&deployment.head)
            );
        }
    }
}

fn enrolment(view: &InferenceView, machine: &MachineName) -> &'static str {
    match view.executors.get(machine.as_str()) {
        Some(true) => "enrolled executor (attached)",
        Some(false) => "enrolled executor (not attached)",
        None => "not enrolled",
    }
}

fn retired_lines(view: &InferenceView) -> String {
    let mut out = String::new();
    let foreign = view.inventory.foreign_records();
    if !foreign.is_empty() {
        let _ = writeln!(
            out,
            "- {} records are still mirrored from bginf and read-only ({}); adopt them as Cairn's own, keeping their ids: `write({{changes:[{{target:\"cairn://inference\",mode:\"patch\",payload:{{adopt:\"bginf\"}}}}]}})`",
            foreign.len(),
            foreign.join(", ")
        );
    }
    if view.retired_link_setting {
        out.push_str("- settings.yaml still names the retired bginf link (`inference.bginf`), which nothing reads; writing the `inference` section of cairn://settings drops it\n");
    }
    out
}

fn reject_params(uri: &str, params: &[QueryParam], allowed: &[&str]) -> Option<String> {
    let unknown = params.iter().find(|p| !allowed.contains(&p.key.as_str()))?;
    Some(if allowed.is_empty() {
        format!("{uri} takes no query parameters (got '{}').", unknown.key)
    } else {
        format!(
            "Unsupported query parameter '{}' for {uri}; it reads {}.",
            unknown.key,
            allowed.join(", ")
        )
    })
}

pub(crate) fn render_index(view: &InferenceView, params: &[QueryParam]) -> Result<String, String> {
    const URI: &str = "cairn://inference";
    if let Some(error) = reject_params(URI, params, &["format"]) {
        return Err(error);
    }
    match find_query_value(params, "format") {
        None => {}
        Some("yaml") => return Ok(view.inventory.to_yaml()),
        Some(other) => {
            return Err(format!(
                "Unknown format='{other}' for {URI}; expected yaml."
            ))
        }
    }
    let mut out = String::from(
        "# cairn-inference\n\nHow each local model is run and where. Profiles say how a model is run, deployments place a profile on named machines, and machines say where each answers. Every record is Cairn's own and the operator writes it here: replace this resource with a whole inventory (the document `?format=yaml` reads), or patch it to add, replace or remove records; a write is validated as a whole and refused naming every problem. Which model runs is placement's: it detects pools of machines joined by a fast link, holds a running model as a resident on one, loads a model a request asks for, evicts an idle one when other work is refused its room, and places a pool's warm model when the pool is idle. One deployment's page (`cairn://inference/deployments/<id>`) starts or stops it by hand. Cairn powers nothing.\n\n",
    );
    out.push_str(&retired_lines(view));
    let _ = writeln!(
        out,
        "- records: {} profiles, {} deployments, {} machines\n",
        view.inventory.profiles.len(),
        view.inventory.deployments.len(),
        view.inventory.machines.len()
    );
    for (uri, what) in INDEX {
        let _ = writeln!(out, "- `{uri}` — {what}");
    }
    Ok(out)
}

fn requirements_lines(out: &mut String, requirements: &Requirements) {
    out.push_str("- requirements:\n");
    let _ = writeln!(out, "  - machines: {}", requirements.machines);
    let accelerator = requirements.accelerator.map_or("unknown".to_string(), |a| {
        format!("{:?} on {:?}", a.family, a.runtime).to_lowercase()
    });
    let _ = writeln!(out, "  - accelerator: {accelerator}");
    let interconnect = requirements
        .interconnect
        .map_or("unknown".to_string(), |i| format!("{i:?}").to_lowercase());
    let _ = writeln!(out, "  - interconnect: {interconnect}");
    let gib = |bytes: u64| format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64);
    let memory = match requirements.memory {
        None => "unknown".to_string(),
        Some(MemoryPerMachine::Unified { system }) => {
            format!("unified, {} of system RAM", gib(system.0))
        }
        Some(MemoryPerMachine::Discrete { vram, host }) => {
            format!(
                "discrete, {} of VRAM and {} of host RAM",
                gib(vram.0),
                gib(host.0)
            )
        }
    };
    let _ = writeln!(out, "  - memory per machine: {memory}");
}

fn source_label(source: cairn_inference::RecordSource) -> &'static str {
    match source {
        cairn_inference::RecordSource::Bginf => {
            "bginf (mirrored before bginf retired; read-only until adopted)"
        }
        cairn_inference::RecordSource::Cairn => "cairn",
    }
}

fn fenced(out: &mut String, label: &str, text: &str) {
    let _ = writeln!(out, "  - {label}:\n\n    ```sh");
    for line in text.lines() {
        let _ = writeln!(out, "    {line}");
    }
    out.push_str("    ```\n\n");
}

fn native_lines(out: &mut String, native: &cairn_inference::Native) {
    let artifact = &native.artifact;
    let _ = writeln!(out, "  - server: {}", native.server.as_str());
    let _ = writeln!(
        out,
        "  - artifact: {} (version {}, sha256 {})",
        artifact.url, artifact.version, artifact.sha256
    );
    let _ = match &artifact.packaging {
        cairn_inference::Packaging::Archive => writeln!(out, "  - packaging: a .tar.gz unpacked whole"),
        cairn_inference::Packaging::Wheel {
            python,
            resolved_before,
        } => writeln!(
            out,
            "  - packaging: a wheel installed by uv on Python {python}, its dependencies as published before {resolved_before}"
        ),
    };
    let _ = writeln!(out, "  - program: {}", native.program);
    if !native.args.is_empty() {
        let _ = writeln!(out, "  - args: {}", native.args.join(" "));
    }
    for (key, value) in &native.env {
        let _ = writeln!(out, "  - env {key}={value}");
    }
}

fn container_lines(out: &mut String, container: &cairn_inference::Container) {
    let _ = writeln!(out, "  - image: {}", container.image);
    let _ = writeln!(out, "  - server: {}", container.server.as_str());
    if let Some(entrypoint) = &container.entrypoint {
        let _ = writeln!(out, "  - entrypoint: {entrypoint:?}");
    }
    if !container.args.is_empty() {
        let _ = writeln!(out, "  - args: {}", container.args.join(" "));
    }
    for (key, value) in &container.env {
        let _ = writeln!(out, "  - env {key}={value}");
    }
    for (rank, env) in container.ranks.iter().enumerate() {
        let pairs: Vec<String> = env.iter().map(|(k, v)| format!("{k}={v}")).collect();
        let _ = writeln!(
            out,
            "  - rank {rank} env: {}",
            if pairs.is_empty() {
                "none".to_string()
            } else {
                pairs.join(" ")
            }
        );
    }
    for mount in &container.mounts {
        let from = match &mount.from {
            cairn_inference::MountSource::HfCache => {
                "the pinned repositories' directories of the Hugging Face cache".to_string()
            }
            cairn_inference::MountSource::Source { path } => format!("source {path}"),
        };
        let _ = writeln!(
            out,
            "  - mount: {from} at {}{}",
            mount.to,
            if mount.read_only { " (read-only)" } else { "" }
        );
    }
    let host = &container.host;
    let mut flags = Vec::new();
    if host.gpus {
        flags.push("gpus".to_string());
    }
    if host.ipc_host {
        flags.push("host ipc".to_string());
    }
    if host.network_host {
        flags.push("host network".to_string());
    }
    if let Some(size) = &host.shm_size {
        flags.push(format!("shm {size}"));
    }
    flags.extend(host.devices.iter().map(|d| format!("device {d}")));
    if !flags.is_empty() {
        let _ = writeln!(out, "  - host: {}", flags.join(", "));
    }
    if let Some(files) = &container.files {
        let _ = writeln!(out, "  - source files: {} at {}", files.url, files.commit);
    }
}

fn origin_line(out: &mut String, origin: &cairn_inference::ProfileOrigin) {
    match origin {
        cairn_inference::ProfileOrigin::Authored => out.push_str("- origin: authored\n"),
        cairn_inference::ProfileOrigin::Imported {
            url,
            commit,
            compose,
            service,
        } => {
            let _ = writeln!(
                out,
                "- origin: imported from {url} at {commit}, service {service} of {compose}"
            );
        }
        cairn_inference::ProfileOrigin::Generated {
            run,
            model_revision,
            starting_template,
            sources,
            answers,
        } => {
            let _ = writeln!(
                out,
                "- origin: generated {}for the model at {model_revision}{}",
                match run {
                    Some(run) => format!("by {run} "),
                    None => String::new(),
                },
                starting_template
                    .as_deref()
                    .map(|template| format!(", starting from template {template}"))
                    .unwrap_or_default()
            );
            for source in sources {
                let _ = writeln!(out, "  - cited: {} ({})", source.url, source.title);
            }
            for answer in answers {
                let _ = writeln!(
                    out,
                    "  - the operator answered {}: {}",
                    answer.question, answer.answer
                );
            }
        }
    }
}

fn pinned_lines(
    out: &mut String,
    whose: &str,
    weights: &[cairn_inference::WeightFile],
    config_files: &[cairn_inference::ConfigFile],
) {
    if weights.is_empty() {
        let _ = writeln!(out, "- {whose}weights: none pinned");
    } else {
        let _ = writeln!(out, "- {whose}weights:");
        for weight in weights {
            let _ = writeln!(
                out,
                "  - {}@{} {} (sha256 {})",
                weight.repo, weight.revision, weight.path, weight.sha256
            );
        }
    }
    if !config_files.is_empty() {
        let _ = writeln!(out, "- {whose}config files:");
        for file in config_files {
            let pin = match (&file.sha256, &file.git_blob) {
                (Some(sha256), _) => format!("sha256 {sha256}"),
                (None, Some(blob)) => format!("git blob {blob}"),
                (None, None) => "unpinned".into(),
            };
            let _ = writeln!(
                out,
                "  - {}@{} {} ({pin})",
                file.repo, file.revision, file.path
            );
        }
    }
}

fn draft_lines(out: &mut String, draft: &cairn_inference::DraftModel) {
    pinned_lines(out, "draft model ", &draft.weights, &draft.config_files);
    let tokens = |set: Option<u32>| {
        set.map_or("the checkpoint's".to_string(), |tokens| {
            format!("{tokens} tokens")
        })
    };
    let _ = writeln!(
        out,
        "- DFlash: quantize the draft at load {}, block size {}, verify mode {}, draft window {}",
        match draft.draft_quant_enabled {
            Some(true) => "yes",
            Some(false) => "no",
            None => "yes (oMLX's default)",
        },
        tokens(draft.block_size),
        draft
            .verify_mode
            .map_or("adaptive (oMLX's default)", |mode| mode.as_str()),
        tokens(draft.draft_window_size)
    );
}

fn profile_section(out: &mut String, view: &InferenceView, profile: &InferenceProfile) {
    let _ = writeln!(out, "## {}\n", profile.id);
    let _ = writeln!(out, "- source: {}", source_label(profile.source));
    let _ = writeln!(out, "- model: {}", profile.model.name);
    pinned_lines(out, "", &profile.model.weights, &profile.model.config_files);
    if let Some(draft) = &profile.model.draft {
        draft_lines(out, draft);
    }
    let _ = writeln!(
        out,
        "- quantization: {}",
        profile.quantization.as_deref().unwrap_or("unknown")
    );
    origin_line(out, &profile.origin);
    let _ = writeln!(out, "- served name: {}", profile.served_name);
    let _ = writeln!(
        out,
        "- upstream id: {}",
        profile.upstream_id.as_deref().unwrap_or("unknown")
    );
    let capabilities = &view.profile_capabilities[&profile.id];
    let format_list = |items: Vec<&str>| {
        if items.is_empty() {
            "none".to_string()
        } else {
            items.join(", ")
        }
    };
    let verbs = format_list(
        capabilities
            .verbs
            .iter()
            .map(|verb| verb.as_str())
            .collect(),
    );
    let _ = writeln!(out, "- effective verbs: {verbs}");
    if let Some(declared) = &capabilities.conflicting_output {
        let declared = format_list(declared.iter().map(|modality| modality.as_str()).collect());
        let advertised = format_list(
            capabilities
                .modalities
                .output
                .iter()
                .map(|modality| modality.as_str())
                .collect(),
        );
        let _ = writeln!(out,
            "- Warning: {} declares output [{declared}], but effective verbs [{verbs}] advertise [{advertised}].",
            profile.id,
        );
    }
    if capabilities
        .verbs
        .contains(&cairn_models::types::catalog::VerbKind::Decide)
    {
        let wire = profile.decide_wire.unwrap_or_default();
        let _ = writeln!(out, "- decide wire: {}", wire.as_str());
        let _ = writeln!(
            out,
            "- decide measured by: {}",
            profile.decision_measurement().as_str()
        );
        let inputs = profile.decide_capabilities().supported_inputs();
        if !inputs.is_empty() {
            let _ = writeln!(out, "- decide inputs: {}", inputs.join(", "));
        }
    }
    if !profile.segment_packers.is_empty() {
        let _ = writeln!(
            out,
            "- segment packers: {}",
            profile.segment_packers.join(", ")
        );
    }
    let _ = writeln!(out, "- engine: {}", profile.engine.kind());
    match &profile.engine {
        Engine::Container(container) => container_lines(out, container),
        Engine::Native(native) => native_lines(out, native),
        Engine::Command {
            start,
            stop,
            description,
        } => {
            if let Some(description) = description {
                let _ = writeln!(out, "  - description: {description}");
            }
            fenced(out, "start", start);
            match stop {
                Some(stop) => fenced(out, "stop", stop),
                None => out.push_str("  - stop: none\n"),
            }
        }
    }
    requirements_lines(out, &profile.requirements);
    if let Some(notes) = &profile.notes {
        let _ = writeln!(out, "- notes: {notes}");
    }
    out.push('\n');
}

pub(crate) fn render_profiles(
    view: &InferenceView,
    params: &[QueryParam],
) -> Result<String, String> {
    if let Some(error) = reject_params("cairn://inference/profiles", params, &[]) {
        return Err(error);
    }
    let mut out = String::from("# Inference profiles\n\n");
    if view.inventory.profiles.is_empty() {
        out.push_str("No profiles yet. Write them by replacing or patching cairn://inference.\n");
        return Ok(out);
    }
    for profile in view.inventory.profiles.values() {
        profile_section(&mut out, view, profile);
    }
    Ok(out)
}

pub(crate) fn render_deployments(
    view: &InferenceView,
    params: &[QueryParam],
) -> Result<String, String> {
    if let Some(error) = reject_params("cairn://inference/deployments", params, &[]) {
        return Err(error);
    }
    let inventory = &view.inventory;
    let mut out = String::from("# Inference deployments\n\n");
    if inventory.deployments.is_empty() {
        out.push_str(
            "No deployments yet. Write them by replacing or patching cairn://inference.\n",
        );
        return Ok(out);
    }
    for deployment in inventory.deployments.values() {
        let _ = writeln!(out, "## {}\n", deployment.id);
        let _ = writeln!(out, "- source: {}", source_label(deployment.source));
        let _ = writeln!(out, "- profile: {}", deployment.profile);
        let _ = writeln!(out, "- pool: {}", pool_line(view, &deployment.id));
        standby_line(&mut out, deployment);
        out.push_str("- machines:\n");
        for machine in &deployment.machines {
            let head = if *machine == deployment.head {
                "head; "
            } else {
                ""
            };
            let _ = writeln!(out, "  - `{machine}` ({head}{})", enrolment(view, machine));
        }
        head_lines(&mut out, view, deployment);
        let _ = writeln!(out, "- phase: {}", phase_summary(view, &deployment.id));
        let _ = writeln!(
            out,
            "- read or act on it: cairn://inference/deployments/{}",
            deployment.id
        );
        out.push('\n');
    }
    Ok(out)
}

fn standby_line(out: &mut String, deployment: &cairn_inference::Deployment) {
    if deployment.standby {
        out.push_str(
            "- standby: serves its model only while none of the model's other deployments can\n",
        );
    }
}

fn at(view: &InferenceView, ms: i64) -> String {
    format!("{} ({} ago)", when_ms(ms), age_since(view, ms))
}

fn pool_line(view: &InferenceView, id: &DeploymentId) -> String {
    match view.models.placement(id) {
        Some(placement) => match (&placement.pool, &placement.refused) {
            (Some(pool), _) => format!("`{pool}`"),
            (None, Some(why)) => format!("none: {why}"),
            (None, None) => "none".to_string(),
        },
        None => "not known to placement yet".to_string(),
    }
}

fn phase_summary(view: &InferenceView, id: &DeploymentId) -> String {
    let Some(row) = view.deployment_control.states.get(id) else {
        return "never acted on by Cairn; it is probed once, and adopted as a resident if it answers".into();
    };
    match &row.phase {
        DeploymentPhase::Stopped { since_ms } => format!("stopped since {}", at(view, *since_ms)),
        DeploymentPhase::Reserving {
            since_ms,
            waiting_on,
            withheld: true,
        } => format!(
            "chosen {} and withheld: {}",
            at(view, *since_ms),
            waiting_on.as_deref().unwrap_or("a verification is running")
        ),
        DeploymentPhase::Reserving {
            since_ms,
            waiting_on,
            withheld: false,
        } => format!(
            "reserving since {}: placement holds its footprint's room and has not sent the start yet{}",
            at(view, *since_ms),
            waiting_on
                .as_deref()
                .map(|on| format!("; waiting on {on}"))
                .unwrap_or_default()
        ),
        DeploymentPhase::Starting { since_ms, .. } => format!(
            "starting since {}: the head is running the start command",
            at(view, *since_ms)
        ),
        DeploymentPhase::Healthy { since_ms, load_ms } => format!(
            "healthy since {}; {}",
            at(view, *since_ms),
            match load_ms {
                Some(ms) => format!("the load took {}", duration(*ms)),
                None => "found already answering, so no load was measured".into(),
            }
        ),
        DeploymentPhase::Stopping { since_ms } => format!(
            "stopping since {}: the head is running the stop command",
            at(view, *since_ms)
        ),
        DeploymentPhase::Failed {
            at_ms,
            reason,
            was_healthy,
            cause,
        } => format!(
            "failed {}{}{}: {reason}",
            at(view, *at_ms),
            if *was_healthy {
                " after it had been healthy"
            } else {
                ""
            },
            if cause.is_profile() {
                ""
            } else {
                ", for a reason outside its profile"
            }
        ),
    }
}

fn footprint_line(footprint: &std::collections::BTreeMap<String, u64>) -> String {
    footprint
        .iter()
        .map(|(machine, bytes)| format!("{machine} {}", gib(*bytes)))
        .collect::<Vec<_>>()
        .join(", ")
}

fn need_line(
    view: &InferenceView,
    deployment: &Deployment,
    loads: Option<&Vec<LoadRow>>,
) -> String {
    use cairn_fleet::models::records::need_of;
    use cairn_inference::fit::DeploymentNeedBasis;
    const RESERVES: &str = "placement reserves this on each machine, and a start goes once each has this much free, draining only the checks that cover a shortfall";
    let need = need_of(
        &view.inventory,
        deployment,
        loads,
        view.deployment_control
            .states
            .get(&deployment.id)
            .map(|row| &row.phase),
        |machine| view.deployment_control.readings.get(machine)?.total_bytes,
    );
    let need = match need {
        Ok(need) => need,
        Err(why) => {
            return format!("- memory need: unknown, so a start is refused: {why}\n");
        }
    };
    let unreported: Vec<&str> = deployment
        .machines
        .iter()
        .map(|machine| machine.as_str())
        .filter(|machine| !need.per_machine.contains_key(*machine))
        .collect();
    let mut each = footprint_line(&need.per_machine);
    if !unreported.is_empty() {
        if !each.is_empty() {
            each.push_str(", ");
        }
        each.push_str(&format!(
            "unknown on {} until it reports its memory",
            unreported.join(" and ")
        ));
    }
    match &need.basis {
        DeploymentNeedBasis::Measured => format!(
            "- measured memory need: {each}; {RESERVES}\n"
        ),
        DeploymentNeedBasis::Stated => format!(
            "- memory need, as its profile states (`requirements.memory`): {each}; {RESERVES}, and its first load's measured footprint replaces it\n"
        ),
        DeploymentNeedBasis::Predicted(how) => format!(
            "- memory need, predicted because nothing is measured or stated: {each}, as {how}; {RESERVES}, and its first load's measured footprint replaces it\n"
        ),
    }
}

fn load_footprint(load: &LoadRow) -> String {
    let settled = load
        .footprint
        .as_ref()
        .map(footprint_line)
        .unwrap_or_else(|| "—".into());
    let peak = load
        .peak_evidence()
        .map(footprint_line)
        .unwrap_or_else(|| "—".into());
    format!("{settled}; peak {peak}")
}
fn load_line(view: &InferenceView, load: &LoadRow) -> String {
    let waited = load
        .sent_at
        .map(|sent| {
            format!(
                "; waited {} for its machines",
                duration((sent - load.requested_at).max(0) as u64)
            )
        })
        .unwrap_or_default();
    match (load.healthy, load.load_ms) {
        (true, Some(ms)) => format!(
            "- {}: healthy: {}{waited}; settled footprint {}{}",
            at(view, load.finished_at),
            startup_phrase(ms, load.timing.as_ref()),
            load_footprint(load),
            load.reason
                .as_deref()
                .map(|late| format!("; its start script then ended badly: {late}"))
                .unwrap_or_default()
        ),
        _ => format!(
            "- {}: failed{waited}: {}",
            at(view, load.finished_at),
            load.reason.as_deref().unwrap_or("no reason recorded")
        ),
    }
}

fn machine_line(
    view: &InferenceView,
    deployment: &Deployment,
    machine: &cairn_inference::MachineName,
) -> String {
    let head = if *machine == deployment.head {
        "head; "
    } else {
        ""
    };
    let (own, others): (Vec<_>, Vec<_>) = view
        .models
        .pools
        .iter()
        .flat_map(|pool| &pool.residents)
        .chain(&view.models.stranded)
        .filter(|resident| resident.machines.contains(machine.as_str()))
        .partition(|resident| resident.deployment == deployment.id);
    let mut held: Vec<String> = own
        .iter()
        .map(|resident| match resident.footprint.get(machine.as_str()) {
            Some(bytes) => format!("resident here, reserving {}", gib(*bytes)),
            None => "resident here, footprint unmeasured".to_string(),
        })
        .collect();
    held.extend(others.iter().map(|resident| {
        let room = resident
            .footprint
            .get(machine.as_str())
            .map(|bytes| format!(", reserving {}", gib(*bytes)))
            .unwrap_or_default();
        format!(
            "{} (deployment {}) is resident beside it{room}",
            resident.model, resident.deployment
        )
    }));
    let hold = match held.is_empty() {
        true => "no model resident".to_string(),
        false => held.join("; "),
    };
    let memory = match view.deployment_control.readings.get(machine.as_str()) {
        None => "no memory reading (not attached)".to_string(),
        Some(reading) => match reading.held(&deployment.id) {
            cairn_fleet::model_room::Attributed::Held(bytes) => {
                format!("its engine holds {} now", gib(bytes))
            }
            cairn_fleet::model_room::Attributed::Gone => {
                "its engine's recorded process is gone".to_string()
            }
            cairn_fleet::model_room::Attributed::Unmeasured => match reading.gpu_allocated_bytes {
                Some(bytes) => format!("GPU-allocated now {}", gib(bytes)),
                None => "its memory is unmeasured".to_string(),
            },
        },
    };
    format!(
        "  - `{machine}` ({head}{}); {hold}; {memory}",
        enrolment(view, machine)
    )
}

pub(crate) fn render_deployment(
    view: &InferenceView,
    id: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let uri = format!("cairn://inference/deployments/{id}");
    if let Some(error) = reject_params(&uri, params, &[]) {
        return Err(error);
    }
    let id = DeploymentId::new(id);
    let Some(deployment) = view.inventory.deployments.get(&id) else {
        return Err(format!(
            "No deployment `{id}`. cairn://inference/deployments lists every deployment.\n"
        ));
    };
    let mut out = format!("# Inference deployment {id}\n\n");
    let _ = writeln!(out, "- source: {}", source_label(deployment.source));
    let _ = writeln!(out, "- profile: {}", deployment.profile);
    let _ = writeln!(out, "- pool: {}", pool_line(view, &id));
    standby_line(&mut out, deployment);
    let _ = writeln!(out, "- phase: {}", phase_summary(view, &id));
    if let Some(resident) = view.models.resident(&id) {
        let _ = writeln!(
            out,
            "- resident: {}; {}",
            why_resident(resident, view.models.now),
            stays(resident, view.models.now)
        );
    }
    out.push_str("- machines:\n");
    for machine in &deployment.machines {
        let _ = writeln!(out, "{}", machine_line(view, deployment, machine));
    }
    head_lines(&mut out, view, deployment);
    let loads = view.deployment_control.loads.get(&id);
    let latest = loads.and_then(|loads| {
        loads
            .iter()
            .find(|load| load.healthy && load.load_ms.is_some())
    });
    match latest {
        Some(load) => {
            let _ = write!(
                out,
                "- latest start: {}, finished {}",
                startup_phrase(load.load_ms.unwrap_or_default(), load.timing.as_ref()),
                at(view, load.finished_at)
            );
            let reference =
                loads.and_then(|loads| cairn_fleet::models::settings::reference_load(loads));
            match reference {
                Some(reference) if std::ptr::eq(reference, load) => {
                    let _ = writeln!(
                        out,
                        "; its pool's windows weigh its engine load of {}",
                        duration(reference.engine_load_ms().unwrap_or_default())
                    );
                }
                Some(reference) => {
                    let _ = writeln!(
                        out,
                        "; its pool's windows weigh the engine load of {} measured on the load finished {} instead",
                        duration(reference.engine_load_ms().unwrap_or_default()),
                        at(view, reference.finished_at)
                    );
                }
                None => out.push_str(
                    "; no engine load is measured apart from its downloads yet, so its pool's windows weigh none of its loads\n",
                ),
            }
        }
        None => out.push_str("- latest start: none measured yet\n"),
    }
    out.push_str(&need_line(view, deployment, loads));
    if let Some(loads) = loads.filter(|loads| !loads.is_empty()) {
        out.push_str("\n## Recent loads\n\n");
        for load in loads.iter().take(10) {
            let _ = writeln!(out, "{}", load_line(view, load));
        }
    }
    let _ = write!(
        out,
        "\n## Acting on it\n\n- start: `write({{changes:[{{target:\"{uri}\",mode:\"patch\",payload:{{action:\"start\"}}}}]}})` makes it a resident: placement reserves its footprint on every machine above at once, then runs the profile's start command on the head once each has room. On a resident whose phase is failed it starts it again. A machine holds as many models as fit in what models may take of its memory: refused, naming the machine and the figures, when its footprint does not fit beside the models resident on one of its machines (or when either footprint is unknown); stop one of them first.\n- stop: the same with `action:\"stop\"` lets it go: the profile's stop command runs on the head until the health check stops answering. Refused while it is pinned. A request for it acquires it again.\n- To load it on demand instead, append its model to cairn://inference/requests; to keep it loaded, pin it on cairn://inference/pools.\n- While its model occupies its machines, a write to cairn://inference may not remove it or move it to other machines; stop it first. A changed start or stop command takes effect at the next start or stop.\n"
    );
    Ok(out)
}

fn phase_label(phase: Option<&DeploymentPhase>) -> String {
    match phase {
        None => "chosen; the start is being asked for".to_string(),
        Some(DeploymentPhase::Reserving {
            waiting_on: Some(on),
            withheld,
            ..
        }) if *withheld => format!("withheld: {on}"),
        Some(DeploymentPhase::Reserving {
            waiting_on: Some(on),
            ..
        }) => format!("waiting to fit: {on}"),
        Some(DeploymentPhase::Failed { reason, .. }) => format!("failed: {reason}"),
        Some(phase) => phase.label().to_string(),
    }
}

fn why_resident(resident: &ResidentView, now: i64) -> String {
    match &resident.restarted {
        Some(restart) => format!("{}; {}", resident.why_said, restart.describe(now)),
        None => resident.why_said.clone(),
    }
}

fn stays(resident: &ResidentView, now: i64) -> String {
    match &resident.hold {
        Some(hold) => format!("stays: {}", hold.describe(now)),
        None => "idle: evicted when work is refused its room".to_string(),
    }
}

fn resident_line(out: &mut String, resident: &ResidentView, now: i64) {
    let held = if resident.footprint.is_empty() {
        "footprint unmeasured".to_string()
    } else {
        let room = footprint_line(&resident.footprint);
        if resident.unified {
            format!("reserving {room}")
        } else {
            format!("{room} of VRAM, none of the room batches use")
        }
    };
    let _ = writeln!(
        out,
        "  - {} (`{}`): {}; {held}; {}; {}",
        resident.model,
        resident.deployment,
        phase_label(resident.phase.as_ref()),
        why_resident(resident, now),
        stays(resident, now)
    );
}

fn pool_section(out: &mut String, view: &InferenceView, pool: &PoolView) {
    let models = &view.models;
    let now = models.now;
    let _ = writeln!(out, "## {}\n", pool.key);
    match pool.rate_gbps {
        Some(rate) => {
            let _ = writeln!(out, "- link: {rate} Gb/s between its machines");
        }
        None => out.push_str("- link: none; a machine with no fast link is a pool of its own\n"),
    }
    out.push_str("- machines:\n");
    for member in &pool.members {
        let name = MachineName::from(member.machine.as_str());
        let address = Addresses::new(&view.inventory, &view.network)
            .from_orch(&name)
            .map_or("address unknown".to_string(), |at| at.to_string());
        let link = member
            .link_address
            .map(|ip| format!("; link address {ip}"))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "  - `{}`: {}; {address}{link}",
            member.machine,
            enrolment(view, &name)
        );
    }
    if pool.residents.is_empty() {
        out.push_str("- residents: none\n");
    } else {
        out.push_str("- residents:\n");
        for resident in &pool.residents {
            resident_line(out, resident, now);
        }
    }
    for hold in &pool.holds {
        let _ = writeln!(
            out,
            "- held by lease {} on `{}` for {}: nothing is placed there until it ends (cairn://executors/{}/lease)",
            hold.lease, hold.machine, hold.holder, hold.machine
        );
    }
    let _ = writeln!(
        out,
        "- warm model: {}",
        pool.warm_model.as_deref().unwrap_or("none")
    );
    let _ = writeln!(
        out,
        "- idle window: {}; minimum residency {}; load bound {}",
        pool.settings.idle, pool.settings.min_residency, pool.settings.load_bound
    );
    if let Some(at) = pool.idle_since {
        let _ = writeln!(
            out,
            "- last batch work on its machines: {} ago",
            age((now - at) / 1_000)
        );
    }
    let _ = writeln!(
        out,
        "- deployable here: {}",
        if pool.models.is_empty() {
            "nothing".to_string()
        } else {
            pool.models.join(", ")
        }
    );
    out.push('\n');
}

pub(crate) fn render_pools(view: &InferenceView, params: &[QueryParam]) -> Result<String, String> {
    const URI: &str = "cairn://inference/pools";
    if let Some(error) = reject_params(URI, params, &[]) {
        return Err(error);
    }
    let models: &ModelsView = &view.models;
    let mut out = String::from(
        "# Inference pools\n\nPlacement detects a pool as machines joined by a fast link, from the links the executors report; a GPU machine with no such link is a pool of its own. A model runs as a resident on one pool, beside as many others on its machines as fit in what models may take of their memory: while it loads, its machines keep its footprint off-limits to batches; once healthy, batches run beside it as measured room allows. A model that does not fit beside the residents displaces the idlest that may give way, only as many as make it fit. An idle resident (no request for its idle window, past its minimum residency, unpinned) is evicted, the idlest first, when work is refused its room, and a pool with no batch work for its idle window places its warm model.\n\n",
    );
    if models.pools.is_empty() {
        out.push_str("No pools detected: no attached machine reports a GPU.\n\n");
    }
    for pool in &models.pools {
        pool_section(&mut out, view, pool);
    }
    if !models.stranded.is_empty() {
        out.push_str("## Residents on no detected pool\n\nTheir machines no longer form the pool they were placed on (a member detached); they are held as they are until they stop.\n\n");
        for resident in &models.stranded {
            resident_line(&mut out, resident, models.now);
        }
        out.push('\n');
    }
    let refused: Vec<_> = models
        .deployments
        .iter()
        .filter_map(|p| Some((p, p.refused.as_ref()?)))
        .collect();
    if !refused.is_empty() {
        out.push_str("## Deployments placement cannot run now\n\n");
        for (placement, why) in refused {
            let _ = writeln!(
                out,
                "- {} (`{}`): {why}",
                placement.model, placement.deployment
            );
        }
        out.push('\n');
    }
    if !models.departures.is_empty() {
        out.push_str("## Recently left\n\n");
        for departure in models.departures.iter().take(5) {
            let _ = writeln!(out, "- {}", departure.describe(models.now));
        }
        out.push('\n');
    }
    let _ = write!(
        out,
        "## Setting them\n\nPatch this resource with `{{pool, warm?, idleSecs?, pin?, release?, revoke?}}`, naming the pool by its key:\n- `warm`: the model, by its real name, placed when the pool is idle; `null` clears it.\n- `idleSecs`: the pool's idle window in seconds; `null` derives it from the pool's measured load again.\n- `pin`: a model to keep resident: a standing lease, never evicted for room, acquired at once if absent. Another holder's pinned model it does not fit beside refuses it.\n- `release`: `true` releases your pins on the pool, or name the model; `revoke` does the same for anyone's pin.\n\ne.g. `write({{changes:[{{target:\"{URI}\",mode:\"patch\",payload:{{pool:\"bginf-sp1+bginf-sp2\",warm:\"deepseek-ai/DeepSeek-V4-Flash\"}}}}]}})`\n"
    );
    Ok(out)
}

pub(crate) fn render_requests(
    view: &InferenceView,
    params: &[QueryParam],
) -> Result<String, String> {
    if let Some(error) = reject_params("cairn://inference/requests", params, &[]) {
        return Err(error);
    }
    let models = &view.models;
    let mut out = String::from(
        "# Inference requests\n\nAppend {model} here to ask for a model by its real name (and {pool} to narrow it to one pool). A request leases the model's resident, loading it if it is absent, and waits until it is healthy, fails to load, or is cancelled; it is never served by another model.\n\n",
    );
    let (waiting, answered): (Vec<_>, Vec<_>) = models
        .requests
        .iter()
        .partition(|r| r.request.state == RequestState::Waiting);
    let _ = writeln!(out, "## Waiting ({})\n", waiting.len());
    if waiting.is_empty() {
        out.push_str("Nothing is waiting.\n");
    }
    for request in &waiting {
        let _ = writeln!(out, "- #{} {}", request.request.id, request.said);
    }
    let _ = writeln!(
        out,
        "\n## Answered recently ({}; the newest are shown, and answered requests are kept {})\n",
        answered.len(),
        age(ANSWERED_KEPT_MS / 1_000)
    );
    if answered.is_empty() {
        out.push_str("None.\n");
    }
    for answered in answered.iter().rev() {
        let request = &answered.request;
        let outcome = match &request.state {
            RequestState::Ready { at } => format!("ready {} ago", age_since(view, *at)),
            RequestState::Failed { at, reason } => {
                format!("failed {} ago: {reason}", age_since(view, *at))
            }
            RequestState::Cancelled { at } => format!("cancelled {} ago", age_since(view, *at)),
            RequestState::Waiting => continue,
        };
        let _ = writeln!(
            out,
            "- #{} {} on pool {} for {}: {outcome}",
            request.id, request.model, request.pool, request.requester
        );
    }
    Ok(out)
}

// WHY: A row from before served context and the endpoint maximum were kept apart has only
// `context`, which may have been either.
fn context_facts(row: &VerificationRow, profile: Option<&InferenceProfile>) -> Vec<String> {
    let configured = profile.and_then(cairn_inference::verify::context_of);
    let mut facts = Vec::new();
    match (row.context_tokens, row.endpoint_max_tokens) {
        (Some(context), None) => facts.push(format!("context {context}")),
        (Some(context), Some(_)) if configured.is_none() => facts.push(format!(
            "served context {context} (the endpoint's maximum; the profile configures none)"
        )),
        (Some(context), Some(_)) => facts.push(format!("served context {context}")),
        (None, _) => {}
    }
    if let Some(endpoint) = row.endpoint_max_tokens {
        facts.push(format!("endpoint maximum {endpoint}"));
    }
    facts
}

fn verification_line(view: &InferenceView, row: &VerificationRow) -> String {
    let mut parts = vec![format!(
        "{} on pool {} ({}) {}",
        row.outcome,
        row.pool,
        row.machines.join(", "),
        at(view, row.started_at)
    )];
    if row.outcome != "passed" {
        parts.push(format!("stage {}", row.stage));
    }
    if let Some(ms) = row.load_ms {
        parts.push(startup_phrase(ms.max(0) as u64, row.timing.as_ref()));
    }
    let profile = view
        .inventory
        .profiles
        .get(&cairn_inference::InferenceProfileId::from(
            row.profile.as_str(),
        ));
    if let Some(footprint) = &row.footprint {
        let per: Vec<String> = footprint
            .iter()
            .map(|(machine, bytes)| format!("{machine} {}", gib(*bytes)))
            .collect();
        let superseded = if row.footprint_evidence(profile).is_none() {
            " (legacy machine-wide reading, superseded)"
        } else {
            ""
        };
        parts.push(format!("settled {}{superseded}", per.join(", ")));
        let peak = row
            .measured_load(
                view.deployment_control
                    .loads
                    .get(&DeploymentId::from(row.deployment.as_str())),
            )
            .and_then(LoadRow::peak_evidence)
            .map(footprint_line)
            .unwrap_or_else(|| "—".into());
        parts.push(format!("peak {peak}"));
    }
    parts.extend(context_facts(row, profile));
    if let Some(kv) = row.kv_tokens {
        parts.push(format!("KV capacity {kv} tokens"));
    }
    if let Some(ttft) = row.ttft_ms {
        parts.push(format!("TTFT {ttft} ms"));
    }
    if let Some(tps) = row.decode_tps {
        parts.push(format!("decode {tps:.1} tok/s"));
    }
    if let Some(tps) = row.prefill_tps {
        parts.push(format!("prefill {tps:.0} tok/s"));
    }
    if let Some(tps) = row.embed_tps {
        parts.push(format!("embeddings {tps:.0} tok/s"));
    }
    if let Some(ms) = row.decide_ms {
        parts.push(format!("decision {ms} ms"));
    }
    if let Some(version) = &row.engine_version {
        parts.push(format!("engine {version}"));
    }
    if let Some(reason) = &row.reason {
        parts.push(format!("reason: {reason}"));
    }
    if row.infrastructure_failure() {
        parts.push(
            "cause: infrastructure (outside the profile; the same profile can be verified again)"
                .into(),
        );
    } else if row.outcome == "failed" {
        parts.push("cause: profile".into());
    }
    if row.stale(&view.inventory) {
        parts.push("stale: the profile has changed since".into());
    }
    format!("`{}`: {}", row.id, parts.join("; "))
}

fn latest_per_pool<'a>(view: &'a InferenceView, profile: &str) -> Vec<&'a VerificationRow> {
    let mut seen = std::collections::BTreeSet::new();
    view.verifications
        .iter()
        .filter(|row| row.profile == profile && seen.insert(row.pool.clone()))
        .collect()
}

fn model_line(model: &cairn_inference::Model) -> String {
    format!(
        "{} (revision {}{})",
        cairn_inference_host::inference_models::describe(model),
        model
            .revision
            .as_deref()
            .unwrap_or("unread: its facts are unknown"),
        model
            .read_at
            .map(|at| format!(", read {}", when_ms(at)))
            .unwrap_or_default()
    )
}

fn profile_summary(profile: &InferenceProfile) -> String {
    let server = match &profile.engine {
        Engine::Container(container) => container.server.as_str().to_string(),
        Engine::Native(native) => format!("{} native", native.server.as_str()),
        other => other.kind().to_string(),
    };
    format!(
        "{}, {server}, x{}, {}",
        profile
            .quantization
            .as_deref()
            .unwrap_or("quantization unknown"),
        profile.requirements.machines,
        profile.origin.label()
    )
}

pub(crate) fn render_models(view: &InferenceView, params: &[QueryParam]) -> Result<String, String> {
    if let Some(error) = reject_params("cairn://inference/models", params, &[]) {
        return Err(error);
    }
    let mut out = String::from("# Inference models\n\n");
    if view.inventory.models.is_empty() {
        out.push_str("No models yet. Register one by appending its Hugging Face name to cairn://inference/models.\n");
        return Ok(out);
    }
    for model in view.inventory.models.values() {
        let profiles: Vec<String> = view
            .inventory
            .profiles
            .values()
            .filter(|r| r.model.name == model.name)
            .map(|r| format!("`{}`", r.id))
            .collect();
        let _ = writeln!(
            out,
            "- `{}`: {}; profiles: {}",
            model.name,
            model_line(model),
            if profiles.is_empty() {
                "none".to_string()
            } else {
                profiles.join(", ")
            }
        );
    }
    Ok(out)
}

pub(crate) fn render_model(
    view: &InferenceView,
    name: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let uri = format!("cairn://inference/models/{name}");
    if let Some(error) = reject_params(&uri, params, &[]) {
        return Err(error);
    }
    let Some(model) = view.inventory.models.get(name) else {
        return Err(format!("There is no model {name}. cairn://inference/models lists them; append a Hugging Face name there to register one."));
    };
    let mut out = format!("# {}\n\n- {}\n", model.name, model_line(model));
    let facts = &model.facts;
    let unknown = |v: Option<String>| v.unwrap_or_else(|| "unknown".into());
    let _ = writeln!(out, "- model type: {}", unknown(facts.model_type.clone()));
    if let Some(modalities) = &facts.modalities {
        let list = |m: &[cairn_models::types::catalog::Modality]| {
            m.iter()
                .map(|m| m.as_str().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        let _ = writeln!(
            out,
            "- takes {} and gives {}",
            list(&modalities.input),
            list(&modalities.output)
        );
    }
    let _ = writeln!(
        out,
        "- KV geometry: {}",
        match facts.kv_elements_per_token() {
            Some(elements) => format!("{elements} elements a token across its layers"),
            None => "unknown, so verification clamps the context to the cache the engine measures"
                .into(),
        }
    );
    out.push_str("\n## Profiles\n\n");
    let profiles: Vec<&InferenceProfile> = view
        .inventory
        .profiles
        .values()
        .filter(|r| r.model.name == model.name)
        .collect();
    if profiles.is_empty() {
        out.push_str(
            "None yet: import one or generate candidates at cairn://inference/profiles.\n",
        );
    }
    for profile in profiles {
        let _ = writeln!(out, "- `{}`: {}", profile.id, profile_summary(profile));
        for row in latest_per_pool(view, profile.id.as_str()) {
            let _ = writeln!(out, "  - {}", verification_line(view, row));
        }
    }
    Ok(out)
}

pub(crate) fn render_profile(
    view: &InferenceView,
    id: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let uri = format!("cairn://inference/profiles/{id}");
    if let Some(error) = reject_params(&uri, params, &[]) {
        return Err(error);
    }
    let Some(profile) = view
        .inventory
        .profiles
        .get(&cairn_inference::InferenceProfileId::from(id))
    else {
        return Err(format!(
            "There is no profile {id}. cairn://inference/profiles lists them."
        ));
    };
    let mut out = String::new();
    profile_section(&mut out, view, profile);
    let addresses = Addresses::new(&view.inventory, &view.network);
    for deployment in view
        .inventory
        .deployments
        .values()
        .filter(|d| d.profile == profile.id)
    {
        let machines = addresses.machines_at(deployment);
        let _ = writeln!(out, "## As deployment {}\n", deployment.id);
        let facts = view.inventory.model_of(profile).map(|model| &model.facts);
        match cairn_inference::render::render(profile, facts, deployment, &machines) {
            Ok(rendered) => {
                fenced(&mut out, "start", &rendered.start);
                if let Some(stop) = &rendered.stop {
                    fenced(&mut out, "stop", stop);
                }
            }
            Err(refusal) => {
                let _ = writeln!(out, "- it cannot be rendered: {}\n", refusal.0);
            }
        }
    }
    out.push_str("## Verifications\n\n");
    let rows: Vec<&VerificationRow> = view
        .verifications
        .iter()
        .filter(|r| r.profile == id)
        .collect();
    if rows.is_empty() {
        let _ = writeln!(
            out,
            "None yet. Verify it on a pool: patch {uri} {{verify:{{pool:\"<pool>\"}}}}"
        );
    }
    for row in rows {
        let _ = writeln!(out, "- {}", verification_line(view, row));
    }
    Ok(out)
}

pub(crate) fn render_verifications(
    view: &InferenceView,
    params: &[QueryParam],
) -> Result<String, String> {
    if let Some(error) = reject_params("cairn://inference/verifications", params, &[]) {
        return Err(error);
    }
    let mut out = String::from("# Inference verifications\n\n");
    if view.verifications.is_empty() {
        out.push_str("None yet. Patch a profile or a model with verify to load it on a pool and measure it.\n");
    }
    for row in &view.verifications {
        let _ = writeln!(
            out,
            "- profile `{}`: {}",
            row.profile,
            verification_line(view, row)
        );
    }
    Ok(out)
}

pub(crate) fn render_verification(
    view: &InferenceView,
    id: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let uri = format!("cairn://inference/verifications/{id}");
    if let Some(error) = reject_params(&uri, params, &["format"]) {
        return Err(error);
    }
    let as_data = match find_query_value(params, "format") {
        None => false,
        Some("json") => true,
        Some(other) => {
            return Err(format!(
                "Unknown format='{other}' for {uri}; expected json."
            ))
        }
    };
    let Some(row) = view.verifications.iter().find(|r| r.id == id) else {
        return Err(format!(
            "There is no verification {id}. cairn://inference/verifications lists them."
        ));
    };
    if as_data {
        return Ok(serde_json::to_string_pretty(row).unwrap_or_default());
    }
    let mut out = format!("# Verification {id}\n\n");
    let _ = writeln!(
        out,
        "- profile: `{}` (cairn://inference/profiles/{})",
        row.profile, row.profile
    );
    let _ = writeln!(out, "- deployment: `{}`", row.deployment);
    let _ = writeln!(out, "- requested by: {}", row.requested_by);
    let _ = writeln!(out, "- stage: {}", row.stage);
    if let Some(finished) = row.finished_at {
        let _ = writeln!(out, "- finished: {}", at(view, finished));
    }
    let _ = writeln!(out, "- {}", verification_line(view, row));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_inference::{Inventory, Network};
    use std::collections::BTreeMap;

    const NOW: i64 = 1_800_000_000_000;

    const INVENTORY: &str = r#"
models:
  - {name: deepseek-ai/DeepSeek-V4-Flash}
  - {name: nvidia/Qwen3.6-35B}
  - {name: Qwen/Qwen3-Embedding-4B}
profiles:
  - {id: dsv4f-tp2, model: {name: deepseek-ai/DeepSeek-V4-Flash}, servedName: dsv4f-tp2, engine: {kind: command, start: ./start.sh --port 8888, stop: ./stop.sh, description: vllm}, requirements: {machines: 2}}
  - {id: qwen36-fast, model: {name: nvidia/Qwen3.6-35B}, servedName: qwen36-fast, engine: {kind: command, start: ./start.sh --port 8001, stop: ./stop.sh}, requirements: {machines: 1}}
  - {id: qwen3-embed-4b, model: {name: Qwen/Qwen3-Embedding-4B}, servedName: qwen3-embed-4b, engine: {kind: command, start: ./start.sh --port 8090, stop: ./stop.sh}, requirements: {machines: 1}}
deployments:
  - {id: dsv4f-tp2, profile: dsv4f-tp2, machines: [sp1, sp2], head: sp1, apiPort: 8888, apiPath: /v1, healthPath: /v1/models}
  - {id: qwen36-fast, profile: qwen36-fast, machines: [sp1], head: sp1, apiPort: 8001, apiPath: /v1, healthPath: /v1/models}
  - {id: qwen3-embed-4b, profile: qwen3-embed-4b, machines: [fedora], head: fedora, apiPort: 8090, apiPath: /v1, healthPath: /health}
machines:
  - {name: sp1, address: 192.0.2.40}
  - {name: fedora, address: 192.0.2.43}
"#;

    fn view() -> InferenceView {
        let inventory = Inventory::from_yaml(INVENTORY).unwrap();
        let profile_capabilities =
            cairn_core::internal::orchestrator::inference::profile_capabilities(
                &inventory,
                &BTreeMap::new(),
            );
        InferenceView {
            inventory,
            profile_capabilities,
            retired_link_setting: false,
            executors: BTreeMap::from([("fedora".to_string(), true)]),
            network: Network::default(),
            models: ModelsView {
                now: NOW,
                ..ModelsView::default()
            },
            deployment_control: Default::default(),
            verifications: Vec::new(),
            now_ms: NOW,
        }
    }

    #[test]
    fn both_profile_views_warn_about_settings_conflicts_without_changing_authoring_records() {
        use cairn_config::inference::InferenceProfileDeclaration;
        use cairn_models::types::catalog::{Modality, VerbKind};

        let mut view = view();
        let id = "dsv4f-tp2";
        view.inventory
            .profiles
            .get_mut(&id.into())
            .unwrap()
            .decide_wire = Some(cairn_inference::profile::DecideWire::SystemOne);
        let raw = view.inventory.to_yaml();
        let mut declarations = BTreeMap::from([(
            id.to_string(),
            InferenceProfileDeclaration {
                verbs: Some([VerbKind::Session, VerbKind::Decide].into()),
                input_modalities: Some(vec![Modality::Text]),
                output_modalities: Some(vec![Modality::Text]),
            },
        )]);
        let warning = "Warning: dsv4f-tp2 declares output [text], but effective verbs";
        let apply = |view: &mut InferenceView, declarations: &_| {
            view.profile_capabilities =
                cairn_core::internal::orchestrator::inference::profile_capabilities(
                    &view.inventory,
                    declarations,
                );
        };
        apply(&mut view, &declarations);
        for rendered in [render_profiles(&view, &[]), render_profile(&view, id, &[])] {
            let rendered = rendered.unwrap();
            let line = rendered
                .lines()
                .find(|line| line.contains(warning))
                .unwrap();
            assert!(line.contains("session") && line.contains("decide"));
            assert!(line.ends_with("advertise [text, decisions]."));
        }
        declarations.get_mut(id).unwrap().output_modalities =
            Some(vec![Modality::from("decisions"), Modality::Text]);
        apply(&mut view, &declarations);
        assert!(!render_profile(&view, id, &[]).unwrap().contains(warning));
        assert_eq!(view.inventory.to_yaml(), raw);
    }

    #[test]
    fn profiles_and_deployments_state_their_unknowns() {
        let mut view = view();
        assert!(render_profiles(&view, &[])
            .unwrap()
            .contains("- decide wire: openai-chat"));
        view.inventory
            .profiles
            .get_mut(&"dsv4f-tp2".into())
            .unwrap()
            .decide_wire = Some(cairn_inference::profile::DecideWire::SystemOne);
        assert!(render_profiles(&view, &[])
            .unwrap()
            .contains("- decide wire: systemone"));
        assert!(render_profiles(&view, &[])
            .unwrap()
            .contains("- decide measured by: native"));
        view.inventory
            .profiles
            .get_mut(&"dsv4f-tp2".into())
            .unwrap()
            .decide_measured_by = Some(cairn_models::types::decision::MeasuredBy::Logprobs);
        assert!(render_profiles(&view, &[])
            .unwrap()
            .contains("- decide measured by: logprobs"));
        let bare = render_profiles(&view, &[]).unwrap();
        assert!(!bare.contains("- decide inputs:") && !bare.contains("- segment packers:"));
        let profile = view
            .inventory
            .profiles
            .get_mut(&"dsv4f-tp2".into())
            .unwrap();
        profile.decide_supports_segments = Some(true);
        profile.decide_segment_codecs = vec!["codec-a".into()];
        profile.decide_segment_frames = vec!["frame/1".into()];
        profile.segment_packers = vec!["http://sp1:8010".into(), "http://sp2:8010".into()];
        let profiles = render_profiles(&view, &[]).unwrap();
        assert!(
            profiles.contains("- segment packers: http://sp1:8010, http://sp2:8010\n"),
            "{profiles}"
        );
        assert!(
            profiles.contains("    ./start.sh --port 8888"),
            "{profiles}"
        );
        assert!(
            profiles.contains("- decide inputs: segments [codecs codec-a; frames frame/1]"),
            "{profiles}"
        );
        let deployments = render_deployments(&view, &[]).unwrap();
        assert!(
            deployments.contains(
                "- head address: 192.0.2.43 (record)\n- API base: http://192.0.2.43:8090/v1"
            ),
            "{deployments}"
        );
    }

    #[test]
    fn a_profile_shows_its_draft_model_s_files_and_settings() {
        let mut view = view();
        assert!(!render_profiles(&view, &[]).unwrap().contains("DFlash"));
        view.inventory
            .profiles
            .get_mut(&"qwen36-fast".into())
            .unwrap()
            .model
            .draft = Some(cairn_inference::DraftModel {
            weights: vec![cairn_inference::WeightFile {
                repo: "org/draft".into(),
                revision: "abc".into(),
                path: "model.safetensors".into(),
                sha256: "f00".into(),
                size: None,
            }],
            draft_quant_enabled: Some(false),
            block_size: Some(8),
            ..Default::default()
        });
        let shown = render_profiles(&view, &[]).unwrap();
        assert!(
            shown.contains(
                "- draft model weights:\n  - org/draft@abc model.safetensors (sha256 f00)\n- DFlash: quantize the draft at load no, block size 8 tokens, verify mode adaptive (oMLX's default), draft window the checkpoint's\n"
            ),
            "{shown}"
        );
    }

    #[test]
    fn a_head_s_address_names_where_it_came_from() {
        let mut view = view();
        view.inventory.machines.clear();
        view.network
            .connections
            .insert("fedora".into(), "10.10.10.10".parse().unwrap());
        let deployments = render_deployments(&view, &[]).unwrap();
        assert!(
            deployments.contains(
                "- head address: 10.10.10.10 (observed from its connection)\n- API base: http://10.10.10.10:8090/v1\n- health: http://10.10.10.10:8090/health\n"
            ),
            "{deployments}"
        );
    }

    #[test]
    fn the_index_exports_yaml_on_request() {
        let view = view();
        let format = QueryParam {
            key: "format".into(),
            value: "yaml".into(),
        };
        let yaml = render_index(&view, std::slice::from_ref(&format)).unwrap();
        assert_eq!(
            cairn_inference::Inventory::from_yaml(&yaml),
            Ok(view.inventory.clone())
        );
    }
}
