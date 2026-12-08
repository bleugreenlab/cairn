//! The generating agent's fact tools: model files, pool hardware, fit,
//! templates and starting profiles, and the generation's domain record.
//! Conversation and progress live on its ordinary issue. Each tool answers
//! Markdown or the same facts as data with `?format=json`.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use cairn_common::executor_protocol::StartTiming;
use cairn_common::query::QueryParam;
use cairn_inference::fit::{templates_for, Template};
use cairn_inference::hf::{AuxiliaryFile, RepoFiles};
use cairn_inference::AcceleratorFamily;
use cairn_inference::{control::gib, Model};
use serde::Serialize;

use cairn_core::internal::fleet::{build_presence, BuildPresence};
use cairn_core::internal::orchestrator::inference::load_inventory;
use cairn_core::internal::orchestrator::inference_generate::{
    self as generate, FitAnswer, GenerationView, PoolFacts, StatedHardware,
};
use cairn_core::internal::orchestrator::inference_models::Web;
use cairn_core::internal::orchestrator::inference_wording::startup_phrase;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::query::find_query_value;

fn reject(uri: &str, params: &[QueryParam], allowed: &[&str]) -> Option<String> {
    let unknown = params.iter().find(|p| !allowed.contains(&p.key.as_str()))?;
    Some(format!(
        "Unsupported query parameter '{}' for {uri}; it reads {}.",
        unknown.key,
        if allowed.is_empty() {
            "none".to_string()
        } else {
            allowed.join(", ")
        }
    ))
}

/// Whether the read asked for data, or why its format is not one.
fn json(uri: &str, params: &[QueryParam]) -> Result<bool, String> {
    match find_query_value(params, "format") {
        None => Ok(false),
        Some("json") => Ok(true),
        Some(other) => Err(format!(
            "Unknown format='{other}' for {uri}; expected json."
        )),
    }
}

fn data<T: Serialize>(value: &T) -> Result<String, String> {
    serde_json::to_string_pretty(value).map_err(|error| error.to_string())
}

fn required<'a>(uri: &str, params: &'a [QueryParam], key: &str) -> Result<&'a str, String> {
    find_query_value(params, key)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("{uri} needs ?{key}="))
}

async fn registered(orch: &Orchestrator, name: &str) -> Result<Model, String> {
    load_inventory(&orch.db.local)
        .await?
        .models
        .get(name)
        .cloned()
        .ok_or_else(|| {
            format!("model {name} is not registered; append it to cairn://inference/models first")
        })
}

/// The hardware a `?generation=` read states for machines that report none.
async fn stated(
    orch: &Orchestrator,
    params: &[QueryParam],
) -> Result<BTreeMap<String, StatedHardware>, String> {
    match find_query_value(params, "generation") {
        None => Ok(BTreeMap::new()),
        Some(id) => Ok(generate::get_generation(&orch.db.local, id)
            .await?
            .ok_or_else(|| format!("there is no generation {id}"))?
            .hardware),
    }
}

async fn files_of(model: &Model) -> Result<(RepoFiles, Vec<String>), String> {
    let hub = Web::new()?;
    generate::model_files(&hub, model).await
}

fn aux_line(out: &mut String, file: &AuxiliaryFile) {
    let _ = writeln!(
        out,
        "- `{}` in {}@{} ({}{})",
        file.file.path,
        file.repo,
        &file.revision[..file.revision.len().min(12)],
        gib(file.file.size),
        file.quantization
            .as_deref()
            .map(|q| format!(", {q}"))
            .unwrap_or_default()
    );
}

/// `cairn://inference/models/<name>/files`.
pub(crate) async fn render_model_files(
    orch: &Orchestrator,
    name: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let uri = format!("cairn://inference/models/{name}/files");
    if let Some(error) = reject(&uri, params, &["format"]) {
        return Err(error);
    }
    let as_data = match json(&uri, params) {
        Ok(as_data) => as_data,
        Err(error) => return Err(error),
    };
    let model = match registered(orch, name).await {
        Ok(model) => model,
        Err(error) => return Err(error),
    };
    let (files, skipped) = match files_of(&model).await {
        Ok(read) => read,
        Err(error) => return Err(format!("{name}'s files could not be read: {error}")),
    };
    let holders = orch.fleet.attached_holdings();
    let present: BTreeMap<&str, Vec<BuildPresence>> = files
        .sources
        .iter()
        .map(|source| (source.key.as_str(), build_presence(&holders, source)))
        .filter(|(_, present)| !present.is_empty())
        .collect();
    if as_data {
        return data(
            &serde_json::json!({ "files": files, "unreadDerivatives": skipped, "present": present }),
        );
    }
    let mut out = format!(
        "# {name}: weight files\n\nIts own repository and the quantized derivatives its organisation or a trusted quantizer publishes, each at its current revision. A source key (`<repo>@<quantization>`) is what cairn://inference/fit and cairn://inference/templates/<id> take as `source`. A source marked `already on <machine>` has its files on that attached machine, matched by size and hash or by the revision and path its download recorded; a start reuses them with no download once each verifies.\n\n## Weight sources\n\n"
    );
    if files.sources.is_empty() {
        out.push_str("None.\n");
    }
    for source in &files.sources {
        let _ = writeln!(
            out,
            "- `{}`: {:?}, {} in {} file(s) at revision {}{}",
            source.key,
            source.format,
            gib(source.bytes()),
            source.files.len(),
            source.revision,
            match source.mapped_bytes() {
                0 => String::new(),
                mapped => format!(
                    "; {} resident, {} mapped lookup tables",
                    gib(source.resident_bytes()),
                    gib(mapped)
                ),
            }
        );
        for held in present.get(source.key.as_str()).into_iter().flatten() {
            let _ = writeln!(out, "  - {}", held.sentence());
        }
        if source.files.len() > 1 {
            for file in &source.files {
                let mapped = if source.mapped.contains(&file.path) {
                    ", lookup tables, mapped"
                } else {
                    ""
                };
                let _ = writeln!(out, "  - `{}` ({}{mapped})", file.path, gib(file.size));
            }
        }
    }
    out.push_str("\n## Vision projectors\n\nllama.cpp loads one beside the weights with `--mmproj`; without one a profile takes text only.\n\n");
    if files.projectors.is_empty() {
        out.push_str("None.\n");
    }
    for file in &files.projectors {
        aux_line(&mut out, file);
    }
    out.push_str("\n## Draft heads\n\nSpeculative-decoding heads (multi-token prediction, DFlash). Never a weight source; deliberately unused.\n\n");
    if files.draft_heads.is_empty() {
        out.push_str("None.\n");
    }
    for file in &files.draft_heads {
        aux_line(&mut out, file);
    }
    if !files.other.is_empty() {
        out.push_str("\n## Other files\n\nImportance matrices and incomplete shard sets: not weights a profile can load.\n\n");
        for file in &files.other {
            aux_line(&mut out, file);
        }
    }
    if !skipped.is_empty() {
        let _ = writeln!(
            out,
            "\nDerivatives that could not be read: {}",
            skipped.join("; ")
        );
    }
    Ok(out)
}

/// `cairn://inference/pools/<pool>/hardware`.
pub(crate) async fn render_pool_hardware(
    orch: &Orchestrator,
    pool: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let uri = format!("cairn://inference/pools/{pool}/hardware");
    if let Some(error) = reject(&uri, params, &["format", "generation"]) {
        return Err(error);
    }
    let as_data = match json(&uri, params) {
        Ok(as_data) => as_data,
        Err(error) => return Err(error),
    };
    let facts = match pool_facts(orch, pool, params).await {
        Ok(facts) => facts,
        Err(error) => return Err(error),
    };
    if as_data {
        return data(&facts);
    }
    let mut out = format!(
        "# Pool {}: hardware\n\n- link: {}\n- driver, CUDA and ROCm versions: not reported by executors\n\n",
        facts.pool,
        match (facts.linked, facts.link_gbps) {
            (true, Some(gbps)) => format!("{gbps} Gb/s between its machines, so a model may split across them"),
            (true, None) => "linked".into(),
            (false, _) => "none; a model runs on one machine".into(),
        }
    );
    for machine in &facts.machines {
        let _ = writeln!(
            out,
            "## {}\n\n- GPU: {} ({}){}\n- memory: {} {}, {}\n- CPU: {:?}\n- address: {}{}\n{}",
            machine.name,
            if machine.gpu.is_empty() {
                "unnamed"
            } else {
                &machine.gpu
            },
            machine.family.as_str(),
            if machine.blackwell {
                ", Blackwell (FP4 kernels)"
            } else {
                ""
            },
            gib(machine.memory_bytes),
            machine.memory,
            match (machine.usable_bytes, &machine.usable_unknown) {
                (Some(usable), _) => format!("of which an engine may take {}", gib(usable)),
                (None, Some(why)) => format!("of which what an engine may take is unknown: {why}"),
                (None, None) => "of which what an engine may take is unknown".into(),
            },
            machine.arch,
            machine.address.as_deref().unwrap_or("unknown"),
            machine
                .link_address
                .as_deref()
                .map(|link| format!("; link address {link}"))
                .unwrap_or_default(),
            if machine.stated {
                "- stated by the operator, not reported\n"
            } else {
                ""
            },
        );
    }
    Ok(out)
}

async fn pool_facts(
    orch: &Orchestrator,
    pool: &str,
    params: &[QueryParam],
) -> Result<PoolFacts, String> {
    let stated = stated(orch, params).await?;
    let (detected, hardware) = generate::hardware_of(orch, pool, &stated)?;
    let inventory = load_inventory(&orch.db.local).await?;
    Ok(generate::pool_facts(
        &detected,
        &hardware,
        &inventory,
        &orch.fleet.network(),
        &stated,
    ))
}

/// `cairn://inference/fit?model=&pool=&source=`.
pub(crate) async fn render_fit(
    orch: &Orchestrator,
    params: &[QueryParam],
) -> Result<String, String> {
    const URI: &str = "cairn://inference/fit";
    if let Some(error) = reject(
        URI,
        params,
        &["model", "pool", "source", "generation", "format"],
    ) {
        return Err(error);
    }
    let answer = async {
        let as_data = json(URI, params)?;
        let model = registered(orch, required(URI, params, "model")?).await?;
        let pool = required(URI, params, "pool")?;
        let stated = stated(orch, params).await?;
        let (files, _) = files_of(&model).await?;
        let (detected, _, fits) = generate::fit_on(
            orch,
            &model,
            &files,
            pool,
            find_query_value(params, "source"),
            &stated,
        )?;
        // Only the pool's own machines: a build elsewhere still downloads, or
        // copies from a peer, before it runs here.
        let holders: Vec<_> = orch
            .fleet
            .attached_holdings()
            .into_iter()
            .filter(|(machine, _)| {
                detected
                    .members
                    .iter()
                    .any(|member| member.machine == *machine)
            })
            .collect();
        let present: BTreeMap<String, Vec<BuildPresence>> = files
            .sources
            .iter()
            .map(|source| (source.key.clone(), build_presence(&holders, source)))
            .filter(|(_, present)| !present.is_empty())
            .collect();
        Ok::<_, String>((as_data, model, detected.key.0, fits, present))
    }
    .await;
    let (as_data, model, pool, fits, present) = match answer {
        Ok(answer) => answer,
        Err(error) => return Err(error),
    };
    if as_data {
        return data(
            &serde_json::json!({ "model": model.name, "pool": pool, "fits": fits, "present": present }),
        );
    }
    let mut out = format!(
        "# Fit of {} on pool {pool}\n\nPredicted, not measured: verification decides. Weights count as resident, except lookup tables an engine maps from disk (oMLX's Engram tables), which need disk and are shown beside the fit, not in it. A source marked `already on <machine>` is on that machine of the pool, so a profile of it starts with no download.\n\n",
        model.name
    );
    for fit in &fits {
        fit_line(&mut out, fit);
        for held in present.get(&fit.source).into_iter().flatten() {
            let _ = writeln!(out, "  - {}", held.sentence());
        }
    }
    Ok(out)
}

fn fit_line(out: &mut String, fit: &FitAnswer) {
    let weights = match fit.mapped_bytes {
        0 => format!("{} of weights", gib(fit.resident_bytes)),
        mapped => format!(
            "{} resident, {} mapped lookup tables",
            gib(fit.resident_bytes),
            gib(mapped)
        ),
    };
    match (&fit.predicted, &fit.why) {
        (Some(p), _) => {
            let _ = writeln!(
                out,
                "- `{}` ({weights}): fits on {} machine(s), {} a machine, context {}{}",
                fit.source,
                p.machines,
                gib(p.per_machine_bytes),
                p.context,
                match p.kv_tokens {
                    Some(tokens) => format!(" (KV cache for {tokens} tokens)"),
                    None => " (KV geometry unknown: verification clamps the context to the cache the engine measures)".into(),
                }
            );
        }
        (None, why) => {
            let _ = writeln!(
                out,
                "- `{}` ({weights}): does not fit: {}",
                fit.source,
                why.as_deref().unwrap_or("unknown")
            );
        }
    }
}

fn template_lines(out: &mut String, template: &Template) {
    let runs = match (&template.image, &template.artifact) {
        (Some(image), _) => format!("image: `{image}`"),
        (None, Some(artifact)) => format!(
            "native artifact: `{}` (version {}, sha256 {}), run on the machine itself",
            artifact.url, artifact.version, artifact.sha256
        ),
        (None, None) => "runs: unknown".into(),
    };
    let _ = writeln!(
        out,
        "## {}\n\n- server: {}\n- hardware: {} on {}{}\n- weights: {}\n- {runs}\n- command: `{}`{}\n",
        template.id,
        template.server.as_str(),
        template.family.as_str(),
        template.runtime.as_str(),
        template
            .arch
            .map(|arch| format!(", {} only", arch.as_str()))
            .unwrap_or_default(),
        template
            .formats
            .iter()
            .map(|format| format.as_str())
            .collect::<Vec<_>>()
            .join(", "),
        template.command.join(" "),
        template
            .notes
            .as_deref()
            .map(|notes| format!("\n- notes: {notes}"))
            .unwrap_or_default()
    );
}

/// The pool a templates read is scoped to: its key and its accelerator.
struct TemplatesScope {
    pool: String,
    accelerator: AcceleratorFamily,
}

fn templates_page(
    scope: Option<&TemplatesScope>,
    listed: &[&Template],
    as_data: bool,
) -> Result<String, String> {
    if as_data {
        return data(&listed);
    }
    let mut out = match scope {
        None => String::from(
            "# Inference templates\n\nEngines Cairn ships as known-good starting points. Add `?pool=<pool>` for those that serve a pool. Read `cairn://inference/templates/<id>?model=&pool=&source=` for one made into a whole profile.\n\n",
        ),
        Some(scope) => format!(
            "# Inference templates for pool {}\n\nIts accelerator is {}: these are the engines Cairn ships as known-good starting points for it, on its machines' CPU. Read `cairn://inference/templates/<id>?model=&pool={}&source=` for one made into a whole profile.\n\n",
            scope.pool,
            scope.accelerator.as_str(),
            scope.pool
        ),
    };
    if listed.is_empty() {
        out.push_str("No shipped template serves it: research an engine for it and write the profile from that.\n");
    }
    for template in listed {
        template_lines(&mut out, template);
    }
    Ok(out)
}

/// `cairn://inference/templates`, every template or, with `?pool=`, those
/// that serve the pool's accelerator and CPU.
pub(crate) async fn render_templates(
    orch: &Orchestrator,
    params: &[QueryParam],
) -> Result<String, String> {
    const URI: &str = "cairn://inference/templates";
    if let Some(error) = reject(URI, params, &["format", "pool", "generation"]) {
        return Err(error);
    }
    let as_data = match json(URI, params) {
        Ok(as_data) => as_data,
        Err(error) => return Err(error),
    };
    let pins = cairn_core::internal::orchestrator::inference_pins::current();
    let Some(pool) = find_query_value(params, "pool") else {
        let all: Vec<&Template> = pins.templates().iter().collect();
        return templates_page(None, &all, as_data);
    };
    let scoped = async {
        let stated = stated(orch, params).await?;
        let (detected, hardware) = generate::hardware_of(orch, pool, &stated)?;
        let scope = TemplatesScope {
            pool: detected.key.0,
            accelerator: hardware.accelerator()?,
        };
        Ok::<_, String>((scope, templates_for(pins.templates(), &hardware)?))
    }
    .await;
    match scoped {
        Ok((scope, listed)) => templates_page(Some(&scope), &listed, as_data),
        Err(error) => Err(error),
    }
}

/// `cairn://inference/templates/<id>`, and with model, pool and source a
/// starting profile as Cairn's record YAML.
pub(crate) async fn render_template(
    orch: &Orchestrator,
    id: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let uri = format!("cairn://inference/templates/{id}");
    if let Some(error) = reject(
        &uri,
        params,
        &["model", "pool", "source", "projector", "generation"],
    ) {
        return Err(error);
    }
    if find_query_value(params, "model").is_none() {
        return match cairn_core::internal::orchestrator::inference_pins::current().template(id) {
            Some(template) => {
                let mut out = String::from("# Inference template\n\n");
                template_lines(&mut out, template);
                out.push_str("Add `?model=<name>&pool=<pool>&source=<repo>@<quant>` for a starting profile.\n");
                Ok(out)
            }
            None => Err(format!(
                "there is no template {id}; cairn://inference/templates lists them"
            )),
        };
    }
    let profile = async {
        let model = registered(orch, required(&uri, params, "model")?).await?;
        let stated = stated(orch, params).await?;
        let (_, hardware) = generate::hardware_of(orch, required(&uri, params, "pool")?, &stated)?;
        let (files, _) = files_of(&model).await?;
        generate::starting_profile(
            id,
            &model,
            &files,
            required(&uri, params, "source")?,
            find_query_value(params, "projector"),
            &hardware,
        )
    }
    .await;
    match profile {
        Ok(profile) => match serde_yaml::to_string(&profile) {
            Ok(yaml) => Ok(format!(
                "# Starting profile from template {id}\n\nA starting point: keep it or change it, then write it as `generated.profile`. Its memory need is what the fit predicts; verification measures the real one.\n\n```yaml\n{yaml}```\n"
            )),
            Err(error) => Err(format!("the starting profile did not serialize: {error}")),
        },
        Err(error) => Err(error),
    }
}

fn generation_section(out: &mut String, view: &GenerationView) {
    let row = &view.row;
    let _ = writeln!(
        out,
        "## {}\n\n- model: {}\n- pool: {}\n- state: {}\n- run: {}\n- candidate submissions: {}\n- draft revision: {}",
        row.id,
        row.model,
        row.pool,
        view.status,
        row.node_uri,
        row.attempts,
        row.draft_revision,
    );
    if let Some(issue) = &view.issue_uri {
        let _ = writeln!(out, "- issue: {issue}");
    }
    if row.cleanup_pending {
        let _ = writeln!(out, "- draft cleanup: pending verification/lease release");
    }
    if let Some(draft) = &row.draft_profile {
        let _ = writeln!(
            out,
            "- recorded draft profile: cairn://inference/profiles/{draft}"
        );
    }
    if !row.hardware.is_empty() {
        let _ = writeln!(
            out,
            "- hardware stated for: {}",
            row.hardware.keys().cloned().collect::<Vec<_>>().join(", ")
        );
    }
    if let Some(outcome) = &row.outcome {
        if let Some(why) = outcome.get("why").and_then(serde_json::Value::as_str) {
            let _ = writeln!(out, "- why: {why}");
        }
        if let Some(startup) = outcome
            .get("startup")
            .and_then(|startup| serde_json::from_value::<StartTiming>(startup.clone()).ok())
        {
            let _ = writeln!(
                out,
                "- verified start: {}",
                startup_phrase(startup.total_ms, Some(&startup))
            );
        }
        if let Some(attempts) = outcome
            .get("attempts")
            .and_then(serde_json::Value::as_array)
        {
            for (n, attempt) in attempts.iter().enumerate() {
                let _ = writeln!(
                    out,
                    "- attempt {}: {}",
                    n + 1,
                    attempt
                        .get("reason")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("no reason recorded")
                );
            }
        }
    }
    out.push('\n');
}

/// `cairn://inference/generations`.
pub(crate) async fn render_generations(
    orch: &Orchestrator,
    params: &[QueryParam],
) -> Result<String, String> {
    const URI: &str = "cairn://inference/generations";
    if let Some(error) = reject(URI, params, &["format"]) {
        return Err(error);
    }
    let as_data = match json(URI, params) {
        Ok(as_data) => as_data,
        Err(error) => return Err(error),
    };
    let views = match generate::generation_views(orch).await {
        Ok(views) => views,
        Err(error) => return Err(format!("the generations could not be read: {error}")),
    };
    if as_data {
        return data(&views);
    }
    let mut out = String::from(
        "# Inference profile generations\n\nEach is an agent session that researched how to run a model on a pool, asked the operator, wrote a profile and had verification decide (tenet 1364). Started from Settings > Inference.\n\n",
    );
    if views.is_empty() {
        out.push_str("None yet.\n");
    }
    for view in &views {
        generation_section(&mut out, view);
    }
    Ok(out)
}

/// `cairn://inference/generations/<id>`.
pub(crate) async fn render_generation(
    orch: &Orchestrator,
    id: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let uri = format!("cairn://inference/generations/{id}");
    if let Some(error) = reject(&uri, params, &["format"]) {
        return Err(error);
    }
    let as_data = match json(&uri, params) {
        Ok(as_data) => as_data,
        Err(error) => return Err(error),
    };
    let row = match generate::get_generation(&orch.db.local, id).await {
        Ok(Some(row)) => row,
        Ok(None) => return Err(format!("there is no generation {id}")),
        Err(error) => return Err(error),
    };
    let view = generate::generation_view(orch, row).await;
    if as_data {
        return data(&view);
    }
    let mut out = String::from("# Inference profile generation\n\n");
    generation_section(&mut out, &view);
    Ok(out)
}
