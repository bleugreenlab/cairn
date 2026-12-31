use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_inference::fit::{self, PoolHw};
use cairn_inference::hf::{self, HfRepo, RepoFiles, WeightFormat};
use cairn_inference::Model;
use serde::Serialize;

use crate::inference_generate::{self as generate, FitAnswer};
use crate::inference_models::Hub;
use cairn_core::internal::orchestrator::inference::load_inventory;
use cairn_core::internal::orchestrator::Orchestrator;

const GIB: f64 = (1u64 << 30) as f64;

const FILES_FRESH: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunOptions {
    pub pools: Vec<PoolOption>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolOption {
    pub pool: String,
    pub fits: bool,
    pub line: Option<String>,
    pub why: Option<String>,
    pub ready: bool,
}

#[doc(hidden)]
pub fn gib(bytes: u64) -> String {
    let value = bytes as f64 / GIB;
    if value >= 10.0 {
        format!("{} GiB", value.round())
    } else {
        format!("{} GiB", (value * 10.0).round() / 10.0)
    }
}

fn format_label(format: WeightFormat) -> &'static str {
    match format {
        WeightFormat::Mlx => " MLX",
        WeightFormat::Gguf => " GGUF",
        WeightFormat::Safetensors => "",
    }
}

fn from_repo(key: &str, repo: &str) -> bool {
    key.split_once('@')
        .is_some_and(|(of, _)| of.eq_ignore_ascii_case(repo))
}

pub(crate) fn preferred<'a>(
    answers: &'a [FitAnswer],
    files: &RepoFiles,
    hardware: &PoolHw,
) -> Option<&'a FitAnswer> {
    let pins = cairn_core::internal::orchestrator::inference_pins::current();
    let serving = fit::templates_for(pins.templates(), hardware).unwrap_or_default();
    answers
        .iter()
        .filter_map(|answer| {
            let predicted = answer.predicted.as_ref()?;
            let format = files.source(&answer.source)?.format;
            let engine = serving
                .iter()
                .position(|template| template.reads(format).is_ok())?;
            let key = (
                predicted.machines,
                fit::precision(&answer.quantization) < 4,
                engine,
                answer.resident_bytes,
            );
            Some((key, answer))
        })
        .min_by_key(|(key, _)| *key)
        .map(|(_, answer)| answer)
}

#[doc(hidden)]
pub fn unprofiled(
    pool: String,
    answers: &[FitAnswer],
    files: &RepoFiles,
    hardware: &PoolHw,
    source: Option<&str>,
) -> PoolOption {
    let answers: Vec<FitAnswer> = answers
        .iter()
        .filter(|answer| source.is_none_or(|repo| from_repo(&answer.source, repo)))
        .cloned()
        .collect();
    if let Some(answer) = preferred(&answers, files, hardware) {
        let format = files
            .source(&answer.source)
            .map(|source| format_label(source.format))
            .unwrap_or_default();
        return PoolOption {
            pool,
            fits: true,
            line: Some(format!(
                "{} · {}{format}",
                gib(answer.resident_bytes),
                answer.quantization
            )),
            why: None,
            ready: false,
        };
    }
    let why = if answers.is_empty() {
        match source {
            Some(repo) => format!("{repo} has no weights Cairn can read"),
            None => "no weights Cairn can read".to_string(),
        }
    } else if answers.iter().any(|answer| answer.predicted.is_some()) {
        "no engine for this pool reads the weights that fit".to_string()
    } else {
        answers
            .iter()
            .min_by_key(|answer| answer.resident_bytes)
            .and_then(|answer| answer.why.clone())
            .unwrap_or_else(|| "it does not fit".to_string())
    };
    PoolOption {
        pool,
        fits: false,
        line: None,
        why: Some(why),
        ready: false,
    }
}

type ReposCache = Mutex<BTreeMap<(String, Option<String>), (Instant, Arc<Vec<HfRepo>>)>>;

static REPOS: ReposCache = Mutex::new(BTreeMap::new());

async fn discovered(hub: &dyn Hub, model: &Model) -> Result<Arc<Vec<HfRepo>>, String> {
    let key = (model.name.clone(), model.revision.clone());
    if let Some((_, repos)) = REPOS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(&key)
        .filter(|(at, _)| at.elapsed() < FILES_FRESH)
    {
        return Ok(repos.clone());
    }
    let (repos, _) = crate::inference_models::weight_sources(hub, model).await?;
    let repos = Arc::new(repos);
    REPOS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .insert(key, (Instant::now(), repos.clone()));
    Ok(repos)
}

#[doc(hidden)]
pub async fn files_with(
    hub: &dyn Hub,
    model: &Model,
    repos: &[HfRepo],
    source: Option<&str>,
) -> Result<RepoFiles, String> {
    let mut repos = repos.to_vec();
    if let Some(build) = source {
        if !repos
            .iter()
            .any(|repo| repo.repo.eq_ignore_ascii_case(build))
        {
            let read = crate::inference_models::read_repo(hub, build, None).await?;
            if !read
                .base_candidates
                .iter()
                .any(|base| base.eq_ignore_ascii_case(&model.name))
            {
                return Err(format!("{build} is not a build of {}", model.name));
            }
            repos.push(read);
        }
    }
    Ok(hf::classify(&repos, model.facts.dtype.as_deref()))
}

async fn files(model: &Model, source: Option<&str>) -> Result<RepoFiles, String> {
    let hub = crate::inference_models::Web::new()?;
    let repos = discovered(&hub, model).await?;
    files_with(&hub, model, &repos, source).await
}

async fn registered(orch: &Orchestrator, name: &str) -> Result<Model, String> {
    let inventory = load_inventory(&orch.db.local).await?;
    let wanted = name.trim();
    inventory
        .models
        .get(wanted)
        .or_else(|| {
            inventory
                .models
                .values()
                .find(|model| model.name.eq_ignore_ascii_case(wanted))
        })
        .cloned()
        .ok_or_else(|| format!("model {wanted} is not registered"))
}

pub async fn run_options(
    orch: &Orchestrator,
    model: &str,
    source: Option<&str>,
) -> Result<RunOptions, String> {
    let model = registered(orch, model).await?;
    let source = source.map(str::trim).filter(|source| !source.is_empty());
    let ready = crate::inference_overview::ready_lines(orch, &model.name, source).await?;
    let files = match ready.iter().any(|(_, line)| line.is_none()) {
        true => Some(files(&model, source).await?),
        false => None,
    };
    let stated = BTreeMap::new();
    let pools = ready
        .into_iter()
        .map(|(pool, line)| match (line, &files) {
            (Some(line), _) => PoolOption {
                pool,
                fits: true,
                line: Some(line),
                why: None,
                ready: true,
            },
            (None, Some(files)) => {
                match generate::fit_on(orch, &model, files, &pool, None, &stated) {
                    Ok((_, hardware, answers)) => {
                        unprofiled(pool, &answers, files, &hardware, source)
                    }
                    Err(why) => PoolOption {
                        pool,
                        fits: false,
                        line: None,
                        why: Some(why),
                        ready: false,
                    },
                }
            }
            (None, None) => unreachable!("the files are read whenever a pool has no ready line"),
        })
        .collect();
    Ok(RunOptions { pools })
}

pub(crate) async fn generate_refusal(
    orch: &Orchestrator,
    model: &str,
    pool: &str,
    source: Option<&str>,
) -> Option<String> {
    let model = registered(orch, model).await.ok()?;
    let files = files(&model, source).await.ok()?;
    let (_, hardware, answers) =
        generate::fit_on(orch, &model, &files, pool, None, &BTreeMap::new()).ok()?;
    let option = unprofiled(pool.to_string(), &answers, &files, &hardware, source);
    (!option.fits).then(|| option.why.unwrap_or_default())
}
