//! What running a model on each pool would mean, for the Inference page's
//! model card. A pool where a verified profile fits loads it as it is
//! (`ready`), and says what that profile takes; any other pool says what Cairn
//! predicts it would run there (the size and build of the weight source it
//! would choose) or why nothing fits. A run that would generate on a pool
//! where nothing fits is refused by the same reading ([`generate_refusal`]).
//!
//! Read only when a model is picked, never inside the overview: an
//! unprofiled pool's answer reads the model's weight sources from Hugging
//! Face, which takes seconds. The fit itself is
//! [`inference_generate::fit_on`](super::inference_generate::fit_on), the one
//! reading `cairn://inference/fit` also answers from.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_inference::fit::{self, PoolHw};
use cairn_inference::hf::{self, HfRepo, RepoFiles, WeightFormat};
use cairn_inference::Model;
use serde::Serialize;

use super::inference::load_inventory;
use super::inference_generate::{self as generate, FitAnswer};
use super::inference_models::Hub;
use super::Orchestrator;

const GIB: f64 = (1u64 << 30) as f64;

/// How long a model's weight sources are reused: the page asks again each
/// time the operator picks a build.
const FILES_FRESH: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunOptions {
    /// Every detected pool, in placement's order.
    pub pools: Vec<PoolOption>,
}

/// What running the model on one pool would mean.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolOption {
    pub pool: String,
    pub fits: bool,
    /// `16 GiB · 4bit MLX`: what it would run, when something fits.
    pub line: Option<String>,
    /// Why nothing fits, when nothing does.
    pub why: Option<String>,
    /// A verified profile fits: a run is a plain load.
    pub ready: bool,
}

/// `bytes` as the page writes memory: `16 GiB`, `4.5 GiB`.
pub(crate) fn gib(bytes: u64) -> String {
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

/// Whether source `key` (`<repo>@<quantization>`) is from `repo`.
fn from_repo(key: &str, repo: &str) -> bool {
    key.split_once('@')
        .is_some_and(|(of, _)| of.eq_ignore_ascii_case(repo))
}

/// Of `answers`, the source Cairn would run on a pool: one that fits and that
/// an engine serving the pool reads; on the fewest machines, at four bits or
/// more where that fits, read by the pool's preferred engine (the shipped
/// templates' order), smallest first.
pub(crate) fn preferred<'a>(
    answers: &'a [FitAnswer],
    files: &RepoFiles,
    hardware: &PoolHw,
) -> Option<&'a FitAnswer> {
    let pins = super::inference_pins::current();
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

/// The option of a pool with no verified profile of the model, from what
/// fits there: every source's fit, narrowed to `source`'s repository when one
/// is named.
fn unprofiled(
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
        // The smallest source came closest.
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

/// The repositories weight discovery reads for `model` (its own and its
/// trusted quantizers'), reused for [`FILES_FRESH`].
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
    let (repos, _) = super::inference_models::weight_sources(hub, model).await?;
    let repos = Arc::new(repos);
    REPOS
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .insert(key, (Instant::now(), repos.clone()));
    Ok(repos)
}

/// `model`'s weight sources from `repos`, with the chosen build `source` read
/// in when discovery did not list it: the build picker offers every
/// publisher's builds, discovery only the trusted ones. A repository that is
/// not a build of the model is refused.
async fn files_with(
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
            let read = super::inference_models::read_repo(hub, build, None).await?;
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

/// `model`'s weight sources as Hugging Face lists them, `source` among them
/// when named.
async fn files(model: &Model, source: Option<&str>) -> Result<RepoFiles, String> {
    let hub = super::inference_models::Web::new()?;
    let repos = discovered(&hub, model).await?;
    files_with(&hub, model, &repos, source).await
}

/// The registered model `name` names, in any case.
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

/// What running `model` would mean on each pool; with `source` (a build's
/// repository), what running that build would.
pub async fn run_options(
    orch: &Orchestrator,
    model: &str,
    source: Option<&str>,
) -> Result<RunOptions, String> {
    let model = registered(orch, model).await?;
    let source = source.map(str::trim).filter(|source| !source.is_empty());
    let ready = super::inference_overview::ready_lines(orch, &model.name, source).await?;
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

/// Why a run that would generate a profile of `model` on `pool` is refused
/// before anything is filed: nothing of it (of `source`'s repository, when
/// named) fits there. `None` when something fits, or when the fit cannot be
/// read, which the generation's own preflight then answers.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::inference_models::tests::FakeHub;
    use crate::orchestrator::inference_models::{read_repo, weight_sources};
    use cairn_inference::fit::{Arch, HwMemory, MachineHw};
    use cairn_inference::{hf, AcceleratorFamily};

    const GIB: u64 = 1 << 30;

    fn pool(name: &str, family: AcceleratorFamily, memory: HwMemory) -> PoolHw {
        PoolHw {
            machines: vec![MachineHw {
                name: name.into(),
                family,
                gpu: String::new(),
                memory,
                arch: match family {
                    AcceleratorFamily::Apple => Arch::Aarch64,
                    _ => Arch::X86_64,
                },
                wired_limit: (family == AcceleratorFamily::Apple).then_some(2227 * GIB / 10),
            }],
            linked: false,
        }
    }

    async fn qwen() -> (Model, RepoFiles) {
        let hub = FakeHub::fixtures();
        let read = read_repo(&hub, "Qwen/Qwen3.6-35B-A3B", None).await.unwrap();
        let model = Model {
            name: read.repo.clone(),
            source: cairn_inference::RecordSource::Cairn,
            revision: Some(read.revision.clone()),
            facts: read.facts.clone(),
            read_at: Some(0),
        };
        let (repos, _) = weight_sources(&hub, &model).await.unwrap();
        let files = hf::classify(&repos, model.facts.dtype.as_deref());
        (model, files)
    }

    fn option(model: &Model, files: &RepoFiles, hw: &PoolHw, source: Option<&str>) -> PoolOption {
        let answers = generate::fit_sources(model, files, None, hw).unwrap();
        unprofiled("p".into(), &answers, files, hw, source)
    }

    #[tokio::test]
    async fn an_unprofiled_pool_says_the_build_it_would_run_or_why_nothing_fits() {
        let (model, files) = qwen().await;
        let studio = pool(
            "studio",
            AcceleratorFamily::Apple,
            HwMemory::Unified { total: 256 * GIB },
        );
        let on_studio = option(&model, &files, &studio, None);
        assert!(on_studio.fits && !on_studio.ready, "{on_studio:?}");
        let line = on_studio.line.unwrap();
        assert!(
            line.ends_with("· 4bit MLX"),
            "Apple silicon runs the MLX community's 4-bit build: {line}"
        );

        let bbs = pool(
            "bbs",
            AcceleratorFamily::Nvidia,
            HwMemory::Discrete { vram: 24 * GIB },
        );
        let on_bbs = option(&model, &files, &bbs, None);
        assert!(!on_bbs.fits && on_bbs.line.is_none(), "{on_bbs:?}");
        assert!(on_bbs.why.is_some_and(|why| !why.is_empty()));

        let only = option(&model, &files, &studio, Some("nobody/Qwen3.6-35B-A3B-GGUF"));
        assert_eq!(
            only.why.as_deref(),
            Some("nobody/Qwen3.6-35B-A3B-GGUF has no weights Cairn can read"),
            "a chosen build narrows the answer to its own weights"
        );
    }

    #[tokio::test]
    async fn a_chosen_build_outside_trusted_discovery_is_read_in_and_fits() {
        let (model, _) = qwen().await;
        let mut hub = FakeHub::fixtures();
        let build = "bartowski/Qwen_Qwen3.6-35B-A3B-GGUF";
        hub.add(
            build,
            include_str!(
                "../../../cairn-inference/tests/fixtures/hf/bartowski--Qwen_Qwen3.6-35B-A3B-GGUF.api.json"
            ),
            None,
        );
        let (repos, _) = weight_sources(&hub, &model).await.unwrap();
        assert!(
            repos.iter().all(|repo| repo.repo != build),
            "discovery lists only the trusted publishers"
        );
        let files = files_with(&hub, &model, &repos, Some(build)).await.unwrap();
        let studio = pool(
            "studio",
            AcceleratorFamily::Apple,
            HwMemory::Unified { total: 256 * GIB },
        );
        let chosen = option(&model, &files, &studio, Some(build));
        assert!(chosen.fits, "{chosen:?}");
        assert!(chosen.line.unwrap().ends_with("GGUF"));

        let refused = files_with(&hub, &model, &repos, Some("Qwen/Qwen3-Embedding-4B"))
            .await
            .unwrap_err();
        assert_eq!(
            refused,
            "Qwen/Qwen3-Embedding-4B is not a build of Qwen/Qwen3.6-35B-A3B"
        );
    }

    #[test]
    fn memory_is_written_as_the_page_writes_it() {
        assert_eq!(gib(16 * GIB), "16 GiB");
        assert_eq!(gib(9 * GIB / 2), "4.5 GiB");
    }
}
