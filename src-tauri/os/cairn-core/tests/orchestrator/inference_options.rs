use cairn_core::internal::orchestrator::inference_generate as generate;
use cairn_core::internal::orchestrator::inference_models::testing::FakeHub;
use cairn_core::internal::orchestrator::inference_models::{read_repo, weight_sources};
use cairn_core::internal::orchestrator::inference_options::*;
use cairn_inference::fit::PoolHw;
use cairn_inference::fit::{Arch, HwMemory, MachineHw};
use cairn_inference::hf::RepoFiles;
use cairn_inference::Model;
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
